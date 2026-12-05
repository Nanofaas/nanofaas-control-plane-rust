//! Starts a logical auction from one frozen application configuration.

use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::time::Instant;

#[path = "offload_auction_exchange.rs"]
mod exchange;

use crate::offload_auction_codec::{CodecError, Phase};
use crate::offload_auction_state::{AuctionEpoch, AuctionState, FunctionVersion, SellerPrices};
use crate::offload_bids::BidOptions;
use crate::offload_coordinator::{
    EpochCoordinator, LogicalEpochStart, LogicalEpochTiming, Progress,
};
use crate::offload_epoch_input::PreparedEpoch;
use crate::offload_round_inbox::{Receipt, RoundEpoch};
use crate::offload_settings::Snapshot;
use crate::offload_solver::{LocalReplicaSolver, SolveLimits, SolveStatus};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StartError {
    Invalid,
    Expired,
    Solver(SolveStatus),
}

struct Budget {
    states: i64,
    bytes: i64,
    nanos: i64,
}

impl Budget {
    fn limits(&self, now: i64, auction_deadline: i64) -> Option<SolveLimits> {
        SolveLimits::new(
            self.states,
            self.bytes,
            now.saturating_add(self.nanos).min(auction_deadline),
        )
    }
}

pub(crate) struct ConfiguredEpoch {
    configuration: Arc<Snapshot>,
    coordinator: EpochCoordinator,
    forecasts: BTreeMap<String, f64>,
    started: Instant,
    budget: Budget,
    parallelism: usize,
    peer_timeout: Duration,
}

impl ConfiguredEpoch {
    pub(crate) fn begin(
        input: PreparedEpoch,
        snapshot: &Arc<Snapshot>,
        epoch: i64,
        incarnation: String,
        peers: Arc<BTreeMap<String, String>>,
        started: Instant,
        activation_delay: Duration,
    ) -> Result<Self, StartError> {
        let settings = &snapshot.settings;
        let negotiation = &settings.negotiation;
        let period = settings.period.as_nanos();
        let auction_nanos = negotiation.auction_budget.as_nanos();
        let auction_budget =
            Duration::from_nanos(u64::try_from(auction_nanos).map_err(|_| StartError::Invalid)?);
        if settings.schema_version != 2
            || snapshot.revision != input.configuration_revision
            || epoch < 0
            || peers.len() > negotiation.max_peers as usize
            || peers.contains_key(&input.forecast_node)
            || activation_delay < auction_budget
            || auction_nanos as f64 > period as f64 * negotiation.max_auction_fraction
        {
            return Err(StartError::Invalid);
        }
        let offset = period
            .checked_mul(i128::from(epoch))
            .ok_or(StartError::Invalid)?;
        let starts_at = settings
            .anchor
            .as_nanosecond()
            .checked_add(offset)
            .ok_or(StartError::Invalid)?;
        let ends_at = starts_at.checked_add(period).ok_or(StartError::Invalid)?;
        if input.forecast_labels != (starts_at, ends_at)
            || jiff::Timestamp::from_nanosecond(ends_at).is_err()
        {
            return Err(StartError::Invalid);
        }
        let mut round = RoundEpoch {
            epoch,
            starts_at,
            ends_at,
            quantum: settings.flow_quantum,
            session: settings.session_id.clone(),
            max_rounds: negotiation.max_rounds,
            deadline: 0,
        };
        let start = LogicalEpochStart {
            origin: started,
            started,
            activation_delay,
            auction_budget,
        };
        let (deadline, timing) =
            LogicalEpochTiming::capture(&round, start).ok_or(StartError::Invalid)?;
        round.deadline = deadline;
        let solver = LocalReplicaSolver::new(|| elapsed_nanos(started));
        if solver.now() >= deadline {
            return Err(StartError::Expired);
        }
        let budget = Budget {
            states: settings.max_solver_states,
            bytes: settings.max_solver_bytes,
            nanos: i64::try_from(negotiation.solver_budget.as_nanos())
                .map_err(|_| StartError::Invalid)?,
        };
        let limits = budget
            .limits(solver.now(), deadline)
            .ok_or(StartError::Invalid)?;
        let initial = solver.solve(&input.problem, &limits);
        if solver.now() >= deadline {
            return Err(StartError::Expired);
        }
        if initial.status() != SolveStatus::Optimal {
            return Err(StartError::Solver(initial.status()));
        }
        let mut versions = Vec::with_capacity(input.identities.len());
        let mut forecasts = BTreeMap::new();
        for identity in input.identities {
            versions.push(FunctionVersion {
                version: identity.image_digest,
                generation: i64::try_from(identity.generation.id)
                    .map_err(|_| StartError::Invalid)?,
            });
            forecasts.insert(identity.generation.function, identity.forecast_rate);
        }
        let auction = AuctionState::open(
            AuctionEpoch {
                node: input.forecast_node,
                incarnation,
                epoch,
                start: starts_at,
                end: ends_at,
                revision: snapshot.revision,
            },
            peers,
            input.problem,
            versions,
            &initial,
        )
        .map_err(|_| StartError::Invalid)?;
        let coordinator = EpochCoordinator::open_timed(
            auction,
            round,
            negotiation.queue_capacity as usize,
            BidOptions::new(0.01, 0.0, 0.0, false).expect("Java base bid options"),
            SellerPrices::new(0.0, 0.0).expect("Java base seller prices"),
            Some(timing),
        )
        .ok_or(StartError::Invalid)?;
        Ok(Self {
            configuration: Arc::clone(snapshot),
            coordinator,
            forecasts,
            started,
            budget,
            parallelism: negotiation.parallelism as usize,
            peer_timeout: Duration::from_nanos(
                u64::try_from(negotiation.peer_timeout.as_nanos())
                    .map_err(|_| StartError::Invalid)?,
            ),
        })
    }

    fn advance(&mut self, peers_current: bool) -> Progress {
        let solver = LocalReplicaSolver::new(|| elapsed_nanos(self.started));
        self.coordinator
            .advance_with_limits(peers_current, &solver, |now, deadline| {
                self.budget
                    .limits(now, deadline)
                    .expect("validated solver limits")
            })
    }

    fn request(&self, peer: &str) -> Result<Option<Vec<u8>>, CodecError> {
        if !self
            .coordinator
            .before_auction_deadline(elapsed_nanos(self.started))
        {
            return Ok(None);
        }
        self.coordinator.request(peer)
    }

    fn receive(&mut self, peer: &str, bytes: &[u8], current: bool) -> Receipt {
        let open = self
            .coordinator
            .logical_timing()
            .is_some_and(|timing| Instant::now() < timing.activation);
        self.coordinator
            .receive(peer, bytes, elapsed_nanos(self.started), current && open)
    }

    fn acknowledge(&mut self, peer: &str, position: (i32, Phase), bytes: &[u8]) -> bool {
        self.coordinator
            .before_auction_deadline(elapsed_nanos(self.started))
            && self.coordinator.acknowledge(peer, position, bytes)
    }

    pub(crate) fn into_activation(
        self,
    ) -> (EpochCoordinator, BTreeMap<String, f64>, Arc<Snapshot>) {
        (self.coordinator, self.forecasts, self.configuration)
    }
}

fn elapsed_nanos(started: Instant) -> i64 {
    i64::try_from(started.elapsed().as_nanos()).unwrap_or(i64::MAX)
}

#[test]
fn configured_solver_budget_renews_until_the_auction_deadline() {
    let budget = Budget {
        states: 20,
        bytes: 1000,
        nanos: 5,
    };
    for (now, deadline) in [(0, 5), (10, 15), (18, 20)] {
        let limits = budget.limits(now, 20).unwrap();
        assert_eq!(limits.deadline_nanos(), deadline);
        assert_eq!(limits.max_state_level_product(), 20);
        assert_eq!(limits.max_bytes(), 1000);
    }
}
