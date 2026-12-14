//! Starts an auction from one frozen application configuration.
//!
//! The V2 constructor derives logical deadlines from a caller-supplied
//! monotonic acceptance instant. The V1 constructor is the sessionless
//! foundation for manual preparation: the caller supplies both the UTC
//! observation used for window eligibility and the monotonic origin used
//! for the auction budget. Neither constructor reads a clock.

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
use crate::offload_round_inbox::{EpochTopic, Receipt, RoundEpoch};
use crate::offload_settings::Snapshot;
use crate::offload_solver::{LocalReplicaSolver, SolveLimits, SolveStatus};

/// Monotonic projection of a sessionless V1 UTC window. `origin` is the
/// auction's monotonic start, so readiness receipts can be ticked against
/// the same clock as the coordinator.
#[derive(Clone, Copy)]
pub struct LegacyWindow {
    pub origin: Instant,
    pub starts_at: Instant,
    pub ends_at: Instant,
}

impl LegacyWindow {
    pub fn receive_until(self) -> Option<i64> {
        i64::try_from(
            self.starts_at
                .checked_duration_since(self.origin)?
                .as_nanos(),
        )
        .ok()
    }
}

const DAY: Duration = Duration::from_secs(86_400);
const DAY_NANOS: i128 = 86_400_000_000_000;

#[derive(Debug, PartialEq, Eq)]
pub enum StartError {
    Invalid,
    Expired,
    AttemptExpired(u64),
    Solver(SolveStatus, u64),
    InvalidAfterSolve(u64),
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

pub struct ConfiguredEpoch {
    configuration: Arc<Snapshot>,
    coordinator: EpochCoordinator,
    forecasts: BTreeMap<String, f64>,
    started: Instant,
    legacy_window: Option<LegacyWindow>,
    budget: Budget,
    parallelism: usize,
    peer_timeout: Duration,
}

impl ConfiguredEpoch {
    /// V2: derive auction, activation and expiry from one monotonic origin.
    pub fn begin(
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
        let auction_budget = validate_frozen_input(&input, snapshot, epoch, &peers)?;
        let (starts_at, ends_at) = input.forecast_labels;
        if settings.schema_version != 2
            || settings.session_id.is_none()
            || settings.logical_labels(epoch) != Some((starts_at, ends_at))
            || activation_delay < auction_budget
        {
            return Err(StartError::Invalid);
        }
        let round = RoundEpoch {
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
        Self::start(
            input,
            snapshot,
            incarnation,
            peers,
            started,
            round,
            deadline,
            Some(timing),
        )
    }

    /// V1 foundation: a sessionless epoch with a frozen UTC window and a
    /// monotonic auction budget.
    ///
    /// The forecast labels record the requested window. The caller supplies
    /// the original monotonic start and paired clocks sampled after freezing
    /// input. Auction budgeting uses the original start. Projection of the
    /// replica window uses the monotonic sample paired with UTC.
    pub fn begin_v1(
        input: PreparedEpoch,
        snapshot: &Arc<Snapshot>,
        epoch: i64,
        incarnation: String,
        peers: Arc<BTreeMap<String, String>>,
        started: Instant,
        observed: (jiff::Timestamp, Instant),
    ) -> Result<Self, StartError> {
        let (wall_now, observed_at) = observed;
        if observed_at < started {
            return Err(StartError::Invalid);
        }
        let settings = &snapshot.settings;
        let negotiation = &settings.negotiation;
        if settings.schema_version != 1 || settings.session_id.is_some() {
            return Err(StartError::Invalid);
        }
        let auction_budget = validate_frozen_input(&input, snapshot, epoch, &peers)?;
        let (starts_at, ends_at) = input.forecast_labels;
        let remaining = starts_at
            .checked_sub(wall_now.as_nanosecond())
            .ok_or(StartError::Invalid)?;
        if remaining <= 0 {
            return Err(StartError::Expired);
        }
        if remaining > DAY_NANOS {
            return Err(StartError::Invalid);
        }
        let ends_offset = ends_at
            .checked_sub(wall_now.as_nanosecond())
            .ok_or(StartError::Invalid)?;
        let starts_at_mono = observed_at
            .checked_add(Duration::from_nanos(
                u64::try_from(remaining).map_err(|_| StartError::Invalid)?,
            ))
            .ok_or(StartError::Invalid)?;
        // The coordinator measures both limits from the original monotonic start.
        let deadline = i64::try_from(
            auction_budget
                .min(starts_at_mono.duration_since(started))
                .as_nanos(),
        )
        .map_err(|_| StartError::Invalid)?;
        let ends_at_mono = observed_at
            .checked_add(Duration::from_nanos(
                u64::try_from(ends_offset).map_err(|_| StartError::Invalid)?,
            ))
            .ok_or(StartError::Invalid)?;
        let round = RoundEpoch {
            epoch,
            starts_at,
            ends_at,
            quantum: settings.flow_quantum,
            session: None,
            max_rounds: negotiation.max_rounds,
            deadline,
        };
        let mut configured = Self::start(
            input,
            snapshot,
            incarnation,
            peers,
            started,
            round,
            deadline,
            None,
        )?;
        configured.legacy_window = Some(LegacyWindow {
            origin: started,
            starts_at: starts_at_mono,
            ends_at: ends_at_mono,
        });
        Ok(configured)
    }

    /// Shared construction after the constructor-specific timing is frozen.
    fn start(
        input: PreparedEpoch,
        snapshot: &Arc<Snapshot>,
        incarnation: String,
        peers: Arc<BTreeMap<String, String>>,
        started: Instant,
        mut round: RoundEpoch,
        deadline: i64,
        timing: Option<LogicalEpochTiming>,
    ) -> Result<Self, StartError> {
        if deadline < 0 {
            return Err(StartError::Invalid);
        }
        let settings = &snapshot.settings;
        let negotiation = &settings.negotiation;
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
        let identity = AuctionEpoch {
            node: input.forecast_node,
            incarnation,
            epoch: round.epoch,
            start: round.starts_at,
            end: round.ends_at,
            revision: snapshot.revision,
        };
        let mut solver_nanos = 0;
        let auction = if input.local_fallback {
            AuctionState::open_local_fallback(identity, peers, input.problem, versions)
        } else {
            let limits = budget
                .limits(solver.now(), deadline)
                .ok_or(StartError::Invalid)?;
            let initial = solver.solve(&input.problem, &limits);
            solver_nanos = initial.duration_nanos().max(0) as u64;
            if solver.now() >= deadline {
                return Err(StartError::AttemptExpired(solver_nanos));
            }
            if initial.status() != SolveStatus::Optimal {
                return Err(StartError::Solver(initial.status(), solver_nanos));
            }
            AuctionState::open(identity, peers, input.problem, versions, &initial)
        }
        .map_err(|_| StartError::InvalidAfterSolve(solver_nanos))?;
        if solver.now() >= deadline {
            return Err(StartError::AttemptExpired(solver_nanos));
        }
        let coordinator = EpochCoordinator::open_timed(
            auction,
            round,
            negotiation.queue_capacity as usize,
            BidOptions::new(0.01, 0.0, 0.0, false).expect("Java base bid options"),
            SellerPrices::new(0.0, 0.0).expect("Java base seller prices"),
            timing,
        )
        .ok_or(StartError::InvalidAfterSolve(solver_nanos))?;
        Ok(Self {
            configuration: Arc::clone(snapshot),
            coordinator,
            forecasts,
            started,
            legacy_window: None,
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

    fn receive(&mut self, topic: EpochTopic, peer: &str, bytes: &[u8], current: bool) -> Receipt {
        if topic != EpochTopic::auction(self.coordinator.logical_timing().is_some()) {
            return Receipt::Rejected;
        }
        // V2 additionally requires the logical activation window to be open.
        // V1 has no logical timing; the caller's `current` already carries the
        // wall-clock window check supplied by the runtime.
        let open = self
            .coordinator
            .logical_timing()
            .is_none_or(|timing| Instant::now() < timing.activation);
        self.coordinator
            .receive(peer, bytes, elapsed_nanos(self.started), current && open)
    }

    fn acknowledge(&mut self, peer: &str, position: (i32, Phase), bytes: &[u8]) -> bool {
        self.coordinator
            .before_auction_deadline(elapsed_nanos(self.started))
            && self.coordinator.acknowledge(peer, position, bytes)
    }

    /// Cumulative solver time across this epoch's auction rounds, in nanoseconds.
    pub fn solver_nanos(&self) -> u64 {
        self.coordinator.auction().solver_nanos()
    }

    pub fn into_activation(self) -> (EpochCoordinator, BTreeMap<String, f64>, Arc<Snapshot>) {
        (self.coordinator, self.forecasts, self.configuration)
    }

    pub fn into_v1_activation(
        self,
    ) -> Option<(
        EpochCoordinator,
        BTreeMap<String, f64>,
        Arc<Snapshot>,
        LegacyWindow,
    )> {
        let window = self.legacy_window?;
        Some((self.coordinator, self.forecasts, self.configuration, window))
    }
}

/// Validate the frozen pieces shared by V1 and V2. The schema-specific
/// timing rules stay with their constructors.
fn validate_frozen_input(
    input: &PreparedEpoch,
    snapshot: &Snapshot,
    epoch: i64,
    peers: &BTreeMap<String, String>,
) -> Result<Duration, StartError> {
    let settings = &snapshot.settings;
    let negotiation = &settings.negotiation;
    let auction_nanos = negotiation.auction_budget.as_nanos();
    let auction_budget =
        Duration::from_nanos(u64::try_from(auction_nanos).map_err(|_| StartError::Invalid)?);
    if auction_budget.is_zero()
        || auction_budget > DAY
        || snapshot.revision != input.configuration_revision
        || epoch < 0
        || peers.len() > negotiation.max_peers as usize
        || peers.contains_key(&input.forecast_node)
    {
        return Err(StartError::Invalid);
    }
    let (starts_at, ends_at) = input.forecast_labels;
    let period = ends_at.checked_sub(starts_at).ok_or(StartError::Invalid)?;
    if period <= 0
        || period > DAY_NANOS
        || jiff::Timestamp::from_nanosecond(starts_at).is_err()
        || jiff::Timestamp::from_nanosecond(ends_at).is_err()
        || auction_nanos as f64 > period as f64 * negotiation.max_auction_fraction
    {
        return Err(StartError::Invalid);
    }
    Ok(auction_budget)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offload_epoch_input::ForecastProvider;
    use crate::offload_epoch_input::{PreparedEpoch, PreparedFunctionIdentity};
    use crate::offload_settings::{OneShotSettings, Snapshot};
    use crate::offload_solver::{Function, LocalProblem, Model};
    use nanofaas_core_api::scheduling::FunctionGeneration;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::Instant;

    const IMAGE: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const PROFILE_HASH: &str =
        "sha256:1e312b4da225159a647c6d47705a492480f016c6e8018dc19a503018e6ac4003";
    const AUCTION_NANOS: i64 = 500_000_000;

    fn settings() -> OneShotSettings {
        let mut body: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap();
        body["period"] = "PT10S".into();
        body["leadTime"] = "PT2S".into();
        body["preparationBudget"] = "PT1S".into();
        body["maxOperationalFraction"] = 0.5.into();
        body["anchor"] = "2026-12-06T10:00:00Z".into();
        body["memoryCapacityMiB"] = 8.into();
        body["flowQuantum"] = 0.1.into();
        body["functions"]["f"]["generation"] = 1.into();
        body["negotiation"]["auctionBudget"] = "PT0.5S".into();
        body["negotiation"]["maxAuctionFraction"] = 0.25.into();
        body["negotiation"]["maxRounds"] = 2.into();
        body["negotiation"]["queueCapacity"] = 8.into();
        body["negotiation"]["maxPeers"] = 2.into();
        body["negotiation"]["solverBudget"] = "PT0.1S".into();
        body["negotiation"]["peerTimeout"] = "PT0.1S".into();
        OneShotSettings::decode(&serde_json::to_vec(&body).unwrap()).unwrap()
    }

    fn snapshot() -> Arc<Snapshot> {
        Arc::new(Snapshot {
            revision: 1,
            settings: settings(),
        })
    }

    fn input_for(node: &str, labels: (i128, i128)) -> PreparedEpoch {
        PreparedEpoch {
            configuration_revision: 1,
            forecast_node: node.into(),
            forecast_labels: labels,
            profile_revision: 1,
            profile_hash: PROFILE_HASH.into(),
            forecast_provider: ForecastProvider::Oracle,
            oracle_revision: Some(1),
            local_fallback: true,
            identities: vec![PreparedFunctionIdentity {
                generation: FunctionGeneration::new("f", 1).unwrap(),
                image_digest: IMAGE.into(),
                forecast_rate: 0.0,
            }],
            problem: LocalProblem {
                model: Model::Lsp,
                memory_capacity_mib: 8,
                functions: vec![Function {
                    id: "f".into(),
                    load: 0.0,
                    demand_seconds: 1.0,
                    utilization: 0.8,
                    memory_mib: 1,
                    alpha: 1.0,
                    delta: 0.9,
                    gamma: 0.1,
                    price: 0.0,
                    fixed_local: 0.0,
                    fixed_offload: 0.0,
                    inbound: 0.0,
                }],
            },
        }
    }

    #[tokio::test(start_paused = true)]
    async fn offload_v2_auctions_keep_the_same_decisions_when_utc_labels_move() {
        use crate::offload_auction_state::RoundStatus;
        use crate::offload_inbound::InboundPeer;
        use tokio::sync::{mpsc, oneshot};

        async fn deliver(
            target: mpsc::Sender<InboundPeer>,
            sender: &'static str,
            bytes: Arc<[u8]>,
        ) -> Option<Vec<u8>> {
            let (reply, result) = oneshot::channel();
            target
                .send(InboundPeer {
                    topic: EpochTopic::Auction,
                    sender: sender.into(),
                    bytes,
                    reply,
                })
                .await
                .unwrap();
            Some(result.await.unwrap().wire().to_vec())
        }

        let mut baseline = None;
        for utc_anchor in ["2026-01-01T00:00:00Z", "2046-06-01T13:00:00Z"] {
            let mut snapshot = snapshot();
            let settings = &mut Arc::get_mut(&mut snapshot).unwrap().settings;
            settings.schema_version = 2;
            settings.session_id = Some("session".into());
            settings.anchor = utc_anchor.parse().unwrap();
            settings.memory_capacity_mib = 2;
            settings.flow_quantum = 1.0;
            settings.negotiation.max_rounds = 10;

            let labels = settings.logical_labels(0).unwrap();
            let start = Instant::now();
            tokio::time::advance(Duration::from_nanos(20)).await;
            let configure = |node: &str, peer: &str, load: f64| {
                let mut input = input_for(node, labels);
                input.local_fallback = false;
                input.identities[0].forecast_rate = load;
                input.problem.memory_capacity_mib = 2;
                input.problem.functions[0].load = load;
                input.problem.functions[0].utilization = 1.0;
                ConfiguredEpoch::begin(
                    input,
                    &snapshot,
                    0,
                    format!("{node}-run"),
                    Arc::new(BTreeMap::from([(peer.to_owned(), format!("{peer}-run"))])),
                    start,
                    Duration::from_secs(2),
                )
                .unwrap()
            };
            let mut buyer = configure("buyer", "seller", 7.0);
            let mut seller = configure("seller", "buyer", 0.0);
            let (to_buyer, mut buyer_inbox) = buyer.inbound_channel();
            let (to_seller, mut seller_inbox) = seller.inbound_channel();
            let buyer_send = |peer, bytes| {
                assert_eq!(peer, "seller");
                deliver(to_seller.clone(), "buyer", bytes)
            };
            let seller_send = |peer, bytes| {
                assert_eq!(peer, "buyer");
                deliver(to_buyer.clone(), "seller", bytes)
            };
            let (buyer_result, seller_result) = tokio::join!(
                buyer.drive(&mut buyer_inbox, &buyer_send, || true, |_| {}),
                seller.drive(&mut seller_inbox, &seller_send, || true, |_| {}),
            );
            assert_eq!(buyer_result, Progress::Completed);
            assert_eq!(seller_result, Progress::Completed);
            let decisions = [buyer, seller].map(|configured| {
                let (coordinator, _, _) = configured.into_activation();
                assert_eq!(coordinator.position(), (9, Phase::Check));
                let timing = coordinator.logical_timing().unwrap();
                assert_eq!(timing.activation, start + Duration::from_secs(2));
                assert_eq!(coordinator.auction_deadline_nanos(), AUCTION_NANOS);
                let auction = coordinator.auction();
                assert_eq!(auction.status(), RoundStatus::Finalized);
                let replicas = auction
                    .desired_replicas()
                    .map(|(function, replicas)| (function.to_owned(), replicas))
                    .collect::<BTreeMap<_, _>>();
                let prices = auction
                    .local_offers()
                    .iter()
                    .map(|offer| offer.price.to_bits())
                    .collect::<Vec<_>>();
                let quantity = auction
                    .assignments()
                    .iter()
                    .map(|grant| grant.quantity)
                    .sum::<i64>();
                (replicas, prices, quantity)
            });
            assert!(decisions[0].2 > 0, "the buyer must receive a grant");
            assert_eq!(decisions[0].2, decisions[1].2);
            if let Some(baseline) = &baseline {
                assert_eq!(&decisions, baseline);
            } else {
                baseline = Some(decisions);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn offload_v2_auction_counts_time_before_the_solver_and_expires_at_its_deadline() {
        let mut snapshot = snapshot();
        let settings = &mut Arc::get_mut(&mut snapshot).unwrap().settings;
        settings.schema_version = 2;
        settings.session_id = Some("session".into());
        settings.negotiation.max_rounds = 10;

        let labels = settings.logical_labels(0).unwrap();
        let started = Instant::now();
        let configure = || {
            let mut input = input_for("edge", labels);
            input.local_fallback = false;
            ConfiguredEpoch::begin(
                input,
                &snapshot,
                0,
                "edge-run".into(),
                Arc::new(BTreeMap::new()),
                started,
                Duration::from_secs(2),
            )
        };
        tokio::time::advance(Duration::from_nanos(20)).await;
        assert_eq!(elapsed_nanos(started), 20);
        let mut configured = configure().unwrap();
        let (_sender, mut inbox) = configured.inbound_channel();
        let progress = configured
            .drive(
                &mut inbox,
                &|_, _| async { panic!("no peer traffic") },
                || true,
                |_| unreachable!("no incoming peer"),
            )
            .await;
        assert_eq!(progress, Progress::Completed);
        assert_eq!(configured.coordinator.position(), (9, Phase::Check));
        assert_eq!(elapsed_nanos(started), 20);

        let auction_budget = Duration::from_nanos(AUCTION_NANOS as u64);
        let last_tick = started + auction_budget - Duration::from_nanos(1);
        tokio::time::advance(last_tick - Instant::now()).await;
        let mut at_last_tick = configure().unwrap();
        tokio::time::advance(Duration::from_nanos(1)).await;
        assert_eq!(at_last_tick.advance(true), Progress::Expired);
        assert!(matches!(configure(), Err(StartError::Expired)));
    }

    #[test]
    fn v1_begin_uses_the_utc_window_and_a_monotonic_auction_deadline() {
        let snapshot = snapshot();
        let (start, end) = snapshot.settings.logical_labels(0).unwrap();
        let wall_now = jiff::Timestamp::from_nanosecond(start - 1_000_000_000).unwrap();
        let started = Instant::now();
        let configured = ConfiguredEpoch::begin_v1(
            input_for("edge", (start, end)),
            &snapshot,
            0,
            "edge-run".into(),
            Arc::new(BTreeMap::new()),
            started,
            (wall_now, Instant::now()),
        )
        .unwrap();

        assert!(configured.coordinator.logical_timing().is_none());
        assert_eq!(
            configured.coordinator.auction_deadline_nanos(),
            AUCTION_NANOS
        );
        assert_eq!(configured.coordinator.position(), (0, Phase::Hello));
        let auction = configured.coordinator.auction();
        assert!(auction.local_fallback());
        assert_eq!(auction.desired_replicas().next(), Some(("f", 8)));
        let (sender, _receiver) = configured.inbound_channel();
        assert_eq!(
            sender.max_capacity(),
            snapshot.settings.negotiation.queue_capacity as usize
        );
    }

    #[tokio::test(start_paused = true)]
    async fn v1_begin_caps_auction_at_the_window_start() {
        let snapshot = snapshot();
        let (start, end) = snapshot.settings.logical_labels(0).unwrap();
        let started = Instant::now();
        let peers = Arc::new(BTreeMap::new());
        let begin = |wall_now| {
            ConfiguredEpoch::begin_v1(
                input_for("edge", (start, end)),
                &snapshot,
                0,
                "edge-run".into(),
                Arc::clone(&peers),
                started,
                (wall_now, Instant::now()),
            )
        };

        let lead = snapshot.settings.lead_time.as_nanos();
        assert!(begin(jiff::Timestamp::from_nanosecond(start - lead - 1).unwrap()).is_ok());
        let almost_started = begin(jiff::Timestamp::from_nanosecond(start - 10).unwrap()).unwrap();
        assert_eq!(almost_started.coordinator.auction_deadline_nanos(), 10);
        assert!(matches!(
            begin(jiff::Timestamp::from_nanosecond(start).unwrap()),
            Err(StartError::Expired)
        ));
        assert!(matches!(
            begin(jiff::Timestamp::from_nanosecond(start - DAY_NANOS - 1).unwrap()),
            Err(StartError::Invalid)
        ));
        assert!(matches!(
            begin(jiff::Timestamp::from_nanosecond(end).unwrap()),
            Err(StartError::Expired)
        ));
        assert!(matches!(
            begin(jiff::Timestamp::from_nanosecond(end + 1).unwrap()),
            Err(StartError::Expired)
        ));
    }

    #[test]
    fn v1_begin_checks_frozen_identity_labels_and_peers() {
        let snapshot = snapshot();
        let (start, end) = snapshot.settings.logical_labels(0).unwrap();
        let started = Instant::now();
        let wall_now = jiff::Timestamp::from_nanosecond(start - i128::from(AUCTION_NANOS)).unwrap();
        let peers = Arc::new(BTreeMap::new());

        let mut wrong_revision = input_for("edge", (start, end));
        wrong_revision.configuration_revision = 2;
        assert!(matches!(
            ConfiguredEpoch::begin_v1(
                wrong_revision,
                &snapshot,
                0,
                "edge-run".into(),
                Arc::clone(&peers),
                started,
                (wall_now, Instant::now()),
            ),
            Err(StartError::Invalid)
        ));

        let requested = (start + 1, end);
        let noncanonical = ConfiguredEpoch::begin_v1(
            input_for("edge", requested),
            &snapshot,
            0,
            "edge-run".into(),
            Arc::clone(&peers),
            started,
            (wall_now, Instant::now()),
        )
        .unwrap();
        let envelope = noncanonical.coordinator.auction().envelope("", "");
        assert_eq!((envelope.start, envelope.end), requested);
        assert!(matches!(
            ConfiguredEpoch::begin_v1(
                input_for("edge", (start, start)),
                &snapshot,
                0,
                "edge-run".into(),
                Arc::clone(&peers),
                started,
                (wall_now, Instant::now()),
            ),
            Err(StartError::Invalid)
        ));

        let own_node = Arc::new(BTreeMap::from([("edge".into(), "edge-run".into())]));
        assert!(matches!(
            ConfiguredEpoch::begin_v1(
                input_for("edge", (start, end)),
                &snapshot,
                0,
                "edge-run".into(),
                own_node,
                started,
                (wall_now, Instant::now()),
            ),
            Err(StartError::Invalid)
        ));

        let mut v2_settings = settings();
        v2_settings.schema_version = 2;
        v2_settings.session_id = Some("session".into());
        let v2_snapshot = Arc::new(Snapshot {
            revision: 1,
            settings: v2_settings,
        });
        assert!(matches!(
            ConfiguredEpoch::begin_v1(
                input_for("edge", (start, end)),
                &v2_snapshot,
                0,
                "edge-run".into(),
                Arc::clone(&peers),
                started,
                (wall_now, Instant::now()),
            ),
            Err(StartError::Invalid)
        ));
        assert!(matches!(
            ConfiguredEpoch::begin(
                input_for("edge", requested),
                &v2_snapshot,
                0,
                "edge-run".into(),
                Arc::clone(&peers),
                started,
                Duration::from_nanos(AUCTION_NANOS as u64),
            ),
            Err(StartError::Invalid)
        ));
        assert!(matches!(
            ConfiguredEpoch::begin(
                input_for("edge", (start, end)),
                &snapshot,
                0,
                "edge-run".into(),
                Arc::clone(&peers),
                started,
                Duration::from_nanos(AUCTION_NANOS as u64),
            ),
            Err(StartError::Invalid)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn v1_projects_the_replica_window_from_the_paired_observation() {
        let snapshot = snapshot();
        let (start, end) = snapshot.settings.logical_labels(0).unwrap();
        let started = Instant::now();
        tokio::time::advance(Duration::from_millis(100)).await;
        let observed_at = Instant::now();
        let wall_now = jiff::Timestamp::from_nanosecond(start - 1_000_000_000).unwrap();
        let configured = ConfiguredEpoch::begin_v1(
            input_for("edge", (start, end)),
            &snapshot,
            0,
            "edge-run".into(),
            Arc::new(BTreeMap::new()),
            started,
            (wall_now, observed_at),
        )
        .unwrap();
        assert_eq!(
            configured.coordinator.auction_deadline_nanos(),
            AUCTION_NANOS
        );
        let window = configured.legacy_window.unwrap();
        assert_eq!(window.origin, started);
        assert_eq!(window.starts_at, observed_at + Duration::from_secs(1));
        assert_eq!(window.ends_at, observed_at + Duration::from_secs(11));
    }

    #[tokio::test(start_paused = true)]
    async fn v1_auction_keeps_the_time_remaining_after_freezing_inputs() {
        let snapshot = snapshot();
        let (start, end) = snapshot.settings.logical_labels(0).unwrap();
        let started = Instant::now();
        tokio::time::advance(Duration::from_millis(100)).await;
        let observed_at = Instant::now();
        let wall_now = jiff::Timestamp::from_nanosecond(start - 40_000_000).unwrap();

        let configured = ConfiguredEpoch::begin_v1(
            input_for("edge", (start, end)),
            &snapshot,
            0,
            "edge-run".into(),
            Arc::new(BTreeMap::new()),
            started,
            (wall_now, observed_at),
        )
        .unwrap();

        assert_eq!(configured.coordinator.auction_deadline_nanos(), 140_000_000);
        assert!(configured.coordinator.before_auction_deadline(139_999_999));
        assert!(!configured.coordinator.before_auction_deadline(140_000_000));
    }

    #[tokio::test(start_paused = true)]
    async fn v1_monotonic_deadline_expires_at_the_auction_budget() {
        let snapshot = snapshot();
        let (start, end) = snapshot.settings.logical_labels(0).unwrap();
        let wall_now = jiff::Timestamp::from_nanosecond(start - i128::from(AUCTION_NANOS)).unwrap();
        let started = Instant::now();

        tokio::time::advance(Duration::from_nanos(AUCTION_NANOS as u64 - 1)).await;
        let configured = ConfiguredEpoch::begin_v1(
            input_for("edge", (start, end)),
            &snapshot,
            0,
            "edge-run".into(),
            Arc::new(BTreeMap::new()),
            started,
            (wall_now, Instant::now()),
        )
        .unwrap();
        assert_eq!(
            configured.coordinator.auction_deadline_nanos(),
            AUCTION_NANOS
        );

        tokio::time::advance(Duration::from_nanos(1)).await;
        assert!(matches!(
            ConfiguredEpoch::begin_v1(
                input_for("edge", (start, end)),
                &snapshot,
                0,
                "edge-run".into(),
                Arc::new(BTreeMap::new()),
                started,
                (wall_now, Instant::now()),
            ),
            Err(StartError::Expired)
        ));
    }

    #[test]
    fn v1_sessionless_batches_use_the_caller_window_check() {
        let snapshot = snapshot();
        let (start, end) = snapshot.settings.logical_labels(0).unwrap();
        let wall_now = jiff::Timestamp::from_nanosecond(start - i128::from(AUCTION_NANOS)).unwrap();
        let started = Instant::now();
        let edge = ConfiguredEpoch::begin_v1(
            input_for("edge", (start, end)),
            &snapshot,
            0,
            "edge-run".into(),
            Arc::new(BTreeMap::from([("neighbor".into(), "neighbor-run".into())])),
            started,
            (wall_now, Instant::now()),
        )
        .unwrap();
        let mut neighbor = ConfiguredEpoch::begin_v1(
            input_for("neighbor", (start, end)),
            &snapshot,
            0,
            "neighbor-run".into(),
            Arc::new(BTreeMap::from([("edge".into(), "edge-run".into())])),
            started,
            (wall_now, Instant::now()),
        )
        .unwrap();

        let bytes = edge.request("neighbor").unwrap().unwrap();
        for wrong in [
            EpochTopic::Auction,
            EpochTopic::Readiness,
            EpochTopic::LegacyReadiness,
        ] {
            assert_eq!(
                neighbor.receive(wrong, "edge", &bytes, true),
                Receipt::Rejected
            );
        }
        assert_eq!(
            neighbor.receive(EpochTopic::LegacyAuction, "edge", &bytes, true),
            Receipt::Accepted
        );
        assert_eq!(
            neighbor.receive(EpochTopic::LegacyAuction, "edge", &bytes, false),
            Receipt::Rejected
        );
    }
}
