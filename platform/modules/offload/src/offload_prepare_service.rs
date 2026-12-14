//! Accept and drive a manual V2 auction on the logical session owner.

use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use tokio::{
    sync::{OwnedSemaphorePermit, oneshot},
    time::Instant,
};

use super::metrics::{AuctionOutcome, Completion};
use super::{LegacyRouteClock, Owner, legacy_replay_clock, receive_prior_epoch};
use crate::offload_configured_epoch::{ConfiguredEpoch, StartError};
use crate::offload_coordinator::Progress;
use crate::offload_round_inbox::EpochTopic;
use crate::offload_settings::{LogicalWindow, Snapshot};

#[derive(Clone, PartialEq, Eq)]
pub struct PeerContact {
    pub incarnation: String,
    pub invocation_uri: Option<url::Url>,
}

pub(super) type Members = Arc<BTreeMap<String, PeerContact>>;
// The transport supplies a bounded, detached membership snapshot without network I/O.
pub(super) type Membership = Arc<dyn Fn() -> Members + Send + Sync>;
pub(super) type LocalContact = Arc<dyn Fn() -> Option<PeerContact> + Send + Sync>;

pub(super) fn same_session(local: &LocalContact, incarnation: &str) -> bool {
    local().is_some_and(|endpoint| endpoint.incarnation == incarnation)
}

#[derive(Clone)]
pub(super) struct PeerFence {
    local: LocalContact,
    pub(super) incarnation: Arc<str>,
    membership: Membership,
    members: Members,
}

pub(super) struct PreparedAuction {
    pub(super) peers: PeerFence,
    pub(super) elapsed: Duration,
}

impl PeerFence {
    fn capture(
        local: LocalContact,
        incarnation: Arc<str>,
        membership: Membership,
        members: Option<Members>,
    ) -> Self {
        let members = members.unwrap_or_else(|| membership());
        Self {
            local,
            incarnation,
            membership,
            members,
        }
    }

    fn incarnations(&self) -> Arc<BTreeMap<String, String>> {
        Arc::new(
            self.members
                .iter()
                .map(|(node, contact)| (node.clone(), contact.incarnation.clone()))
                .collect(),
        )
    }

    pub(super) fn current(&self) -> bool {
        same_session(&self.local, &self.incarnation) && (self.membership)() == self.members
    }
}

pub(super) struct Prepare {
    pub(super) work: Preparation,
    pub(super) permit: OwnedSemaphorePermit,
    pub(super) reply: oneshot::Sender<Result<BTreeMap<String, i32>, PrepareError>>,
}

pub(super) struct Preparation {
    pub(super) session: String,
    pub(super) epoch: i64,
    pub(super) window: LogicalWindow,
    pub(super) scheduled_at: Option<Instant>,
    pub(super) incarnation: Arc<str>,
    pub(super) local: LocalContact,
    pub(super) membership: Membership,
    pub(super) members: Option<Members>,
}

pub(super) struct LegacyPreparation {
    pub(super) epoch: i64,
    pub(super) starts_at: jiff::Timestamp,
    pub(super) ends_at: jiff::Timestamp,
    pub(super) started: Instant,
    pub(super) incarnation: Arc<str>,
    pub(super) local: LocalContact,
    pub(super) membership: Membership,
    automatic: Option<QualifiedInputs>,
}

impl LegacyPreparation {
    pub(super) fn capture(
        epoch: i64,
        window: crate::offload_settings::LegacyUtcWindow,
        local: LocalContact,
        membership: Membership,
        automatic: Option<QualifiedInputs>,
    ) -> Result<Self, PrepareError> {
        let incarnation = (local)()
            .ok_or(PrepareError::Failed("LOCAL_ENDPOINT_UNAVAILABLE"))?
            .incarnation
            .into();
        Ok(Self {
            epoch,
            starts_at: window.starts_at,
            ends_at: window.ends_at,
            started: Instant::now(),
            incarnation,
            local,
            membership,
            automatic,
        })
    }
}

pub(super) struct QualifiedInputs {
    pub(super) profile_hash: String,
    pub(super) members: Members,
}

pub(super) struct LegacyAuction {
    pub(super) fence: PeerFence,
    pub(super) profile_hash: String,
    pub(super) members: Arc<BTreeMap<String, String>>,
}

pub(super) enum PrepareError {
    Invalid(&'static str),
    Conflict,
    Failed(&'static str),
}

fn auction_outcome(progress: Progress, current: bool) -> AuctionOutcome {
    match progress {
        Progress::Completed if current => AuctionOutcome::Completed,
        Progress::Expired => AuctionOutcome::Deadline,
        _ => AuctionOutcome::Failed,
    }
}

fn start_failure(error: &StartError) -> (AuctionOutcome, u64) {
    match *error {
        StartError::Expired => (AuctionOutcome::Deadline, 0),
        StartError::AttemptExpired(nanos) => (AuctionOutcome::Deadline, nanos),
        StartError::Invalid => (AuctionOutcome::Failed, 0),
        StartError::Solver(_, nanos) | StartError::InvalidAfterSolve(nanos) => {
            (AuctionOutcome::Failed, nanos)
        }
    }
}

impl Owner {
    pub(super) async fn prepare<S, F>(
        &mut self,
        command: Prepare,
        send: &S,
        peers_current: &impl Fn() -> bool,
    ) where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let Prepare {
            work,
            permit,
            reply,
        } = command;
        let result = self.prepare_work(work, send, peers_current).await;
        drop(permit);
        let _ = reply.send(result);
    }

    pub(super) async fn prepare_work<S, F>(
        &mut self,
        work: Preparation,
        send: &S,
        peers_current: &impl Fn() -> bool,
    ) -> Result<BTreeMap<String, i32>, PrepareError>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let Preparation {
            epoch,
            scheduled_at,
            ref incarnation,
            ..
        } = work;
        let started = scheduled_at.unwrap_or_else(Instant::now);
        let incarnation = Arc::clone(incarnation);
        let result = self.prepare_epoch(work, send, peers_current).await;
        let elapsed = started.elapsed();
        let result = result.map(|(desired, peers)| {
            self.metrics
                .record_preparation(Completion::Negotiated, elapsed);
            self.slot
                .as_mut()
                .expect("installed activation slot")
                .preparation = Some(PreparedAuction { peers, elapsed });
            desired
        });
        if self.administration.borrow().busy {
            let status = if result.is_ok() {
                "NEGOTIATED"
            } else {
                "FAILED"
            };
            self.record_event(epoch, &incarnation, status, true, elapsed);
            self.administration.send_modify(|admin| {
                admin.busy = false;
                admin.state = status;
            });
        }
        result
    }

    pub(super) async fn prepare_legacy_auction<S, F>(
        &mut self,
        work: LegacyPreparation,
        snapshot: Arc<Snapshot>,
        send: &S,
        peers_current: &impl Fn() -> bool,
        clock: &LegacyRouteClock,
    ) -> Result<LegacyAuction, PrepareError>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let LegacyPreparation {
            epoch,
            starts_at,
            ends_at,
            started,
            incarnation,
            local,
            membership,
            automatic,
        } = work;
        let window_open = || clock().is_some_and(|now| now < starts_at);
        if epoch < 0 || ends_at <= starts_at || !window_open() {
            return Err(PrepareError::Failed("INVALID_WINDOW_OR_CLOCK"));
        }
        if self.last_prepared_epoch.is_some_and(|last| epoch <= last) {
            return Err(PrepareError::Failed("EPOCH_NOT_MONOTONIC"));
        }
        let (expected_profile_hash, expected_members) = match automatic {
            Some(qualified) => (Some(qualified.profile_hash), Some(qualified.members)),
            None => (None, None),
        };
        let peers = PeerFence::capture(
            local,
            Arc::clone(&incarnation),
            membership,
            expected_members,
        );
        let current = || peers_current() && peers.current() && window_open();
        if !current() {
            return Err(PrepareError::Failed("PEER_CHANGED"));
        }
        if self.lifecycle.is_closing() {
            return Err(PrepareError::Failed("PREPARATION_STOPPED"));
        }

        let state = self.state.clone();
        let routes = self.lifecycle.route_view();
        let observe = Arc::clone(clock);
        let members = peers.incarnations();
        let auction_members = Arc::clone(&members);
        let (configured, profile_hash, auction_started) = tokio::task::spawn_blocking(move || {
            let node = state.node_id();
            let input = state
                .freeze_one_shot_inputs(
                    &snapshot,
                    node,
                    starts_at.as_nanosecond(),
                    ends_at.as_nanosecond(),
                )
                .map_err(|_| {
                    PrepareError::Invalid("incompatible calibration or unavailable forecast")
                })?;
            if routes.is_closing() {
                return Err(PrepareError::Failed("PREPARATION_STOPPED"));
            }
            if expected_profile_hash
                .as_ref()
                .is_some_and(|expected| *expected != input.profile_hash)
            {
                return Err(PrepareError::Failed("TIMING_QUALIFICATION_EXPIRED"));
            }
            let observed = observe().ok_or(PrepareError::Failed("CLOCK_UNAVAILABLE"))?;
            let profile_hash = input.profile_hash.clone();
            let auction_started = Instant::now();
            let configured = ConfiguredEpoch::begin_v1(
                input,
                &snapshot,
                epoch,
                incarnation.to_string(),
                auction_members,
                started,
                (observed, Instant::now()),
            );
            Ok((configured, profile_hash, auction_started))
        })
        .await
        .map_err(|_| PrepareError::Failed("PREPARATION_FAILED"))??;
        if self.lifecycle.is_closing() {
            return Err(PrepareError::Failed("PREPARATION_STOPPED"));
        }
        if matches!(
            &configured,
            Ok(_) | Err(StartError::Solver(..) | StartError::AttemptExpired(_))
        ) {
            self.last_prepared_epoch = self.last_prepared_epoch.max(Some(epoch));
        }
        let mut configured = configured.map_err(|error| {
            let (outcome, solver_nanos) = start_failure(&error);
            self.metrics
                .record_auction(outcome, auction_started.elapsed(), solver_nanos);
            match error {
                StartError::Invalid | StartError::InvalidAfterSolve(_) => {
                    PrepareError::Failed("INVALID_AUCTION_INPUTS")
                }
                StartError::Expired | StartError::AttemptExpired(_) => {
                    PrepareError::Failed("AUCTION_EXPIRED")
                }
                StartError::Solver(..) => PrepareError::Failed("SOLVER_FAILED"),
            }
        })?;
        let lifecycle = &mut self.lifecycle;
        let mut routes = lifecycle.route_view();
        let state = self.state.as_ref();
        let legacy_replay = self.legacy_replay.as_ref();
        // The auction owns its peer futures. Cancelling it here leaves the
        // blocking input freeze and any subsequent replica work owned by the driver.
        let progress = tokio::select! {
            biased;
            () = routes.wait_until_closing() => return Err(PrepareError::Failed("AUCTION_CANCELLED")),
            progress = configured.drive(&mut self.inbound, send, current, |incoming| {
                if incoming.topic == EpochTopic::LegacyReadiness {
                    let utc = legacy_replay_clock(legacy_replay, clock, peers_current());
                    lifecycle.receive_legacy_readiness(state, incoming, utc);
                } else {
                    receive_prior_epoch(lifecycle, state, incoming, peers_current());
                }
            }) => progress,
        };
        if routes.is_closing() {
            return Err(PrepareError::Failed("AUCTION_CANCELLED"));
        }
        let completed = progress == Progress::Completed && current();
        self.metrics.record_auction(
            auction_outcome(progress, completed),
            auction_started.elapsed(),
            configured.solver_nanos(),
        );
        match progress {
            Progress::Completed if completed => {}
            Progress::Expired => return Err(PrepareError::Failed("AUCTION_EXPIRED")),
            Progress::PeerChanged | Progress::Completed if !window_open() => {
                return Err(PrepareError::Failed("INVALID_WINDOW_OR_CLOCK"));
            }
            Progress::PeerChanged | Progress::Completed => {
                return Err(PrepareError::Failed("PEER_CHANGED"));
            }
            _ => return Err(PrepareError::Failed("AUCTION_FAILED")),
        }
        let staged = async {
            let (coordinator, forecasts, snapshot, window) = configured
                .into_v1_activation()
                .ok_or(PrepareError::Failed("STAGING_FAILED"))?;
            let local_fallback = coordinator.auction().local_fallback();
            let observed = clock().ok_or(PrepareError::Failed("CLOCK_UNAVAILABLE"))?;
            lifecycle
                .stage_v1(
                    state,
                    coordinator,
                    forecasts,
                    local_fallback,
                    Some(snapshot),
                    window,
                    observed,
                )
                .await
                .map_err(|_| PrepareError::Failed("STAGING_FAILED"))
        }
        .await;
        if staged.is_err() && !lifecycle.is_closing() {
            self.metrics
                .record_preparation(Completion::Failed, started.elapsed());
        }
        staged?;
        Ok(LegacyAuction {
            fence: peers,
            profile_hash,
            members,
        })
    }

    async fn prepare_epoch<S, F>(
        &mut self,
        work: Preparation,
        send: &S,
        peers_current: &impl Fn() -> bool,
    ) -> Result<(BTreeMap<String, i32>, PeerFence), PrepareError>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let Preparation {
            session,
            epoch,
            window,
            scheduled_at,
            incarnation,
            local,
            membership,
            members,
        } = work;
        let snapshot = self
            .state
            .offload_inputs()
            .snapshot()
            .ok_or(PrepareError::Conflict)?;
        let settings = &snapshot.settings;
        if settings.schema_version != 2
            || settings.scheduled != scheduled_at.is_some()
            || settings.session_id.as_deref() != Some(session.as_str())
            || !self.lifecycle.can_stage(&session, epoch)
        {
            return Err(PrepareError::Conflict);
        }
        let labels = (
            window.starts_at.as_nanosecond(),
            window.ends_at.as_nanosecond(),
        );
        if epoch < 0 || settings.logical_labels(epoch) != Some(labels) {
            return Err(PrepareError::Invalid(
                "canonical epoch labels differ from configuration",
            ));
        }
        let delay = u64::try_from(window.activation_delay.as_nanos())
            .ok()
            .map(Duration::from_nanos)
            .filter(|delay| {
                *delay > Duration::ZERO
                    && *delay <= Duration::from_secs(86_400)
                    && window.activation_delay >= settings.negotiation.auction_budget
            })
            .ok_or(PrepareError::Invalid("invalid activation delay"))?;

        let started = scheduled_at.unwrap_or_else(Instant::now);
        self.lifecycle
            .session
            .get_or_insert_with(|| Arc::from(session.as_str()));
        self.lifecycle.grid = Some((settings.anchor, settings.period));
        self.administration.send_modify(|status| status.busy = true);
        let peers = PeerFence::capture(local, Arc::clone(&incarnation), membership, members);
        let current = || peers_current() && peers.current();
        if !current() {
            return Err(PrepareError::Failed("PEER_CHANGED"));
        }
        let members = peers.incarnations();
        let state = self.state.clone();
        let routes = self.lifecycle.route_view();
        let configured = tokio::task::spawn_blocking(move || {
            let node = state.node_id();
            let input = state
                .freeze_one_shot_inputs(&snapshot, node, labels.0, labels.1)
                .map_err(|_| {
                    PrepareError::Invalid("incompatible calibration or unavailable forecast")
                })?;
            if routes.is_closing() {
                return Err(PrepareError::Failed("PREPARATION_STOPPED"));
            }
            Ok(ConfiguredEpoch::begin(
                input,
                &snapshot,
                epoch,
                incarnation.to_string(),
                members,
                started,
                delay,
            ))
        })
        .await
        .map_err(|_| PrepareError::Failed("PREPARATION_FAILED"))??;
        if self.lifecycle.is_closing() {
            return Err(PrepareError::Failed("PREPARATION_STOPPED"));
        }
        if matches!(
            &configured,
            Ok(_) | Err(StartError::Solver(..) | StartError::AttemptExpired(_))
        ) {
            self.last_prepared_epoch = self.last_prepared_epoch.max(Some(epoch));
        }
        let mut configured = configured.map_err(|error| {
            let (outcome, solver_nanos) = start_failure(&error);
            self.metrics
                .record_auction(outcome, started.elapsed(), solver_nanos);
            match error {
                StartError::Invalid | StartError::InvalidAfterSolve(_) => {
                    PrepareError::Invalid("invalid logical auction inputs")
                }
                StartError::Expired | StartError::AttemptExpired(_) => {
                    PrepareError::Failed("AUCTION_EXPIRED")
                }
                StartError::Solver(..) => PrepareError::Failed("SOLVER_FAILED"),
            }
        })?;

        let lifecycle = &mut self.lifecycle;
        let state = self.state.as_ref();
        let progress = configured
            .drive(&mut self.inbound, send, current, |incoming| {
                receive_prior_epoch(lifecycle, state, incoming, peers_current());
            })
            .await;
        if self.lifecycle.is_closing() {
            return Err(PrepareError::Failed("PREPARATION_STOPPED"));
        }
        let completed = progress == Progress::Completed && current();
        self.metrics.record_auction(
            auction_outcome(progress, completed),
            started.elapsed(),
            configured.solver_nanos(),
        );
        match progress {
            Progress::Completed if completed => {}
            Progress::Completed | Progress::PeerChanged => {
                return Err(PrepareError::Failed("PEER_CHANGED"));
            }
            Progress::Expired => return Err(PrepareError::Failed("AUCTION_EXPIRED")),
            _ => return Err(PrepareError::Failed("AUCTION_FAILED")),
        }
        let (coordinator, forecasts, snapshot) = configured.into_activation();
        let desired = coordinator
            .auction()
            .final_allocations()
            .map(|row| (row.function.to_owned(), row.desired_replicas))
            .collect();
        let local_fallback = coordinator.auction().local_fallback();
        self.install_stage(coordinator, forecasts, local_fallback, Some(snapshot))
            .await
            .map_err(|_| {
                if !self.lifecycle.is_closing() {
                    self.metrics
                        .record_preparation(Completion::Failed, started.elapsed());
                }
                PrepareError::Failed("STAGING_FAILED")
            })?;
        Ok((desired, peers))
    }
}
