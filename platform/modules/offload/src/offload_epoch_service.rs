//! Own the activation command across caller cancellation and share one result per epoch.

use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Weak},
};

use tokio::{
    sync::{Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
};

#[cfg(all(feature = "forecasting", offload_profiles))]
use super::route_view::LegacyRouteClock;
use super::{LogicalEpochs, RoutePublication, RouteView};
use crate::AppState;
use crate::offload_actuation::{ActivationOutcome, ActuationError};
use crate::offload_coordinator::EpochCoordinator;
use crate::offload_inbound::InboundPeer;
use crate::offload_round_inbox::{EpochTopic, Receipt};

#[cfg(all(feature = "forecasting", offload_profiles))]
#[path = "offload_configuration_http.rs"]
mod configuration_http;

#[cfg(all(feature = "forecasting", offload_profiles))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "offload_clock_health.rs"]
mod clock_health_direct;
#[cfg(all(feature = "forecasting", offload_profiles))]
pub(crate) use self::clock_health::ClockHealth;
#[cfg(all(feature = "forecasting", offload_profiles))]
#[cfg(all(composed_modules, feature = "offload"))]
use crate::offload_module::offload_clock_health as clock_health;
#[cfg(all(
    feature = "forecasting",
    offload_profiles,
    not(all(composed_modules, feature = "offload"))
))]
use clock_health_direct as clock_health;

#[cfg(all(feature = "forecasting", offload_profiles))]
#[path = "offload_initiation.rs"]
mod initiation;

#[cfg(all(feature = "forecasting", offload_profiles))]
#[path = "offload_scheduled_service.rs"]
mod scheduled_service;
#[cfg(all(feature = "forecasting", offload_profiles))]
use scheduled_service::Scheduled;
#[cfg(all(feature = "forecasting", offload_profiles))]
pub(crate) use scheduled_service::{ScheduleInbox, ScheduleTransport};
#[cfg(all(feature = "forecasting", offload_profiles))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "offload_initiation_codec.rs"]
mod initiation_codec;
#[cfg(all(feature = "forecasting", offload_profiles))]
#[cfg(all(composed_modules, feature = "offload"))]
use crate::offload_module::offload_initiation_codec as initiation_codec;

#[cfg(all(feature = "forecasting", offload_profiles))]
#[path = "offload_legacy_schedule.rs"]
mod legacy_schedule;
#[cfg(all(feature = "forecasting", offload_profiles))]
use legacy_schedule::LegacySchedule;
#[cfg(all(test, feature = "forecasting", offload_profiles))]
pub(crate) use legacy_schedule::tests::legacy_timing_test_service;

#[cfg(all(feature = "forecasting", offload_profiles))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "offload_epoch_events.rs"]
mod epoch_events_direct;
#[cfg(all(feature = "forecasting", offload_profiles))]
use self::epoch_events::{EventLog, Sample};
#[cfg(all(feature = "forecasting", offload_profiles))]
#[cfg(all(composed_modules, feature = "offload"))]
use crate::offload_module::offload_epoch_events as epoch_events;
#[cfg(all(
    feature = "forecasting",
    offload_profiles,
    not(all(composed_modules, feature = "offload"))
))]
use epoch_events_direct as epoch_events;

#[cfg(all(feature = "forecasting", offload_profiles))]
#[path = "offload_prepare_service.rs"]
mod prepare_service;
#[cfg(all(feature = "forecasting", offload_profiles))]
pub(crate) use prepare_service::PeerContact;

#[cfg(all(feature = "forecasting", offload_profiles))]
use crate::offload_epoch_input::InputError;
#[cfg(all(feature = "forecasting", offload_profiles))]
use crate::offload_settings::{OneShotSettings, SettingsError, Snapshot};

type Outcome = Result<Arc<ActivationOutcome>, ActivationFailure>;

#[cfg(all(feature = "forecasting", offload_profiles))]
#[derive(Clone, Copy)]
struct Administration {
    state: &'static str,
    busy: bool,
    automatic_armed: bool,
}

#[derive(Clone)]
pub(crate) enum ActivationFailure {
    NotStaged,
    Failed {
        error: Arc<ActuationError>,
        #[cfg(all(feature = "forecasting", offload_profiles))]
        at: jiff::Timestamp,
    },
}

impl ActivationFailure {
    fn new(error: ActuationError) -> Self {
        Self::Failed {
            error: Arc::new(error),
            #[cfg(all(feature = "forecasting", offload_profiles))]
            at: jiff::Timestamp::now(),
        }
    }

    pub(crate) fn is_conflict(&self) -> bool {
        matches!(self, Self::NotStaged)
    }
}

impl std::fmt::Debug for ActivationFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotStaged => formatter.write_str("logical epoch is not staged"),
            Self::Failed { error, .. } => error.fmt(formatter),
        }
    }
}

#[derive(Clone)]
struct ActivationTicket {
    session: Arc<str>,
    epoch: i64,
    request: watch::Sender<bool>,
    outcome: watch::Receiver<Option<Outcome>>,
}

#[cfg(all(feature = "forecasting", offload_profiles))]
impl ActivationTicket {
    fn in_progress(&self) -> bool {
        *self.request.borrow() && self.outcome.borrow().is_none()
    }
}

struct ActivationSlot {
    epoch: i64,
    request: watch::Receiver<bool>,
    outcome: watch::Sender<Option<Outcome>>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    preparation: Option<prepare_service::PreparedAuction>,
}

struct Stage {
    coordinator: EpochCoordinator,
    forecasts: BTreeMap<String, f64>,
    local_fallback: bool,
    configuration: Option<Arc<crate::offload_settings::Snapshot>>,
    reply: oneshot::Sender<Result<(), ActuationError>>,
}

#[cfg(all(feature = "forecasting", offload_profiles))]
struct Configure {
    expected: i64,
    settings: OneShotSettings,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    reply: oneshot::Sender<Result<Arc<Snapshot>, ConfigureError>>,
}

#[cfg(all(feature = "forecasting", offload_profiles))]
enum ConfigureError {
    Conflict,
    Invalid(&'static str),
}

#[cfg(all(feature = "forecasting", offload_profiles))]
struct LegacyPrepare {
    epoch: i64,
    window: crate::offload_settings::LegacyUtcWindow,
    local: prepare_service::LocalContact,
    membership: prepare_service::Membership,
    permit: tokio::sync::OwnedSemaphorePermit,
    reply: oneshot::Sender<Result<ActivationOutcome, prepare_service::PrepareError>>,
}

enum Command {
    Stage(Box<Stage>),
    #[cfg(all(feature = "forecasting", offload_profiles))]
    Configure(Box<Configure>),
    #[cfg(all(feature = "forecasting", offload_profiles))]
    Prepare(prepare_service::Prepare),
    #[cfg(all(feature = "forecasting", offload_profiles))]
    PrepareLegacy(LegacyPrepare),
    #[cfg(all(feature = "forecasting", offload_profiles))]
    Arm(scheduled_service::Start),
    #[cfg(all(feature = "forecasting", offload_profiles))]
    DrainAndRelease {
        permit: tokio::sync::OwnedSemaphorePermit,
        reply: oneshot::Sender<bool>,
    },
    Shutdown {
        reply: oneshot::Sender<Result<(), ActuationError>>,
        final_attempt: bool,
    },
}

pub(crate) struct LogicalEpochService {
    current: watch::Receiver<Option<ActivationTicket>>,
    routes: RouteView,
    publication: Weak<watch::Sender<RoutePublication>>,
    commands: mpsc::Sender<Command>,
    owner: Option<JoinHandle<Result<(), ActuationError>>>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    preparation: Arc<tokio::sync::Semaphore>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    administration: watch::Receiver<Administration>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    state: AppState,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    clock: Arc<ClockHealth>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    events: Arc<EventLog>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    initiation_inbox: Option<ScheduleInbox>,
}

impl LogicalEpochService {
    pub(crate) fn start<S, F, P>(
        lifecycle: LogicalEpochs,
        state: AppState,
        inbound: mpsc::Receiver<InboundPeer>,
        send: S,
        peers_current: P,
        #[cfg(all(feature = "forecasting", offload_profiles))] clock: ClockHealth,
        #[cfg(all(feature = "forecasting", offload_profiles))] scheduled: Option<ScheduleTransport>,
    ) -> Self
    where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F + Send + Sync + 'static,
        F: Future<Output = Option<Vec<u8>>> + Send + 'static,
        P: Fn() -> bool + Send + Sync + 'static,
    {
        let routes = lifecycle.route_view();
        let publication = Arc::downgrade(&lifecycle.routes);
        let (commands, inbox) = mpsc::channel(1);
        let (published, current) = watch::channel(None);
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let (admin, administration) = watch::channel(Administration {
            state: "UNCONFIGURED",
            busy: false,
            automatic_armed: false,
        });
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let status_state = state.clone();
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let events = Arc::new(EventLog::new(10_000));
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let (scheduled, initiation_inbox) = scheduled.map(Scheduled::attach).unzip();
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let clock = Arc::new(clock);
        let owner = Owner {
            lifecycle,
            state,
            inbound,
            inbox,
            published,
            slot: None,
            #[cfg(all(feature = "forecasting", offload_profiles))]
            administration: admin,
            #[cfg(all(feature = "forecasting", offload_profiles))]
            node_id: Arc::from(status_state.config().forecasting.node_id.as_str()),
            #[cfg(all(feature = "forecasting", offload_profiles))]
            clock: Arc::clone(&clock),
            #[cfg(all(feature = "forecasting", offload_profiles))]
            events: Arc::clone(&events),
            #[cfg(all(feature = "forecasting", offload_profiles))]
            last_prepared_epoch: None,
            #[cfg(all(feature = "forecasting", offload_profiles))]
            legacy_replay: None,
            #[cfg(all(feature = "forecasting", offload_profiles))]
            legacy_schedule: LegacySchedule::default(),
            #[cfg(all(feature = "forecasting", offload_profiles))]
            scheduled,
        };
        Self {
            current,
            routes,
            publication,
            commands,
            owner: Some(tokio::spawn(owner.run(send, peers_current))),
            #[cfg(all(feature = "forecasting", offload_profiles))]
            preparation: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(all(feature = "forecasting", offload_profiles))]
            administration,
            #[cfg(all(feature = "forecasting", offload_profiles))]
            state: status_state,
            #[cfg(all(feature = "forecasting", offload_profiles))]
            clock,
            #[cfg(all(feature = "forecasting", offload_profiles))]
            events,
            #[cfg(all(feature = "forecasting", offload_profiles))]
            initiation_inbox,
        }
    }

    #[cfg(all(test, feature = "forecasting", offload_profiles))]
    pub(crate) async fn receive_initiation(&self, sender: String, bytes: Arc<[u8]>) -> Vec<u8> {
        let Some(reply) = self
            .initiation_inbox
            .as_ref()
            .and_then(|inbox| inbox.enqueue(&sender, &bytes))
        else {
            return vec![0];
        };
        reply.await.unwrap_or_else(|_| vec![0])
    }

    #[cfg(offload_one_shot)]
    pub(crate) fn initiation_inbox(&self) -> Option<ScheduleInbox> {
        self.initiation_inbox.clone()
    }

    pub(crate) fn route_view(&self) -> RouteView {
        self.routes.clone()
    }

    pub(crate) async fn stage(
        &self,
        coordinator: EpochCoordinator,
        forecasts: BTreeMap<String, f64>,
        local_fallback: bool,
        configuration: Option<Arc<crate::offload_settings::Snapshot>>,
    ) -> Result<(), ActuationError> {
        let (reply, result) = oneshot::channel();
        self.commands
            .send(Command::Stage(Box::new(Stage {
                coordinator,
                forecasts,
                local_fallback,
                configuration,
                reply,
            })))
            .await
            .map_err(|_| ActuationError::Phase)?;
        result.await.map_err(|_| ActuationError::Phase)?
    }

    /// One start signal and one value serve all callers of the current epoch.
    pub(crate) async fn activate(&self, session: &str, epoch: i64) -> Outcome {
        activate(&self.current, session, epoch, None).await
    }

    /// Join after cleanup. Keep the owner available to retry a failed drain.
    #[cfg(test)]
    pub(crate) async fn shutdown(&mut self) -> Result<(), ActuationError> {
        self.stop(false).await
    }

    /// The server must join this owner before closing the catalog, including
    /// when a provider error prevents retiring the active epoch.
    #[cfg(offload_one_shot)]
    pub(crate) async fn shutdown_final(&mut self) -> Result<(), ActuationError> {
        self.stop(true).await
    }

    async fn stop(&mut self, final_attempt: bool) -> Result<(), ActuationError> {
        let Some(owner) = self.owner.as_mut() else {
            return Ok(());
        };
        // Close publication before waiting for the owner. It still owns and
        // drains any provider operations it has already started.
        if let Some(publication) = self.publication.upgrade() {
            publication.send_replace(RoutePublication::Closing);
        }
        let (reply, result) = oneshot::channel();
        let drained = if self
            .commands
            .send(Command::Shutdown {
                reply,
                final_attempt,
            })
            .await
            .is_ok()
        {
            result.await.unwrap_or(Ok(()))
        } else {
            Ok(())
        };
        if !final_attempt && drained.is_err() {
            return drained;
        }
        let joined = owner.await;
        self.owner = None;
        drained.and(joined.map_err(|_| ActuationError::Phase)?)
    }
}

async fn activate(
    current: &watch::Receiver<Option<ActivationTicket>>,
    session: &str,
    epoch: i64,
    preparation: Option<&Semaphore>,
) -> Outcome {
    let mut ticket = current
        .borrow()
        .as_ref()
        .filter(|ticket| session == ticket.session.as_ref() && ticket.epoch == epoch)
        .cloned()
        .ok_or(ActivationFailure::NotStaged)?;
    let mut blocked = false;
    ticket.request.send_if_modified(|requested| {
        if *requested {
            return false;
        }
        // HTTP prepare takes the same permit before inspecting this ticket.
        let Ok(_permit) = preparation.map(Semaphore::try_acquire).transpose() else {
            blocked = true;
            return false;
        };
        *requested = true;
        true
    });
    if blocked {
        return Err(ActivationFailure::NotStaged);
    }
    let result = ticket
        .outcome
        .wait_for(Option::is_some)
        .await
        .map_err(|_| ActivationFailure::NotStaged)?;
    result.as_ref().expect("published outcome").clone()
}

struct Owner {
    lifecycle: LogicalEpochs,
    state: AppState,
    inbound: mpsc::Receiver<InboundPeer>,
    inbox: mpsc::Receiver<Command>,
    published: watch::Sender<Option<ActivationTicket>>,
    slot: Option<ActivationSlot>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    administration: watch::Sender<Administration>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    node_id: Arc<str>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    clock: Arc<ClockHealth>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    events: Arc<EventLog>,
    // Diagnostic watermark for negotiations that started, including failed
    // exchanges. The lifecycle keeps the separate fence for staged work.
    #[cfg(all(feature = "forecasting", offload_profiles))]
    last_prepared_epoch: Option<i64>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    legacy_replay: Option<prepare_service::PeerFence>,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    legacy_schedule: LegacySchedule,
    #[cfg(all(feature = "forecasting", offload_profiles))]
    scheduled: Option<Scheduled>,
}

impl Owner {
    async fn run<S, F, P>(mut self, send: S, peers_current: P) -> Result<(), ActuationError>
    where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
        P: Fn() -> bool,
    {
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let send_auction = |peer, bytes| send(EpochTopic::Auction, peer, bytes);
        let send_readiness = |peer, bytes| send(EpochTopic::Readiness, peer, bytes);
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let legacy_clock: LegacyRouteClock = {
            let clock = Arc::clone(&self.clock);
            Arc::new(move || clock.healthy_utc())
        };
        loop {
            #[cfg(all(feature = "forecasting", offload_profiles))]
            let legacy_deadline = self.legacy_handoff(&legacy_clock).await;
            #[cfg(all(feature = "forecasting", offload_profiles))]
            let legacy_due = async {
                match legacy_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            };
            #[cfg(all(feature = "forecasting", offload_profiles))]
            let due = scheduled_service::next(&mut self.scheduled);
            #[cfg(all(feature = "forecasting", offload_profiles))]
            let legacy_tick = self.legacy_schedule.tick();
            #[cfg(not(all(feature = "forecasting", offload_profiles)))]
            let legacy_tick = std::future::pending::<()>();
            #[cfg(not(all(feature = "forecasting", offload_profiles)))]
            let due = std::future::pending::<()>();
            #[cfg(not(all(feature = "forecasting", offload_profiles)))]
            let legacy_due = std::future::pending::<()>();
            tokio::select! {
                biased;
                Some(epoch) = requested(&mut self.slot) => {
                    self.complete_activation(epoch, &send_readiness, &peers_current).await;
                }
                command = self.inbox.recv() => match command {
                    Some(Command::Stage(stage)) => self.stage(*stage).await,
                    #[cfg(all(feature = "forecasting", offload_profiles))]
                    Some(Command::Configure(command)) => self.configure(*command),
                    #[cfg(all(feature = "forecasting", offload_profiles))]
                    Some(Command::Prepare(command)) => self.prepare(command, &send_auction, &peers_current).await,
                    #[cfg(all(feature = "forecasting", offload_profiles))]
                    Some(Command::PrepareLegacy(command)) => self.prepare_legacy(command, &send, &peers_current, &legacy_clock).await,
                    #[cfg(all(feature = "forecasting", offload_profiles))]
                    Some(Command::Arm(command)) => self.arm(command),
                    #[cfg(all(feature = "forecasting", offload_profiles))]
                    Some(Command::DrainAndRelease { permit, reply }) => {
                        let released = self.drain_and_release().await;
                        drop(permit);
                        let _ = reply.send(released);
                    }
                    Some(Command::Shutdown { reply, final_attempt }) => {
                        #[cfg(all(feature = "forecasting", offload_profiles))]
                        self.disarm();
                        let result = self.drain().await;
                        let finished = final_attempt || result.is_ok();
                        let _ = reply.send(result);
                        if finished { return Ok(()); }
                    }
                    None => {
                        #[cfg(all(feature = "forecasting", offload_profiles))]
                        self.disarm();
                        return self.drain().await;
                    }
                },
                work = due => {
                    #[cfg(all(feature = "forecasting", offload_profiles))]
                    match work {
                        scheduled_service::Event::Work(initiation::Work::Prepare(claim)) => self.prepare_claim(claim, &send_auction, &peers_current).await,
                        scheduled_service::Event::Work(initiation::Work::Activate(epoch)) => self.complete_activation(epoch, &send_readiness, &peers_current).await,
                        scheduled_service::Event::Packet(packet) => {
                            if let Some(claim) = self.receive_proposal(packet, peers_current()) {
                                self.prepare_claim(claim, &send_auction, &peers_current).await;
                            }
                        }
                    }
                    #[cfg(not(all(feature = "forecasting", offload_profiles)))]
                    let () = work;
                }
                () = legacy_due => {}
                () = legacy_tick => {
                    #[cfg(all(feature = "forecasting", offload_profiles))]
                    self.run_legacy_tick(&send, &peers_current, &legacy_clock).await;
                }
                Some(incoming) = self.inbound.recv() => {
                    #[cfg(all(feature = "forecasting", offload_profiles))]
                    if incoming.topic == EpochTopic::LegacyReadiness {
                        let utc = legacy_replay_clock(self.legacy_replay.as_ref(), &legacy_clock, peers_current());
                        self.lifecycle.receive_legacy_readiness(&self.state, incoming, utc);
                        continue;
                    }
                    receive_prior_epoch(&mut self.lifecycle, &self.state, incoming, peers_current());
                }
            }
        }
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    async fn prepare_legacy<S, F>(
        &mut self,
        command: LegacyPrepare,
        send: &S,
        peers_current: &impl Fn() -> bool,
        clock: &LegacyRouteClock,
    ) where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        use prepare_service::{LegacyPreparation, PrepareError};
        let LegacyPrepare {
            epoch,
            window,
            local,
            membership,
            permit,
            reply,
        } = command;
        let result = async {
            let snapshot = self
                .state
                .offload_inputs()
                .snapshot()
                .ok_or(PrepareError::Conflict)?;
            if snapshot.settings.schema_version != 1
                || snapshot.settings.scheduled
                || self.lifecycle.session.is_some()
            {
                return Err(PrepareError::Conflict);
            }
            let work = LegacyPreparation::capture(epoch, window, local, membership, None)?;
            self.prepare_legacy_work(work, snapshot, send, peers_current, clock)
                .await
        }
        .await;
        drop(permit);
        let _ = reply.send(result);
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    async fn prepare_legacy_work<S, F>(
        &mut self,
        work: prepare_service::LegacyPreparation,
        snapshot: Arc<Snapshot>,
        send: &S,
        peers_current: &impl Fn() -> bool,
        clock: &LegacyRouteClock,
    ) -> Result<ActivationOutcome, prepare_service::PrepareError>
    where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        use prepare_service::{LegacyAuction, PrepareError};
        let (epoch, start, started) = (work.epoch, work.starts_at, work.started);
        let incarnation = Arc::clone(&work.incarnation);
        self.administration.send_modify(|admin| admin.busy = true);
        let send_auction = |peer, bytes| send(EpochTopic::LegacyAuction, peer, bytes);
        let send_ready = |peer, bytes| send(EpochTopic::LegacyReadiness, peer, bytes);
        let ready = async {
            let LegacyAuction {
                fence,
                profile_hash,
                members,
            } = self
                .prepare_legacy_auction(
                    work,
                    Arc::clone(&snapshot),
                    &send_auction,
                    peers_current,
                    clock,
                )
                .await?;
            let current =
                || peers_current() && fence.current() && clock().is_some_and(|now| now < start);
            let outcome = self
                .lifecycle
                .confirm_v1(&self.state, epoch, &mut self.inbound, &send_ready, current)
                .await
                .map_err(|_| PrepareError::Failed("PREPARATION_FAILED"))?;
            if outcome.status == crate::offload_actuation::ActivationStatus::Prepared {
                self.legacy_schedule
                    .record(snapshot, profile_hash, members, started.elapsed());
            }
            self.legacy_replay = Some(fence);
            Ok(outcome)
        }
        .await;
        let status = match &ready {
            Ok(report) => report.status.as_str(),
            Err(PrepareError::Failed("AUCTION_CANCELLED")) => "CANCELLED",
            Err(_) => "FAILED",
        };
        if !matches!(&ready, Err(PrepareError::Failed("PREPARATION_STOPPED"))) {
            self.record_event(
                epoch,
                &incarnation,
                status,
                status != "PREPARED",
                started.elapsed(),
            );
        }
        self.administration.send_modify(|admin| {
            admin.busy = false;
            admin.state = status;
        });
        ready
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    async fn legacy_handoff(&mut self, clock: &LegacyRouteClock) -> Option<tokio::time::Instant> {
        use tokio::time::Instant;

        let (start, end) = self.lifecycle.legacy_publication_window()?;
        let now = Instant::now();
        if now < start {
            return Some(start);
        }
        if now >= end {
            self.legacy_replay = None;
            return None;
        }
        if self.lifecycle.activate_v1(clock) {
            self.legacy_replay = None;
            if let Err(error) = self.lifecycle.retire_previous(&self.state).await {
                eprintln!("one-shot retirement remains pending after V1 publication: {error:?}");
            }
            return None;
        }
        // A missing clock sample must not spin the owner or publish stale routing.
        Some(end.min(now + std::time::Duration::from_millis(100)))
    }

    async fn complete_activation<S, F>(
        &mut self,
        epoch: i64,
        send: &S,
        peers_current: &impl Fn() -> bool,
    ) where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        if self
            .slot
            .as_ref()
            .is_some_and(|slot| slot.epoch == epoch && slot.outcome.borrow().is_none())
        {
            if let Some(ticket) = self.published.borrow().as_ref() {
                ticket.request.send_if_modified(|requested| {
                    let first = !*requested;
                    *requested = true;
                    first
                });
            }
            #[cfg(all(feature = "forecasting", offload_profiles))]
            let started = tokio::time::Instant::now();
            #[cfg(all(feature = "forecasting", offload_profiles))]
            let result = {
                let mut scheduled = self.scheduled.take();
                let node_id = Arc::clone(&self.node_id);
                let result = scheduled_service::while_busy(
                    &mut scheduled,
                    &node_id,
                    peers_current,
                    self.activate(epoch, send, peers_current),
                )
                .await;
                self.scheduled = scheduled;
                result
            };
            #[cfg(not(all(feature = "forecasting", offload_profiles)))]
            let result = self.activate(epoch, send, peers_current).await;
            let slot = self.slot.as_ref().expect("requested staged epoch");
            #[cfg(all(feature = "forecasting", offload_profiles))]
            {
                let status = result
                    .as_ref()
                    .map_or("FAILED", |item| item.status.as_str());
                if let Some(preparation) = &slot.preparation {
                    self.record_event(
                        epoch,
                        &preparation.peers.incarnation,
                        status,
                        status != "PREPARED",
                        preparation.elapsed + started.elapsed(),
                    );
                }
                self.administration
                    .send_modify(|admin| admin.state = status);
            }
            slot.outcome
                .send_replace(Some(result.map(Arc::new).map_err(ActivationFailure::new)));
        }
        #[cfg(all(feature = "forecasting", offload_profiles))]
        if let Some(scheduled) = &mut self.scheduled {
            scheduled.activated(epoch);
        }
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    fn disarm(&mut self) {
        if let Some(scheduled) = &mut self.scheduled {
            scheduled.disarm();
            self.administration
                .send_modify(|status| status.automatic_armed = false);
        }
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    fn record_event(
        &self,
        epoch: i64,
        incarnation: &Arc<str>,
        status: &'static str,
        censored: bool,
        elapsed: std::time::Duration,
    ) {
        self.events.record(Sample {
            epoch,
            node_id: Arc::clone(&self.node_id),
            incarnation: Arc::clone(incarnation),
            status: status.into(),
            censored,
            elapsed,
            at: jiff::Timestamp::now(),
        });
    }

    async fn drain(&mut self) -> Result<(), ActuationError> {
        self.published.send_replace(None);
        self.slot = None;
        #[cfg(all(feature = "forecasting", offload_profiles))]
        {
            self.legacy_replay = None;
        }
        self.lifecycle.drain(&self.state).await
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    async fn drain_and_release(&mut self) -> bool {
        if !self.lifecycle.can_release() || self.drain().await.is_err() {
            return false;
        }
        self.lifecycle.reopen_after_release();
        true
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    fn configure(&mut self, command: Configure) {
        let Configure {
            expected,
            settings,
            permit,
            reply,
        } = command;
        let manual = !settings.scheduled;
        let result = self.replace_configuration(expected, settings);
        if let Ok(snapshot) = &result {
            self.legacy_schedule
                .set_enabled(snapshot.settings.schema_version == 1 && snapshot.settings.scheduled);
            if manual {
                self.disarm();
            }
        }
        drop(permit);
        let _ = reply.send(result);
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    fn replace_configuration(
        &self,
        expected: i64,
        settings: OneShotSettings,
    ) -> Result<Arc<Snapshot>, ConfigureError> {
        let lifecycle = &self.lifecycle;
        let current = self.state.offload_inputs().snapshot();
        if expected != current.as_ref().map_or(0, |snapshot| snapshot.revision)
            || lifecycle.draining
        {
            return Err(ConfigureError::Conflict);
        }
        if settings.scheduled && self.scheduled.is_none() {
            return Err(ConfigureError::Invalid(
                "scheduled mode requires a supported scheduler",
            ));
        }
        if settings.scheduled
            && self
                .scheduled
                .as_ref()
                .and_then(Scheduled::configuration)
                .is_some_and(|armed| armed.settings != settings)
        {
            return Err(ConfigureError::Conflict);
        }
        if settings.schema_version == 1 && settings.scheduled {
            self.validate_legacy_schedule(&settings)?;
        }
        let matches_protocol = match settings.session_id.as_deref() {
            Some(session) => {
                lifecycle.accepts_session(session)
                    && (lifecycle.session.is_some() || self.last_prepared_epoch.is_none())
            }
            None => lifecycle.session.is_none(),
        };
        if !matches_protocol
            || lifecycle
                .grid
                .is_some_and(|grid| grid != (settings.anchor, settings.period))
        {
            return Err(ConfigureError::Conflict);
        }
        let owned: std::collections::BTreeSet<_> = lifecycle
            .active
            .iter()
            .map(|active| &active.actuation)
            .chain(lifecycle.pending.iter().map(|pending| &pending.actuation))
            .chain(lifecycle.previous.iter())
            .flat_map(|actuation| actuation.possibly_owned_functions())
            .collect();
        if !owned.is_empty() && owned.into_iter().ne(settings.functions.keys()) {
            return Err(ConfigureError::Conflict);
        }
        self.state
            .configure_one_shot_inputs(expected, settings, true)
            .map_err(|error| match error {
                InputError::Settings(SettingsError::RevisionConflict) => ConfigureError::Conflict,
                _ => ConfigureError::Invalid("invalid or incompatible one-shot configuration"),
            })
    }

    async fn stage(&mut self, stage: Stage) {
        let Stage {
            coordinator,
            forecasts,
            local_fallback,
            configuration,
            reply,
        } = stage;
        let result = self
            .install_stage(coordinator, forecasts, local_fallback, configuration)
            .await;
        let _ = reply.send(result);
    }

    async fn install_stage(
        &mut self,
        coordinator: EpochCoordinator,
        forecasts: BTreeMap<String, f64>,
        local_fallback: bool,
        configuration: Option<Arc<crate::offload_settings::Snapshot>>,
    ) -> Result<(), ActuationError> {
        let epoch = coordinator.logical_identity().map(|(_, epoch)| epoch);
        let result = self
            .lifecycle
            .stage(
                &self.state,
                coordinator,
                forecasts,
                local_fallback,
                configuration,
            )
            .await;
        if result.is_ok() {
            let publication = self.lifecycle.routes.borrow();
            if matches!(*publication, RoutePublication::Closing) {
                return Err(ActuationError::Phase);
            }
            let epoch = epoch.expect("staged a logical epoch");
            let (request, request_rx) = watch::channel(false);
            let (outcome, outcome_rx) = watch::channel(None);
            self.slot = Some(ActivationSlot {
                epoch,
                request: request_rx,
                outcome,
                #[cfg(all(feature = "forecasting", offload_profiles))]
                preparation: None,
            });
            let session = self
                .lifecycle
                .session
                .clone()
                .expect("a staged epoch claims its session");
            self.published.send_replace(Some(ActivationTicket {
                session,
                epoch,
                request,
                outcome: outcome_rx,
            }));
        }
        result
    }

    async fn activate<S, F, P>(
        &mut self,
        epoch: i64,
        send: &S,
        peers_current: &P,
    ) -> Result<ActivationOutcome, ActuationError>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
        P: Fn() -> bool,
    {
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let slot_peers = self
            .slot
            .as_ref()
            .and_then(|slot| slot.preparation.as_ref())
            .map(|preparation| preparation.peers.clone());
        #[cfg(all(feature = "forecasting", offload_profiles))]
        let peers_current = || {
            peers_current()
                && slot_peers
                    .as_ref()
                    .is_none_or(prepare_service::PeerFence::current)
        };
        #[cfg(all(feature = "forecasting", offload_profiles))]
        if slot_peers.is_some() && !peers_current() {
            return Err(ActuationError::Phase);
        }
        if self.lifecycle.active.is_some() && self.lifecycle.previous.is_some() {
            self.lifecycle.retire_previous(&self.state).await?;
        }
        let session = self
            .lifecycle
            .session
            .clone()
            .ok_or(ActuationError::Phase)?;
        self.lifecycle
            .activate(
                &self.state,
                &session,
                epoch,
                &mut self.inbound,
                send,
                peers_current,
            )
            .await
    }
}

#[cfg(all(feature = "forecasting", offload_profiles))]
fn legacy_replay_clock(
    replay: Option<&prepare_service::PeerFence>,
    clock: &LegacyRouteClock,
    peers_current: bool,
) -> Option<jiff::Timestamp> {
    if peers_current && replay.is_some_and(prepare_service::PeerFence::current) {
        clock()
    } else {
        None
    }
}

fn receive_prior_epoch(
    lifecycle: &mut LogicalEpochs,
    state: &AppState,
    incoming: InboundPeer,
    peers_current: bool,
) {
    if incoming.topic == EpochTopic::auction(lifecycle.session.is_some()) {
        let receipt =
            lifecycle.replay_auction_receipt(&incoming.sender, &incoming.bytes, peers_current);
        let _ = incoming.reply.send(receipt);
    } else if let (EpochTopic::Readiness, Some(session), Some(epoch)) = (
        incoming.topic,
        lifecycle.session.clone(),
        lifecycle.active.as_ref().map(|active| active.epoch),
    ) {
        lifecycle.receive_readiness(state, &session, epoch, incoming, peers_current);
    } else {
        let _ = incoming.reply.send(Receipt::Rejected);
    }
}

async fn requested(slot: &mut Option<ActivationSlot>) -> Option<i64> {
    let Some(slot) = slot.as_mut().filter(|slot| slot.outcome.borrow().is_none()) else {
        return std::future::pending().await;
    };
    slot.request.wait_for(|requested| *requested).await.ok()?;
    Some(slot.epoch)
}
