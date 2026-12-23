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

use super::metrics::{self, Completion, OneShotMetrics};
use super::route_view::LegacyRouteClock;
use super::{LogicalEpochs, RoutePublication, RouteView};
use crate::offload_actuation::EpochHost;
use crate::offload_actuation::{ActivationOutcome, ActuationError};
use crate::offload_coordinator::EpochCoordinator;
use crate::offload_inbound::InboundPeer;
use crate::offload_round_inbox::{EpochTopic, Receipt};

#[path = "offload_configuration_http.rs"]
mod configuration_http;

use crate::offload_clock_health as clock_health;
pub use clock_health::ClockHealth;

#[path = "offload_initiation.rs"]
mod initiation;

#[path = "offload_scheduled_service.rs"]
mod scheduled_service;
use crate::offload_initiation_codec as initiation_codec;
use scheduled_service::Scheduled;
pub use scheduled_service::{ScheduleInbox, ScheduleTransport};

#[path = "offload_legacy_schedule.rs"]
mod legacy_schedule;
use legacy_schedule::LegacySchedule;
#[cfg(all(test, offload_one_shot))]
pub(crate) use legacy_schedule::tests::legacy_timing_test_service;

use self::epoch_events::{EventLog, Sample};
use crate::offload_epoch_events as epoch_events;

#[path = "offload_prepare_service.rs"]
mod prepare_service;
pub use prepare_service::PeerContact;

use crate::offload_epoch_input::InputError;
use crate::offload_settings::{OneShotSettings, SettingsError, Snapshot};

type Outcome = Result<Arc<ActivationOutcome>, ActivationFailure>;

#[derive(Clone, Copy)]
struct Administration {
    state: &'static str,
    busy: bool,
    automatic_armed: bool,
}

#[derive(Clone)]
pub enum ActivationFailure {
    NotStaged,
    Failed {
        error: Arc<ActuationError>,
        at: jiff::Timestamp,
    },
}

impl ActivationFailure {
    fn new(error: ActuationError) -> Self {
        Self::Failed {
            error: Arc::new(error),
            at: jiff::Timestamp::now(),
        }
    }

    pub fn is_conflict(&self) -> bool {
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

impl ActivationTicket {
    fn in_progress(&self) -> bool {
        *self.request.borrow() && self.outcome.borrow().is_none()
    }
}

struct ActivationSlot {
    epoch: i64,
    request: watch::Receiver<bool>,
    outcome: watch::Sender<Option<Outcome>>,
    preparation: Option<prepare_service::PreparedAuction>,
}

struct Stage {
    coordinator: EpochCoordinator,
    forecasts: BTreeMap<String, f64>,
    local_fallback: bool,
    configuration: Option<Arc<crate::offload_settings::Snapshot>>,
    reply: oneshot::Sender<Result<(), ActuationError>>,
}

struct Configure {
    expected: i64,
    settings: OneShotSettings,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    reply: oneshot::Sender<Result<Arc<Snapshot>, ConfigureError>>,
}

enum ConfigureError {
    Conflict,
    Invalid(&'static str),
}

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
    Configure(Box<Configure>),
    Prepare(prepare_service::Prepare),
    PrepareLegacy(LegacyPrepare),
    Arm(scheduled_service::Start),
    DrainAndRelease {
        permit: tokio::sync::OwnedSemaphorePermit,
        reply: oneshot::Sender<bool>,
    },
    Shutdown {
        reply: oneshot::Sender<Result<(), ActuationError>>,
        final_attempt: bool,
    },
}

pub struct LogicalEpochService {
    current: watch::Receiver<Option<ActivationTicket>>,
    routes: RouteView,
    publication: Weak<watch::Sender<RoutePublication>>,
    commands: mpsc::Sender<Command>,
    owner: Option<JoinHandle<Result<(), ActuationError>>>,
    preparation: Arc<tokio::sync::Semaphore>,
    administration: watch::Receiver<Administration>,
    state: Arc<dyn EpochHost>,
    clock: Arc<ClockHealth>,
    events: Arc<EventLog>,
    metrics: OneShotMetrics,
    initiation_inbox: Option<ScheduleInbox>,
}

impl LogicalEpochService {
    pub fn start<S, F, P>(
        lifecycle: LogicalEpochs,
        state: impl EpochHost,
        inbound: mpsc::Receiver<InboundPeer>,
        send: S,
        peers_current: P,
        clock: ClockHealth,
        scheduled: Option<ScheduleTransport>,
    ) -> Self
    where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F + Send + Sync + 'static,
        F: Future<Output = Option<Vec<u8>>> + Send + 'static,
        P: Fn() -> bool + Send + Sync + 'static,
    {
        let state: Arc<dyn EpochHost> = Arc::new(state);
        let routes = lifecycle.route_view();
        let publication = Arc::downgrade(&lifecycle.routes);
        let (commands, inbox) = mpsc::channel(1);
        let (published, current) = watch::channel(None);
        let (admin, administration) = watch::channel(Administration {
            state: "UNCONFIGURED",
            busy: false,
            automatic_armed: false,
        });
        let status_state = state.clone();
        let events = Arc::new(EventLog::new(10_000));
        let metrics = OneShotMetrics::default();
        let (scheduled, initiation_inbox) = scheduled.map(Scheduled::attach).unzip();
        let clock = Arc::new(clock);
        let owner = Owner {
            lifecycle,
            state,
            inbound,
            inbox,
            published,
            slot: None,
            administration: admin,
            node_id: Arc::from(status_state.node_id()),
            clock: Arc::clone(&clock),
            events: Arc::clone(&events),
            metrics: metrics.clone(),
            last_prepared_epoch: None,
            legacy_replay: None,
            legacy_schedule: LegacySchedule::default(),
            scheduled,
        };
        Self {
            current,
            routes,
            publication,
            commands,
            owner: Some(tokio::spawn(owner.run(send, peers_current))),
            preparation: Arc::new(tokio::sync::Semaphore::new(1)),
            administration,
            state: status_state,
            clock,
            events,
            metrics,
            initiation_inbox,
        }
    }

    #[cfg(all(test, offload_one_shot))]
    pub async fn receive_initiation(&self, sender: String, bytes: Arc<[u8]>) -> Vec<u8> {
        let Some(reply) = self
            .initiation_inbox
            .as_ref()
            .and_then(|inbox| inbox.enqueue(&sender, &bytes))
        else {
            return vec![0];
        };
        reply.await.unwrap_or_else(|_| vec![0])
    }

    pub fn metrics_reader(&self) -> OneShotMetrics {
        self.metrics.clone()
    }

    pub fn initiation_inbox(&self) -> Option<ScheduleInbox> {
        self.initiation_inbox.clone()
    }

    pub fn route_view(&self) -> RouteView {
        self.routes.clone()
    }

    pub async fn stage(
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
    pub async fn activate(&self, session: &str, epoch: i64) -> Outcome {
        activate(&self.current, session, epoch, None).await
    }

    /// Join after cleanup. Keep the owner available to retry a failed drain.
    #[cfg(test)]
    pub async fn shutdown(&mut self) -> Result<(), ActuationError> {
        self.stop(false).await
    }

    /// The server must join this owner before closing the catalog, including
    /// when a provider error prevents retiring the active epoch.
    pub async fn shutdown_final(&mut self) -> Result<(), ActuationError> {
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
    state: Arc<dyn EpochHost>,
    inbound: mpsc::Receiver<InboundPeer>,
    inbox: mpsc::Receiver<Command>,
    published: watch::Sender<Option<ActivationTicket>>,
    slot: Option<ActivationSlot>,
    administration: watch::Sender<Administration>,
    node_id: Arc<str>,
    clock: Arc<ClockHealth>,
    events: Arc<EventLog>,
    metrics: OneShotMetrics,
    // Diagnostic watermark for negotiations that started, including failed
    // exchanges. The lifecycle keeps the separate fence for staged work.
    last_prepared_epoch: Option<i64>,
    legacy_replay: Option<prepare_service::PeerFence>,
    legacy_schedule: LegacySchedule,
    scheduled: Option<Scheduled>,
}

impl Owner {
    async fn run<S, F, P>(mut self, send: S, peers_current: P) -> Result<(), ActuationError>
    where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
        P: Fn() -> bool,
    {
        let send_auction = |peer, bytes| send(EpochTopic::Auction, peer, bytes);
        let send_readiness = |peer, bytes| send(EpochTopic::Readiness, peer, bytes);
        let legacy_clock: LegacyRouteClock = {
            let clock = Arc::clone(&self.clock);
            Arc::new(move || clock.healthy_utc())
        };
        loop {
            let legacy_deadline = self.legacy_handoff(&legacy_clock).await;
            let legacy_due = async {
                match legacy_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            };
            let due = scheduled_service::next(&mut self.scheduled);
            let legacy_tick = self.legacy_schedule.tick();
            tokio::select! {
                biased;
                Some(epoch) = requested(&mut self.slot) => {
                    self.complete_activation(epoch, &send_readiness, &peers_current).await;
                }
                command = self.inbox.recv() => match command {
                    Some(Command::Stage(stage)) => self.stage(*stage).await,
                    Some(Command::Configure(command)) => self.configure(*command),
                    Some(Command::Prepare(command)) => self.prepare(command, &send_auction, &peers_current).await,
                    Some(Command::PrepareLegacy(command)) => self.prepare_legacy(command, &send, &peers_current, &legacy_clock).await,
                    Some(Command::Arm(command)) => self.arm(command),
                    Some(Command::DrainAndRelease { permit, reply }) => {
                        let released = self.drain_and_release().await;
                        drop(permit);
                        let _ = reply.send(released);
                    }
                    Some(Command::Shutdown { reply, final_attempt }) => {
                        self.disarm();
                        let result = self.drain().await;
                        let finished = final_attempt || result.is_ok();
                        let _ = reply.send(result);
                        if finished { return Ok(()); }
                    }
                    None => {
                        self.disarm();
                        return self.drain().await;
                    }
                },
                work = due => {
                    match work {
                        scheduled_service::Event::Work(initiation::Work::Prepare(claim)) => self.prepare_claim(claim, &send_auction, &peers_current).await,
                        scheduled_service::Event::Work(initiation::Work::Activate(epoch)) => self.complete_activation(epoch, &send_readiness, &peers_current).await,
                        scheduled_service::Event::Packet(packet) => {
                            if let Some(claim) = self.receive_proposal(packet, peers_current()) {
                                self.prepare_claim(claim, &send_auction, &peers_current).await;
                            }
                        }
                    }
                }
                () = legacy_due => {}
                () = legacy_tick => {
                    self.run_legacy_tick(&send, &peers_current, &legacy_clock).await;
                }
                Some(incoming) = self.inbound.recv() => {
                    if incoming.topic == EpochTopic::LegacyReadiness {
                        let utc = legacy_replay_clock(self.legacy_replay.as_ref(), &legacy_clock, peers_current());
                        self.lifecycle.receive_legacy_readiness(self.state.as_ref(), incoming, utc);
                        continue;
                    }
                    receive_prior_epoch(&mut self.lifecycle, self.state.as_ref(), incoming, peers_current());
                }
            }
        }
    }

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
                .confirm_v1(
                    self.state.as_ref(),
                    epoch,
                    &mut self.inbound,
                    &send_ready,
                    current,
                )
                .await;
            let elapsed = started.elapsed();
            if outcome.is_ok() || !self.lifecycle.is_closing() {
                let completion = outcome
                    .as_ref()
                    .map_or(Completion::Failed, |outcome| outcome.status.into());
                self.metrics.record_preparation(completion, elapsed);
            }
            let outcome = outcome.map_err(|_| PrepareError::Failed("PREPARATION_FAILED"))?;
            if outcome.status == crate::offload_actuation::ActivationStatus::Prepared {
                self.legacy_schedule
                    .record(snapshot, profile_hash, members, elapsed);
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
            if let Err(error) = self.lifecycle.retire_previous(self.state.as_ref()).await {
                nanofaas_core_api::log_events::stderr(
                    nanofaas_core_api::log_events::Level::Warn,
                    format_args!(
                        "one-shot retirement remains pending after V1 publication: {error:?}"
                    ),
                );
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
            let started = tokio::time::Instant::now();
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
            let slot = self.slot.as_ref().expect("requested staged epoch");
            {
                let status = result
                    .as_ref()
                    .map_or("FAILED", |item| item.status.as_str());
                if let Some(preparation) = &slot.preparation {
                    let elapsed = preparation.elapsed + started.elapsed();
                    if result.is_ok() || !self.lifecycle.is_closing() {
                        let completion = result
                            .as_ref()
                            .map_or(Completion::Failed, |outcome| outcome.status.into());
                        self.metrics.record_preparation(completion, elapsed);
                    }
                    self.record_event(
                        epoch,
                        &preparation.peers.incarnation,
                        status,
                        status != "PREPARED",
                        elapsed,
                    );
                }
                self.administration
                    .send_modify(|admin| admin.state = status);
            }
            slot.outcome
                .send_replace(Some(result.map(Arc::new).map_err(ActivationFailure::new)));
        }
        if let Some(scheduled) = &mut self.scheduled {
            scheduled.activated(epoch);
        }
    }

    fn disarm(&mut self) {
        if let Some(scheduled) = &mut self.scheduled {
            scheduled.disarm();
            self.administration
                .send_modify(|status| status.automatic_armed = false);
        }
    }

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
        {
            self.legacy_replay = None;
        }
        self.lifecycle.drain(self.state.as_ref()).await
    }

    async fn drain_and_release(&mut self) -> bool {
        if !self.lifecycle.can_release() || self.drain().await.is_err() {
            return false;
        }
        self.lifecycle.reopen_after_release();
        true
    }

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
                self.state.as_ref(),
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
        let slot_peers = self
            .slot
            .as_ref()
            .and_then(|slot| slot.preparation.as_ref())
            .map(|preparation| preparation.peers.clone());
        let peers_current = || {
            peers_current()
                && slot_peers
                    .as_ref()
                    .is_none_or(prepare_service::PeerFence::current)
        };
        if slot_peers.is_some() && !peers_current() {
            return Err(ActuationError::Phase);
        }
        if self.lifecycle.active.is_some() && self.lifecycle.previous.is_some() {
            self.lifecycle.retire_previous(self.state.as_ref()).await?;
        }
        let session = self
            .lifecycle
            .session
            .clone()
            .ok_or(ActuationError::Phase)?;
        self.lifecycle
            .activate(
                self.state.as_ref(),
                &session,
                epoch,
                &mut self.inbound,
                send,
                peers_current,
            )
            .await
    }
}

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
    state: &dyn EpochHost,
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
