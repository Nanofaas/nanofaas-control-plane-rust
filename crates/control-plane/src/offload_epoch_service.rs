//! Own the activation command across caller cancellation and share one result per epoch.

use std::{collections::BTreeMap, future::Future, sync::Arc};

use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use super::{LogicalEpochs, RouteView};
use crate::AppState;
use crate::offload_actuation::{ActivationOutcome, ActuationError};
use crate::offload_coordinator::EpochCoordinator;
use crate::offload_round_inbox::{InboundPeer, Receipt};

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
#[path = "offload_configuration_http.rs"]
mod configuration_http;

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
#[path = "offload_clock_health.rs"]
mod clock_health;
#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
pub(crate) use clock_health::ClockHealth;

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
#[path = "offload_initiation.rs"]
mod initiation;
#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
#[path = "offload_initiation_codec.rs"]
mod initiation_codec;

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
#[path = "offload_epoch_events.rs"]
mod epoch_events;
#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
use epoch_events::{EventLog, Sample};

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
#[path = "offload_prepare_service.rs"]
mod prepare_service;
#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
pub(crate) use prepare_service::PeerContact;

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
use crate::offload_epoch_input::InputError;
#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
use crate::offload_settings::{OneShotSettings, SettingsError, Snapshot};

type Outcome = Result<Arc<ActivationOutcome>, ActivationFailure>;

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
#[derive(Clone, Copy)]
struct Administration {
    state: &'static str,
    busy: bool,
}

#[derive(Clone)]
pub(crate) enum ActivationFailure {
    NotStaged,
    Failed {
        error: Arc<ActuationError>,
        #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
        at: jiff::Timestamp,
    },
}

impl ActivationFailure {
    fn new(error: ActuationError) -> Self {
        Self::Failed {
            error: Arc::new(error),
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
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
    epoch: i64,
    request: watch::Sender<bool>,
    outcome: watch::Receiver<Option<Outcome>>,
}

struct ActivationSlot {
    epoch: i64,
    request: watch::Receiver<bool>,
    outcome: watch::Sender<Option<Outcome>>,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    preparation: Option<prepare_service::PreparedAuction>,
}

struct Stage {
    coordinator: EpochCoordinator,
    forecasts: BTreeMap<String, f64>,
    local_fallback: bool,
    configuration: Option<Arc<crate::offload_settings::Snapshot>>,
    reply: oneshot::Sender<Result<(), ActuationError>>,
}

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
struct Configure {
    expected: i64,
    settings: OneShotSettings,
    reply: oneshot::Sender<Result<Arc<Snapshot>, ConfigureError>>,
}

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
enum ConfigureError {
    Conflict,
    Invalid(&'static str),
}

enum Command {
    Stage(Box<Stage>),
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    Configure(Box<Configure>),
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    Prepare(prepare_service::Prepare),
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    DrainAndRelease {
        permit: tokio::sync::OwnedSemaphorePermit,
        reply: oneshot::Sender<bool>,
    },
    Shutdown(oneshot::Sender<Result<(), ActuationError>>),
}

pub(crate) struct LogicalEpochService {
    session: String,
    current: watch::Receiver<Option<ActivationTicket>>,
    routes: RouteView,
    commands: mpsc::Sender<Command>,
    owner: Option<JoinHandle<Result<(), ActuationError>>>,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    preparation: Arc<tokio::sync::Semaphore>,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    administration: watch::Receiver<Administration>,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    state: AppState,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    clock: Arc<ClockHealth>,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    events: Arc<EventLog>,
}

impl LogicalEpochService {
    pub(crate) fn start<S, F, P>(
        lifecycle: LogicalEpochs,
        state: AppState,
        inbound: mpsc::Receiver<InboundPeer>,
        send: S,
        peers_current: P,
        #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))] clock: ClockHealth,
    ) -> Self
    where
        S: Fn(String, Arc<[u8]>) -> F + Send + Sync + 'static,
        F: Future<Output = Option<Vec<u8>>> + Send + 'static,
        P: Fn() -> bool + Send + Sync + 'static,
    {
        let session = lifecycle.session.clone();
        let routes = lifecycle.route_view();
        let (commands, inbox) = mpsc::channel(1);
        let (published, current) = watch::channel(None);
        #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
        let (admin, administration) = watch::channel(Administration {
            state: "UNCONFIGURED",
            busy: false,
        });
        #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
        let status_state = state.clone();
        #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
        let events = Arc::new(EventLog::new(10_000));
        let owner = Owner {
            session: session.clone(),
            lifecycle,
            state,
            inbound,
            inbox,
            published,
            slot: None,
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
            administration: admin,
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
            node_id: Arc::from(status_state.config().forecasting.node_id.as_str()),
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
            events: Arc::clone(&events),
        };
        Self {
            session,
            current,
            routes,
            commands,
            owner: Some(tokio::spawn(owner.run(send, peers_current))),
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
            preparation: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
            administration,
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
            state: status_state,
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
            clock: Arc::new(clock),
            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
            events,
        }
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
        activate(&self.current, &self.session, session, epoch).await
    }

    /// Join the owner only after completing cleanup. Failed drains can be retried.
    pub(crate) async fn shutdown(&mut self) -> Result<(), ActuationError> {
        let Some(owner) = self.owner.as_mut() else {
            return Ok(());
        };
        let (reply, result) = oneshot::channel();
        if self.commands.send(Command::Shutdown(reply)).await.is_ok()
            && let Ok(result) = result.await
        {
            result?;
        }
        let result = owner.await;
        self.owner = None;
        result.map_err(|_| ActuationError::Phase)?
    }
}

async fn activate(
    current: &watch::Receiver<Option<ActivationTicket>>,
    owner_session: &str,
    session: &str,
    epoch: i64,
) -> Outcome {
    let mut ticket = current
        .borrow()
        .as_ref()
        .filter(|ticket| session == owner_session && ticket.epoch == epoch)
        .cloned()
        .ok_or(ActivationFailure::NotStaged)?;
    ticket.request.send_if_modified(|requested| {
        let first = !*requested;
        *requested = true;
        first
    });
    let result = ticket
        .outcome
        .wait_for(Option::is_some)
        .await
        .map_err(|_| ActivationFailure::NotStaged)?;
    result.as_ref().expect("published outcome").clone()
}

struct Owner {
    session: String,
    lifecycle: LogicalEpochs,
    state: AppState,
    inbound: mpsc::Receiver<InboundPeer>,
    inbox: mpsc::Receiver<Command>,
    published: watch::Sender<Option<ActivationTicket>>,
    slot: Option<ActivationSlot>,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    administration: watch::Sender<Administration>,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    node_id: Arc<str>,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    events: Arc<EventLog>,
}

impl Owner {
    async fn run<S, F, P>(mut self, send: S, peers_current: P) -> Result<(), ActuationError>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
        P: Fn() -> bool,
    {
        loop {
            tokio::select! {
                biased;
                Some(epoch) = requested(&mut self.slot) => {
                    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
                    let started = tokio::time::Instant::now();
                    let result = self.activate(epoch, &send, &peers_current).await;
                    let slot = self.slot.as_ref().expect("requested staged epoch");
                    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
                    {
                        let status = result.as_ref().map_or("FAILED", |item| item.status.as_str());
                        if let Some(preparation) = &slot.preparation {
                            self.record_event(
                                epoch,
                                &preparation.incarnation,
                                status,
                                status != "PREPARED",
                                preparation.elapsed + started.elapsed(),
                            );
                        }
                        self.administration.send_modify(|admin| admin.state = status);
                    }
                    slot.outcome.send_replace(Some(result.map(Arc::new).map_err(ActivationFailure::new)));
                }
                command = self.inbox.recv() => match command {
                    Some(Command::Stage(stage)) => self.stage(*stage).await,
                    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
                    Some(Command::Configure(command)) => self.configure(*command),
                    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
                    Some(Command::Prepare(command)) => self.prepare(command, &send, &peers_current).await,
                    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
                    Some(Command::DrainAndRelease { permit, reply }) => {
                        let released = self.drain_and_release().await;
                        drop(permit);
                        let _ = reply.send(released);
                    }
                    Some(Command::Shutdown(reply)) => {
                        let result = self.drain().await;
                        let finished = result.is_ok();
                        let _ = reply.send(result);
                        if finished { return Ok(()); }
                    }
                    None => {
                        return self.drain().await;
                    }
                },
                Some(incoming) = self.inbound.recv() => {
                    receive_prior_epoch(&mut self.lifecycle, &self.state, &self.session, incoming, peers_current());
                }
            }
        }
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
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
            status,
            censored,
            elapsed,
            at: jiff::Timestamp::now(),
        });
    }

    async fn drain(&mut self) -> Result<(), ActuationError> {
        self.published.send_replace(None);
        self.slot = None;
        self.lifecycle.drain(&self.state).await
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    async fn drain_and_release(&mut self) -> bool {
        if !self.lifecycle.can_release() || self.drain().await.is_err() {
            return false;
        }
        self.lifecycle.reopen_after_release();
        true
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    fn configure(&self, command: Configure) {
        let Configure {
            expected,
            settings,
            reply,
        } = command;
        let _ = reply.send(self.replace_configuration(expected, settings));
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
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
        if settings.schema_version != 2 || settings.scheduled {
            return Err(ConfigureError::Invalid(
                "this service requires manual one-shot V2 configuration",
            ));
        }
        if settings.session_id.as_deref() != Some(self.session.as_str())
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
            let epoch = epoch.expect("staged a logical epoch");
            let (request, request_rx) = watch::channel(false);
            let (outcome, outcome_rx) = watch::channel(None);
            self.slot = Some(ActivationSlot {
                epoch,
                request: request_rx,
                outcome,
                #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
                preparation: None,
            });
            self.published.send_replace(Some(ActivationTicket {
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
        #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
        let slot_peers = self
            .slot
            .as_ref()
            .and_then(|slot| slot.preparation.as_ref())
            .map(|preparation| preparation.peers.clone());
        #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
        let peers_current = || {
            peers_current()
                && slot_peers
                    .as_ref()
                    .is_none_or(prepare_service::PeerFence::current)
        };
        #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
        if slot_peers.is_some() && !peers_current() {
            return Err(ActuationError::Phase);
        }
        if self.lifecycle.active.is_some() && self.lifecycle.previous.is_some() {
            self.lifecycle.retire_previous(&self.state).await?;
        }
        self.lifecycle
            .activate(
                &self.state,
                &self.session,
                epoch,
                &mut self.inbound,
                send,
                peers_current,
            )
            .await
    }
}

fn receive_prior_epoch(
    lifecycle: &mut LogicalEpochs,
    state: &AppState,
    session: &str,
    incoming: InboundPeer,
    peers_current: bool,
) {
    let receipt =
        lifecycle.replay_auction_receipt(&incoming.sender, &incoming.bytes, peers_current);
    if receipt != Receipt::Rejected {
        let _ = incoming.reply.send(receipt);
    } else if let Some(epoch) = lifecycle.active.as_ref().map(|active| active.epoch) {
        lifecycle.receive_readiness(state, session, epoch, incoming, peers_current);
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
