//! Apply a finalized one-shot auction through the owned catalog mutations.

use std::time::Duration;
use std::{collections::BTreeMap, sync::Arc};
use tokio::time::Instant;

use crate::offload_epoch_input::{InputError, PreparedEpoch};
use crate::offload_settings::{OneShotConfigurationStore, OneShotSettings, Snapshot};
use crate::service_profiles::ServiceProfileStore;
use futures_util::future::BoxFuture;
use nanofaas_core_api::scheduling::FunctionGeneration;

use crate::offload_auction_codec::CodecError;
use crate::offload_auction_state::{AuctionState, RoundStatus};
use crate::offload_configured_epoch::LegacyWindow;
use crate::offload_coordinator::{EpochCoordinator, LogicalEpochTiming};
use crate::offload_readiness::Readiness;
use crate::{offload_auction_state::Assignment, offload_readiness::Observation};

use crate::offload_router::{PlanRouter, RouteError};
use crate::offload_routing_plan::{
    PreparedRouting, ReplicaObservation, RoutingError, RoutingPlan, prepare_local, same_epoch,
};

#[derive(Clone, Copy)]
pub struct OneShotWindow {
    pub prepare_until: Instant,
    pub route_until: Instant,
    pub hold_until: Instant,
}

/// The catalog keeps the opaque mutation token. Retrying publication uses
/// the same prepared change, including the original generation and epoch.
pub struct PreparedOneShot {
    pub ready_replicas: i32,
    pub publish: Box<dyn Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync>,
}

/// Operations on process-owned inputs and the generation-fenced replica catalog.
pub trait EpochHost: Send + Sync + 'static {
    fn node_id(&self) -> &str;
    fn spring_long(&self, value: &str) -> Option<i64>;
    fn offload_catalog_generations(&self) -> BTreeMap<String, u64>;
    fn offload_profiles(&self) -> &Arc<ServiceProfileStore>;
    fn offload_inputs(&self) -> &Arc<OneShotConfigurationStore>;
    fn configure_one_shot_inputs(
        &self,
        expected: i64,
        settings: OneShotSettings,
        peers_available: bool,
    ) -> Result<Arc<Snapshot>, InputError>;
    fn freeze_one_shot_inputs(
        &self,
        snapshot: &Snapshot,
        peer: &str,
        start: i128,
        end: i128,
    ) -> Result<PreparedEpoch, InputError>;
    fn available_generation(&self, name: &str) -> Option<u64>;
    fn one_shot_desired_replicas(&self, target: &FunctionGeneration) -> Result<i32, String>;
    fn prepare_one_shot_replicas(
        &self,
        target: FunctionGeneration,
        epoch: i64,
        count: i32,
        window: OneShotWindow,
    ) -> BoxFuture<'_, Result<PreparedOneShot, String>>;
    fn release_one_shot_replicas(
        &self,
        target: FunctionGeneration,
        epoch: i64,
    ) -> BoxFuture<'_, Result<(), String>>;
}

pub enum ActuationError {
    Phase,
    Codec(CodecError),
    Mutation(String),
    Routing(RoutingError),
    Route(RouteError),
}

impl std::fmt::Debug for ActuationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Phase => formatter.write_str("wrong actuation phase"),
            Self::Codec(error) => error.fmt(formatter),
            Self::Mutation(error) => formatter.write_str(error),
            Self::Routing(error) => error.fmt(formatter),
            Self::Route(error) => error.fmt(formatter),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationStatus {
    Prepared,
    Degraded,
}

impl ActivationStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "PREPARED",
            Self::Degraded => "DEGRADED",
        }
    }
}

pub struct ActivationOutcome {
    pub status: ActivationStatus,
    pub plan: Arc<RoutingPlan>,
    pub desired_replicas: BTreeMap<String, i32>,
    pub ready_replicas: BTreeMap<String, i32>,
    pub prepared_at: jiff::Timestamp,
    pub local_fallback: bool,
    pub diagnostics: Arc<ActivationDiagnostics>,
}

pub struct ActivationDiagnostics {
    pub session: Option<String>,
    pub elapsed: Duration,
    pub rows: Vec<DiagnosticRow>,
}

pub struct DiagnosticRow {
    pub assignment: Assignment,
    pub observation: Observation,
    pub residual_cloud_rate: f64,
}

struct ActivationCompletion {
    status: ActivationStatus,
    prepared_at: jiff::Timestamp,
    diagnostics: Arc<ActivationDiagnostics>,
}

pub struct EpochActuation {
    readiness: Readiness,
    changes: BTreeMap<String, ReplicaChange>,
    draft: Option<PreparedRouting>,
    router: Option<Arc<PlanRouter>>,
    legacy_window: Option<LegacyWindow>,
    local_fallback: bool,
    retiring: bool,
    window: OneShotWindow,
    timing: Option<LogicalEpochTiming>,
    completion: Option<ActivationCompletion>,
    preparation_started: Option<Instant>,
}

struct ReplicaChange {
    target: FunctionGeneration,
    replicas: i32,
    prepared: Option<PreparedOneShot>,
}

impl EpochActuation {
    pub fn possibly_owned_functions(&self) -> impl Iterator<Item = &String> {
        self.changes.keys()
    }

    pub fn from_logical_auction(
        coordinator: &mut EpochCoordinator,
        drain_grace: Duration,
    ) -> Option<Self> {
        let timing = *coordinator.logical_timing()?;
        if Instant::now() >= timing.activation {
            return None;
        }
        let half_period = (timing.expiry - timing.activation) / 2;
        let window = OneShotWindow {
            prepare_until: timing.expiry,
            route_until: timing.expiry.checked_add(half_period.min(drain_grace))?,
            hold_until: timing.expiry.checked_add(drain_grace)?,
        };
        let readiness = coordinator.take_readiness(None)?;
        Some(Self::new(readiness, window, Some(timing)))
    }

    fn new(
        readiness: Readiness,
        window: OneShotWindow,
        timing: Option<LogicalEpochTiming>,
    ) -> Self {
        Self {
            readiness,
            changes: BTreeMap::new(),
            draft: None,
            router: None,
            legacy_window: None,
            local_fallback: false,
            retiring: false,
            window,
            timing,
            completion: None,
            preparation_started: None,
        }
    }

    pub fn from_legacy_readiness(readiness: Readiness, expires_at: Instant) -> Option<Self> {
        (!readiness.is_logical()).then(|| {
            Self::new(
                readiness,
                OneShotWindow {
                    prepare_until: expires_at,
                    route_until: expires_at,
                    hold_until: expires_at,
                },
                None,
            )
        })
    }

    /// Build a sessionless V1 actuation from its explicit window. Readiness
    /// closes at `starts_at`, catalog admission lasts through `ends_at`, and
    /// routing opens only at `starts_at`.
    pub fn from_legacy_window(
        readiness: Readiness,
        window: LegacyWindow,
        drain_grace: Duration,
    ) -> Option<Self> {
        if readiness.is_logical() || window.starts_at >= window.ends_at {
            return None;
        }
        let hold_until = window.ends_at.checked_add(drain_grace)?;
        let mut actuation = Self::new(
            readiness,
            OneShotWindow {
                prepare_until: window.starts_at,
                route_until: window.ends_at,
                hold_until,
            },
            None,
        );
        actuation.legacy_window = Some(window);
        Some(actuation)
    }

    pub fn router(&self) -> Option<&Arc<PlanRouter>> {
        self.router.as_ref().filter(|router| {
            if self.readiness.is_logical() {
                !router.logical_expired()
            } else {
                let now = Instant::now();
                self.legacy_window
                    .is_none_or(|window| now >= window.starts_at)
                    && self.window.route_until > now
            }
        })
    }

    pub fn readiness(&mut self) -> Option<&mut Readiness> {
        // The published plan can still acknowledge retries of valid batches
        // until epoch expiry, even after its allocation has been finalized.
        let published =
            self.router.is_some() && self.draft.as_ref().is_none_or(PreparedRouting::advertised);
        (published && Instant::now() < self.epoch_expiry()).then_some(&mut self.readiness)
    }

    pub fn readiness_open(&self) -> bool {
        self.epoch_expiry() > Instant::now()
            && self.draft.as_ref().is_some_and(PreparedRouting::advertised)
    }

    pub fn prepared(&self) -> bool {
        self.draft.as_ref().is_some_and(PreparedRouting::advertised)
    }

    pub fn finalized(&self) -> bool {
        self.completion.is_some()
    }

    pub fn has_reserved_inbound(&self) -> bool {
        self.draft
            .as_ref()
            .filter(|draft| draft.advertised())
            .is_some_and(|draft| {
                draft
                    .local_plan()
                    .functions
                    .values()
                    .any(|function| function.inbound.iter().any(|grant| grant.quantity > 0))
            })
    }

    pub fn legacy_publication_window(&self) -> Option<(Instant, Instant)> {
        self.finalized().then_some(())?;
        let window = self.legacy_window?;
        Some((window.starts_at, window.ends_at))
    }

    pub fn legacy_origin(&self) -> Option<Instant> {
        self.legacy_window.map(|window| window.origin)
    }

    pub fn legacy_replay(&mut self, utc: jiff::Timestamp) -> Option<&mut Readiness> {
        let window = self.legacy_window?;
        let (start, _) = self.legacy_labels()?;
        (self.finalized() && Instant::now() < window.starts_at && utc.as_nanosecond() < start)
            .then_some(&mut self.readiness)
    }

    pub fn legacy_labels(&self) -> Option<(i128, i128)> {
        self.legacy_window?;
        let epoch = self.readiness.context().0;
        Some((epoch.start, epoch.end))
    }

    fn epoch_expiry(&self) -> Instant {
        self.timing
            .map_or(self.window.prepare_until, |timing| timing.expiry)
    }

    pub fn has_live_commitment(&self) -> bool {
        let expires_at = if self.legacy_window.is_some() && self.finalized() {
            self.window.route_until
        } else {
            self.epoch_expiry()
        };
        self.router.is_some() && Instant::now() < expires_at
    }

    pub fn start_preparation(&mut self, budget: Duration) {
        let now = Instant::now();
        self.window.prepare_until =
            now + budget.min(self.epoch_expiry().saturating_duration_since(now));
        {
            self.preparation_started = Some(now);
        }
    }

    pub fn preparation_deadline(&self) -> Instant {
        self.window.prepare_until
    }

    pub fn confirmation_window(&self) -> Option<(LogicalEpochTiming, Instant)> {
        self.timing
            .map(|timing| (timing, self.window.prepare_until))
    }

    pub fn accepts_activation(&self) -> bool {
        !self.retiring && Instant::now() < self.window.prepare_until
    }

    pub async fn activate_local(
        &mut self,
        state: &dyn EpochHost,
        auction: &AuctionState,
        forecasts: &BTreeMap<&str, f64>,
        local_fallback: bool,
    ) -> Result<(), ActuationError> {
        if self.draft.is_none() {
            self.stage_local(state, auction, forecasts, local_fallback)
                .await?;
        }
        self.open_local().await
    }

    /// Stage a local-only plan from the catalog's fenced readiness receipts.
    /// Keep successful preparations so a failed scale can be retried in place.
    pub async fn stage_local(
        &mut self,
        state: &dyn EpochHost,
        auction: &AuctionState,
        forecasts: &BTreeMap<&str, f64>,
        local_fallback: bool,
    ) -> Result<(), ActuationError> {
        let epoch = self.readiness.context().0;
        if self.retiring
            || self.window.prepare_until <= Instant::now()
            || self.router.is_some()
            || auction.status() != RoundStatus::Finalized
            || !same_epoch(&auction.envelope("", ""), epoch)
        {
            return Err(ActuationError::Phase);
        }
        self.preparation_started.get_or_insert_with(Instant::now);
        let mut work = Vec::new();
        for row in auction.final_allocations() {
            if !forecasts
                .get(row.function)
                .is_some_and(|rate| rate.is_finite() && *rate >= 0.0)
            {
                return Err(ActuationError::Routing(RoutingError::InvalidForecast(
                    row.function.into(),
                )));
            }
            let target = u64::try_from(row.identity.generation)
                .ok()
                .and_then(|id| FunctionGeneration::new(row.function, id).ok())
                .ok_or_else(|| {
                    ActuationError::Routing(RoutingError::InvalidObservation(row.function.into()))
                })?;
            if let Some(change) = self.changes.get(row.function) {
                if change.target != target || change.replicas != row.desired_replicas {
                    return Err(ActuationError::Phase);
                }
                if change.prepared.is_some() {
                    continue;
                }
            }
            let current = state
                .one_shot_desired_replicas(&target)
                .map_err(ActuationError::Mutation)?;
            work.push((row.desired_replicas > current, target, row.desired_replicas));
        }
        // Free the memory of shrinking functions before starting any growth.
        work.sort_by_key(|(grows, _, _)| *grows);
        for (_, target, count) in work {
            // The owned catalog command can outlive this waiter, so record the
            // retirement target before submitting it.
            let change = self
                .changes
                .entry(target.function.clone())
                .or_insert_with(|| ReplicaChange {
                    target: target.clone(),
                    replicas: count,
                    prepared: None,
                });
            change.prepared = Some(
                state
                    .prepare_one_shot_replicas(target, epoch.epoch, count, self.window)
                    .await
                    .map_err(ActuationError::Mutation)?,
            );
        }
        let observations = self
            .changes
            .iter()
            .map(|(name, change)| {
                (
                    name.as_str(),
                    ReplicaObservation {
                        // This id was checked against the auction's i64 identity.
                        generation: change.target.id as i64,
                        ready: change
                            .prepared
                            .as_ref()
                            .expect("prepared resize")
                            .ready_replicas,
                    },
                )
            })
            .collect();
        let draft = prepare_local(auction, &self.readiness, &observations, forecasts)
            .map_err(ActuationError::Routing)?;
        let router = PlanRouter::new(
            draft.local_plan().clone(),
            local_fallback,
            self.readiness
                .is_logical()
                .then_some(self.window.route_until),
        )
        .map_err(ActuationError::Route)?;
        if self.window.prepare_until <= Instant::now() {
            return Err(ActuationError::Phase);
        }
        self.draft = Some(draft);
        self.router = Some(Arc::new(router));
        self.local_fallback = local_fallback;
        Ok(())
    }

    /// Expose READY only after the installed plan's queue admissions open.
    pub(crate) async fn open_local(&mut self) -> Result<(), ActuationError> {
        if self.window.prepare_until <= Instant::now() {
            return Err(ActuationError::Phase);
        }
        let draft = self
            .draft
            .as_mut()
            .filter(|draft| !draft.advertised())
            .ok_or(ActuationError::Phase)?;
        for change in self.changes.values() {
            (change.prepared.as_ref().expect("staged resize").publish)()
                .await
                .map_err(ActuationError::Mutation)?;
        }
        if self.window.prepare_until <= Instant::now() {
            return Err(ActuationError::Phase);
        }
        draft
            .advertise(&mut self.readiness)
            .map_err(ActuationError::Routing)?;
        Ok(())
    }

    pub fn activation_outcome(&self) -> Option<ActivationOutcome> {
        let completion = self.completion.as_ref()?;
        let plan = Arc::clone(self.router.as_ref()?.plan());
        let desired_replicas = self
            .changes
            .iter()
            .map(|(name, change)| (name.clone(), change.replicas))
            .collect();
        let ready_replicas = plan
            .functions
            .iter()
            .map(|(name, row)| (name.clone(), row.ready_replicas))
            .collect();
        Some(ActivationOutcome {
            status: completion.status,
            plan,
            desired_replicas,
            ready_replicas,
            prepared_at: completion.prepared_at,
            local_fallback: self.local_fallback,
            diagnostics: Arc::clone(&completion.diagnostics),
        })
    }

    fn snapshot_diagnostics(&self, plan: &RoutingPlan) -> ActivationDiagnostics {
        let rows = self
            .readiness
            .observations()
            .map(|(assignment, observation)| DiagnosticRow {
                assignment: assignment.clone(),
                observation,
                // Both come from the same finalized auction's functions.
                residual_cloud_rate: plan.functions[&assignment.function].cloud_rate,
            })
            .collect();
        ActivationDiagnostics {
            session: self.readiness.diagnostic_session().map(str::to_owned),
            elapsed: self
                .preparation_started
                .map_or(Duration::ZERO, |start| start.elapsed()),
            rows,
        }
    }

    /// Atomically replace the local-only picker with one that includes ACKed grants.
    pub fn finish(
        &mut self,
        state: &dyn EpochHost,
        exchange_complete: bool,
    ) -> Result<(), ActuationError> {
        if self.epoch_expiry() <= Instant::now() {
            return Err(ActuationError::Phase);
        }
        let draft = self.draft.as_ref().ok_or(ActuationError::Phase)?;
        let plan = draft
            .publish(&self.readiness, |name, generation| {
                generation_is_current(state, name, generation)
            })
            .map_err(ActuationError::Routing)?;
        let incomplete = !exchange_complete
            || self.readiness.has_unconfirmed_outbound()
            || self
                .changes
                .iter()
                .any(|(name, change)| plan.functions[name].ready_replicas < change.replicas);
        let router = PlanRouter::new(
            plan,
            self.local_fallback,
            self.readiness
                .is_logical()
                .then_some(self.window.route_until),
        )
        .map_err(ActuationError::Route)?;
        let diagnostics = Arc::new(self.snapshot_diagnostics(router.plan()));
        self.router = Some(Arc::new(router));
        self.readiness.close();
        self.draft = None;
        self.completion = Some(ActivationCompletion {
            status: if incomplete {
                ActivationStatus::Degraded
            } else {
                ActivationStatus::Prepared
            },
            prepared_at: jiff::Timestamp::now(),
            diagnostics,
        });
        Ok(())
    }

    /// Withdraw routing before the next epoch changes replica ownership.
    pub fn withdraw(&mut self) {
        self.retiring = true;
        self.completion = None;
        self.router = None;
        self.draft = None;
        self.readiness.close();
    }

    /// Release replicas still owned by this epoch after withdrawing its routes.
    pub async fn retire(&mut self, state: &dyn EpochHost) -> Result<(), ActuationError> {
        self.withdraw();
        let epoch = self.readiness.context().0.epoch;
        let mut result = Ok(());
        for change in self.changes.values() {
            let released = state
                .release_one_shot_replicas(change.target.clone(), epoch)
                .await
                .map_err(ActuationError::Mutation);
            result = result.and(released);
        }
        if result.is_ok() {
            self.changes.clear();
        }
        result
    }
}

pub fn generation_is_current(state: &dyn EpochHost, name: &str, generation: i64) -> bool {
    u64::try_from(generation).is_ok_and(|id| state.available_generation(name) == Some(id))
}
