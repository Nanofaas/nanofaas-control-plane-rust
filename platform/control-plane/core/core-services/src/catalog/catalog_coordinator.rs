//! The concrete owned mutation coordinator for the durable catalog (M2 Task 4b).
//!
//! One accepted mutation is one owned task: it clones the current registry
//! snapshot, validates and applies the change to the clone, performs the
//! blocking catalog save on `spawn_blocking`, and only then swaps the clone
//! into the visible registry. The caller awaits a oneshot result; dropping the
//! caller does not cancel the owned task. Mutations are serialized by an async
//! mutex and pending admission is bounded, so queued tasks carry one parsed
//! command rather than an unbounded registry clone.
//!
//! A registration may download an image, so it takes that mutex only after it:
//! with Docker and Kubernetes when the containers are ready too, with
//! containerd before they start, because they are journaled. Until then it owns
//! its name, and so does a removal: nobody else touches containers of that name.
//!
//! The commit boundary follows the accepted storage contract:
//!
//! - `Rejected` / `NotCommitted` leave both the old durable catalog and the old
//!   visible registry intact; the caller gets a 503 and the coordinator remains
//!   healthy.
//! - `CommitUncertain` (rename succeeded, parent sync failed) marks the
//!   coordinator failed. The visible registry is not swapped, no rollback is
//!   reported and every later mutation/invocation is refused until restart.
//!   Readiness reports DOWN.

use crate::capacity::CapacityRegistry;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use crate::catalog::DeploymentMetadata;
use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, CatalogRejection, CatalogSaveError};
use crate::config::FunctionDefaults;
#[cfg(any(test, feature = "k8s-deployment-provider"))]
use crate::deployment_result::ImageValidationError;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use crate::deployment_result::{ProvisionResult, ResourceStatus};
use crate::execution_runtime_api::FunctionGeneration;
use crate::invocation::InvocationShared;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use crate::registry::ScaleSource;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
))]
use crate::registry::Unavailable;
#[cfg(any(
    feature = "k8s-deployment-provider",
    all(feature = "autoscaler", feature = "container-deployment-provider")
))]
use crate::registry::WakeUpTransition;
use crate::registry::{FunctionUpdateRequest, Registry, RegistryError, UpdateResult};
use crate::resolve::ResolvedFunctionSpec;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use nanofaas_execution_runtime::resource_limits::with_limits;
use nanofaas_execution_runtime::usage::FunctionUsage;
use nanofaas_protocol::FunctionResponse;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use nanofaas_protocol::{ExecutionMode, ResourceQuantity};
use std::collections::{HashMap, hash_map::Entry};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinHandle;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
use tokio::time::Instant;

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
use crate::containerd_lifecycle::{
    ContainerdConfig, ContainerdDriver, LifecycleError, cleanup_catalog_removal,
    empty_desired_objects, supports_ordinary_dispatch,
};
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
use crate::containerd_lifecycle::{PreparedAttempt, prepare};
#[cfg(any(
    offload_one_shot,
    all(test, offload_one_shot),
    all(feature = "containerd-backend", target_os = "linux")
))]
use crate::deployment_result::ReplicaObserver;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
use crate::deployment_result::{
    CONTAINERD_BACKEND_ID, JournalPreparationFailure, JournaledLifecycle, JournaledReplicaTarget,
    JournaledScale, JournaledScaleFailure, PreparedJournal,
};
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
use crate::deployment_result::{
    DeploymentTarget, DeploymentUpdate, ManagedLifecycle, ProvisionFailure, RegistrationFailure,
};
#[cfg(all(unix, feature = "container-deployment-provider"))]
use crate::docker_lifecycle::DockerLifecycle;
#[cfg(feature = "k8s-deployment-provider")]
use crate::kubernetes_provider::KubernetesProvider;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
use crate::managed_deployment::ManagedBackend;

/// Bound on accepted-but-not-finished catalog mutations. Each pending task
/// holds one parsed command; only the task that owns the serialization lock
/// clones the registry snapshot. The bound keeps retained command memory and
/// the shutdown join set explicit.
pub(crate) const MAX_PENDING_MUTATIONS: usize = 32;

/// How many managed registrations download and start containers together. The
/// other accepted ones wait for their turn.
const MAX_STARTING_REGISTRATIONS: usize = 8;

#[derive(Debug)]
pub(crate) enum MutationError {
    Registry(RegistryError),
    NotFound,
    /// The bounded pending-admission budget is exhausted.
    Busy,
    /// The process is shutting down and accepts no new mutations.
    Closed,
    /// The save failed before the atomic rename. The old catalog and visible
    /// registry are intact.
    SaveFailed(String),
    /// The rename happened but the parent sync failed. The process fails closed.
    CommitUncertain(String),
    /// A concrete managed-provider operation failed. This is not a transport
    /// retry category; the coordinator has already applied any compensation.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    Provider,
    #[cfg(offload_one_shot)]
    ReplicaControlOwned {
        function: String,
    },
    ProviderUnavailable {
        function: String,
    },
    #[cfg(any(
        test,
        all(unix, feature = "container-deployment-provider"),
        all(feature = "containerd-backend", target_os = "linux")
    ))]
    ImageRegistryUnavailable {
        image: String,
        details: String,
    },
    #[cfg(any(test, feature = "k8s-deployment-provider"))]
    ImageValidation {
        image: String,
        error: ImageValidationError,
    },
    /// A selected provider intentionally does not implement this operation in
    /// the current increment. Reported before any durable mutation.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    Unsupported(String),
}

impl From<RegistryError> for MutationError {
    fn from(error: RegistryError) -> Self {
        Self::Registry(error)
    }
}

impl MutationError {
    fn commit_uncertain() -> Self {
        Self::CommitUncertain(
            "the function catalog commit state is uncertain; restart is required".to_string(),
        )
    }
}

enum Mutation {
    /// Boxed so a pending task carries a bounded command allocation rather than
    /// inflating every enum slot with the full resolved spec.
    Register(Box<ResolvedFunctionSpec>),
    Update {
        name: String,
        request: FunctionUpdateRequest,
    },
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    Scale {
        name: String,
        replicas: i32,
        source: ScaleSource,
        #[cfg(all(
            feature = "autoscaler",
            any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )
        ))]
        observed: Option<Box<crate::registry::AutoscaleTarget>>,
    },
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    SetResources {
        name: String,
        limits: ResourceQuantity,
    },
    #[cfg(all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    WakeUp {
        target: FunctionGeneration,
        deadline: Instant,
    },
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    RetryRestore {
        name: String,
        generation: u64,
    },
    #[cfg(offload_one_shot)]
    PrepareOneShot {
        target: FunctionGeneration,
        plan_epoch: i64,
        replicas: i32,
        window: OneShotWindow,
    },
    #[cfg(offload_one_shot)]
    PublishOneShot(Box<PreparedOneShot>),
    #[cfg(offload_one_shot)]
    ReleaseOneShot {
        target: FunctionGeneration,
        plan_epoch: i64,
    },
    Remove {
        name: String,
    },
}

enum Planned {
    Function(FunctionResponse),
    Removed(FunctionResponse),
    NoChange(FunctionResponse),
    NotFound,
}

#[derive(Debug)]
pub(crate) enum MutationOutcome {
    Function(FunctionResponse),
    /// The limits in force after a change.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    Limits(ResourceQuantity),
    Updated(UpdateResult),
    Removed(FunctionResponse),
    NotFound,
    #[cfg(offload_one_shot)]
    PreparedOneShot(PreparedOneShot),
    #[cfg(offload_one_shot)]
    PublishedOneShot,
    #[cfg(offload_one_shot)]
    ReleasedOneShot,
}

#[cfg(offload_one_shot)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PreparedOneShot {
    target: FunctionGeneration,
    epoch: u64,
    pub(crate) status: crate::deployment_result::ReplicaStatus,
}

#[cfg(offload_one_shot)]
#[derive(Clone, Copy)]
pub(crate) struct OneShotWindow {
    pub(crate) prepare_until: Instant,
    pub(crate) route_until: Instant,
    pub(crate) hold_until: Instant,
}

#[cfg(offload_one_shot)]
impl From<Instant> for OneShotWindow {
    fn from(expires_at: Instant) -> Self {
        Self {
            prepare_until: expires_at,
            route_until: expires_at,
            hold_until: expires_at,
        }
    }
}

#[cfg(offload_one_shot)]
struct OneShotTransition {
    target: FunctionGeneration,
    plan_epoch: i64,
    replicas: i32,
    epoch: u64,
    phase: OneShotPhase,
    retired_through: Option<i64>,
    window: Option<OneShotWindow>,
}

#[cfg(offload_one_shot)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum OneShotPhase {
    Applying,
    Ready(i32),
    Published,
    Releasing,
    Released,
}

#[derive(Default)]
struct CoordinatorInner {
    closed: bool,
    failed: bool,
    tasks: Vec<JoinHandle<()>>,
    /// The functions that are being registered or removed, with the registry
    /// bytes of those whose place in the catalog is taken until they end.
    owned_names: HashMap<String, Option<usize>>,
    #[cfg(offload_one_shot)]
    one_shot: std::collections::BTreeMap<String, OneShotTransition>,
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    restore_timer: Option<JoinHandle<()>>,
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
impl Drop for CoordinatorInner {
    fn drop(&mut self) {
        if let Some(timer) = &self.restore_timer {
            timer.abort();
        }
    }
}

/// Holds one name in `owned_names`.
struct OwnedName<'a> {
    coordinator: &'a CatalogCoordinator,
    name: String,
}

impl Drop for OwnedName<'_> {
    fn drop(&mut self) {
        self.coordinator.lock_inner().owned_names.remove(&self.name);
        self.coordinator.name_released.notify_waiters();
    }
}

pub(crate) struct CatalogCoordinator {
    /// `None` is the provider-enabled in-memory profile: the same owned
    /// mutation/serialization owner runs, but no durable save is attempted.
    catalog: Option<Catalog>,
    #[cfg(feature = "k8s-deployment-provider")]
    managed_provider: Option<Arc<KubernetesProvider>>,
    #[cfg(all(unix, feature = "container-deployment-provider"))]
    managed_container: Option<Arc<DockerLifecycle>>,
    /// Private feature/testing composition only: selects containerd for
    /// DEPLOYMENT registrations. No public configuration selects it.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    containerd: Option<Arc<ContainerdConfig>>,
    limits: CatalogLimits,
    registry: Arc<Mutex<Registry>>,
    max_registry_bytes: usize,
    max_lifetime: Duration,
    /// Configured resolver defaults for omitted PATCH fields. Stored resolved
    /// specs carry explicit values, so this never rewrites existing entries.
    function_defaults: FunctionDefaults,
    serial: tokio::sync::Mutex<()>,
    name_released: Notify,
    admission: Arc<Semaphore>,
    /// Closed at shutdown: who still waits has started nothing and gives up.
    starting: Semaphore,
    inner: Mutex<CoordinatorInner>,
    /// Retry retirement belongs to the owned delete transaction, not to the
    /// caller: a cancelled DELETE caller must not leave a waiting retry behind.
    invocation: Arc<InvocationShared>,
    /// Shared physical-admission authority. Capacity changes happen only after
    /// the durable save succeeds, under the registry commit mutex.
    capacity: Arc<CapacityRegistry>,
    #[cfg(test)]
    test_fault: Mutex<Option<crate::catalog::test_hooks::FaultPoint>>,
    #[cfg(test)]
    test_pause: Mutex<Option<Arc<TestPause>>>,
}

impl CatalogCoordinator {
    // The constructor wires the two shared post-commit owners explicitly; a
    // parameter struct would add a parallel abstraction for one call site.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        catalog: Option<Catalog>,
        #[cfg(feature = "k8s-deployment-provider")] managed_provider: Option<
            Arc<KubernetesProvider>,
        >,
        #[cfg(feature = "container-deployment-provider")] managed_container: Option<
            Arc<DockerLifecycle>,
        >,
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))] containerd: Option<
            Arc<ContainerdConfig>,
        >,
        limits: CatalogLimits,
        registry: Arc<Mutex<Registry>>,
        max_registry_bytes: usize,
        max_lifetime: Duration,
        function_defaults: FunctionDefaults,
        invocation: Arc<InvocationShared>,
        capacity: Arc<CapacityRegistry>,
    ) -> Arc<Self> {
        Arc::new(Self {
            catalog,
            #[cfg(feature = "k8s-deployment-provider")]
            managed_provider,
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            managed_container,
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            containerd,
            limits,
            registry,
            max_registry_bytes,
            max_lifetime,
            function_defaults,
            serial: tokio::sync::Mutex::new(()),
            name_released: Notify::new(),
            admission: Arc::new(Semaphore::new(MAX_PENDING_MUTATIONS)),
            starting: Semaphore::new(MAX_STARTING_REGISTRATIONS),
            inner: Mutex::new(CoordinatorInner::default()),
            invocation,
            capacity,
            #[cfg(test)]
            test_fault: Mutex::new(None),
            #[cfg(test)]
            test_pause: Mutex::new(None),
        })
    }

    pub(crate) async fn register(
        self: &Arc<Self>,
        spec: ResolvedFunctionSpec,
    ) -> Result<FunctionResponse, MutationError> {
        match self.submit(Mutation::Register(Box::new(spec))).await? {
            MutationOutcome::Function(response) => Ok(response),
            _ => unreachable!("a register mutation must return a function"),
        }
    }

    pub(crate) async fn update(
        self: &Arc<Self>,
        name: &str,
        request: FunctionUpdateRequest,
    ) -> Result<UpdateResult, MutationError> {
        match self
            .submit(Mutation::Update {
                name: name.to_string(),
                request,
            })
            .await?
        {
            MutationOutcome::Updated(result) => Ok(result),
            MutationOutcome::NotFound => Err(MutationError::NotFound),
            _ => unreachable!("an update mutation must return a PATCH result"),
        }
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    pub(crate) async fn scale(
        self: &Arc<Self>,
        name: &str,
        replicas: i32,
    ) -> Result<(), MutationError> {
        self.submit(Mutation::Scale {
            name: name.into(),
            replicas,
            source: ScaleSource::Explicit,
            #[cfg(all(
                feature = "autoscaler",
                any(
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                )
            ))]
            observed: None,
        })
        .await?;
        Ok(())
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    pub(crate) async fn set_resources(
        self: &Arc<Self>,
        name: &str,
        limits: ResourceQuantity,
    ) -> Result<ResourceQuantity, MutationError> {
        let outcome = self
            .submit(Mutation::SetResources {
                name: name.into(),
                limits,
            })
            .await?;
        match outcome {
            MutationOutcome::Limits(limits) => Ok(limits),
            _ => Err(MutationError::Provider),
        }
    }

    /// What the replicas of a function use, answered by `deadline`. `None` when no
    /// backend here runs them.
    pub(crate) async fn usage(
        &self,
        name: &str,
        deadline: tokio::time::Instant,
    ) -> Option<FunctionUsage> {
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Some(provider) = self.managed_backend() {
            return Some(provider.usage(name, deadline).await);
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Some(provider) = self.containerd_backend(name) {
            let entry = match self.lock_registry().replica_target(name) {
                Ok(target) => target.entry.clone(),
                Err(error) => return Some(FunctionUsage::unavailable(error.to_string())),
            };
            let objects = &entry.deployment_metadata.deployment_objects;
            return Some(
                provider
                    .usage(objects, self.limits.max_bytes, deadline)
                    .await,
            );
        }
        let _ = (name, deadline);
        None
    }

    /// The limits of a function and how many of its replicas run with them.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    pub(crate) async fn resource_status(
        &self,
        name: &str,
    ) -> Result<(ResourceQuantity, ResourceStatus), MutationError> {
        let entry = self.lock_registry().replica_target(name)?.entry.clone();
        let spec = entry.effective_spec();
        let limits = spec
            .resources
            .as_ref()
            .and_then(|resources| resources.limits.clone())
            .filter(|limits| limits.cpu.is_some() || limits.memory_mib.is_some())
            .ok_or_else(|| {
                invalid_limits(format!(
                    "Function '{name}' does not declare resources.limits"
                ))
            })?;
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Some(provider) = self.managed_backend() {
            let status = provider
                .resource_status(&spec)
                .await
                .map_err(|reason| limits_failure(name, reason))?;
            return Ok((limits, status));
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Some(provider) = self.containerd_backend(name) {
            let objects = &entry.deployment_metadata.deployment_objects;
            let status = JournaledLifecycle::resource_status(
                &provider,
                &spec,
                objects,
                self.limits.max_bytes,
            )
            .await
            .map_err(|reason| limits_failure(name, reason))?;
            return Ok((limits, status));
        }
        let _ = limits;
        Err(MutationError::ProviderUnavailable {
            function: name.to_owned(),
        })
    }

    #[cfg(all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    pub(crate) async fn autoscale(
        self: &Arc<Self>,
        observed: crate::registry::AutoscaleTarget,
        replicas: i32,
        scale_up: bool,
    ) -> Result<(), MutationError> {
        if observed
            .retry()
            .is_some_and(|expected| expected != (replicas, scale_up))
        {
            return Err(MutationError::Provider);
        }
        let source = ScaleSource::Autoscaler { scale_up };
        #[cfg(feature = "autoscaler")]
        let source = match observed.pending_wake_up() {
            Some(wake) if !wake.awaiting_ready() => ScaleSource::WakeUp(wake),
            Some(_) => return Err(MutationError::Provider),
            None if observed.starts_from_zero() && replicas > 0 => Self::new_wake_up_source()?,
            None => source,
        };
        self.submit(Mutation::Scale {
            name: observed.generation.function.clone(),
            replicas,
            source,
            observed: Some(Box::new(observed)),
        })
        .await?;
        Ok(())
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        all(feature = "autoscaler", feature = "container-deployment-provider")
    ))]
    pub(crate) fn wake_up_target(
        &self,
        target: &FunctionGeneration,
    ) -> Option<(i32, Option<WakeUpTransition>)> {
        let registry = self.lock_registry();
        let record = registry.replica_target(&target.function).ok()?;
        if record.generation != target.id {
            return None;
        }
        let desired = record.entry.deployment_metadata.desired_replicas?;
        let pending = record.pending_scale.and_then(ScaleSource::wake_up);
        #[cfg(not(feature = "autoscaler"))]
        let can_wake_from_zero = false;
        #[cfg(feature = "autoscaler")]
        let can_wake_from_zero = !record.pending_update
            && record
                .entry
                .spec
                .scaling_config
                .as_ref()
                .is_some_and(|scaling| {
                    scaling.strategy == Some(nanofaas_protocol::ScalingStrategy::Internal)
                        && scaling.min_replicas == Some(0)
                });
        (desired > 0 || can_wake_from_zero).then_some((desired, pending))
    }

    #[cfg(all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    fn new_wake_up_source() -> Result<ScaleSource, MutationError> {
        let id = crate::generation::allocate().ok_or(RegistryError::GenerationExhausted)?;
        Ok(ScaleSource::WakeUp(WakeUpTransition::Scaling(id)))
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        all(feature = "autoscaler", feature = "container-deployment-provider")
    ))]
    pub(crate) fn confirm_wake_up(
        &self,
        target: &FunctionGeneration,
        wake: WakeUpTransition,
        observation_current: impl FnOnce() -> bool,
    ) {
        let mut registry = self.lock_registry();
        if observation_current() {
            registry.confirm_wake_up(target, wake);
        }
    }

    #[cfg(all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    fn wake_up_scale_applied(desired: i32, pending: Option<WakeUpTransition>) -> bool {
        desired > 0 && pending.is_none_or(|wake| wake.awaiting_ready())
    }

    #[cfg(all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    pub(crate) async fn wake_up(
        self: &Arc<Self>,
        target: &FunctionGeneration,
        deadline: Instant,
    ) -> Result<(), MutationError> {
        let (desired, pending) = self.wake_up_target(target).ok_or(MutationError::Provider)?;
        // A caller waiting for readiness does not own another catalog mutation.
        if Self::wake_up_scale_applied(desired, pending) {
            return Ok(());
        }
        // Invocation admission already bounds these callers. They may wait for
        // a catalog permit within their own deadline, without spawning a worker.
        let permit = self
            .admission
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| MutationError::Closed)?;
        if deadline <= Instant::now() {
            return Err(MutationError::Provider);
        }
        let (desired, pending) = self.wake_up_target(target).ok_or(MutationError::Provider)?;
        if Self::wake_up_scale_applied(desired, pending) {
            return Ok(());
        }
        self.submit_with_permit(
            Mutation::WakeUp {
                target: target.clone(),
                deadline,
            },
            Some(permit),
        )
        .await?;
        Ok(())
    }

    #[cfg(offload_one_shot)]
    pub(crate) async fn prepare_one_shot(
        self: &Arc<Self>,
        target: FunctionGeneration,
        plan_epoch: i64,
        replicas: i32,
        window: OneShotWindow,
    ) -> Result<PreparedOneShot, MutationError> {
        match self
            .submit(Mutation::PrepareOneShot {
                target,
                plan_epoch,
                replicas,
                window,
            })
            .await?
        {
            MutationOutcome::PreparedOneShot(change) => Ok(change),
            _ => unreachable!("unexpected one-shot prepare outcome"),
        }
    }

    #[cfg(offload_one_shot)]
    pub(crate) async fn publish_one_shot(
        self: &Arc<Self>,
        change: PreparedOneShot,
    ) -> Result<(), MutationError> {
        match self
            .submit(Mutation::PublishOneShot(Box::new(change)))
            .await?
        {
            MutationOutcome::PublishedOneShot => Ok(()),
            _ => unreachable!("unexpected one-shot publication outcome"),
        }
    }

    #[cfg(offload_one_shot)]
    pub(crate) async fn release_one_shot(
        self: &Arc<Self>,
        target: FunctionGeneration,
        plan_epoch: i64,
    ) -> Result<(), MutationError> {
        match self
            .submit(Mutation::ReleaseOneShot { target, plan_epoch })
            .await?
        {
            MutationOutcome::ReleasedOneShot => Ok(()),
            _ => unreachable!("unexpected one-shot release outcome"),
        }
    }

    pub(crate) async fn remove(
        self: &Arc<Self>,
        name: &str,
    ) -> Result<Option<FunctionResponse>, MutationError> {
        match self
            .submit(Mutation::Remove {
                name: name.to_string(),
            })
            .await?
        {
            MutationOutcome::Removed(response) => Ok(Some(response)),
            MutationOutcome::NotFound => Ok(None),
            _ => unreachable!("a remove mutation cannot return a function"),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, CoordinatorInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The containerd provider, when it owns the function.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    fn containerd_backend(&self, name: &str) -> Option<ContainerdDriver<'_>> {
        let config = self.containerd.as_deref()?;
        (self.lock_registry().deployment_backend(name) == Some(CONTAINERD_BACKEND_ID)).then_some(
            ContainerdDriver {
                config,
                admission: self.invocation.containerd_admission.as_ref(),
            },
        )
    }

    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub(crate) async fn containerd_replica_counts(
        &self,
        name: &str,
        generation: u64,
    ) -> Result<(i32, i32), MutationError> {
        let config = self.containerd.as_ref().ok_or(MutationError::Provider)?;
        let admission = self
            .invocation
            .containerd_admission
            .as_ref()
            .ok_or(MutationError::Provider)?;
        let observed_target = {
            let registry = self.lock_registry();
            let record = registry.replica_target(name)?;
            if record.generation != generation
                || record.response.deployment_backend.as_deref() != Some(CONTAINERD_BACKEND_ID)
            {
                return Err(MutationError::Provider);
            }
            record.entry.deployment_metadata.clone()
        };
        let provider = ContainerdDriver {
            config,
            admission: Some(admission),
        };
        let observed = provider
            .observe_replicas(JournaledReplicaTarget {
                function: name,
                objects: &observed_target.deployment_objects,
                max_bytes: self.limits.max_bytes,
            })
            .await
            .map_err(|_| MutationError::Provider)?;
        if self.is_failed() {
            return Err(MutationError::commit_uncertain());
        }
        let unchanged = {
            let registry = self.lock_registry();
            let record = registry.replica_target(name)?;
            record.generation == generation && record.entry.deployment_metadata == observed_target
        };
        if !unchanged {
            return Err(MutationError::Provider);
        }
        let status = provider
            .confirm_replica_status(name, observed)
            .ok_or(MutationError::Provider)?;
        Ok((status.desired_replicas, status.ready_replicas))
    }

    fn lock_registry(&self) -> MutexGuard<'_, Registry> {
        self.registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.lock_inner().failed
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    pub(crate) fn start_restore_retries(
        self: &Arc<Self>,
        mut pending: Vec<(String, u64)>,
        interval: Duration,
    ) {
        if pending.is_empty() {
            return;
        }
        let owner = Arc::downgrade(self);
        self.lock_inner().restore_timer = Some(tokio::spawn(async move {
            while !pending.is_empty() {
                tokio::time::sleep(interval).await;
                let Some(owner) = owner.upgrade() else { return };
                let mut next = Vec::new();
                for (name, generation) in pending {
                    match owner
                        .submit(Mutation::RetryRestore {
                            name: name.clone(),
                            generation,
                        })
                        .await
                    {
                        Ok(_) => {}
                        Err(MutationError::Closed | MutationError::CommitUncertain(_)) => return,
                        Err(_) => next.push((name, generation)),
                    }
                }
                pending = next;
            }
        }));
    }

    pub(crate) fn begin_shutdown(&self) {
        let mut inner = self.lock_inner();
        inner.closed = true;
        self.starting.close();
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Some(timer) = &inner.restore_timer {
            timer.abort();
        }
    }

    /// Stops accepting mutations and joins every accepted owned task. Returns
    /// an error if a task panicked; all tasks are still joined first.
    pub(crate) async fn join(&self) -> Result<(), String> {
        self.begin_shutdown();
        // Every accepted task owns one permit. Draining all of them also fences
        // a second shutdown caller if the first join future was cancelled.
        let _drained = self
            .admission
            .acquire_many(MAX_PENDING_MUTATIONS as u32)
            .await
            .expect("mutation semaphore is never closed");
        let tasks = std::mem::take(&mut self.lock_inner().tasks);
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        let timer = self.lock_inner().restore_timer.take();
        let mut failure = None;
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Some(timer) = timer
            && let Err(error) = timer.await
            && !error.is_cancelled()
        {
            failure = Some(format!("restore timer failed: {error}"));
        }
        for handle in tasks {
            if let Err(error) = handle.await
                && failure.is_none()
            {
                failure = Some(format!("catalog mutation task failed: {error}"));
            }
        }
        #[cfg(feature = "k8s-deployment-provider")]
        if let Some(provider) = &self.managed_provider {
            provider.shutdown().await;
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn submit(
        self: &Arc<Self>,
        mutation: Mutation,
    ) -> Result<MutationOutcome, MutationError> {
        self.submit_with_permit(mutation, None).await
    }

    async fn submit_with_permit(
        self: &Arc<Self>,
        mutation: Mutation,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Result<MutationOutcome, MutationError> {
        let (sender, receiver) = oneshot::channel();
        {
            let mut inner = self.lock_inner();
            if inner.failed {
                return Err(MutationError::commit_uncertain());
            }
            if inner.closed {
                return Err(MutationError::Closed);
            }
            let permit = match permit {
                Some(permit) => permit,
                None => self
                    .admission
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| MutationError::Busy)?,
            };
            // Reap completed owned tasks on the mutation path itself. The
            // admission semaphore already bounds live tasks; this keeps the
            // shutdown join set from retaining one handle per completed
            // mutation. Observation helpers must not perform this cleanup.
            inner.tasks.retain(|handle| !handle.is_finished());
            let coordinator = Arc::clone(self);
            let handle = tokio::spawn(async move {
                let result = coordinator.run_mutation(mutation).await;
                let _ = sender.send(result);
                drop(permit);
            });
            inner.tasks.push(handle);
        }
        receiver.await.unwrap_or(Err(MutationError::Closed))
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    fn managed_backend(&self) -> Option<impl ManagedLifecycle + '_> {
        #[cfg(feature = "k8s-deployment-provider")]
        if let Some(provider) = self.managed_provider.as_deref() {
            return Some(ManagedBackend::Kubernetes(provider));
        }

        #[cfg(all(unix, feature = "container-deployment-provider"))]
        let docker = self
            .managed_container
            .as_deref()
            .map(ManagedBackend::Docker);
        #[cfg(not(all(unix, feature = "container-deployment-provider")))]
        let docker = None;
        docker
    }

    async fn own_name(&self, name: &str) -> OwnedName<'_> {
        loop {
            let released = self.name_released.notified();
            if let Entry::Vacant(free) = self.lock_inner().owned_names.entry(name.to_owned()) {
                free.insert(None);
                return OwnedName {
                    coordinator: self,
                    name: name.to_owned(),
                };
            }
            released.await;
        }
    }

    /// Takes the place of an owned name that the registry does not show yet, or
    /// does not show any more. The caller holds the registry lock.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    fn take_place(&self, name: &str, bytes: usize) {
        self.lock_inner()
            .owned_names
            .insert(name.to_owned(), Some(bytes));
    }

    /// The functions and the bytes `registry` may hold when `name` changes: the
    /// places taken by the other functions are not free.
    fn room_for(&self, name: &str, registry: &Registry) -> (usize, usize) {
        let mut functions = self.limits.max_functions;
        let mut bytes = self.max_registry_bytes;
        for (owned, place) in &self.lock_inner().owned_names {
            if let Some(taken) = place
                && owned != name
                && registry.generation(owned).is_none()
            {
                functions = functions.saturating_sub(1);
                bytes = bytes.saturating_sub(*taken);
            }
        }
        (functions, bytes)
    }

    /// The turn of a registration that is about to download and start something.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        all(feature = "containerd-backend", target_os = "linux")
    ))]
    async fn starting_turn(&self) -> Result<tokio::sync::SemaphorePermit<'_>, MutationError> {
        let turn = self.starting.acquire().await;
        let turn = turn.map_err(|_| MutationError::Closed)?;
        if self.is_failed() {
            return Err(MutationError::commit_uncertain());
        }
        Ok(turn)
    }

    /// The mutation that may commit, unless a commit of unknown outcome stopped them all.
    async fn serial_mutation(&self) -> Result<tokio::sync::MutexGuard<'_, ()>, MutationError> {
        let serial = self.serial.lock().await;
        if self.is_failed() {
            return Err(MutationError::commit_uncertain());
        }
        Ok(serial)
    }

    async fn run_mutation(&self, mutation: Mutation) -> Result<MutationOutcome, MutationError> {
        // Taken before the serial lock, never while holding it.
        let _name = match &mutation {
            Mutation::Register(spec) => Some(self.own_name(&spec.name).await),
            Mutation::Remove { name } => Some(self.own_name(name).await),
            _ => None,
        };
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Mutation::Register(spec) = &mutation
            && spec.execution_mode == ExecutionMode::Deployment
            && let Some(config) = self.containerd.as_ref()
        {
            return Box::pin(self.run_containerd_register(spec, config)).await;
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Mutation::Register(spec) = &mutation
            && spec.execution_mode == ExecutionMode::Deployment
            && let Some(provider) = self.managed_backend()
        {
            return Box::pin(self.run_managed_register(spec, provider)).await;
        }
        let _serial = self.serial_mutation().await?;
        #[cfg(offload_one_shot)]
        {
            // Evict records for retired generations before admitting another transition.
            let registry = self.lock_registry();
            let mut inner = self.lock_inner();
            inner
                .one_shot
                .retain(|name, phase| registry.generation(name) == Some(phase.target.id));
            let affected = match &mutation {
                // A lease holder planned its replicas on the capacity they
                // have with the current limits.
                Mutation::Update { name, .. } | Mutation::SetResources { name, .. } => {
                    Some((name, true))
                }
                Mutation::Scale { name, source, .. } => {
                    Some((name, *source == ScaleSource::Explicit))
                }
                _ => None,
            };
            if let Some((name, explicit)) = affected
                && inner
                    .one_shot
                    .get(name)
                    .is_some_and(|phase| phase.phase != OneShotPhase::Released)
            {
                return Err(if explicit {
                    MutationError::ReplicaControlOwned {
                        function: name.clone(),
                    }
                } else {
                    MutationError::Provider
                });
            }
        }
        #[cfg(offload_one_shot)]
        match &mutation {
            Mutation::PrepareOneShot {
                target,
                plan_epoch,
                replicas,
                window,
            } => {
                return self
                    .run_prepare_one_shot(target, *plan_epoch, *replicas, *window)
                    .await;
            }
            Mutation::PublishOneShot(change) => return self.run_publish_one_shot(change),
            Mutation::ReleaseOneShot { target, plan_epoch } => {
                return self.run_release_one_shot(target, *plan_epoch).await;
            }
            _ => {}
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend",
        ))]
        if let Mutation::SetResources { name, limits } = &mutation {
            // Kept out of the future of every other mutation, like a scale.
            return Box::pin(self.run_resources(name, limits)).await;
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend",
        ))]
        if let Mutation::Scale {
            name,
            replicas,
            source,
            #[cfg(all(
                feature = "autoscaler",
                any(
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                )
            ))]
            observed,
        } = &mutation
        {
            #[cfg(all(
                feature = "autoscaler",
                any(
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                )
            ))]
            if let Some(observed) = observed
                && !observed.matches(self.lock_registry().replica_target(name)?)
            {
                return Err(MutationError::Provider);
            }
            #[cfg(all(
                feature = "autoscaler",
                any(
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                )
            ))]
            let _idle_pause = if *replicas == 0
                && let Some(observed) = observed
            {
                let pause = self
                    .capacity
                    .try_pause_idle(&observed.generation)
                    .ok_or(MutationError::Provider)?;
                // Dispatch leases cannot start after the pause. Recheck logical
                // reservations for work already accepted into the execution store.
                if self.invocation.has_pending_work(name) {
                    return Err(MutationError::Provider);
                }
                Some(pause)
            } else {
                None
            };
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            if let Some(config) = self.containerd.as_ref()
                && self.lock_registry().deployment_backend(name) == Some(CONTAINERD_BACKEND_ID)
            {
                // Keep the larger provider-only future out of other mutations.
                return Box::pin(self.run_containerd_scale(
                    name,
                    *replicas,
                    *source,
                    config.as_ref(),
                ))
                .await
                .map(MutationOutcome::Function);
            }
            #[cfg(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            return self.run_scale(name, *replicas, *source, None).await;
            #[cfg(not(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )))]
            return Err(MutationError::Unsupported(
                "no managed provider is available for scaling".into(),
            ));
        }
        #[cfg(all(
            feature = "autoscaler",
            any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )
        ))]
        if let Mutation::WakeUp { target, deadline } = &mutation {
            let (desired, pending) = self.wake_up_target(target).ok_or(MutationError::Provider)?;
            if Self::wake_up_scale_applied(desired, pending) {
                let response = self
                    .lock_registry()
                    .replica_target(&target.function)?
                    .response
                    .clone();
                return Ok(MutationOutcome::Function(response));
            }
            #[cfg(offload_one_shot)]
            if self
                .lock_inner()
                .one_shot
                .get(&target.function)
                .is_some_and(|phase| phase.phase != OneShotPhase::Released)
            {
                return Err(MutationError::Provider);
            }
            let source = match pending {
                Some(wake) => ScaleSource::WakeUp(wake),
                None => Self::new_wake_up_source()?,
            };
            return self
                .run_scale(&target.function, desired.max(1), source, Some(*deadline))
                .await;
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Mutation::RetryRestore { name, generation } = &mutation {
            return self.retry_restore(name, *generation).await;
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Mutation::Remove { name } = &mutation
            && let Some(config) = self.containerd.as_ref()
        {
            let owned =
                self.lock_registry().deployment_backend(name) == Some(CONTAINERD_BACKEND_ID);
            if owned {
                return self.run_containerd_remove(name, config).await;
            }
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Some(provider) = self.managed_backend() {
            match mutation {
                Mutation::Update { ref name, request }
                    if self.lock_registry().deployment_backend(name)
                        == Some(provider.backend_id()) =>
                {
                    return self.run_managed_update(name, request, provider).await;
                }
                Mutation::Remove { ref name }
                    if self.lock_registry().deployment_backend(name)
                        == Some(provider.backend_id()) =>
                {
                    return self.run_managed_remove(name, provider).await;
                }
                _ => {}
            }
        }

        // Retry retirement is part of the owned delete transaction. Capture the
        // name before the mutation is consumed so a dropped caller cannot skip
        // it after the durable and visible commit.
        let removal_name = match &mutation {
            #[cfg(offload_one_shot)]
            Mutation::PrepareOneShot { .. }
            | Mutation::PublishOneShot(_)
            | Mutation::ReleaseOneShot { .. } => {
                unreachable!("handled under the serial lock")
            }
            #[cfg(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider",
                feature = "containerd-backend",
            ))]
            Mutation::Scale { .. } | Mutation::SetResources { .. } => {
                unreachable!("handled under the serial lock")
            }
            #[cfg(all(
                feature = "autoscaler",
                any(
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                )
            ))]
            Mutation::WakeUp { .. } => unreachable!("handled under the serial lock"),
            #[cfg(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            Mutation::RetryRestore { .. } => unreachable!("handled under the serial lock"),
            Mutation::Remove { name } => Some(name.clone()),
            Mutation::Register(_) | Mutation::Update { .. } => None,
        };

        // Snapshot construction happens under the registry lock and is released
        // before any filesystem work. The serialization mutex keeps this
        // snapshot coherent with the later visible commit.
        let is_update = matches!(&mutation, Mutation::Update { .. });
        let (mut candidate, planned, function_generation, removed_generation) = {
            let registry = self.lock_registry();
            let mut candidate = registry.clone();
            let planned = match mutation {
                #[cfg(offload_one_shot)]
                Mutation::PrepareOneShot { .. }
                | Mutation::PublishOneShot(_)
                | Mutation::ReleaseOneShot { .. } => {
                    unreachable!("handled under the serial lock")
                }
                Mutation::Register(spec) => {
                    let (functions, bytes) = self.room_for(&spec.name, &registry);
                    Planned::Function(candidate.register(*spec, functions, bytes)?)
                }
                Mutation::Update { name, request } => {
                    let (_, bytes) = self.room_for(&name, &registry);
                    let UpdateResult { response, changed } = candidate.update(
                        &name,
                        &request,
                        self.function_defaults,
                        self.max_lifetime,
                        bytes,
                    )?;
                    let pending = candidate.pending_update(&name) == Some(true);
                    if changed || pending {
                        Planned::Function(response)
                    } else {
                        Planned::NoChange(response)
                    }
                }
                #[cfg(any(
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider",
                    feature = "containerd-backend",
                ))]
                Mutation::Scale { .. } | Mutation::SetResources { .. } => {
                    unreachable!("handled under the serial lock")
                }
                #[cfg(all(
                    feature = "autoscaler",
                    any(
                        feature = "k8s-deployment-provider",
                        feature = "container-deployment-provider"
                    )
                ))]
                Mutation::WakeUp { .. } => unreachable!("handled under the serial lock"),
                #[cfg(any(
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                ))]
                Mutation::RetryRestore { .. } => unreachable!("handled under the serial lock"),
                Mutation::Remove { name } => match candidate.remove(&name)? {
                    Some(response) => Planned::Removed(response),
                    None => Planned::NotFound,
                },
            };
            let function_generation = match &planned {
                Planned::Function(response) => candidate.generation(&response.name),
                _ => None,
            };
            let removed_generation = match &planned {
                Planned::Removed(_) => removal_name
                    .as_deref()
                    .and_then(|name| registry.generation(name)),
                _ => None,
            };
            (candidate, planned, function_generation, removed_generation)
        };

        match planned {
            Planned::NoChange(response) => {
                return Ok(MutationOutcome::Updated(UpdateResult {
                    response,
                    changed: false,
                }));
            }
            Planned::NotFound => return Ok(MutationOutcome::NotFound),
            Planned::Function(_) | Planned::Removed(_) => {}
        }

        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        let template_update = if let Planned::Function(response) = &planned
            && is_update
            && candidate.deployment_backend(&response.name) == Some(CONTAINERD_BACKEND_ID)
            && candidate.pending_update(&response.name) == Some(true)
        {
            let config = self.containerd.as_deref().ok_or(MutationError::Provider)?;
            let entry = candidate
                .recovery_entry(&response.name)
                .ok_or(MutationError::NotFound)?;
            let replicas = entry.deployment_metadata.desired_replicas.unwrap_or(1);
            // Resolve before touching a running replica or committing an unusable image.
            let provider = ContainerdDriver {
                config,
                admission: self.invocation.containerd_admission.as_ref(),
            };
            let desired = u32::try_from(replicas)
                .ok()
                .and_then(std::num::NonZeroU32::new)
                .ok_or(MutationError::Provider)?;
            provider
                .prepare(&response.image, desired, self.limits.max_bytes)
                .await
                .map_err(|failure| map_preparation_failure(&response.image, failure))?;
            Some((config, replicas))
        } else {
            None
        };
        let entries = candidate.catalog_entries();
        self.save_optional(entries).await?;

        // Visible commit is atomic under the registry lock and happens only
        // after the durable publication succeeded. Capacity install/retire is
        // quiet here; the candidate identity is updated if a live standalone
        // entry was adopted, before the visible swap.
        let mut opened = false;
        let mut opened_name = None;
        {
            let mut registry = self.lock_registry();
            match &planned {
                Planned::Function(response) => {
                    let id = function_generation.expect("committed function identity");
                    let candidate_generation = FunctionGeneration::new(&response.name, id)
                        .expect("validated generation is positive and nonblank");
                    let (chosen, did_open) = self.capacity.install_generation(
                        &response.name,
                        candidate_generation,
                        response.concurrency,
                        response.queue_size,
                    );
                    candidate.set_generation(&response.name, chosen.id);
                    opened = did_open;
                    opened_name = Some(response.name.clone());
                }
                Planned::Removed(_) => {
                    if let (Some(name), Some(id)) = (removal_name.as_deref(), removed_generation) {
                        let generation = FunctionGeneration::new(name, id)
                            .expect("removed generation is positive and nonblank");
                        self.capacity.retire_generation(&generation);
                    }
                }
                Planned::NoChange(_) | Planned::NotFound => {}
            }
            *registry = candidate;
        }

        // Accepted post-commit effects belong to this owned serial transaction,
        // so a cancelled caller cannot skip them and concurrent durable
        // mutations cannot reorder them. Java's registration listeners run
        // before the durable commit with rollback; the accepted Rust
        // architecture intentionally applies pool effects only after the
        // visible/durable commit. This is not identical callback timing.
        match &planned {
            Planned::Function(response) => {
                self.invocation
                    .pool()
                    .set_reference(&response.name, response.endpoint_url.as_deref());
            }
            Planned::Removed(_) => {
                if let Some(name) = removal_name.as_deref() {
                    self.invocation.pool().remove_reference(name);
                }
            }
            Planned::NoChange(_) | Planned::NotFound => {}
        }

        if let Some(name) = removal_name {
            // The registry generation is already gone, so a retry can no
            // longer attach; retiring the waiting job releases its retained
            // input and retry reservation now. The capacity-backed gate takes
            // no registry lock, and this remains outside the registry lock.
            self.invocation.retire_function(&name);
        }

        let outcome = match planned {
            Planned::Function(response) if is_update => {
                #[cfg(not(all(feature = "containerd-backend", target_os = "linux")))]
                let result = Ok(response);
                #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
                let result = if let Some((config, replicas)) = template_update {
                    Box::pin(self.run_containerd_scale(
                        &response.name,
                        replicas,
                        ScaleSource::Explicit,
                        config,
                    ))
                    .await
                    .map_err(|error| match error {
                        MutationError::Provider
                        | MutationError::Registry(RegistryError::ManagedUnavailable { .. }) => {
                            RegistryError::Pending {
                                name: response.name.clone(),
                                reason: "retry the deployment PATCH".into(),
                            }
                            .into()
                        }
                        other => other,
                    })
                } else {
                    Ok(response)
                };
                result.map(|response| {
                    MutationOutcome::Updated(UpdateResult {
                        response,
                        changed: true,
                    })
                })
            }
            Planned::Function(response) => Ok(MutationOutcome::Function(response)),
            Planned::Removed(response) => Ok(MutationOutcome::Removed(response)),
            Planned::NoChange(_) | Planned::NotFound => {
                unreachable!("no-op and missing outcomes never reach the save path")
            }
        };

        // Deferred listener notification: no registry, invocation or catalog
        // transaction lock is held, so a listener may re-enter the coordinator.
        drop(_serial);
        if opened && let Some(name) = opened_name {
            self.capacity.notify_capacity_available(&name);
        }
        outcome
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    async fn run_resources(
        &self,
        name: &str,
        changed: &ResourceQuantity,
    ) -> Result<MutationOutcome, MutationError> {
        let mut entry = self.lock_registry().replica_target(name)?.entry.clone();
        // Validated on the declared resources, and in the form they keep it.
        let valid = with_limits(entry.spec.resources.as_ref(), changed)
            .map_err(invalid_limits)?
            .limits
            .expect("the limits just set");
        let metadata = &mut entry.deployment_metadata;
        let before = metadata.desired_limits();
        if changed.cpu.is_some() {
            metadata.desired_cpu = valid.cpu;
        }
        if changed.memory_mib.is_some() {
            metadata.desired_memory_mib = valid.memory_mib;
        }
        let dirty = metadata.desired_limits() != before;
        let spec = entry.effective_spec().into_owned();
        let limits = spec
            .resources
            .as_ref()
            .and_then(|resources| resources.limits.clone())
            .expect("the limits just set");
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Some(provider) = self.managed_backend() {
            provider
                .validate_limits(&spec, &limits)
                .await
                .map_err(|refusal| {
                    use crate::deployment_result::LimitsRefused;
                    match refusal {
                        LimitsRefused::Invalid(message) => invalid_limits(message),
                        LimitsRefused::Unavailable(reason) => limits_failure(name, reason),
                    }
                })?;
            self.save_limits(name, &entry, dirty).await?;
            provider
                .set_resources(&spec)
                .await
                .map_err(|reason| limits_failure(name, reason))?;
            return Ok(MutationOutcome::Limits(limits));
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Some(provider) = self.containerd_backend(name) {
            JournaledLifecycle::validate_limits(&provider, &limits).map_err(invalid_limits)?;
            self.save_limits(name, &entry, dirty).await?;
            JournaledLifecycle::set_resources(
                &provider,
                &spec,
                &entry.deployment_metadata.deployment_objects,
                self.limits.max_bytes,
            )
            .await
            .map_err(|reason| limits_failure(name, reason))?;
            return Ok(MutationOutcome::Limits(limits));
        }
        let _ = (dirty, limits);
        Err(MutationError::ProviderUnavailable {
            function: name.to_owned(),
        })
    }

    /// Durable first, like the replica target. The caller applies the limits
    /// even when nothing changed: repeating a request is how a failed
    /// application is retried.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    async fn save_limits(
        &self,
        name: &str,
        entry: &CatalogEntry,
        dirty: bool,
    ) -> Result<(), MutationError> {
        if !dirty {
            return Ok(());
        }
        let mut entries = self.lock_registry().catalog_entries();
        let DeploymentMetadata {
            desired_cpu,
            desired_memory_mib,
            ..
        } = &entry.deployment_metadata;
        let saved = &mut entries
            .iter_mut()
            .find(|entry| entry.spec.name.as_deref() == Some(name))
            .expect("validated function in catalog snapshot")
            .deployment_metadata;
        saved.desired_cpu.clone_from(desired_cpu);
        saved.desired_memory_mib = *desired_memory_mib;
        self.save_optional(entries).await?;
        self.lock_registry()
            .stage_limits(name, desired_cpu.clone(), *desired_memory_mib);
        Ok(())
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    async fn run_scale(
        &self,
        name: &str,
        replicas: i32,
        source: ScaleSource,
        expires_at: Option<Instant>,
    ) -> Result<MutationOutcome, MutationError> {
        let provider = self.managed_backend().ok_or_else(|| {
            MutationError::Unsupported("no managed provider is available for scaling".into())
        })?;
        let (response, snapshot, spec, _generation_id) = {
            let registry = self.lock_registry();
            let record = registry.replica_target(name)?;
            let response = record.response.clone();
            let changed = record.entry.deployment_metadata.desired_replicas != Some(replicas);
            if !changed && record.pending_scale.is_none() {
                return Ok(MutationOutcome::Function(response));
            }
            let snapshot = (changed && self.catalog.is_some()).then(|| registry.catalog_entries());
            (
                response,
                snapshot,
                record.entry.effective_spec().into_owned(),
                record.generation,
            )
        };
        #[cfg(feature = "autoscaler")]
        let generation = matches!(
            source,
            ScaleSource::WakeUp(_) | ScaleSource::Autoscaler { scale_up: false }
        )
        .then(|| {
            FunctionGeneration::new(name, _generation_id).expect("registered function generation")
        });
        #[cfg(feature = "autoscaler")]
        let _tracked = generation
            .as_ref()
            .and_then(|generation| self.capacity.track_wake_up_mutation(generation));
        if expires_at.is_some_and(|deadline| deadline <= Instant::now()) {
            return Err(MutationError::Provider);
        }
        if let Some(mut entries) = snapshot {
            let entry = entries
                .iter_mut()
                .find(|entry| entry.spec.name.as_deref() == Some(name))
                .expect("validated function in catalog snapshot");
            entry.deployment_metadata.desired_replicas = Some(replicas);
            self.save_optional(entries).await?;
        }
        self.lock_registry().stage_scale(name, replicas, source);
        if expires_at.is_some_and(|deadline| deadline <= Instant::now()) {
            return Err(MutationError::Provider);
        }
        provider
            .set_replicas(&spec, replicas)
            .await
            .map_err(|_| MutationError::Provider)?;
        self.lock_registry().complete_scale(name);
        Ok(MutationOutcome::Function(response))
    }

    #[cfg(offload_one_shot)]
    async fn run_prepare_one_shot(
        &self,
        target: &FunctionGeneration,
        plan_epoch: i64,
        replicas: i32,
        mut window: OneShotWindow,
    ) -> Result<MutationOutcome, MutationError> {
        let provider = self
            .managed_container
            .as_ref()
            .ok_or(MutationError::Provider)?;
        let name = &target.function;
        {
            let registry = self.lock_registry();
            let record = registry.replica_target(name)?;
            if record.generation != target.id
                || record.pending_update
                || record.response.deployment_backend.as_deref() != Some(provider.backend_id())
                || !DockerLifecycle::has_one_shot_profile(&record.entry.spec)
                || !(0..=record.response.concurrency).contains(&replicas)
            {
                return Err(MutationError::Provider);
            }
        }
        let now = Instant::now();
        if plan_epoch < 0
            || window.prepare_until <= now
            || window.prepare_until > window.route_until
            || window.route_until > window.hold_until
        {
            return Err(MutationError::Provider);
        }
        let (retired_through, recover) = {
            let inner = self.lock_inner();
            if let Some(phase) = inner.one_shot.get(name) {
                let published = phase.phase == OneShotPhase::Published;
                if phase.plan_epoch > plan_epoch
                    || (phase.plan_epoch < plan_epoch
                        && phase
                            .retired_through
                            .is_some_and(|epoch| plan_epoch <= epoch))
                    || phase.phase == OneShotPhase::Releasing
                    || (!published
                        && phase
                            .window
                            .is_some_and(|previous| previous.prepare_until <= now))
                    || (phase.plan_epoch == plan_epoch
                        && (phase.replicas != replicas
                            || matches!(
                                phase.phase,
                                OneShotPhase::Published | OneShotPhase::Released
                            )))
                {
                    return Err(MutationError::Provider);
                }
                if let Some(previous) = phase.window.filter(|_| phase.plan_epoch == plan_epoch) {
                    window.prepare_until = window.prepare_until.min(previous.prepare_until);
                    window.route_until = window.route_until.min(previous.route_until);
                    window.hold_until = window.hold_until.min(previous.hold_until);
                }
                (
                    phase.retired_through,
                    published
                        && phase
                            .window
                            .is_some_and(|previous| previous.hold_until <= now),
                )
            } else {
                (None, false)
            }
        };
        if recover {
            // While recovery is incomplete the previous, expired owner still
            // fences ordinary scaling and can be drained again on retry.
            self.drain_one_shot(target, provider, Some(window.prepare_until))
                .await?;
            if window.prepare_until <= Instant::now() {
                return Err(MutationError::Provider);
            }
        }
        let epoch = crate::generation::allocate().ok_or(MutationError::Provider)?;
        if !self.capacity.set_replica_dispatch_paused(target, true) {
            return Err(MutationError::Provider);
        }
        self.lock_inner().one_shot.insert(
            name.clone(),
            OneShotTransition {
                target: target.clone(),
                plan_epoch,
                replicas,
                epoch,
                phase: OneShotPhase::Applying,
                retired_through,
                window: Some(window),
            },
        );
        provider
            .pause_one_shot_admission(name)
            .ok_or(MutationError::Provider)?;
        let status = self
            .apply_physical_scale(provider, name, replicas, Some(window.prepare_until))
            .await?;
        if window.prepare_until <= Instant::now() {
            return Err(MutationError::Provider);
        }
        self.lock_inner()
            .one_shot
            .get_mut(name)
            .expect("serial transition")
            .phase = OneShotPhase::Ready(status.ready_replicas);
        Ok(MutationOutcome::PreparedOneShot(PreparedOneShot {
            target: target.clone(),
            epoch,
            status,
        }))
    }

    #[cfg(offload_one_shot)]
    async fn apply_physical_scale(
        &self,
        provider: &DockerLifecycle,
        name: &str,
        replicas: i32,
        expires_at: Option<Instant>,
    ) -> Result<crate::deployment_result::ReplicaStatus, MutationError> {
        self.run_scale(name, replicas, ScaleSource::Explicit, expires_at)
            .await?;
        // Resize supersedes the earlier pause capability. The logical queue
        // remains paused while the new physical membership is observed.
        let token = provider
            .pause_one_shot_admission(name)
            .ok_or(MutationError::Provider)?;
        if !provider.resume_one_shot_retained(name, &token, expires_at, expires_at) {
            return Err(MutationError::Provider);
        }
        provider
            .observe_replicas((name, replicas))
            .await
            .map_err(|_| MutationError::Provider)
    }

    #[cfg(offload_one_shot)]
    fn run_publish_one_shot(
        &self,
        change: &PreparedOneShot,
    ) -> Result<MutationOutcome, MutationError> {
        let name = &change.target.function;
        let (phase, window) = self
            .lock_inner()
            .one_shot
            .get(name)
            .filter(|phase| phase.target == change.target && phase.epoch == change.epoch)
            .and_then(|phase| Some((phase.phase, phase.window?)))
            .ok_or(MutationError::Provider)?;
        let registered = {
            let registry = self.lock_registry();
            let record = registry.replica_target(name)?;
            record.generation == change.target.id
                && !record.pending_update
                && record.pending_scale.is_none()
                && record
                    .entry
                    .deployment_metadata
                    .desired_replicas
                    .unwrap_or(1)
                    == change.status.desired_replicas
                && (0..=record.response.concurrency).contains(&change.status.ready_replicas)
        };
        if !registered || window.prepare_until <= Instant::now() {
            return Err(MutationError::Provider);
        }
        // The serialized mutation may have succeeded after its waiter was
        // cancelled. Replaying the same capability must not reopen admission.
        if phase == OneShotPhase::Published {
            return Ok(MutationOutcome::PublishedOneShot);
        }
        if phase != OneShotPhase::Ready(change.status.ready_replicas) {
            return Err(MutationError::Provider);
        }
        let held_provider = if window.route_until > window.prepare_until {
            let provider = self
                .managed_container
                .as_ref()
                .ok_or(MutationError::Provider)?;
            let token = provider
                .pause_one_shot_admission(name)
                .ok_or(MutationError::Provider)?;
            if !provider.resume_one_shot_retained(
                name,
                &token,
                Some(window.prepare_until),
                Some(window.route_until),
            ) {
                return Err(MutationError::Provider);
            }
            Some(provider)
        } else {
            None
        };
        if !self.capacity.publish_replica_capacity(
            &change.target,
            change.status.ready_replicas,
            Some(window.prepare_until),
            Some(window.route_until),
        ) {
            if let Some(provider) = held_provider {
                let _ = provider.pause_one_shot_admission(name);
            }
            return Err(MutationError::Provider);
        }
        // Consume this publication capability. The ownership record remains
        // until a later epoch or retirement.
        self.lock_inner()
            .one_shot
            .get_mut(name)
            .expect("serial transition")
            .phase = OneShotPhase::Published;
        Ok(MutationOutcome::PublishedOneShot)
    }

    #[cfg(offload_one_shot)]
    async fn run_release_one_shot(
        &self,
        target: &FunctionGeneration,
        plan_epoch: i64,
    ) -> Result<MutationOutcome, MutationError> {
        let name = &target.function;
        if plan_epoch < 0 {
            return Err(MutationError::Provider);
        }
        let configured = {
            let registry = self.lock_registry();
            if registry.generation(name) != Some(target.id) {
                return Ok(MutationOutcome::ReleasedOneShot);
            }
            let record = registry.replica_target(name)?;
            if !DockerLifecycle::has_one_shot_profile(&record.entry.spec) {
                return Err(MutationError::Provider);
            }
            record.response.concurrency
        };
        {
            let mut inner = self.lock_inner();
            // Retirement can run ahead of an accepted prepare whose caller was
            // cancelled. Record its fence without disturbing a different owner.
            let transition =
                inner
                    .one_shot
                    .entry(name.clone())
                    .or_insert_with(|| OneShotTransition {
                        target: target.clone(),
                        plan_epoch,
                        replicas: 0,
                        epoch: 0,
                        phase: OneShotPhase::Released,
                        retired_through: None,
                        window: None,
                    });
            transition.retired_through = transition.retired_through.max(Some(plan_epoch));
            if transition.plan_epoch != plan_epoch || transition.phase == OneShotPhase::Released {
                return Ok(MutationOutcome::ReleasedOneShot);
            }
            transition.phase = OneShotPhase::Releasing;
        }
        let provider = self
            .managed_container
            .as_ref()
            .ok_or(MutationError::Provider)?;
        self.drain_one_shot(target, provider, None).await?;
        if !self
            .capacity
            .publish_replica_capacity(target, configured, None, None)
        {
            return Err(MutationError::Provider);
        }
        // Keep only the epoch high-water mark so a late prepare cannot
        // reacquire a released epoch, while normal scaling is allowed again.
        let mut inner = self.lock_inner();
        let transition = inner.one_shot.get_mut(name).expect("serial transition");
        transition.phase = OneShotPhase::Released;
        transition.window = None;
        Ok(MutationOutcome::ReleasedOneShot)
    }

    #[cfg(offload_one_shot)]
    async fn drain_one_shot(
        &self,
        target: &FunctionGeneration,
        provider: &DockerLifecycle,
        expires_at: Option<Instant>,
    ) -> Result<(), MutationError> {
        let name = &target.function;
        if !self.capacity.set_replica_dispatch_paused(target, true) {
            return Err(MutationError::Provider);
        }
        provider
            .pause_one_shot_admission(name)
            .ok_or(MutationError::Provider)?;
        let pending_update = self.lock_registry().replica_target(name)?.pending_update;
        if pending_update
            || self
                .capacity
                .generation_state(target)
                .is_none_or(|state| state.in_flight != 0)
        {
            return Err(MutationError::Provider);
        }
        let status = self
            .apply_physical_scale(provider, name, 0, expires_at)
            .await?;
        if status.desired_replicas != 0 || status.ready_replicas != 0 {
            return Err(MutationError::Provider);
        }
        Ok(())
    }

    /// Persist the attempt identity under the same lock as ordinary mutations.
    /// The caller can launch only after this phase succeeds. This scalar
    /// facade remains a private test seam for the existing lifecycle fixtures.
    #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
    pub(crate) async fn save_containerd_intent(
        &self,
        spec: &ResolvedFunctionSpec,
        config: &ContainerdConfig,
    ) -> Result<PreparedAttempt, MutationError> {
        let _serial = self.serial.lock().await;
        {
            let inner = self.lock_inner();
            if inner.failed {
                return Err(MutationError::commit_uncertain());
            }
            if inner.closed {
                return Err(MutationError::Closed);
            }
        }
        self.persist_containerd_intent(spec, config).await
    }

    /// Durably save the PENDING attempt and reserve the name before any
    /// per-attempt runtime resource exists. The caller must hold the serial
    /// mutation lock. This scalar facade remains the one-attempt path used by
    /// the existing lifecycle fixtures.
    #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
    async fn persist_containerd_intent(
        &self,
        spec: &ResolvedFunctionSpec,
        config: &ContainerdConfig,
    ) -> Result<PreparedAttempt, MutationError> {
        self.validate_containerd_registration(spec)?;
        let prepared = prepare(config, &spec.image)
            .await
            .map_err(|_| MutationError::Provider)?;
        let mut objects = std::collections::BTreeMap::new();
        prepared
            .store_attempt(&mut objects, self.limits.max_bytes)
            .map_err(|error| MutationError::SaveFailed(error.to_string()))?;
        self.reserve_containerd_entry(spec, objects, "containerd attempt is pending readiness")
            .await?;
        Ok(prepared)
    }

    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    fn validate_containerd_registration(
        &self,
        spec: &ResolvedFunctionSpec,
    ) -> Result<(), MutationError> {
        if self.catalog.is_none() {
            return Err(MutationError::Unsupported(
                "containerd registration requires a durable function catalog".to_owned(),
            ));
        }
        if spec.execution_mode != ExecutionMode::Deployment {
            return Err(MutationError::Unsupported(
                "containerd registration requires DEPLOYMENT execution mode".to_owned(),
            ));
        }
        if spec
            .image_pull_secrets
            .as_ref()
            .is_some_and(|secrets| !secrets.is_empty())
        {
            return Err(MutationError::Unsupported(
                "imagePullSecrets are not supported by the containerd provider".to_owned(),
            ));
        }
        self.lock_registry()
            .validate_register(&spec.name, self.limits.max_functions)?;
        Ok(())
    }

    /// Reserve the name with a recovery-only entry before any runtime side
    /// effect. The caller holds the serial mutation lock.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    async fn reserve_containerd_entry(
        &self,
        spec: &ResolvedFunctionSpec,
        objects: std::collections::BTreeMap<String, String>,
        pending_reason: &str,
    ) -> Result<(), MutationError> {
        let entry = managed_entry(
            spec,
            &ProvisionResult {
                endpoint_url: None,
                effective_execution_mode: ExecutionMode::Deployment,
                backend_id: CONTAINERD_BACKEND_ID.to_owned(),
                degradation_reason: None,
                deployment_objects: objects,
            },
        );
        let mut candidate = self.lock_registry().clone();
        candidate.register_entry(entry, self.limits.max_functions, self.max_registry_bytes)?;
        candidate.mark_restore_failed(&spec.name, pending_reason.to_owned());
        self.save_optional(candidate.catalog_entries()).await?;
        *self.lock_registry() = candidate;
        Ok(())
    }

    /// The owned registration mutation. After the optional provider probe,
    /// zero desired replicas publish an empty state without image or task work.
    /// Otherwise: pending Cleanup save, one launch per exact attempt, bounded
    /// readiness, one Desired save, then admission and generation. On a known
    /// precommit failure every persisted attempt is compensated; an uncertain
    /// commit is never cleaned up speculatively.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    async fn run_containerd_register(
        &self,
        spec: &ResolvedFunctionSpec,
        config: &ContainerdConfig,
    ) -> Result<MutationOutcome, MutationError> {
        if self.is_failed() {
            return Err(MutationError::commit_uncertain());
        }
        self.validate_containerd_registration(spec)?;
        let desired = containerd_desired_replicas(spec);
        if desired == 0 && !supports_ordinary_dispatch(&spec.to_function_spec()) {
            return self.run_containerd_empty_register(spec).await;
        }
        config.probe_availability().await.map_err(|error| {
            if error.is_connection_failure() {
                MutationError::ProviderUnavailable {
                    function: spec.name.clone(),
                }
            } else {
                map_containerd_prepare_error(error)
            }
        })?;
        let Some(desired) = std::num::NonZeroU32::new(desired) else {
            return self.run_containerd_empty_register(spec).await;
        };
        let _turn = self.starting_turn().await?;
        let provider = ContainerdDriver {
            config,
            admission: self.invocation.containerd_admission.as_ref(),
        };
        let PreparedJournal {
            deployment,
            pending,
            published,
        } = provider
            .prepare(&spec.image, desired, self.limits.max_bytes)
            .await
            .map_err(|failure| map_preparation_failure(&spec.image, failure))?;
        // The download is over and nothing else exists yet: from here on the
        // attempts are journaled, so everything belongs to one mutation.
        let _serial = self.serial_mutation().await?;
        self.reserve_containerd_entry(spec, pending, "containerd attempts are pending readiness")
            .await?;
        let name = &spec.name;
        let result = async {
            let function = spec.to_function_spec();
            let (membership, endpoint) = provider
                .launch(&deployment, &function)
                .await
                .map_err(|_| MutationError::Provider)?;
            let entry = managed_entry(
                spec,
                &ProvisionResult {
                    endpoint_url: Some(endpoint),
                    effective_execution_mode: ExecutionMode::Deployment,
                    backend_id: CONTAINERD_BACKEND_ID.to_owned(),
                    degradation_reason: None,
                    deployment_objects: published,
                },
            );
            let mut candidate = self.lock_registry().clone();
            let generation = candidate
                .generation(name)
                .expect("pending registration has an identity");
            let response = candidate.replace_entry(name, entry, self.max_registry_bytes)?;
            self.save_optional(candidate.catalog_entries()).await?;
            Ok((membership, candidate, response, generation))
        }
        .await;
        let (membership, mut candidate, response, generation) = match result {
            Ok(saved) => saved,
            Err(error @ MutationError::CommitUncertain(_)) => return Err(error),
            Err(error) => {
                self.abandon_containerd_registration(name, config).await?;
                return Err(error);
            }
        };
        // The Desired record already owns the attempts. A shutdown during the
        // save may close admission, but must never trigger precommit rollback.
        if !provider.publish(membership, name, Some(response.concurrency)) {
            candidate.mark_restore_failed(
                name,
                "containerd admission closed during registration".to_owned(),
            );
            *self.lock_registry() = candidate;
            return Err(MutationError::Closed);
        }
        self.publish_managed(candidate, &response, generation);
        Ok(MutationOutcome::Function(response))
    }

    /// A zero-replica registration is its final durable state. There is no
    /// per-attempt identity and no admission pool; the function stays
    /// registered with no endpoint.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    async fn run_containerd_empty_register(
        &self,
        spec: &ResolvedFunctionSpec,
    ) -> Result<MutationOutcome, MutationError> {
        let objects = empty_desired_objects(self.limits.max_bytes)
            .map_err(|error| MutationError::SaveFailed(error.to_string()))?;
        let entry = managed_entry(
            spec,
            &ProvisionResult {
                endpoint_url: None,
                effective_execution_mode: ExecutionMode::Deployment,
                backend_id: CONTAINERD_BACKEND_ID.to_owned(),
                degradation_reason: None,
                deployment_objects: objects,
            },
        );
        let _serial = self.serial_mutation().await?;
        let mut candidate = self.lock_registry().clone();
        let response =
            candidate.register_entry(entry, self.limits.max_functions, self.max_registry_bytes)?;
        let generation = candidate
            .generation(&spec.name)
            .expect("fresh registration has an identity");
        self.save_optional(candidate.catalog_entries()).await?;
        self.publish_managed(candidate, &response, generation);
        Ok(MutationOutcome::Function(response))
    }

    /// Compensate every exact attempt persisted by the failed registration.
    /// Cleanup is attempted for all of them because an interrupted launch may
    /// have created resources at any index. If anything remains, the pending
    /// Cleanup record stays durable and admission stays closed; only a fully
    /// compensated registration removes the reserved name.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    async fn abandon_containerd_registration(
        &self,
        name: &str,
        config: &ContainerdConfig,
    ) -> Result<(), MutationError> {
        let saved_objects = self
            .lock_registry()
            .recovery_entry(name)
            .expect("a failed launch retains its durable cleanup intent")
            .deployment_metadata
            .deployment_objects;
        let remaining = cleanup_catalog_removal(config, &saved_objects, self.limits.max_bytes)
            .await
            .map_err(|_| MutationError::Provider)?;
        if !remaining.is_empty() {
            assert!(self.lock_registry().mark_removal_pending(name, remaining));
            return Err(MutationError::Provider);
        }
        let mut candidate = self.lock_registry().clone();
        candidate.detach(name);
        self.save_optional(candidate.catalog_entries()).await?;
        *self.lock_registry() = candidate;
        Ok(())
    }

    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    async fn run_containerd_remove(
        &self,
        name: &str,
        config: &ContainerdConfig,
    ) -> Result<MutationOutcome, MutationError> {
        let mut candidate = self.lock_registry().clone();
        let Some(mut entry) = candidate.recovery_entry(name) else {
            return Ok(MutationOutcome::NotFound);
        };
        let provider = ContainerdDriver {
            config,
            admission: self.invocation.containerd_admission.as_ref(),
        };
        let ownership_objects: Vec<_> = candidate
            .recovery_names_for(CONTAINERD_BACKEND_ID)
            .into_iter()
            .filter_map(|recovery_name| {
                candidate
                    .recovery_entry(&recovery_name)
                    .map(|entry| entry.deployment_metadata.deployment_objects)
            })
            .collect();
        let ids = provider
            .prepare_removal(
                name,
                &entry.spec,
                &ownership_objects,
                &mut entry.deployment_metadata.deployment_objects,
                self.limits.max_bytes,
            )
            .await
            .map_err(|reason| RegistryError::ManagedUnavailable {
                name: name.to_owned(),
                reason,
            })?;
        let cleanup_objects = entry.deployment_metadata.deployment_objects.clone();
        let response = candidate.replace_entry(name, entry, self.max_registry_bytes)?;
        assert!(candidate.mark_removal_pending(name, ids));
        let generation = FunctionGeneration::new(
            name,
            candidate
                .generation(name)
                .expect("pending removal has an identity"),
        )
        .expect("registered generation is positive and nonblank");
        self.save_optional(candidate.catalog_entries()).await?;
        {
            let mut registry = self.lock_registry();
            self.capacity.retire_generation(&generation);
            *registry = candidate;
        }
        self.invocation.retire_function(name);
        let deadline = tokio::time::Instant::now()
            .checked_add(Duration::from_millis(response.timeout_ms.max(1) as u64))
            .expect("a function timeout is representable");
        provider.stop_admission(name, deadline).await;
        self.invocation.pool().remove_reference(name);

        let remaining = provider
            .cleanup_saved_removal(&cleanup_objects, self.limits.max_bytes)
            .await;
        if !matches!(&remaining, Ok(resources) if resources.is_empty()) {
            let mut registry = self.lock_registry();
            if let Ok(resources) = remaining {
                assert!(registry.mark_removal_pending(name, resources));
            }
            let crate::registry::DispatchLookup::RemovalPending {
                remaining_resources,
                ..
            } = registry.dispatch_lookup(name)
            else {
                unreachable!("durable intent already reserves the function for removal")
            };
            return Err(RegistryError::RemovalPending {
                name: name.to_owned(),
                remaining_resources,
            }
            .into());
        }

        let mut candidate = self.lock_registry().clone();
        candidate.detach(name);
        self.save_optional(candidate.catalog_entries()).await?;
        *self.lock_registry() = candidate;
        Ok(MutationOutcome::Removed(response))
    }

    /// Manual ordinary containerd scaling. The catalog's `desired_replicas` is
    /// the sole desired count and the version-2 attempt record is the sole
    /// identity authority. Desired state is saved before any runtime side
    /// effect; growth reserves and saves every new identity before the first
    /// per-attempt RPC, and admission is published only after readiness and a
    /// durable Published record. Shrink fences only departing exact slots,
    /// highest index first, and retains each attempt until its drain and exact
    /// cleanup succeed. The function generation and surviving admission stay
    /// in place throughout.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    async fn run_containerd_scale(
        &self,
        name: &str,
        replicas: i32,
        source: ScaleSource,
        config: &ContainerdConfig,
    ) -> Result<FunctionResponse, MutationError> {
        if self.catalog.is_none() {
            return Err(MutationError::Unsupported(
                "containerd scaling requires a durable function catalog".to_owned(),
            ));
        }
        if source != ScaleSource::Explicit {
            return Err(MutationError::Unsupported(
                "containerd scaling supports explicit operator requests only".to_owned(),
            ));
        }
        let desired = u32::try_from(replicas).map_err(|_| MutationError::Provider)?;

        let (spec, concurrency, durable_objects, current_endpoint, saved_desired) = {
            let registry = self.lock_registry();
            let record = registry.replica_target(name)?;
            if record.response.deployment_backend.as_deref() != Some(CONTAINERD_BACKEND_ID) {
                return Err(MutationError::Provider);
            }
            #[cfg(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            if record.pending_update {
                return Err(MutationError::Provider);
            }
            (
                record.entry.effective_spec().into_owned(),
                record.response.concurrency,
                record.entry.deployment_metadata.deployment_objects.clone(),
                record.response.endpoint_url.clone(),
                record
                    .entry
                    .deployment_metadata
                    .desired_replicas
                    .and_then(|saved| u32::try_from(saved).ok()),
            )
        };
        // Ambiguous ownership anywhere in the containerd catalog fences the
        // operation before any runtime call. Collect under the registry lock,
        // then decode and validate without it.
        let ownership_objects = {
            let registry = self.lock_registry();
            registry
                .recovery_names_for(CONTAINERD_BACKEND_ID)
                .into_iter()
                .filter_map(|recovery_name| {
                    registry
                        .recovery_entry(&recovery_name)
                        .map(|entry| entry.deployment_metadata.deployment_objects)
                })
                .collect::<Vec<_>>()
        };

        let provider = ContainerdDriver {
            config,
            admission: self.invocation.containerd_admission.as_ref(),
        };
        provider
            .scale(
                JournaledScale {
                    name,
                    spec: &spec,
                    desired,
                    concurrency,
                    durable_objects,
                    current_endpoint,
                    saved_desired,
                    ownership_objects: &ownership_objects,
                    max_bytes: self.limits.max_bytes,
                },
                |objects, endpoint| {
                    self.persist_containerd_entry(name, replicas, objects, endpoint)
                },
            )
            .await
            .map_err(|error| match error {
                JournaledScaleFailure::Persistence(error) => error,
                JournaledScaleFailure::Catalog(reason) => MutationError::SaveFailed(reason),
                JournaledScaleFailure::Unavailable(reason) => RegistryError::ManagedUnavailable {
                    name: name.to_owned(),
                    reason,
                }
                .into(),
                JournaledScaleFailure::Provider => MutationError::Provider,
                JournaledScaleFailure::Closed => MutationError::Closed,
            })?;

        self.lock_registry().complete_scale(name);
        let response = self
            .lock_registry()
            .get(name)
            .ok_or(MutationError::NotFound)?;
        Ok(response)
    }

    /// Save one containerd entry's desired count, attempt record and endpoint,
    /// then re-stage the explicit scale marker. The caller holds the serial
    /// mutation lock; no registry lock is held across the catalog save.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    async fn persist_containerd_entry(
        &self,
        name: &str,
        replicas: i32,
        objects: std::collections::BTreeMap<String, String>,
        endpoint: Option<String>,
    ) -> Result<(), MutationError> {
        let mut candidate = self.lock_registry().clone();
        let Some(mut entry) = candidate.recovery_entry(name) else {
            return Err(MutationError::NotFound);
        };
        entry.deployment_metadata.desired_replicas = Some(replicas);
        entry.deployment_metadata.deployment_objects = objects;
        let reference = endpoint.clone();
        entry.spec.endpoint_url = endpoint.clone();
        entry.deployment_metadata.effective_endpoint_url = endpoint;
        candidate.replace_entry(name, entry, self.max_registry_bytes)?;
        self.save_optional(candidate.catalog_entries()).await?;
        {
            let mut registry = self.lock_registry();
            *registry = candidate;
            registry.stage_scale(name, replicas, ScaleSource::Explicit);
        }
        self.invocation
            .pool()
            .set_reference(name, reference.as_deref());
        Ok(())
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    async fn validate_managed_image(
        provider: &impl ManagedLifecycle,
        spec: &nanofaas_protocol::FunctionSpec,
    ) -> Result<(), MutationError> {
        provider
            .validate_registration(spec)
            .await
            .map_err(|error| match error {
                #[cfg(all(unix, feature = "container-deployment-provider"))]
                RegistrationFailure::Unsupported(reason) => {
                    MutationError::Unsupported(reason.to_owned())
                }
                #[cfg(feature = "k8s-deployment-provider")]
                RegistrationFailure::Image(error) => MutationError::ImageValidation {
                    image: spec.image.clone().unwrap_or_default(),
                    error,
                },
            })
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    async fn run_managed_register(
        &self,
        spec: &ResolvedFunctionSpec,
        provider: impl ManagedLifecycle,
    ) -> Result<MutationOutcome, MutationError> {
        let name = &spec.name;
        let function_spec = spec.to_function_spec();
        let recovery = managed_entry(spec, &provider.recovery_result(&function_spec));
        if self.is_failed() {
            return Err(MutationError::commit_uncertain());
        }
        // What would be refused anyway starts nothing. The rest keeps its place, so
        // that containers which cannot be removed always fit in the catalog.
        {
            let registry = self.lock_registry();
            let (functions, bytes) = self.room_for(name, &registry);
            let mut candidate = registry.clone();
            candidate.register_entry(recovery.clone(), functions, bytes)?;
            self.take_place(name, candidate.stats().bytes - registry.stats().bytes);
        }
        let _turn = self.starting_turn().await?;
        Self::validate_managed_image(&provider, &function_spec).await?;
        let provisioned = provider
            .provision(&function_spec, desired_replicas(&recovery))
            .await;
        let _serial = self.serial.lock().await;
        let result = match provisioned {
            Ok(result) => result,
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Err(ProvisionFailure::ImagePull) => {
                return Err(MutationError::ImageRegistryUnavailable {
                    image: spec.image.clone(),
                    details: "container image pull failed".to_owned(),
                });
            }
            Err(ProvisionFailure::Provider(resources)) => {
                if let Some(resources) = resources {
                    self.retain_register_recovery(recovery, resources).await?;
                }
                return Err(MutationError::Provider);
            }
        };
        // Another mutation may have failed meanwhile: then this one was surely not saved.
        let refused = self.is_failed();
        let commit = async {
            if refused {
                return Err(MutationError::commit_uncertain());
            }
            let mut candidate = self.lock_registry().clone();
            let (functions, bytes) = self.room_for(name, &candidate);
            let response =
                candidate.register_entry(managed_entry(spec, &result), functions, bytes)?;
            self.save_optional(candidate.catalog_entries()).await?;
            Ok((candidate, response))
        }
        .await;
        let (candidate, response) = match commit {
            Ok(saved) => saved,
            Err(error @ MutationError::CommitUncertain(_)) if !refused => return Err(error),
            Err(error) => {
                if let Err(Some(resources)) = provider
                    .deprovision(DeploymentTarget::from(&recovery))
                    .await
                {
                    self.retain_register_recovery(recovery, resources).await?;
                }
                return Err(error);
            }
        };
        let generation = candidate
            .generation(name)
            .expect("registered candidate has an identity");
        self.publish_managed(candidate, &response, generation);
        Ok(MutationOutcome::Function(response))
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
    ))]
    fn publish_managed(
        &self,
        mut candidate: Registry,
        response: &FunctionResponse,
        generation: u64,
    ) {
        #[cfg(feature = "k8s-deployment-provider")]
        self.mark_initial_readiness(&mut candidate, response);
        let opened = {
            let mut registry = self.lock_registry();
            let candidate_generation = FunctionGeneration::new(&response.name, generation)
                .expect("validated generation is positive and nonblank");
            let (chosen, did_open) = self.capacity.install_generation(
                &response.name,
                candidate_generation,
                response.concurrency,
                response.queue_size,
            );
            candidate.set_generation(&response.name, chosen.id);
            *registry = candidate;
            did_open
        };
        self.invocation
            .pool()
            .set_reference(&response.name, response.endpoint_url.as_deref());
        if opened {
            self.capacity.notify_capacity_available(&response.name);
        }
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    async fn retry_restore(
        &self,
        name: &str,
        generation: u64,
    ) -> Result<MutationOutcome, MutationError> {
        let Some(mut entry) = self.lock_registry().pending_restore_entry(name, generation) else {
            return Ok(MutationOutcome::NotFound);
        };
        let Some(provider) = self.managed_backend().filter(|provider| {
            entry.deployment_metadata.deployment_backend.as_deref() == Some(provider.backend_id())
        }) else {
            return Ok(MutationOutcome::NotFound);
        };
        if let Err(error) = reconcile_managed_entry(&provider, &mut entry).await {
            self.lock_registry().mark_restore_failed(name, error);
            return Err(MutationError::Provider);
        }
        let mut candidate = self.lock_registry().clone();
        let response = candidate.replace_entry(name, entry, self.max_registry_bytes)?;
        self.save_optional(candidate.catalog_entries()).await?;
        self.publish_managed(candidate, &response, generation);
        Ok(MutationOutcome::Function(response))
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
    ))]
    async fn retain_register_recovery(
        &self,
        entry: CatalogEntry,
        resources: Vec<String>,
    ) -> Result<(), MutationError> {
        if self.is_failed() {
            nanofaas_core_api::log_events::stderr(
                nanofaas_core_api::log_events::Level::Warn,
                format_args!(
                    "Function '{}' is not in the catalog and these are left, to remove by hand: {}",
                    entry.spec.name.as_deref().unwrap_or_default(),
                    resources.join(", ")
                ),
            );
        }
        let marker = Unavailable::removal_pending(resources);
        let entries = {
            let mut registry = self.lock_registry();
            if registry.insert_unavailable_recovery(entry, marker).is_err() {
                drop(registry);
                self.mark_failed();
                return Err(MutationError::CommitUncertain(
                    "managed recovery record could not be retained".to_string(),
                ));
            }
            registry.catalog_entries()
        };
        self.save_recovery(entries).await
    }

    /// The caller already retained the recovery record in memory. A failed
    /// precommit write leaves that record usable; an uncertain commit takes
    /// precedence over the original provider failure.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
    ))]
    async fn save_recovery(&self, entries: Vec<CatalogEntry>) -> Result<(), MutationError> {
        match self.save_optional(entries).await {
            Err(error @ MutationError::CommitUncertain(_)) => Err(error),
            _ => Ok(()),
        }
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    async fn run_managed_update(
        &self,
        name: &str,
        request: FunctionUpdateRequest,
        provider: impl ManagedLifecycle,
    ) -> Result<MutationOutcome, MutationError> {
        let mut candidate = self.lock_registry().clone();
        let pending = candidate.pending_update(name).unwrap_or(false);
        let previous = candidate
            .recovery_entry(name)
            .ok_or(MutationError::NotFound)?;
        let (_, bytes) = self.room_for(name, &candidate);
        let UpdateResult { response, changed } = candidate.update(
            name,
            &request,
            self.function_defaults,
            self.max_lifetime,
            bytes,
        )?;
        let entry = candidate
            .recovery_entry(name)
            .ok_or(MutationError::NotFound)?;
        if !changed && !pending {
            return Ok(MutationOutcome::Updated(UpdateResult { response, changed }));
        }
        if previous.spec.image != entry.spec.image {
            Self::validate_managed_image(&provider, &entry.spec).await?;
        }
        if changed {
            self.save_optional(candidate.catalog_entries()).await?;
            let mut opened = false;
            {
                let mut registry = self.lock_registry();
                let candidate_generation = registry
                    .generation(name)
                    .map(|id| FunctionGeneration::new(name, id))
                    .transpose()
                    .map_err(|_| MutationError::Registry(RegistryError::GenerationExhausted))?;
                if let Some(candidate_generation) = candidate_generation {
                    let (chosen, did_open) = self.capacity.install_generation(
                        name,
                        candidate_generation,
                        response.concurrency,
                        response.queue_size,
                    );
                    candidate.set_generation(name, chosen.id);
                    opened = did_open;
                }
                candidate.set_pending_update(name, true);
                *registry = candidate;
            }
            self.invocation
                .pool()
                .set_reference(name, response.endpoint_url.as_deref());
            if opened {
                self.capacity.notify_capacity_available(name);
            }
        }
        let template = request.changes_template();
        let update = if pending || template {
            DeploymentUpdate::ConfirmRollout
        } else if previous.spec.timeout_ms != entry.spec.timeout_ms {
            DeploymentUpdate::Timeout
        } else {
            DeploymentUpdate::Tuning
        };
        provider
            .update_spec(DeploymentTarget::from(&entry), update)
            .await
            .map_err(|_| {
                if template {
                    MutationError::Registry(RegistryError::Pending {
                        name: name.into(),
                        reason: "retry the deployment PATCH".into(),
                    })
                } else {
                    MutationError::Provider
                }
            })?;
        self.lock_registry().set_pending_update(name, false);
        Ok(MutationOutcome::Updated(UpdateResult {
            response,
            changed: true,
        }))
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    async fn run_managed_remove(
        &self,
        name: &str,
        provider: impl ManagedLifecycle,
    ) -> Result<MutationOutcome, MutationError> {
        let detached = {
            let mut registry = self.lock_registry();
            let Some(entry) = registry.recovery_entry(name) else {
                return Ok(MutationOutcome::NotFound);
            };
            // A failed restore can retain a record for another namespace or
            // different object names. Resolve ownership before hiding the
            // record or deleting anything in the current namespace.
            provider
                .validate_deprovision_target(DeploymentTarget::from(&entry))
                .map_err(|error| RegistryError::ManagedUnavailable {
                    name: name.into(),
                    reason: error,
                })?;
            let record = registry
                .detach(name)
                .expect("validated under registry lock");
            // It comes back if its resources cannot be removed.
            self.take_place(name, record.bytes);
            let generation = FunctionGeneration::new(name, record.generation)
                .expect("detached generation is positive and nonblank");
            self.capacity.retire_generation(&generation);
            record
        };
        self.invocation.pool().remove_reference(name);
        self.invocation.retire_function(name);

        if let Err(resources) = provider
            .deprovision(DeploymentTarget::from(&detached.entry))
            .await
        {
            if let Some(resources) = resources {
                let marker = Unavailable::removal_pending(resources.clone());
                let _generation = self
                    .lock_registry()
                    .restore_detached(detached, Some(marker))?;
                let entries = self.lock_registry().catalog_entries();
                self.save_recovery(entries).await?;
                return Err(MutationError::Registry(RegistryError::RemovalPending {
                    name: name.to_string(),
                    remaining_resources: resources,
                }));
            }
            self.restore_available(name, detached)?;
            return Err(MutationError::Provider);
        }

        let entries = self.lock_registry().catalog_entries();
        match self.save_optional(entries).await {
            Ok(()) => Ok(MutationOutcome::Removed(detached.response)),
            Err(error @ MutationError::CommitUncertain(_)) => Err(error),
            Err(error) => {
                let mut detached = detached;
                match reconcile_managed_entry(&provider, &mut detached.entry).await {
                    Ok(()) => self.restore_available(name, detached)?,
                    Err(error) => {
                        let marker = Unavailable::application(error, true);
                        let _generation = self
                            .lock_registry()
                            .restore_detached(detached, Some(marker))?;
                    }
                }
                let entries = self.lock_registry().catalog_entries();
                self.save_recovery(entries).await?;
                Err(error)
            }
        }
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
    ))]
    fn restore_available(
        &self,
        name: &str,
        record: crate::registry::RegisteredFunction,
    ) -> Result<(), MutationError> {
        let (opened, endpoint) = {
            let mut registry = self.lock_registry();
            let id = registry.restore_detached(record, None)?;
            let response = registry
                .get(name)
                .expect("just restored available function");
            #[cfg(feature = "k8s-deployment-provider")]
            self.mark_initial_readiness(&mut registry, &response);
            let generation = FunctionGeneration::new(name, id)
                .expect("restored generation is positive and nonblank");
            let (chosen, opened) = self.capacity.install_generation(
                name,
                generation,
                response.concurrency,
                response.queue_size,
            );
            registry.set_generation(name, chosen.id);
            (opened, response.endpoint_url)
        };
        self.invocation
            .pool()
            .set_reference(name, endpoint.as_deref());
        if opened {
            self.capacity.notify_capacity_available(name);
        }
        Ok(())
    }

    #[cfg(feature = "k8s-deployment-provider")]
    fn mark_initial_readiness(&self, registry: &mut Registry, response: &FunctionResponse) {
        if self.managed_provider.as_ref().is_some_and(|provider| {
            response.deployment_backend.as_deref() == Some(provider.backend_id())
        }) {
            registry.await_initial_readiness(&response.name);
        }
    }

    async fn save_optional(&self, entries: Vec<CatalogEntry>) -> Result<(), MutationError> {
        // The file may hold more than the registry after a commit of unknown outcome.
        if self.is_failed() {
            return Err(MutationError::commit_uncertain());
        }
        let Some(catalog) = self.catalog.clone() else {
            return Ok(());
        };
        let limits = self.limits;
        #[cfg(test)]
        let fault = self
            .test_fault
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        #[cfg(test)]
        let pause = self
            .test_pause
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let save = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            {
                if let Some(point) = fault {
                    crate::catalog::test_hooks::arm(point);
                }
                if let Some(pause) = pause {
                    pause.wait();
                }
            }
            catalog.save(&entries, limits)
        })
        .await;
        match save {
            Ok(Ok(())) => Ok(()),
            Ok(Err(CatalogSaveError::CommitUncertain(error))) => {
                self.mark_failed();
                Err(MutationError::CommitUncertain(error.to_string()))
            }
            Ok(Err(CatalogSaveError::NotCommitted(error))) => {
                Err(MutationError::SaveFailed(error.to_string()))
            }
            Ok(Err(CatalogSaveError::Rejected(rejection))) => Err(map_rejection(rejection)),
            Err(join_error) => {
                self.mark_failed();
                Err(MutationError::CommitUncertain(format!(
                    "catalog save task failed: {join_error}"
                )))
            }
        }
    }

    fn mark_failed(&self) {
        {
            let mut inner = self.lock_inner();
            inner.failed = true;
        }
        // Fail closed for execution admission too: a retry timer must not
        // start from the old registry after the catalog's commit became
        // uncertain. Shutdown drains live records and closes admission; the
        // process is expected to restart.
        self.invocation.begin_shutdown();
    }

    #[cfg(test)]
    pub(crate) fn arm_fault(&self, point: crate::catalog::test_hooks::FaultPoint) {
        *self.test_fault.lock().unwrap_or_else(|p| p.into_inner()) = Some(point);
    }

    #[cfg(test)]
    pub(crate) fn arm_pause(&self, pause: Arc<TestPause>) {
        *self.test_pause.lock().unwrap_or_else(|p| p.into_inner()) = Some(pause);
    }

    #[cfg(test)]
    pub(crate) fn retained_task_count(&self) -> usize {
        // Observation only: no cleanup here, or the measurement would hide
        // retention in the production path.
        self.lock_inner().tasks.len()
    }

    #[cfg(test)]
    pub(crate) fn available_admissions(&self) -> usize {
        self.admission.available_permits()
    }
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend",
))]
fn invalid_limits(message: String) -> MutationError {
    RegistryError::InvalidUpdate { message }.into()
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend",
))]
fn limits_failure(name: &str, reason: String) -> MutationError {
    RegistryError::ManagedUnavailable {
        name: name.to_owned(),
        reason,
    }
    .into()
}

fn map_rejection(rejection: CatalogRejection) -> MutationError {
    match rejection {
        CatalogRejection::DuplicateName(_) => MutationError::Registry(RegistryError::Duplicate),
        CatalogRejection::TooManyFunctions { .. } => {
            MutationError::Registry(RegistryError::CountCapacity)
        }
        CatalogRejection::InvalidFunction { name, details } => {
            MutationError::Registry(RegistryError::InvalidUpdate {
                message: format!(
                    "function catalog contains an invalid function '{name}': {}",
                    details.join("; ")
                ),
            })
        }
        CatalogRejection::InvalidMetadata { name, reason } => MutationError::SaveFailed(format!(
            "function catalog contains invalid metadata for '{name}': {reason}"
        )),
        CatalogRejection::InvalidLimits
        | CatalogRejection::TooLarge { .. }
        | CatalogRejection::Serialize(_) => MutationError::SaveFailed(format!("{rejection}")),
    }
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend",
))]
fn managed_entry(spec: &ResolvedFunctionSpec, result: &ProvisionResult) -> CatalogEntry {
    let mut function_spec = spec.to_function_spec();
    function_spec.endpoint_url = result.endpoint_url.clone();
    let metadata = DeploymentMetadata {
        requested_execution_mode: Some(spec.execution_mode),
        effective_execution_mode: Some(result.effective_execution_mode),
        deployment_backend: Some(result.backend_id.clone()),
        degradation_reason: result.degradation_reason.clone(),
        effective_endpoint_url: result.endpoint_url.clone(),
        deployment_objects: result.deployment_objects.clone(),
        desired_replicas: None,
        desired_cpu: None,
        desired_memory_mib: None,
    };
    CatalogEntry::new(function_spec, Some(metadata))
}

/// The Java registration contract uses the resolved scaling minimum as the
/// desired replica count, defaulting to one. The catalog entry persists the
/// same value as `desiredReplicas`, which remains the sole desired source.
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
fn containerd_desired_replicas(spec: &ResolvedFunctionSpec) -> u32 {
    spec.scaling_config
        .as_ref()
        .and_then(|scaling| scaling.min_replicas)
        .unwrap_or(1)
        .max(0) as u32
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
fn map_preparation_failure(image: &str, failure: JournalPreparationFailure) -> MutationError {
    match failure {
        JournalPreparationFailure::ImagePull(details) => MutationError::ImageRegistryUnavailable {
            image: image.to_owned(),
            details,
        },
        JournalPreparationFailure::Catalog(reason) => MutationError::SaveFailed(reason),
        JournalPreparationFailure::Provider => MutationError::Provider,
    }
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
fn map_containerd_prepare_error(error: LifecycleError) -> MutationError {
    if error.is_catalog_size_limit() {
        MutationError::SaveFailed(error.to_string())
    } else {
        MutationError::Provider
    }
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
fn desired_replicas(entry: &CatalogEntry) -> i32 {
    entry.deployment_metadata.desired_replicas.unwrap_or(1)
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
impl<'a> From<&'a CatalogEntry> for DeploymentTarget<'a> {
    fn from(entry: &'a CatalogEntry) -> Self {
        Self {
            spec: entry.effective_spec(),
            limits_changed: entry.deployment_metadata.desired_limits().is_some(),
            desired_replicas: desired_replicas(entry),
            objects: &entry.deployment_metadata.deployment_objects,
        }
    }
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) async fn reconcile_managed_entry(
    provider: &impl ManagedLifecycle,
    entry: &mut CatalogEntry,
) -> Result<(), String> {
    let result = provider.reconcile(DeploymentTarget::from(&*entry)).await?;
    entry.spec.endpoint_url = result.endpoint_url.clone();
    entry.deployment_metadata.effective_execution_mode = Some(result.effective_execution_mode);
    entry.deployment_metadata.deployment_backend = Some(result.backend_id);
    entry.deployment_metadata.degradation_reason = result.degradation_reason;
    entry.deployment_metadata.effective_endpoint_url = result.endpoint_url;
    entry.deployment_metadata.deployment_objects = result.deployment_objects;
    Ok(())
}

/// Test-only pause inside the blocking save. It lets a test observe an owned
/// mutation in flight, drop the caller, or start shutdown, without adding an
/// I/O-trait framework to production.
#[cfg(test)]
pub(crate) struct TestPause {
    entered: std::sync::atomic::AtomicBool,
    released: Mutex<bool>,
    condvar: std::sync::Condvar,
}

#[cfg(test)]
impl TestPause {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: std::sync::atomic::AtomicBool::new(false),
            released: Mutex::new(false),
            condvar: std::sync::Condvar::new(),
        })
    }

    pub(crate) fn has_entered(&self) -> bool {
        self.entered.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn release(&self) {
        let mut released = self.released.lock().unwrap_or_else(|p| p.into_inner());
        *released = true;
        self.condvar.notify_all();
    }

    fn wait(&self) {
        self.entered
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut released = self.released.lock().unwrap_or_else(|p| p.into_inner());
        while !*released {
            released = self
                .condvar
                .wait(released)
                .unwrap_or_else(|p| p.into_inner());
        }
    }
}

// Independent reviewer regression: observations must not mutate production state.
#[cfg(test)]
#[path = "../../../../app/tests/support/catalog_coordinator_review.rs"]
mod independent_review;
