//! Docker Engine lifecycle for a single managed function.
//!
//! The provider owns observed replica identity, readiness and drain sequencing.
//! The catalog coordinator remains the sole owner of durable desired state and
//! lifecycle mutation ordering; every operation takes the desired replica count
//! from the caller. One observed-state owner holds one replica map and one
//! lifecycle phase; there is no generic trait or global worker.
//!
//! Named-network and host publication share the same replica ownership.
//! Provision is idempotent on published ready
//! state (including zero replicas) and refuses while removal is pending.
//! Candidate state is published only after the whole create/readiness batch
//! succeeds; failed cleanup leaves non-routable residual ownership and reports
//! residual IDs. Reconcile never publishes before all actions succeed and
//! drops stale observations after verified discovery.
//!
//! One-shot restart reconcile rejects every stopped discovery before mutation,
//! requires idle-incarnation proof for running replicas, and also requires
//! health for retained replicas. Ordinary HTTP replicas use health readiness.
//! One-shot slots own physical occupancy through dispatch and removal.
//!
//! The API result uses Java's `container-local` backend id, a null endpoint,
//! `containerNamePrefix`, and a fresh deployment-generation
//! `invocationTargetInstance`.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nanofaas_protocol::{ExecutionMode, FunctionSpec};
use tokio::sync::{Mutex as TokioMutex, Notify, Semaphore};
use tokio::task::{AbortHandle, JoinHandle, JoinSet};
use tokio::time::{Instant, sleep};

use super::cli_container::CliError;
use super::container_cleanup::{CleanupFailure, cleanup_owned};
use super::container_names::{
    ContainerHandle, ContainerIdentity, FUNCTION_LABEL, MANAGED_LABEL, OwnedReplica, TEMPLATE_LABEL,
};
use super::docker_engine::{DockerEngineError, ReplicaAddressing, RunContainerSpec};
use super::docker_runtime::{DockerRuntime, RuntimeError};
use nanofaas_execution_runtime::container_env::runtime_environment;
use nanofaas_execution_runtime::container_one_shot::{OneShotLease, OneShotReplica};
use nanofaas_execution_runtime::container_ports::HostPortAllocator;
use nanofaas_execution_runtime::container_readiness::ReadinessProbe;
use nanofaas_execution_runtime::deployment::{ProvisionResult, ReplicaStatus, ResourceStatus};
use nanofaas_execution_runtime::managed_replica_pool::{
    ManagedReplicaLease, ManagedReplicaPool, per_replica_concurrency, pool_global_limit,
};
use nanofaas_execution_runtime::resource_limits::{ContainerLimits, check_held_memory, mebibytes};
use nanofaas_execution_runtime::usage::FunctionUsage;

const REPLICA_LABEL: &str = "io.nanofaas.replica";
pub const BACKEND_ID: &str = "container-local";
pub const DEPLOYMENT_PREFIX_KEY: &str = "containerNamePrefix";
pub const INVOCATION_TARGET_KEY: &str = "invocationTargetInstance";
const READINESS_DEADLINE: Duration = Duration::from_secs(20);
/// Each one is a connection to the runtime.
const USAGES_AT_A_TIME: usize = 16;
const READINESS_POLL: Duration = Duration::from_millis(250);
/// Java ordinary teardown fallback when the function timeout is absent.
const DEFAULT_FUNCTION_TIMEOUT: Duration = Duration::from_secs(30);

pub enum DockerProviderError {
    Engine(DockerEngineError),
    Cli(CliError),
    Identity(&'static str),
    InvalidSpec(String),
    PortAllocation(std::io::Error),
    AdoptionProofMissing(String),
    ReadinessFailed(String),
    DrainPending(String),
    Rollback {
        cause: Box<DockerProviderError>,
        residual_ids: Vec<String>,
    },
    Cleanup(Vec<CleanupFailure>),
    NotDeployed(String),
    LimitsUnchanged(String),
}

impl fmt::Display for DockerProviderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Engine(error) => write!(formatter, "Docker Engine: {error}"),
            Self::Cli(error) => error.fmt(formatter),
            Self::Identity(reason) => write!(formatter, "container identity: {reason}"),
            Self::InvalidSpec(reason) => write!(formatter, "invalid specification: {reason}"),
            Self::PortAllocation(error) => {
                write!(formatter, "could not allocate a host port: {error}")
            }
            Self::AdoptionProofMissing(name) => {
                write!(
                    formatter,
                    "replica {name} has no positive idle-incarnation proof"
                )
            }
            Self::ReadinessFailed(name) => write!(formatter, "replica {name} did not become ready"),
            Self::NotDeployed(function) => write!(
                formatter,
                "Function '{function}' is not deployed on backend '{BACKEND_ID}'"
            ),
            Self::LimitsUnchanged(reason) => formatter.write_str(reason),
            Self::DrainPending(name) => {
                write!(
                    formatter,
                    "replica {name} did not drain before the deadline"
                )
            }
            Self::Rollback {
                cause,
                residual_ids,
            } => write!(
                formatter,
                "{cause}; rollback left {} container(s) pending: {}",
                residual_ids.len(),
                residual_ids.join(",")
            ),
            Self::Cleanup(failures) => write!(
                formatter,
                "container cleanup failed for {} resource(s): {}",
                failures.len(),
                failures
                    .iter()
                    .map(|failure| format!("{}: {}", failure.resource, failure.cause))
                    .collect::<Vec<_>>()
                    .join("; ")
            ),
        }
    }
}

impl fmt::Debug for DockerProviderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self}")
    }
}

impl std::error::Error for DockerProviderError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Engine(error) => Some(error),
            Self::Cli(error) => Some(error),
            Self::PortAllocation(error) => Some(error),
            Self::Rollback { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}

impl DockerProviderError {
    pub fn is_image_pull_failure(&self) -> bool {
        matches!(
            self,
            Self::Engine(DockerEngineError::PullFailed(_))
                | Self::Cli(CliError::Status {
                    operation: "pull",
                    ..
                })
        )
    }

    /// Physical resources that a failed rollback or cleanup could not remove.
    /// Callers retain these exact identities in the catalog recovery record so
    /// a later delete or restart can retry them. `None` means the provider owns
    /// no residual identity (or the failure is not a cleanup failure).
    pub fn cleanup_resources(&self) -> Option<Vec<String>> {
        match self {
            Self::Rollback { residual_ids, .. } if !residual_ids.is_empty() => {
                Some(residual_ids.clone())
            }
            Self::Cleanup(failures) if !failures.is_empty() => Some(
                failures
                    .iter()
                    .map(|failure| failure.resource.clone())
                    .collect(),
            ),
            _ => None,
        }
    }
}

impl From<DockerEngineError> for DockerProviderError {
    fn from(error: DockerEngineError) -> Self {
        Self::Engine(error)
    }
}

impl From<RuntimeError> for DockerProviderError {
    fn from(error: RuntimeError) -> Self {
        match error {
            RuntimeError::Engine(error) => Self::Engine(error),
            RuntimeError::Cli(error) => Self::Cli(error),
        }
    }
}

impl Drop for DockerProvider {
    fn drop(&mut self) {
        self.begin_shutdown();
    }
}

struct ObservedReplica {
    id: String,
    name: String,
    base_url: String,
    ready: bool,
    template: String,
    /// The limits this process last gave the container. `None` when nobody
    /// knows: the last change was not confirmed.
    // ponytail: a limit changed behind its back is not seen. Inspect the containers if that matters.
    limits: Option<ContainerLimits>,
    /// The physical occupancy owner for a one-shot replica. Occupancy is never
    /// mirrored outside this slot.
    slot: Option<Arc<OneShotReplica>>,
}

/// A replica retained for cleanup. The slot, when present, remains the only
/// occupancy authority across failed or timed-out deprovision attempts.
#[derive(Clone)]
struct PendingReplica {
    owned: OwnedReplica,
    slot: Option<Arc<OneShotReplica>>,
}

enum ObservedPhase {
    Vacant,
    Ready {
        invocation_target: String,
    },
    /// Cleanup-only survivors keyed by immutable Engine ID. Replica indexes are
    /// not identity here: a replacement may legitimately reuse an index.
    RemovalPending(Vec<PendingReplica>),
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Admission {
    epoch: u64,
    paused: bool,

    expires_at: Option<Instant>,
}

impl Admission {
    fn is_open(self) -> bool {
        if self
            .expires_at
            .is_some_and(|deadline| deadline <= Instant::now())
        {
            return false;
        }
        !self.paused
    }
}

pub struct AdmissionPause {
    epoch: u64,
    slots: Vec<std::sync::Weak<OneShotReplica>>,
}

pub enum ResumeAdmission {
    RequireIdle,
    RetainOccupied,
}

struct ObservedState {
    replicas: BTreeMap<i32, ObservedReplica>,
    admission: Admission,
    phase: ObservedPhase,
    /// Derived ordinary admission membership. One-shot functions never
    /// allocate a pool. A pool is retained across removal and explicitly
    /// closed before Engine mutation.
    pool: Option<Arc<ManagedReplicaPool>>,
    /// Committed function timeout; published only with a successful lifecycle
    /// commit. Java falls back to 30 s, distinct from readiness.
    function_timeout: Duration,
    /// Known unsuccessful startup-cleanup identities. Retried by a later live
    /// scale-up without fencing healthy retained replicas.
    cleanup: Vec<OwnedReplica>,
}

impl Default for ObservedState {
    fn default() -> Self {
        Self {
            replicas: BTreeMap::new(),
            admission: Admission::default(),
            phase: ObservedPhase::Vacant,
            pool: None,
            function_timeout: DEFAULT_FUNCTION_TIMEOUT,
            cleanup: Vec::new(),
        }
    }
}

impl ObservedState {
    fn take_for_removal(&mut self) -> Vec<PendingReplica> {
        if let Some(pool) = &self.pool {
            pool.close();
        }
        let mut pending: Vec<PendingReplica> = std::mem::take(&mut self.replicas)
            .into_iter()
            .map(|(index, replica)| {
                if let Some(slot) = &replica.slot {
                    slot.begin_drain();
                }
                PendingReplica {
                    owned: OwnedReplica {
                        id: replica.id,
                        name: replica.name,
                        replica_index: index,
                        base_url: Some(replica.base_url),
                        running: true,
                    },
                    slot: replica.slot,
                }
            })
            .collect();
        pending.extend(
            std::mem::take(&mut self.cleanup)
                .into_iter()
                .map(|owned| PendingReplica { owned, slot: None }),
        );
        pending
    }
}

/// Concrete ordinary admission lease plus the URL resolved from the same
/// observed Engine ID under the provider lock.
pub struct OrdinaryLease {
    lease: ManagedReplicaLease,
    endpoint_url: String,
}

impl OrdinaryLease {
    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    pub fn mark_dispatched(&mut self) -> bool {
        self.lease.mark_dispatched()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn backend(&self) -> &str {
        self.lease.backend()
    }
}

/// One bounded receipt observer per one-shot provider. The task owns a weak
/// edge to the provider, so dropping the provider (after DELETE or a failed
/// registration) ends the loop without a task per attempt. The interval is the
/// provider readiness poll; each pass scans only the slots currently in Sent
/// state.
struct ReleaseObserver {
    abort: AbortHandle,
    handle: TokioMutex<Option<JoinHandle<()>>>,
    released: Arc<Notify>,
}

enum OneShotAdmission {
    Granted(OneShotLease),
    Releasing { epoch: u64, until: Instant },
    Unavailable,
}

#[derive(Clone)]
pub enum DockerPlacement {
    Network(String),
    Host {
        ip: IpAddr,
        ports: Arc<HostPortAllocator>,
    },
}

pub struct DockerProvider {
    runtime: DockerRuntime,
    function: String,
    identity: ContainerIdentity,
    placement: DockerPlacement,
    readiness: ReadinessProbe,
    one_shot: bool,
    cpuset: Option<String>,
    strict_memory: bool,
    pub readiness_deadline: Duration,
    pub readiness_poll: Duration,
    state: Mutex<ObservedState>,
    /// Buffered send wake consumed by the single release observer. Slots share
    /// this handle; no per-attempt task or occupancy map is introduced.
    wake: Arc<Notify>,
    observer: OnceLock<ReleaseObserver>,
}

impl DockerProvider {
    pub fn new(
        runtime: impl Into<DockerRuntime>,
        function: &str,
        namespace: Option<&str>,
        saved_prefix: &str,
        placement: DockerPlacement,
        readiness: ReadinessProbe,
        one_shot: bool,
    ) -> Result<Self, DockerProviderError> {
        let identity = ContainerIdentity::for_saved(function, namespace, saved_prefix)
            .map_err(DockerProviderError::Identity)?;
        if matches!(&placement, DockerPlacement::Network(name) if name.is_empty()) {
            return Err(DockerProviderError::InvalidSpec(
                "named network must not be empty".to_owned(),
            ));
        }
        Ok(Self {
            runtime: runtime.into(),
            function: function.to_owned(),
            identity,
            placement,
            readiness,
            one_shot,
            cpuset: None,
            strict_memory: false,
            readiness_deadline: READINESS_DEADLINE,
            readiness_poll: READINESS_POLL,
            state: Mutex::new(ObservedState::default()),
            wake: Arc::new(Notify::new()),
            observer: OnceLock::new(),
        })
    }

    pub fn with_runtime_constraints(mut self, cpuset: Option<String>, strict_memory: bool) -> Self {
        self.cpuset = cpuset.filter(|value| !nanofaas_core_api::java_text::java_is_blank(value));
        self.strict_memory = strict_memory;
        self
    }

    pub fn saved_prefix(&self) -> &str {
        self.identity.prefix()
    }

    pub fn is_one_shot(&self) -> bool {
        self.one_shot
    }

    /// Only a vacant provider without outstanding cleanup can be forgotten
    /// after a failed registration.
    pub fn is_vacant(&self) -> bool {
        let state = self.state();
        matches!(state.phase, ObservedPhase::Vacant) && state.cleanup.is_empty()
    }

    /// Start the single bounded receipt observer for a one-shot provider. The
    /// lifecycle calls this after wrapping the provider in an `Arc`; ordinary
    /// providers never schedule runtime probes. A second call is a no-op.
    /// The task waits on a buffered send wake, so an idle provider performs no
    /// slot clone or runtime request. Once woken it polls only while at least
    /// one slot is Sent, then returns to the idle wait.
    pub fn start_release_observer(self: &Arc<Self>) {
        if !self.one_shot {
            return;
        }
        self.observer.get_or_init(|| {
            let wake = Arc::clone(&self.wake);
            let released = Arc::new(Notify::new());
            let release_notification = Arc::clone(&released);
            let weak = Arc::downgrade(self);
            let interval = self.readiness_poll.max(Duration::from_millis(1));
            let handle = tokio::spawn(async move {
                loop {
                    wake.notified().await;
                    loop {
                        let Some(provider) = weak.upgrade() else {
                            return;
                        };
                        let slots = provider.sent_slots();
                        if slots.is_empty() {
                            break;
                        }
                        let readiness = provider.readiness.clone();
                        // A removed provider can drop and abort this task
                        // even while a runtime receipt request is in flight.
                        drop(provider);
                        for slot in slots {
                            if slot.observe_release(&readiness).await {
                                release_notification.notify_waiters();
                            }
                        }
                        sleep(interval).await;
                    }
                }
            });
            ReleaseObserver {
                abort: handle.abort_handle(),
                handle: TokioMutex::new(Some(handle)),
                released,
            }
        });
    }

    /// Clone only sent slots. Reserved and idle slots do not allocate in an
    /// observation pass. Removal-pending slots remain eligible so a confirmed
    /// release can make a later drain succeed.
    fn sent_slots(&self) -> Vec<Arc<OneShotReplica>> {
        let state = self.state();
        match &state.phase {
            ObservedPhase::Ready { .. } => state
                .replicas
                .values()
                .filter(|replica| replica.ready)
                .filter_map(|replica| replica.slot.as_ref())
                .filter(|slot| slot.is_sent())
                .cloned()
                .collect(),
            ObservedPhase::RemovalPending(replicas) => replicas
                .iter()
                .filter_map(|replica| replica.slot.as_ref())
                .filter(|slot| slot.is_sent())
                .cloned()
                .collect(),
            ObservedPhase::Vacant => Vec::new(),
        }
    }

    pub fn begin_shutdown(&self) {
        if let Some(observer) = self.observer.get() {
            observer.abort.abort();
        }
    }

    pub async fn join_shutdown(&self) -> Result<(), String> {
        self.begin_shutdown();
        let Some(observer) = self.observer.get() else {
            return Ok(());
        };
        let mut handle = observer.handle.lock().await;
        let Some(join) = handle.as_mut() else {
            return Ok(());
        };
        // Keep ownership in the provider if the caller cancels this join.
        let result = (&mut *join).await;
        handle.take();
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(format!("one-shot release observer failed: {error}")),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, ObservedState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn addressing(&self) -> ReplicaAddressing {
        match &self.placement {
            DockerPlacement::Network(name) => ReplicaAddressing::Network { name: name.clone() },
            DockerPlacement::Host { ip, .. } => ReplicaAddressing::Host {
                bind_host: Some(ip.to_string()),
            },
        }
    }

    fn adopt_one_shot(
        &self,
        id: &str,
        name: &str,
        base_url: &str,
        incarnation: &str,
    ) -> Result<Arc<OneShotReplica>, DockerProviderError> {
        OneShotReplica::adopt_with_incarnation_and_wake(
            id.to_owned(),
            base_url.to_owned(),
            incarnation.to_owned(),
            Arc::clone(&self.wake),
        )
        .map(Arc::new)
        .ok_or_else(|| DockerProviderError::AdoptionProofMissing(name.to_owned()))
    }

    fn build_ordinary_pool(
        &self,
        spec: &FunctionSpec,
        backends: Vec<String>,
    ) -> Option<Arc<ManagedReplicaPool>> {
        if self.one_shot {
            return None;
        }
        let pool = ManagedReplicaPool::new();
        update_ordinary_membership(&pool, spec, backends);
        Some(Arc::new(pool))
    }

    /// Ordinary admission selects an immutable Engine ID from the derived
    /// pool and resolves its observed URL under the provider lock. A retired
    /// ID cannot resolve to a replacement at the same endpoint URL.
    pub fn acquire_ordinary(&self) -> Option<OrdinaryLease> {
        if self.one_shot {
            return None;
        }
        let state = self.state();
        if !matches!(state.phase, ObservedPhase::Ready { .. }) {
            return None;
        }
        let lease = state.pool.as_ref()?.acquire()?;
        let backend = lease.backend().to_owned();
        let endpoint_url = state
            .replicas
            .values()
            .find(|replica| replica.ready && replica.slot.is_none() && replica.id == backend)
            .map(|replica| format!("{}/invoke", replica.base_url.trim_end_matches('/')))?;
        Some(OrdinaryLease {
            lease,
            endpoint_url,
        })
    }

    /// Serializes the function-wide ownership check and the reservation under
    /// the provider lock. A slot that owns the execution denies every other
    /// route, including a different attempt or a different idle replica.
    pub fn acquire_one_shot(&self, execution_id: &str, attempt: i32) -> Option<OneShotLease> {
        match self.try_one_shot(execution_id, attempt, false, None) {
            OneShotAdmission::Granted(lease) => Some(lease),
            _ => None,
        }
    }

    pub async fn acquire_releasing_one_shot(
        &self,
        execution_id: &str,
        attempt: i32,
        deadline: Instant,
    ) -> Option<OneShotLease> {
        let mut deadline = deadline;
        let mut epoch = None;
        loop {
            // Register before reading the slots so a release between the
            // availability check and the await cannot strand this waiter.
            let released = self.observer.get()?.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if Instant::now() >= deadline {
                return None;
            }
            match self.try_one_shot(execution_id, attempt, true, epoch) {
                OneShotAdmission::Granted(lease) => {
                    return (Instant::now() < deadline).then_some(lease);
                }
                OneShotAdmission::Unavailable => return None,
                OneShotAdmission::Releasing {
                    epoch: current,
                    until,
                } => {
                    epoch = Some(current);
                    deadline = deadline.min(until);
                }
            }
            tokio::time::timeout_at(deadline, released).await.ok()?;
        }
    }

    fn try_one_shot(
        &self,
        execution_id: &str,
        attempt: i32,
        wait_for_release: bool,
        waiting_epoch: Option<u64>,
    ) -> OneShotAdmission {
        if !self.one_shot {
            return OneShotAdmission::Unavailable;
        }
        let state = self.state();
        if !state.admission.is_open()
            || waiting_epoch.is_some_and(|epoch| epoch != state.admission.epoch)
            || !matches!(state.phase, ObservedPhase::Ready { .. })
        {
            return OneShotAdmission::Unavailable;
        }
        // Finish the function-wide duplicate check before trying any slot.
        if state
            .replicas
            .values()
            .filter_map(|replica| replica.slot.as_ref())
            .any(|slot| slot.owns_execution(execution_id))
        {
            return OneShotAdmission::Unavailable;
        }
        // The observer can release a slot without the provider lock. Read
        // pending releases first, then try the slots, as the Java pool does.
        let mut ready_slots = state
            .replicas
            .values()
            .filter(|replica| replica.ready)
            .filter_map(|replica| replica.slot.as_ref());
        let until = if wait_for_release {
            let now = Instant::now();
            ready_slots
                .clone()
                .filter_map(|slot| slot.release_wait_until(now))
                .max()
        } else {
            None
        };
        if let Some(lease) = ready_slots.find_map(|slot| slot.acquire(execution_id, attempt)) {
            OneShotAdmission::Granted(lease)
        } else if let Some(until) = until {
            OneShotAdmission::Releasing {
                epoch: state.admission.epoch,
                until,
            }
        } else {
            OneShotAdmission::Unavailable
        }
    }

    /// Observe the dispatch in this function without blocking on other
    /// replicas. The slot rechecks its attempt after the provider lock drops.
    #[cfg(any(
        feature = "test-support",
        all(test, feature = "container-deployment-provider")
    ))]
    pub async fn observe_release(
        &self,
        execution_id: &str,
        attempt: i32,
        deadline: Instant,
    ) -> bool {
        if Instant::now() >= deadline {
            return false;
        }
        let slot = {
            let state = self.state();
            match &state.phase {
                ObservedPhase::Ready { .. } => state
                    .replicas
                    .values()
                    .filter_map(|replica| replica.slot.as_ref())
                    .find(|slot| slot.owns_execution(execution_id)),
                ObservedPhase::RemovalPending(replicas) => replicas
                    .iter()
                    .filter_map(|replica| replica.slot.as_ref())
                    .find(|slot| slot.owns_execution(execution_id)),
                ObservedPhase::Vacant => None,
            }
            .cloned()
        };
        let Some(slot) = slot else { return false };
        tokio::time::timeout_at(
            deadline,
            slot.observe_release_for(&self.readiness, execution_id, attempt),
        )
        .await
        .unwrap_or(false)
    }

    /// Idempotent on published ready state. A fresh target is allocated only
    /// for a new deployment generation; the published target is reused.
    pub async fn provision(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
    ) -> Result<ProvisionResult, DockerProviderError> {
        validate_spec(spec, &self.function)?;
        validate_desired(desired_replicas)?;

        let published_target = {
            let state = self.state();
            match &state.phase {
                ObservedPhase::RemovalPending(_) => {
                    return Err(DockerProviderError::InvalidSpec(
                        "provision refused while removal is pending".to_owned(),
                    ));
                }
                ObservedPhase::Ready { invocation_target } => Some(invocation_target.clone()),
                ObservedPhase::Vacant => None,
            }
        };
        if let Some(target) = published_target {
            return Ok(self.result(spec, &target));
        }

        let candidates: BTreeMap<i32, ObservedReplica> = self
            .create_replicas(spec, 1..=desired_replicas)
            .await?
            .into_iter()
            .collect();
        Ok(self.publish_ready(spec, candidates))
    }

    /// Restart reconcile. Discovery and every proof complete before mutation.
    /// Candidates are built directly by index from verified discovery and new
    /// ready handles; stale observations never suppress replacement. State is
    /// published only after all actions succeed.
    pub async fn reconcile(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
    ) -> Result<ProvisionResult, DockerProviderError> {
        validate_spec(spec, &self.function)?;
        validate_desired(desired_replicas)?;
        if matches!(self.state().phase, ObservedPhase::RemovalPending(_)) {
            return Err(DockerProviderError::InvalidSpec(
                "reconcile refused while removal is pending".to_owned(),
            ));
        }
        // Remove acknowledged-but-unpublished startup handles before discovery.
        // Otherwise discovery could adopt one and a later scale-up would delete
        // an already routed container.
        let cleanup_failures = self.retry_startup_cleanup().await;
        if !cleanup_failures.is_empty() {
            // Healthy existing routes stay untouched on cleanup failure.
            return Err(DockerProviderError::Cleanup(cleanup_failures));
        }
        let discovered = self
            .runtime
            .list_owned(
                self.identity.label(),
                self.identity.prefix(),
                &self.addressing(),
            )
            .await?;
        validate_discovery(&discovered)?;

        let mut candidates: BTreeMap<i32, ObservedReplica> = BTreeMap::new();
        let mut remove: Vec<(OwnedReplica, Option<Arc<OneShotReplica>>)> = Vec::new();
        let desired_template = template_fingerprint(spec);
        for replica in discovered {
            if self.one_shot && !replica.running {
                return Err(DockerProviderError::InvalidSpec(format!(
                    "stopped one-shot replica {} is not eligible for restart reconcile",
                    replica.name
                )));
            }
            let mut incarnation = None;
            if self.one_shot {
                let Some(base_url) = replica.base_url.as_deref() else {
                    return Err(DockerProviderError::AdoptionProofMissing(replica.name));
                };
                let Some(proof) = self.readiness.idle_incarnation(base_url).await else {
                    return Err(DockerProviderError::AdoptionProofMissing(replica.name));
                };
                incarnation = Some(proof);
            }
            let in_range = replica.running && replica.replica_index <= desired_replicas;
            let matches = if in_range {
                let config = self.runtime.inspect_config(&replica.id).await?;
                // Older NanoFaaS containers predate the template label. Keep the
                // timeout proof and reject a known image mismatch on those only.
                let label = config
                    .labels
                    .as_ref()
                    .and_then(|labels| labels.get(TEMPLATE_LABEL));
                config.timeout_ms == spec.timeout_ms
                    && match label {
                        Some(applied) => applied == &desired_template,
                        None => config.image.is_none() || config.image == spec.image,
                    }
            } else {
                false
            };
            if !matches {
                // A tracked matching Engine ID owns admission and must be
                // fenced. An untracked excess replica has no provider slot;
                // its read-only idle proof is sufficient for removal.
                let tracked_slot = {
                    let state = self.state();
                    state
                        .replicas
                        .get(&replica.replica_index)
                        .filter(|tracked| tracked.id == replica.id)
                        .and_then(|tracked| tracked.slot.clone())
                };
                remove.push((replica, tracked_slot));
                continue;
            }
            let Some(base_url) = replica.base_url else {
                return Err(DockerProviderError::ReadinessFailed(replica.name));
            };
            if !self
                .readiness
                .wait_ready(&base_url, self.readiness_deadline, self.readiness_poll)
                .await
            {
                return Err(DockerProviderError::ReadinessFailed(replica.name));
            }
            let slot = if self.one_shot {
                let Some(incarnation) = incarnation.as_deref() else {
                    return Err(DockerProviderError::AdoptionProofMissing(replica.name));
                };
                let tracked = self
                    .state()
                    .replicas
                    .get(&replica.replica_index)
                    .and_then(|replica| replica.slot.as_ref())
                    .filter(|slot| slot.matches_runtime(&replica.id, incarnation))
                    .cloned();
                Some(match tracked {
                    Some(slot) => slot,
                    None => {
                        self.adopt_one_shot(&replica.id, &replica.name, &base_url, incarnation)?
                    }
                })
            } else {
                None
            };
            candidates.insert(
                replica.replica_index,
                ObservedReplica {
                    id: replica.id,
                    name: replica.name,
                    base_url,
                    ready: true,
                    template: desired_template.clone(),
                    limits: Some(limits_of(spec)),
                    slot,
                },
            );
        }

        remove.sort_by_key(|(replica, _)| std::cmp::Reverse(replica.replica_index));
        let removal_pool = self.state().pool.clone();
        for (replica, slot) in &remove {
            if let Some(tracked) = self.state().replicas.get_mut(&replica.replica_index) {
                tracked.ready = false;
            }
            if let Some(slot) = slot {
                slot.begin_drain();
            } else if let Some(pool) = &removal_pool {
                // Ordinary removal fences the derived admission slot before
                // any Engine mutation.
                pool.begin_drain(&replica.id);
            }
        }
        let deadline = Instant::now() + self.readiness_deadline;
        for (replica, slot) in &remove {
            let drained = match slot {
                Some(slot) => slot.wait_drained(&self.readiness, deadline).await,
                None => match &removal_pool {
                    Some(pool) => pool.wait_drained(&replica.id, deadline).await,
                    None => true,
                },
            };
            if !drained {
                return Err(DockerProviderError::DrainPending(replica.name.clone()));
            }
        }
        for (replica, slot) in remove {
            self.runtime.remove_container(&replica.id).await?;
            if let Some(slot) = slot {
                let _ = slot.confirm_removed(&replica.id);
            }
        }

        // Lazy, proportional to actual candidates. Do not allocate a
        // 1..=desired vector; the API can carry i32::MAX.
        let missing = (1..=desired_replicas).filter(|index| !candidates.contains_key(index));
        let started = self.create_replicas(spec, missing).await?;
        candidates.extend(started);

        Ok(self.publish_ready(spec, candidates))
    }

    fn publish_ready(
        &self,
        spec: &FunctionSpec,
        candidates: BTreeMap<i32, ObservedReplica>,
    ) -> ProvisionResult {
        let pool = self.build_ordinary_pool(spec, ordinary_backends(&candidates));
        let target = fresh_target();
        {
            let mut state = self.state();
            // Same Engine ID and URL can belong to a fresh invocation target.
            if let Some(previous) = state.pool.take() {
                previous.close();
            }
            for (index, previous) in &state.replicas {
                if let Some(slot) = &previous.slot
                    && !candidates
                        .get(index)
                        .and_then(|replica| replica.slot.as_ref())
                        .is_some_and(|candidate| Arc::ptr_eq(candidate, slot))
                {
                    slot.begin_drain();
                }
            }
            state.replicas = candidates;
            state.phase = ObservedPhase::Ready {
                invocation_target: target.clone(),
            };
            state.pool = pool;
            state.function_timeout = function_timeout(spec);
        }
        self.result(spec, &target)
    }

    /// Live scale-down. Caller-serialized with lifecycle mutation; the durable
    /// desired state is owned elsewhere and is not touched here. Departing
    /// replicas are removed highest index first under the existing invocation
    /// target. A failed drain or removal stops the operation and keeps every
    /// surviving ID tracked. Failed one-shot departures stay fenced.
    pub async fn scale_down(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
    ) -> Result<(), DockerProviderError> {
        validate_spec(spec, &self.function)?;
        validate_desired(desired_replicas)?;

        let (departing, pool) = {
            let state = self.state();
            if !matches!(state.phase, ObservedPhase::Ready { .. }) {
                return Err(DockerProviderError::InvalidSpec(
                    "scale-down requires a ready invocation target".to_owned(),
                ));
            }
            let indexes: Vec<i32> = state
                .replicas
                .range((
                    std::ops::Bound::Excluded(desired_replicas),
                    std::ops::Bound::Unbounded,
                ))
                .rev()
                .map(|(index, _)| *index)
                .collect();
            (indexes, state.pool.clone())
        };

        for index in departing {
            self.drain_and_remove_replica(spec, index, pool.as_deref())
                .await?;
        }
        Ok(())
    }

    /// Keep a replica fenced until its outstanding work finishes and the
    /// Engine confirms removal. The caller serializes mutations of the index.
    async fn drain_and_remove_replica(
        &self,
        spec: &FunctionSpec,
        index: i32,
        pool: Option<&ManagedReplicaPool>,
    ) -> Result<(), DockerProviderError> {
        let (id, name, slot, was_ready) = {
            let mut state = self.state();
            let replica = state
                .replicas
                .get_mut(&index)
                .expect("caller owns scale mutation");
            let was_ready = std::mem::replace(&mut replica.ready, false);
            if let Some(slot) = &replica.slot {
                slot.begin_drain();
            } else if let Some(pool) = pool {
                pool.begin_drain(&replica.id);
            }
            (
                replica.id.clone(),
                replica.name.clone(),
                replica.slot.clone(),
                was_ready,
            )
        };
        let deadline = Instant::now() + self.readiness_deadline;
        let drained = match (&slot, pool) {
            (Some(slot), _) => slot.wait_drained(&self.readiness, deadline).await,
            (None, Some(pool)) => pool.wait_drained(&id, deadline).await,
            (None, None) => true,
        };
        let result = if drained {
            self.runtime
                .remove_container(&id)
                .await
                .map_err(DockerProviderError::from)
        } else {
            Err(DockerProviderError::DrainPending(name))
        };
        {
            let mut state = self.state();
            if result.is_ok() {
                if let Some(slot) = slot {
                    let _ = slot.confirm_removed(&id);
                }
                state.replicas.remove(&index);
            } else if pool.is_some() && was_ready {
                // Java republishes the surviving ordinary membership on failure.
                state
                    .replicas
                    .get_mut(&index)
                    .expect("failed removal remains tracked")
                    .ready = true;
            }
            if let Some(pool) = pool {
                update_ordinary_membership(pool, spec, ordinary_backends(&state.replicas));
            }
        }
        result
    }

    /// Live scale-up. Starts only indexes missing from the actual observed
    /// membership, in ascending order, while the invocation target and the
    /// ordinary pool authority stay unchanged. Successful startup commits a
    /// contiguous prefix; a failure cleans only the unpublished handle by its
    /// exact Engine ID and leaves healthy retained replicas serving.
    pub async fn scale_up(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
    ) -> Result<(), DockerProviderError> {
        validate_spec(spec, &self.function)?;
        validate_desired(desired_replicas)?;

        // Ready is checked before any cleanup I/O.
        let existing: std::collections::BTreeSet<i32> = {
            let state = self.state();
            if !matches!(state.phase, ObservedPhase::Ready { .. }) {
                return Err(DockerProviderError::InvalidSpec(
                    "scale-up requires a ready invocation target".to_owned(),
                ));
            }
            state.replicas.keys().copied().collect()
        };

        let cleanup_failures = self.retry_startup_cleanup().await;
        if !cleanup_failures.is_empty() {
            return Err(DockerProviderError::Cleanup(cleanup_failures));
        }

        // Lazy over the requested range; no eager capacity-length vector.
        let mut missing = (1..=desired_replicas).filter(|index| !existing.contains(index));
        let Some(first) = missing.next() else {
            return Ok(());
        };

        let image = image(spec)?;
        self.runtime.ensure_image(image).await?;
        for index in std::iter::once(first).chain(missing) {
            self.start_live_replica(spec, image, index).await?;
        }
        Ok(())
    }

    /// Install a public PATCH in the existing invocation target. Retry the
    /// desired specification against observed replicas, even when the catalog
    /// already saved the same specification on a previous call.
    pub async fn update_spec(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        rollout: bool,
    ) -> Result<(), DockerProviderError> {
        validate_spec(spec, &self.function)?;
        validate_desired(desired_replicas)?;
        let (current, pool) = {
            let state = self.state();
            if !matches!(state.phase, ObservedPhase::Ready { .. }) {
                return Err(DockerProviderError::InvalidSpec(
                    "update requires a ready invocation target".to_owned(),
                ));
            }
            if !rollout {
                if let Some(pool) = &state.pool {
                    update_ordinary_membership(pool, spec, ordinary_backends(&state.replicas));
                }
                return Ok(());
            }
            let current: BTreeMap<_, _> = state
                .replicas
                .iter()
                .map(|(&index, replica)| (index, replica.template.clone()))
                .collect();
            (current, state.pool.clone())
        };

        let cleanup_failures = self.retry_startup_cleanup().await;
        if !cleanup_failures.is_empty() {
            return Err(DockerProviderError::Cleanup(cleanup_failures));
        }

        let desired_template = template_fingerprint(spec);
        let mut outstanding = (1..=desired_replicas)
            .rev()
            .filter(|index| current.get(index) != Some(&desired_template));
        if let Some(first) = outstanding.next() {
            let image = image(spec)?;
            self.runtime.ensure_image(image).await?;
            for index in std::iter::once(first).chain(outstanding) {
                if current.contains_key(&index) {
                    self.drain_and_remove_replica(spec, index, pool.as_deref())
                        .await?;
                }
                self.start_live_replica(spec, image, index).await?;
            }
        }

        let mut state = self.state();
        state.function_timeout = function_timeout(spec);
        if let Some(pool) = &state.pool {
            update_ordinary_membership(pool, spec, ordinary_backends(&state.replicas));
        }
        Ok(())
    }

    /// Move every running replica to the limits of `spec` without restarting
    /// it. Each one is attempted: one that is gone must not keep the others on
    /// the old limits.
    pub async fn set_resources(&self, spec: &FunctionSpec) -> Result<(), DockerProviderError> {
        let containers: Vec<i32> = {
            let state = self.state();
            if !matches!(state.phase, ObservedPhase::Ready { .. }) {
                return Err(DockerProviderError::NotDeployed(self.function.clone()));
            }
            state.replicas.keys().copied().collect()
        };
        let mut failures = Vec::new();
        for index in &containers {
            if let Err(reason) = self.update_resources(spec, *index).await {
                failures.push(reason);
            }
        }
        match failures.first() {
            None => Ok(()),
            Some(first) => Err(DockerProviderError::LimitsUnchanged(format!(
                "The limits of {} of {} replicas of function '{}' were not changed: {first}",
                failures.len(),
                containers.len(),
                self.function
            ))),
        }
    }

    /// Gives one replica all the limits, or none: memory below what it holds
    /// would make the kernel kill it.
    async fn update_resources(&self, spec: &FunctionSpec, index: i32) -> Result<(), String> {
        let limits = limits_of(spec);
        // Until the runtime confirms, nobody knows what the container has.
        let Some((id, name)) = self.state().replicas.get_mut(&index).map(|replica| {
            replica.limits = None;
            (replica.id.clone(), replica.name.clone())
        }) else {
            return Ok(());
        };
        if let Some(memory) = limits.memory_mib {
            let failed = |error: RuntimeError| error.to_string();
            // Asked each time: an adopted container, or one whose last update
            // failed, may have any limit.
            let current = self.runtime.memory_limit(&id).await.map_err(failed)?;
            if mebibytes(memory) < current {
                let held = self.runtime.memory_usage(&id).await.map_err(failed)?;
                check_held_memory(&name, held, memory)?;
            }
        }
        if let Some(resources) = &spec.resources {
            self.runtime
                .update_resources(&id, resources, self.strict_memory)
                .await
                .map_err(|error| error.to_string())?;
        }
        if let Some(replica) = self.state().replicas.get_mut(&index) {
            replica.limits = Some(limits);
        }
        Ok(())
    }

    /// Replicas, and how many run with the limits of `spec`.
    pub fn resource_status(&self, spec: &FunctionSpec) -> ResourceStatus {
        let limits = Some(limits_of(spec));
        let state = self.state();
        let applied = state
            .replicas
            .values()
            .filter(|replica| replica.limits == limits);
        ResourceStatus {
            replicas: i32::try_from(state.replicas.len()).unwrap_or(i32::MAX),
            applied_replicas: i32::try_from(applied.count()).unwrap_or(i32::MAX),
        }
    }

    /// Reads every running replica and returns at `deadline`, with what is
    /// known by then.
    pub async fn usage(&self, deadline: Instant) -> FunctionUsage {
        let containers: Vec<_> = {
            let state = self.state();
            if !matches!(state.phase, ObservedPhase::Ready { .. }) {
                let reason = DockerProviderError::NotDeployed(self.function.clone());
                return FunctionUsage::unavailable(reason.to_string());
            }
            let replicas = state.replicas.values();
            replicas
                .map(|it| (it.id.clone(), it.name.clone()))
                .collect()
        };
        let turns = Arc::new(Semaphore::new(USAGES_AT_A_TIME));
        let mut readings = JoinSet::new();
        for (id, name) in containers {
            let (runtime, turns) = (self.runtime.clone(), Arc::clone(&turns));
            readings.spawn(async move {
                let reading = tokio::time::timeout_at(deadline, async {
                    let _turn = turns.acquire().await;
                    runtime.usage(&id).await
                });
                let reason = match reading.await {
                    Ok(Ok(usage)) => return Ok(usage),
                    Ok(Err(reason)) => reason,
                    Err(_) => "no answer in time".to_owned(),
                };
                Err(format!(
                    "Docker does not report the usage of container '{name}': {reason}"
                ))
            });
        }
        let mut usage = FunctionUsage::default();
        while let Some(reading) = readings.join_next().await {
            match reading.unwrap_or_else(|panic| Err(panic.to_string())) {
                Ok(replica) => usage.replicas.push(replica),
                Err(reason) => usage.missing = Some(reason),
            }
        }
        usage
    }

    async fn start_live_replica(
        &self,
        spec: &FunctionSpec,
        image: &str,
        index: i32,
    ) -> Result<(), DockerProviderError> {
        let handle = self
            .runtime
            .create_container(self.run_spec(spec, image, index)?)
            .await?;
        // Hold the acknowledged ID from create through start and
        // readiness. Neither await can leave it outside observed state.
        self.record_unpublished(&handle);
        if let Err(error) = self.runtime.start_container(&handle).await {
            return Err(self.fail_scale_up(error.into(), handle).await);
        }
        if !self
            .readiness
            .wait_ready(
                &handle.base_url,
                self.readiness_deadline,
                self.readiness_poll,
            )
            .await
        {
            return Err(self
                .fail_scale_up(
                    DockerProviderError::ReadinessFailed(handle.name.clone()),
                    handle,
                )
                .await);
        }
        let slot = if self.one_shot {
            let Some(incarnation) = self.readiness.idle_incarnation(&handle.base_url).await else {
                return Err(self
                    .fail_scale_up(
                        DockerProviderError::AdoptionProofMissing(handle.name.clone()),
                        handle,
                    )
                    .await);
            };
            match self.adopt_one_shot(&handle.id, &handle.name, &handle.base_url, &incarnation) {
                Ok(slot) => Some(slot),
                Err(error) => {
                    return Err(self.fail_scale_up(error, handle).await);
                }
            }
        } else {
            None
        };

        // Clear the unpublished identity and publish this ready prefix
        // member atomically under the state lock, before the next await.
        self.commit_ready_handle(
            spec,
            index,
            ObservedReplica {
                id: handle.id,
                name: handle.name,
                base_url: handle.base_url,
                ready: true,
                template: template_fingerprint(spec),
                limits: Some(limits_of(spec)),
                slot,
            },
        );
        Ok(())
    }

    fn record_unpublished(&self, handle: &ContainerHandle) {
        let mut state = self.state();
        if !state.cleanup.iter().any(|replica| replica.id == handle.id) {
            state.cleanup.push(OwnedReplica {
                id: handle.id.clone(),
                name: handle.name.clone(),
                replica_index: handle.replica_index,
                base_url: None,
                running: false,
            });
        }
    }

    fn commit_ready_handle(&self, spec: &FunctionSpec, index: i32, replica: ObservedReplica) {
        let mut state = self.state();
        state.cleanup.retain(|pending| pending.id != replica.id);
        state.replicas.insert(index, replica);
        if let Some(pool) = &state.pool {
            update_ordinary_membership(pool, spec, ordinary_backends(&state.replicas));
        }
    }

    async fn retry_startup_cleanup(&self) -> Vec<CleanupFailure> {
        let cleanup = { self.state().cleanup.clone() };
        let mut failures = Vec::new();
        for owned in cleanup {
            match self.runtime.remove_container(&owned.id).await {
                Ok(()) => {
                    self.state()
                        .cleanup
                        .retain(|replica| replica.id != owned.id);
                }
                Err(error) => failures.push(CleanupFailure {
                    resource: owned.name,
                    cause: error.to_string(),
                }),
            }
        }
        failures
    }

    async fn fail_scale_up(
        &self,
        cause: DockerProviderError,
        handle: ContainerHandle,
    ) -> DockerProviderError {
        match self.runtime.remove_container(&handle.id).await {
            Ok(()) => {
                self.state()
                    .cleanup
                    .retain(|replica| replica.id != handle.id);
                cause
            }
            Err(_) => DockerProviderError::Rollback {
                cause: Box::new(cause),
                residual_ids: vec![handle.id],
            },
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn seed_observed_for_test(
        &self,
        spec: &FunctionSpec,
        replicas: Vec<(i32, String, String)>,
    ) -> String {
        let target = fresh_target();
        let mut state = self.state();
        state.replicas = replicas
            .into_iter()
            .map(|(index, id, base_url)| {
                (
                    index,
                    ObservedReplica {
                        id,
                        name: format!("{}-r{index}", self.identity.prefix()),
                        base_url,
                        ready: true,
                        template: template_fingerprint(spec),
                        limits: Some(limits_of(spec)),
                        slot: None,
                    },
                )
            })
            .collect();
        state.phase = ObservedPhase::Ready {
            invocation_target: target.clone(),
        };
        let backends = ordinary_backends(&state.replicas);
        let per_replica = per_replica_concurrency(spec.concurrency);
        let pool = ManagedReplicaPool::new();
        pool.update_backends(backends.clone());
        let _ = pool.update_limits(
            pool_global_limit(backends.len(), per_replica),
            per_replica as usize,
        );
        state.pool = Some(Arc::new(pool));
        target
    }

    pub fn pause_admission(&self) -> Option<AdmissionPause> {
        let mut state = self.state();
        if !self.one_shot || !matches!(state.phase, ObservedPhase::Ready { .. }) {
            return None;
        }
        let epoch = nanofaas_execution_runtime::generation::allocate()?;
        let slots = state
            .replicas
            .values()
            .filter_map(|replica| replica.slot.as_ref().map(Arc::downgrade))
            .collect();
        state.admission = Admission {
            epoch,
            paused: true,
            expires_at: None,
        };
        if let Some(observer) = self.observer.get() {
            observer.released.notify_waiters();
        }
        Some(AdmissionPause { epoch, slots })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn resume_admission(
        &self,
        token: &AdmissionPause,
        mode: ResumeAdmission,
        expires_at: Option<Instant>,
    ) -> bool {
        self.resume_admission_before(token, mode, expires_at, expires_at)
    }

    pub fn resume_admission_before(
        &self,
        token: &AdmissionPause,
        mode: ResumeAdmission,
        resume_before: Option<Instant>,
        expires_at: Option<Instant>,
    ) -> bool {
        let mut state = self.state();
        if !matches!(state.phase, ObservedPhase::Ready { .. })
            || !state.admission.paused
            || state.admission.epoch != token.epoch
        {
            return false;
        }
        let mut current = state
            .replicas
            .values()
            .filter_map(|replica| replica.slot.as_ref());
        if !current
            .clone()
            .map(Arc::as_ptr)
            .eq(token.slots.iter().map(std::sync::Weak::as_ptr))
            || current.any(|slot| {
                !slot.routable()
                    || (matches!(mode, ResumeAdmission::RequireIdle) && !slot.is_idle())
            })
        {
            return false;
        }
        let now = Instant::now();
        if resume_before.is_some_and(|deadline| deadline <= now)
            || expires_at.is_some_and(|deadline| deadline <= now)
        {
            return false;
        }
        state.admission.paused = false;
        state.admission.expires_at = expires_at;
        true
    }

    fn routed_one_shot_slots(state: &ObservedState) -> impl Iterator<Item = &Arc<OneShotReplica>> {
        state
            .replicas
            .values()
            .filter(|replica| replica.ready)
            .filter_map(|replica| replica.slot.as_ref())
            .filter(|slot| slot.routable())
    }

    pub fn replica_status(&self, desired_replicas: i32) -> ReplicaStatus {
        let ready_replicas = self
            .state()
            .replicas
            .values()
            .filter(|replica| replica.ready)
            .count() as i32;
        ReplicaStatus {
            desired_replicas,
            ready_replicas,
        }
    }

    pub async fn observe_replica_status(&self, desired_replicas: i32) -> Option<ReplicaStatus> {
        if !self.one_shot {
            return Some(self.replica_status(desired_replicas));
        }

        let (snapshot, admission): (Vec<_>, _) = {
            let state = self.state();
            if !matches!(state.phase, ObservedPhase::Ready { .. }) {
                return None;
            }
            if !state.admission.is_open() {
                return Some(ReplicaStatus {
                    desired_replicas,
                    ready_replicas: 0,
                });
            }
            (
                Self::routed_one_shot_slots(&state).cloned().collect(),
                state.admission,
            )
        };
        let ready_replicas = tokio::time::timeout(self.readiness_deadline, async {
            let mut ready = 0;
            for slot in &snapshot {
                ready += i32::from(slot.observe_capacity(&self.readiness).await);
            }
            ready
        })
        .await
        .ok()?;

        let state = self.state();
        let same_slots = Self::routed_one_shot_slots(&state)
            .map(Arc::as_ptr)
            .eq(snapshot.iter().map(Arc::as_ptr));
        (matches!(state.phase, ObservedPhase::Ready { .. })
            && same_slots
            && admission == state.admission
            && admission.is_open())
        .then_some(ReplicaStatus {
            desired_replicas,
            ready_replicas,
        })
    }

    /// Fences observed admission and removes every tracked replica through the
    /// shared cleanup path. Failed discovery keeps the Java deprovision
    /// contract: known immutable IDs are still attempted and failures remain
    /// pending. A successful cleanup resets the phase to vacant.
    pub async fn deprovision(&self) -> Result<(), DockerProviderError> {
        let (pending, ordinary_pool, function_timeout) = {
            let mut state = self.state();
            let pending = match &state.phase {
                ObservedPhase::RemovalPending(survivors) => survivors.clone(),
                ObservedPhase::Ready { .. } | ObservedPhase::Vacant => {
                    let pending = state.take_for_removal();
                    // A cancelled DELETE leaves every physical slot owned by
                    // the provider so its next DELETE still has to drain it.
                    state.phase = ObservedPhase::RemovalPending(pending.clone());
                    pending
                }
            };
            (pending, state.pool.clone(), state.function_timeout)
        };

        if let Some(pool) = ordinary_pool {
            let deadline = Instant::now() + function_timeout;
            for replica in &pending {
                if !pool.wait_drained(&replica.owned.id, deadline).await {
                    // Java DELETE proceeds after the committed function timeout.
                    break;
                }
            }
        } else {
            let deadline = Instant::now() + self.readiness_deadline;
            for replica in &pending {
                if let Some(slot) = &replica.slot
                    && !slot.wait_drained(&self.readiness, deadline).await
                {
                    return Err(DockerProviderError::DrainPending(
                        replica.owned.name.clone(),
                    ));
                }
            }
        }

        let mut tracked: Vec<OwnedReplica> = pending
            .iter()
            .map(|replica| replica.owned.clone())
            .collect();
        let mut slots: BTreeMap<String, Arc<OneShotReplica>> = pending
            .into_iter()
            .filter_map(|replica| replica.slot.map(|slot| (replica.owned.id, slot)))
            .collect();
        let mut failures = cleanup_owned(
            &self.runtime,
            &self.identity,
            &self.addressing(),
            &mut tracked,
        )
        .await;
        let surviving_ids: HashSet<&str> =
            tracked.iter().map(|replica| replica.id.as_str()).collect();
        for (id, slot) in &slots {
            if !surviving_ids.contains(id.as_str()) && !slot.confirm_removed(id) {
                failures.push(CleanupFailure {
                    resource: id.clone(),
                    cause: "slot identity mismatch".to_owned(),
                });
            }
        }
        let survivors: Vec<PendingReplica> = tracked
            .into_iter()
            .map(|owned| {
                let slot = slots.remove(&owned.id);
                PendingReplica { owned, slot }
            })
            .collect();
        {
            let mut state = self.state();
            // Cleanup-only survivors are keyed by immutable ID in the phase;
            // never invent ready state or index-keyed replacements.
            state.phase = if failures.is_empty() {
                state.pool = None;
                ObservedPhase::Vacant
            } else {
                ObservedPhase::RemovalPending(survivors)
            };
        }
        if !failures.is_empty() {
            return Err(DockerProviderError::Cleanup(failures));
        }
        Ok(())
    }

    async fn create_replicas(
        &self,
        spec: &FunctionSpec,
        indices: impl Iterator<Item = i32>,
    ) -> Result<Vec<(i32, ObservedReplica)>, DockerProviderError> {
        let mut indices = indices.peekable();
        if indices.peek().is_none() {
            return Ok(Vec::new());
        }
        let image = image(spec)?;
        self.runtime.ensure_image(image).await?;
        let mut created = Vec::new();
        for index in indices {
            let run_spec = match self.run_spec(spec, image, index) {
                Ok(run_spec) => run_spec,
                Err(error) => return Err(self.rollback_error(error, &created, None).await),
            };
            match self.runtime.run_container(run_spec).await {
                Ok(handle) => created.push(handle),
                Err(error) => {
                    let failed = error
                        .failed_start_id()
                        .map(|id| failed_handle(&self.identity, index, id));
                    return Err(self.rollback_error(error.into(), &created, failed).await);
                }
            }
        }
        self.await_readiness(spec, &created).await
    }

    /// Waits for the whole batch without publishing state. A failure rolls back
    /// every known ID; residual IDs remain non-routable and pending.
    async fn await_readiness(
        &self,
        spec: &FunctionSpec,
        handles: &[ContainerHandle],
    ) -> Result<Vec<(i32, ObservedReplica)>, DockerProviderError> {
        let mut candidates = Vec::new();
        for handle in handles {
            if !self
                .readiness
                .wait_ready(
                    &handle.base_url,
                    self.readiness_deadline,
                    self.readiness_poll,
                )
                .await
            {
                return Err(self
                    .rollback_error(
                        DockerProviderError::ReadinessFailed(handle.name.clone()),
                        handles,
                        None,
                    )
                    .await);
            }
            let slot = if self.one_shot {
                let Some(incarnation) = self.readiness.idle_incarnation(&handle.base_url).await
                else {
                    return Err(self
                        .rollback_error(
                            DockerProviderError::AdoptionProofMissing(handle.name.clone()),
                            handles,
                            None,
                        )
                        .await);
                };
                match self.adopt_one_shot(&handle.id, &handle.name, &handle.base_url, &incarnation)
                {
                    Ok(slot) => Some(slot),
                    Err(error) => return Err(self.rollback_error(error, handles, None).await),
                }
            } else {
                None
            };
            candidates.push((
                handle.replica_index,
                ObservedReplica {
                    id: handle.id.clone(),
                    name: handle.name.clone(),
                    base_url: handle.base_url.clone(),
                    ready: true,
                    template: template_fingerprint(spec),
                    limits: Some(limits_of(spec)),
                    slot,
                },
            ));
        }
        Ok(candidates)
    }

    async fn rollback_error(
        &self,
        cause: DockerProviderError,
        handles: &[ContainerHandle],
        failed: Option<ContainerHandle>,
    ) -> DockerProviderError {
        let mut survivors = Vec::new();
        for handle in handles.iter().chain(&failed).rev() {
            if self.runtime.remove_container(&handle.id).await.is_err() {
                survivors.push(OwnedReplica {
                    id: handle.id.clone(),
                    name: handle.name.clone(),
                    replica_index: handle.replica_index,
                    base_url: None,
                    running: false,
                });
            }
        }
        if survivors.is_empty() {
            return cause;
        }
        let residual_ids = survivors.iter().map(|replica| replica.id.clone()).collect();
        let mut state = self.state();
        let mut pending = state.take_for_removal();
        pending.extend(
            survivors
                .into_iter()
                .map(|owned| PendingReplica { owned, slot: None }),
        );
        state.phase = ObservedPhase::RemovalPending(pending);
        DockerProviderError::Rollback {
            cause: Box::new(cause),
            residual_ids,
        }
    }

    fn run_spec(
        &self,
        spec: &FunctionSpec,
        image: &str,
        index: i32,
    ) -> Result<RunContainerSpec, DockerProviderError> {
        let (bind_host, host_port, network) = match &self.placement {
            DockerPlacement::Network(name) => (None, None, Some(name.clone())),
            DockerPlacement::Host { ip, ports } => (
                Some(ip.to_string()),
                Some(
                    ports
                        .next_port(*ip)
                        .map_err(DockerProviderError::PortAllocation)?,
                ),
                None,
            ),
        };
        Ok(RunContainerSpec {
            saved_prefix: self.identity.prefix().to_owned(),
            name: format!("{}-r{index}", self.identity.prefix()),
            image: image.to_owned(),
            command: spec.command.clone().unwrap_or_default(),
            env: runtime_environment(spec).into_iter().collect(),
            labels: labels(&self.identity, index, template_fingerprint(spec)),
            resources: spec.resources.clone(),
            bind_host,
            host_port,
            network,
            cpuset: self.cpuset.clone(),
            strict_memory: self.strict_memory,
        })
    }

    fn result(&self, spec: &FunctionSpec, invocation_target: &str) -> ProvisionResult {
        ProvisionResult {
            endpoint_url: None,
            backend_id: BACKEND_ID.to_owned(),
            effective_execution_mode: spec.execution_mode.unwrap_or(ExecutionMode::Deployment),
            degradation_reason: None,
            deployment_objects: BTreeMap::from([
                (
                    DEPLOYMENT_PREFIX_KEY.to_owned(),
                    self.identity.prefix().to_owned(),
                ),
                (
                    INVOCATION_TARGET_KEY.to_owned(),
                    invocation_target.to_owned(),
                ),
            ]),
        }
    }
}

fn update_ordinary_membership(
    pool: &ManagedReplicaPool,
    spec: &FunctionSpec,
    backends: Vec<String>,
) {
    let per_replica = per_replica_concurrency(spec.concurrency);
    let total = pool_global_limit(backends.len(), per_replica);
    pool.update_backends(backends);
    let _ = pool.update_limits(total, per_replica as usize);
}

fn ordinary_backends(replicas: &BTreeMap<i32, ObservedReplica>) -> Vec<String> {
    replicas
        .values()
        .filter(|replica| replica.ready && replica.slot.is_none())
        .map(|replica| replica.id.clone())
        .collect()
}

fn limits_of(spec: &FunctionSpec) -> ContainerLimits {
    ContainerLimits::of(spec.resources.as_ref())
}

fn function_timeout(spec: &FunctionSpec) -> Duration {
    spec.timeout_ms
        .filter(|millis| *millis > 0)
        .map(|millis| Duration::from_millis(millis as u64))
        .unwrap_or(DEFAULT_FUNCTION_TIMEOUT)
}

fn fresh_target() -> String {
    nanofaas_execution_runtime::generation::format_uuid_v4(rand::random())
}

fn failed_handle(identity: &ContainerIdentity, index: i32, id: &str) -> ContainerHandle {
    let name = format!("{}-r{index}", identity.prefix());
    ContainerHandle {
        id: id.to_owned(),
        name: name.clone(),
        replica_index: index,
        base_url: format!("http://{name}:8080"),
    }
}

fn validate_spec(spec: &FunctionSpec, function: &str) -> Result<(), DockerProviderError> {
    if spec.name.as_deref() != Some(function) {
        return Err(DockerProviderError::InvalidSpec(
            "function metadata does not match the provider function".to_owned(),
        ));
    }
    Ok(())
}

fn validate_desired(desired_replicas: i32) -> Result<(), DockerProviderError> {
    if desired_replicas < 0 {
        return Err(DockerProviderError::InvalidSpec(
            "desired replicas must be nonnegative".to_owned(),
        ));
    }
    Ok(())
}

fn validate_discovery(replicas: &[OwnedReplica]) -> Result<(), DockerProviderError> {
    let mut indexes = std::collections::HashSet::new();
    let mut ids = std::collections::HashSet::new();
    if replicas
        .iter()
        .any(|replica| !indexes.insert(replica.replica_index) || !ids.insert(&replica.id))
    {
        return Err(DockerProviderError::InvalidSpec(
            "discovery returned a duplicate replica index or Engine ID".to_owned(),
        ));
    }
    Ok(())
}

fn image(spec: &FunctionSpec) -> Result<&str, DockerProviderError> {
    spec.image
        .as_deref()
        .filter(|image| !image.is_empty())
        .ok_or_else(|| DockerProviderError::InvalidSpec("image is required".to_owned()))
}

/// Same encoding as Java LocalManagedDeploymentProvider. Never expose raw
/// environment values through Docker labels, logs or discovery errors.
fn template_fingerprint(spec: &FunctionSpec) -> String {
    use aws_lc_rs::digest::{Context, SHA256};
    use std::fmt::Write;
    let mut hash = Context::new(&SHA256);
    hash.update(spec.image.as_deref().unwrap_or_default().as_bytes());
    let mut env = runtime_environment(spec);
    env.sort_unstable_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
    for (key, value) in env {
        hash.update(&[0]);
        hash.update(key.as_bytes());
        hash.update(&[0]);
        hash.update(value.as_bytes());
    }
    let mut fingerprint = String::with_capacity(64);
    for byte in hash.finish().as_ref() {
        write!(fingerprint, "{byte:02x}").expect("writing to a String");
    }
    fingerprint
}

fn labels(identity: &ContainerIdentity, index: i32, template: String) -> BTreeMap<String, String> {
    BTreeMap::from([
        (MANAGED_LABEL.to_owned(), "true".to_owned()),
        (FUNCTION_LABEL.to_owned(), identity.label().to_owned()),
        (REPLICA_LABEL.to_owned(), index.to_string()),
        (TEMPLATE_LABEL.to_owned(), template),
    ])
}
