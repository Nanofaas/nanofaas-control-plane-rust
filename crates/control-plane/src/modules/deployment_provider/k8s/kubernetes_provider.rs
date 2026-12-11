//! Private Kubernetes provider composition for tests and the optional feature.
//!
//! One explicit namespace, one compact EndpointSlice observer and one
//! service-to-pool index. This module reuses the accepted resource manager,
//! resource builder, shared token client, observer and ordinary replica pool;
//! it does not add a public provider, bootstrap choice, second function
//! registry or lifecycle authority.

use crate::deployment_result::{ImageValidationError, ProvisionResult, ReplicaStatus};
#[cfg(all(feature = "k8s-deployment-provider", not(test)))]
use crate::kubernetes_bootstrap::ProviderEnvironment;
use crate::kubernetes_client::SharedTokenClient;
#[cfg(all(feature = "k8s-deployment-provider", not(test)))]
use crate::kubernetes_client::SourceFacadeError;
use crate::kubernetes_endpoints::{EndpointSliceObserver, EndpointSliceView};
use crate::kubernetes_resource_manager::{
    KubernetesResourceManager, PartialDeprovision, ResourceOperationError,
};
use crate::kubernetes_resources::{KubernetesResourceBuilder, resource_name};
use crate::managed_replica_pool::{
    ManagedReplicaLease, ManagedReplicaPool, per_replica_concurrency, pool_global_limit,
};
use kube::runtime::watcher;
use nanofaas_protocol::{ExecutionMode, FunctionSpec};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

pub(crate) const BACKEND_ID: &str = "k8s";

/// Java ReplicaStatusSnapshot's 5 s freshness window plus 15 s stale allowance.
#[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
const MAX_READY_FALLBACK_AGE: std::time::Duration = std::time::Duration::from_secs(20);

fn service_for_spec(spec: &FunctionSpec) -> String {
    resource_name(spec.name.as_deref().unwrap_or_default())
}

#[derive(Debug)]
pub(crate) enum ProviderError {
    Watch(watcher::Error),
    Resource(ResourceOperationError),
    Deprovision(PartialDeprovision),
}

/// Provider construction failure from documented environment inputs. Source
/// selection and unsupported credential modes fail here before any listener is
/// bound; there is no silent fallback to another credential.
#[cfg(all(feature = "k8s-deployment-provider", not(test)))]
#[derive(Debug)]
pub(crate) enum ProviderBootstrapError {
    Environment(crate::kubernetes_bootstrap::ProviderEnvironmentError),
    Client(SourceFacadeError),
}

#[cfg(all(feature = "k8s-deployment-provider", not(test)))]
impl std::fmt::Display for ProviderBootstrapError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Environment(error) => write!(formatter, "{error}"),
            Self::Client(error) => write!(formatter, "{error}"),
        }
    }
}

#[cfg(all(feature = "k8s-deployment-provider", not(test)))]
impl std::error::Error for ProviderBootstrapError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Environment(error) => Some(error),
            Self::Client(error) => Some(error),
        }
    }
}

impl std::fmt::Display for ProviderError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Watch(error) => write!(formatter, "endpoint slice watch: {error}"),
            Self::Resource(error) => write!(formatter, "resource operation: {error:?}"),
            Self::Deprovision(partial) => {
                formatter.write_str("deprovision incomplete: ")?;
                let mut first = true;
                for failure in &partial.failures {
                    if !first {
                        formatter.write_str(", ")?;
                    }
                    first = false;
                    formatter.write_str(&failure.resource_id())?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for ProviderError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Watch(error) => Some(error),
            Self::Resource(_) | Self::Deprovision(_) => None,
        }
    }
}

impl ProviderError {
    /// Resources known to remain after a partial remote write/cleanup. `None`
    /// means no remote write reached the resource manager or cleanup succeeded.
    pub(crate) fn cleanup_resources(&self) -> Option<Vec<String>> {
        match self {
            Self::Deprovision(partial) => Some(partial.remaining_resources()),
            Self::Resource(ResourceOperationError::ProvisionRollback {
                cleanup_failures, ..
            }) => Some(
                cleanup_failures
                    .iter()
                    .map(|failure| failure.resource_id())
                    .collect(),
            ),
            Self::Watch(_) | Self::Resource(_) => None,
        }
    }
}

impl From<watcher::Error> for ProviderError {
    fn from(error: watcher::Error) -> Self {
        Self::Watch(error)
    }
}

impl From<ResourceOperationError> for ProviderError {
    fn from(error: ResourceOperationError) -> Self {
        Self::Resource(error)
    }
}

impl From<PartialDeprovision> for ProviderError {
    fn from(error: PartialDeprovision) -> Self {
        Self::Deprovision(error)
    }
}

struct PoolSettings {
    per_pod: i32,
    replica_revision: u64,
    replica_writes: usize,
}

struct FunctionPods {
    pool: ManagedReplicaPool,
    settings: Mutex<PoolSettings>,
    /// Java's volatile reachable count. Lowered before membership removal and
    /// raised after installation so status never counts an unreachable pod.
    backends: AtomicUsize,
    readiness_probe: tokio::sync::Mutex<Option<ReadinessProbe>>,
}

#[derive(Clone, Copy)]
struct ReadinessProbe {
    revision: u64,
    #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
    transition: Option<u64>,
    #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
    checked_transition: Option<u64>,
    completed: tokio::time::Instant,
    succeeded: bool,
    observation: Option<ReplicaObservation>,
}

#[derive(Clone, Copy)]
struct ReplicaObservation {
    status: ReplicaStatus,
    #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
    observed_at: tokio::time::Instant,
    #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
    had_endpoint: bool,
}

#[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[derive(Debug)]
pub(crate) struct InitialReadFailed;

#[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
impl ReplicaObservation {
    fn deployment_ready(self) -> bool {
        self.status.desired_replicas > 0 && self.status.ready_replicas > 0
    }

    fn fallback_deadline(self, now: tokio::time::Instant) -> Option<tokio::time::Instant> {
        let expiry = self.observed_at + MAX_READY_FALLBACK_AGE;
        (self.had_endpoint && self.deployment_ready() && now < expiry).then_some(expiry)
    }
}

impl FunctionPods {
    fn new(per_pod: i32) -> Self {
        Self {
            pool: ManagedReplicaPool::new(),
            settings: Mutex::new(PoolSettings {
                per_pod,
                replica_revision: 0,
                replica_writes: 0,
            }),
            backends: AtomicUsize::new(0),
            readiness_probe: tokio::sync::Mutex::new(None),
        }
    }

    fn settings(&self) -> MutexGuard<'_, PoolSettings> {
        self.settings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn replica_revision(&self) -> Option<u64> {
        let settings = self.settings();
        (settings.replica_writes == 0).then_some(settings.replica_revision)
    }
}

/// Keeps observations invalid until this provider mutation ends or is cancelled.
struct ReplicaWrite(Arc<FunctionPods>);

impl Drop for ReplicaWrite {
    fn drop(&mut self) {
        self.0.settings().replica_writes -= 1;
    }
}

struct ProviderState {
    functions: Mutex<HashMap<String, Arc<FunctionPods>>>,
    view: Mutex<Option<EndpointSliceView>>,
    closed: AtomicBool,
}

#[cfg(test)]
thread_local! {
    static AFTER_POOL_UPDATE: std::cell::Cell<Option<tokio::sync::oneshot::Sender<(bool, usize)>>> =
        const { std::cell::Cell::new(None) };
}

impl ProviderState {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn functions(&self) -> MutexGuard<'_, HashMap<String, Arc<FunctionPods>>> {
        self.functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn is_current(&self, service: &str, pods: &Arc<FunctionPods>) -> bool {
        self.functions()
            .get(service)
            .is_some_and(|current| Arc::ptr_eq(current, pods))
    }

    /// Reads the current complete shared view, not a callback payload. The
    /// identity recheck after taking the function lock fences a pool removed
    /// while this refresh was waiting.
    fn refresh(&self, service: &str) {
        if self.is_closed() {
            return;
        }
        let Some(pods) = self.functions().get(service).cloned() else {
            return;
        };
        let settings = pods
            .settings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_closed() || !self.is_current(service, &pods) {
            return;
        }
        let Some(view) = self
            .view
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
        else {
            return;
        };

        let backends = view.ready_backends(service);
        let per_pod = settings.per_pod;
        let global = pool_global_limit(backends.len(), per_pod);
        let count = backends.len();
        let previous = pods.backends.load(Ordering::Acquire);
        pods.backends.store(previous.min(count), Ordering::Release);
        pods.pool.update_backends(backends);
        #[cfg(test)]
        if let Some(sample) = AFTER_POOL_UPDATE.take() {
            let _ = sample.send((
                pods.pool.acquire().is_some(),
                pods.backends.load(Ordering::Acquire),
            ));
        }
        // The computed limits are always positive; the accepted pool rejects
        // only zero values, so this cannot fail for this composition.
        let _ = pods.pool.update_limits(global, per_pod as usize);
        pods.backends.store(count, Ordering::Release);
    }
}

/// Concrete private provider. Lifecycle mutation methods are caller-serialized
/// by the catalog transaction; this type adds no second lifecycle mutex or
/// pending-state registry. Admission and watch callbacks are concurrent-safe.
pub(crate) struct KubernetesProvider {
    client: SharedTokenClient,
    namespace: String,
    validation_namespace: String,
    resource_manager: KubernetesResourceManager,
    builder: KubernetesResourceBuilder,
    observer: Mutex<Option<EndpointSliceObserver>>,
    state: Arc<ProviderState>,
}

#[cfg(any(test, feature = "p2p-membership-preview"))]
impl crate::deployment_result::ImageInventorySource for KubernetesProvider {
    fn inventory_backend(&self) -> &'static str {
        self.backend_id()
    }

    async fn node_image_inventory(
        &self,
        timeout: std::time::Duration,
        limit: usize,
    ) -> Result<
        crate::deployment_result::ImageInventorySnapshot,
        crate::deployment_result::ImageInventoryError,
    > {
        self.resource_manager.image_inventory(timeout, limit).await
    }
}

impl crate::deployment_result::ReplicaObserver for KubernetesProvider {
    type Target<'a> = &'a str;
    type Snapshot = ReplicaStatus;

    async fn observe_replicas(
        &self,
        target: Self::Target<'_>,
    ) -> Result<Self::Snapshot, crate::deployment_result::LifecycleOperationFailed> {
        use crate::deployment_result::LifecycleOperationFailed;

        self.replica_status(target)
            .await
            .map_err(|_| LifecycleOperationFailed)
    }
}

impl crate::deployment_result::ReplicaAdmission for KubernetesProvider {
    type Lease = ManagedReplicaLease;

    fn try_acquire_replica(
        &self,
        attempt: crate::deployment_result::ReplicaAttempt<'_>,
    ) -> Option<Self::Lease> {
        self.acquire(attempt.function)
    }
}

impl KubernetesProvider {
    /// Builds the provider from the documented product environment inputs.
    /// The configured namespace/callback URL come from the validated startup
    /// configuration; kubeconfig, ServiceAccount, in-cluster endpoint and
    /// POD_NAMESPACE selection live in the provider-owned environment adapter.
    #[cfg(all(feature = "k8s-deployment-provider", not(test)))]
    pub(crate) async fn from_environment(
        configured_namespace: Option<&str>,
        callback_url: Option<&str>,
        image_pull_policy: Option<&str>,
    ) -> Result<Self, ProviderBootstrapError> {
        let environment =
            ProviderEnvironment::current().map_err(ProviderBootstrapError::Environment)?;
        let client = SharedTokenClient::from_bootstrap(environment.bootstrap_sources())
            .await
            .map_err(ProviderBootstrapError::Client)?;
        let namespace = environment.provider_namespace(configured_namespace);
        let builder = KubernetesResourceBuilder::new(callback_url, image_pull_policy);
        let kube_client = client.client();
        let validation_namespace = configured_namespace
            .filter(|value| !crate::java_text::java_is_blank(value))
            .or_else(|| {
                let namespace = kube_client.default_namespace();
                (!crate::java_text::java_is_blank(namespace)).then_some(namespace)
            })
            .unwrap_or("default")
            .to_string();
        let mut provider = Self::new(client, namespace, builder);
        provider.validation_namespace = validation_namespace;
        Ok(provider)
    }

    pub(crate) fn new(
        client: SharedTokenClient,
        namespace: String,
        builder: KubernetesResourceBuilder,
    ) -> Self {
        let resource_manager = KubernetesResourceManager::new(client.client(), namespace.clone());
        Self {
            client,
            validation_namespace: namespace.clone(),
            namespace,
            resource_manager,
            builder,
            observer: Mutex::new(None),
            state: Arc::new(ProviderState {
                functions: Mutex::new(HashMap::new()),
                view: Mutex::new(None),
                closed: AtomicBool::new(false),
            }),
        }
    }

    pub(crate) fn backend_id(&self) -> &'static str {
        BACKEND_ID
    }

    #[cfg(test)]
    pub(crate) fn is_available(&self) -> bool {
        true
    }

    #[cfg(test)]
    pub(crate) fn supports(spec: &FunctionSpec) -> bool {
        spec.execution_mode == Some(ExecutionMode::Deployment)
    }

    /// Samples admission and the count used by readiness before refresh completes.
    /// The caller and watch task must run on the same thread.
    #[cfg(test)]
    pub(crate) fn sample_next_pool_update() -> tokio::sync::oneshot::Receiver<(bool, usize)> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        assert!(AFTER_POOL_UPDATE.replace(Some(sender)).is_none());
        receiver
    }

    pub(crate) async fn validate_registration_image(
        &self,
        spec: &FunctionSpec,
    ) -> Result<(), ImageValidationError> {
        self.resource_manager
            .validate_image(&self.builder, spec, &self.validation_namespace)
            .await
    }

    pub(crate) async fn provision(
        &self,
        spec: &FunctionSpec,
    ) -> Result<ProvisionResult, ProviderError> {
        let _write = self.track_replica_write(&service_for_spec(spec));
        self.ensure_watching().await?;
        self.resource_manager.provision(&self.builder, spec).await?;
        self.follow(spec);
        Ok(self.provision_result(spec))
    }

    pub(crate) async fn reconcile(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        deployment_objects: &BTreeMap<String, String>,
    ) -> Result<ProvisionResult, ProviderError> {
        let _write = self.track_replica_write(&service_for_spec(spec));
        self.ensure_watching().await?;
        self.resource_manager
            .reconcile(&self.builder, spec, desired_replicas, deployment_objects)
            .await?;
        self.follow(spec);
        Ok(self.provision_result(spec))
    }

    pub(crate) async fn update_spec(&self, spec: &FunctionSpec) -> Result<(), ProviderError> {
        let service = service_for_spec(spec);
        let Some(write) = self.track_replica_write(&service) else {
            return Ok(());
        };
        write.0.settings().per_pod = per_replica_concurrency(spec.concurrency);
        // Apply the local limits before the environment HTTP call; a failed
        // update leaves the new limits in place for a retry.
        self.state.refresh(&service);
        self.resource_manager
            .update_pod_environment(&self.builder, spec)
            .await?;
        Ok(())
    }

    pub(crate) fn validate_deprovision_target(
        &self,
        spec: &FunctionSpec,
        deployment_objects: &BTreeMap<String, String>,
    ) -> Result<(), ProviderError> {
        self.resource_manager
            .persisted_names(spec, deployment_objects)?;
        Ok(())
    }

    pub(crate) async fn deprovision(&self, function_name: &str) -> Result<(), ProviderError> {
        let service = resource_name(function_name);
        let _write = self.track_replica_write(&service);
        // Resources first. A partial delete leaves the pool and its cleanup
        // handle intact for a retry.
        self.resource_manager.deprovision(function_name).await?;
        let pods = self.state.functions().remove(&service);
        if let Some(pods) = pods {
            pods.pool.close();
        }
        Ok(())
    }

    pub(crate) async fn set_replicas(
        &self,
        function_name: &str,
        replicas: i32,
    ) -> Result<(), ProviderError> {
        let _write = self.track_replica_write(&resource_name(function_name));
        self.resource_manager
            .set_replicas(function_name, replicas)
            .await?;
        Ok(())
    }

    pub(crate) async fn replica_status(
        &self,
        function_name: &str,
    ) -> Result<ReplicaStatus, ProviderError> {
        let service = resource_name(function_name);
        let pods = self.state.functions().get(&service).cloned();
        let deployment = if let Some(pods) = &pods
            && pods.replica_revision().is_some()
        {
            let started = tokio::time::Instant::now();
            let mut probe = pods.readiness_probe.lock().await;
            if let Some(revision) = pods.replica_revision() {
                if let Some(prior) = *probe
                    && prior.revision == revision
                    && prior.completed >= started
                    && prior.succeeded
                    && let Some(observation) = prior.observation
                {
                    observation.status
                } else {
                    self.refresh_replica_observation(
                        function_name,
                        pods,
                        &mut probe,
                        revision,
                        None,
                    )
                    .await?
                }
            } else {
                drop(probe);
                // Management reads remain available during writes. A read
                // without a stable revision cannot seed the readiness gate.
                self.resource_manager.replica_status(function_name).await?
            }
        } else {
            self.resource_manager.replica_status(function_name).await?
        };
        let reachable = self
            .state
            .functions()
            .get(&service)
            .map_or(0, |pods| pods.backends.load(Ordering::Acquire)) as i32;
        let ready_replicas = deployment
            .desired_replicas
            .min(deployment.ready_replicas)
            .min(reachable);
        Ok(ReplicaStatus {
            desired_replicas: deployment.desired_replicas,
            ready_replicas,
        })
    }

    fn track_replica_write(&self, service: &str) -> Option<ReplicaWrite> {
        let pods = self.state.functions().get(service).cloned()?;
        {
            let mut settings = pods.settings();
            settings.replica_revision += 1;
            settings.replica_writes += 1;
        }
        Some(ReplicaWrite(pods))
    }

    async fn refresh_replica_observation(
        &self,
        function: &str,
        _pods: &FunctionPods,
        probe: &mut Option<ReadinessProbe>,
        revision: u64,
        _transition: Option<u64>,
    ) -> Result<ReplicaStatus, ProviderError> {
        let result = self.resource_manager.replica_status(function).await;
        let completed = tokio::time::Instant::now();
        let observation = match result.as_ref() {
            Ok(status) => Some(ReplicaObservation {
                status: *status,
                #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
                observed_at: completed,
                #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
                had_endpoint: _pods.backends.load(Ordering::Acquire) > 0,
            }),
            Err(_) => probe
                .filter(|prior| prior.revision == revision)
                .and_then(|prior| prior.observation),
        };
        *probe = Some(ReadinessProbe {
            revision,
            #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
            transition: _transition,
            #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
            checked_transition: _transition
                .filter(|_| result.is_ok() && _pods.replica_revision() == Some(revision))
                .or_else(|| probe.and_then(|previous| previous.checked_transition)),
            completed,
            succeeded: result.is_ok(),
            observation,
        });
        Ok(result?)
    }

    /// Share a Deployment GET with concurrent callers for the same transition.
    /// The caller doing I/O owns the lock, so cancellation releases it and a
    /// waiter can take over. Only positive observations are reused across polls.
    #[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
    pub(crate) async fn wake_up_ready(
        &self,
        function: &str,
        transition: u64,
        max_age: std::time::Duration,
        fail_initial_read: bool,
    ) -> Result<Option<impl FnOnce() -> bool>, InitialReadFailed> {
        let service = resource_name(function);
        let Some(pods) = self.state.functions().get(&service).cloned() else {
            return Ok(None);
        };
        let started = tokio::time::Instant::now();
        let (revision, valid_until) = {
            let mut probe = pods.readiness_probe.lock().await;
            let Some(revision) = pods.replica_revision() else {
                return Ok(None);
            };
            let previous = probe.filter(|result| result.revision == revision);
            if let Some(observation) = previous.and_then(|result| result.observation)
                && observation.deployment_ready()
                && observation.observed_at.elapsed() < max_age
            {
                (revision, Some(observation.observed_at + max_age))
            } else {
                if !previous.is_some_and(|result| {
                    result.transition == Some(transition) && result.completed >= started
                }) {
                    // This stores the read outcome for concurrent waiters even on failure.
                    let _ = self
                        .refresh_replica_observation(
                            function,
                            &pods,
                            &mut probe,
                            revision,
                            Some(transition),
                        )
                        .await;
                }
                let result = probe.expect("the refresh recorded its outcome");
                let valid_until = if result.succeeded {
                    if !result
                        .observation
                        .is_some_and(ReplicaObservation::deployment_ready)
                    {
                        return Ok(None);
                    }
                    None
                } else if let Some(deadline) = result.observation.and_then(|observation| {
                    observation.fallback_deadline(tokio::time::Instant::now())
                }) {
                    Some(deadline)
                } else {
                    return if fail_initial_read
                        && result.checked_transition != Some(transition)
                        && pods.replica_revision() == Some(revision)
                        && self.state.is_current(&service, &pods)
                    {
                        Err(InitialReadFailed)
                    } else {
                        Ok(None)
                    };
                };
                (revision, valid_until)
            }
        };
        // Recheck the same observation when the catalog commits readiness.
        let current = move || {
            pods.replica_revision() == Some(revision)
                && valid_until.is_none_or(|expiry| tokio::time::Instant::now() < expiry)
                && self.state.is_current(&service, &pods)
                && pods.backends.load(Ordering::Acquire) > 0
        };
        Ok(current().then_some(current))
    }

    /// Test-only read-only access to the same shared observer view. It does not
    /// create a second slice store.
    #[cfg(test)]
    pub(crate) fn view_for_test(&self) -> Option<EndpointSliceView> {
        self.state
            .view
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Synchronous admission. The service map is locked only long enough to
    /// clone the pool handle; the pool performs no HTTP or outer-capacity wait.
    pub(crate) fn acquire(&self, function_name: &str) -> Option<ManagedReplicaLease> {
        let pods = self
            .state
            .functions()
            .get(&resource_name(function_name))
            .cloned()?;
        pods.pool.acquire()
    }

    /// Idempotent owned shutdown. Pools close before the observer join is
    /// awaited, so cancellation during the join still leaves every pool closed
    /// and every watch aborted by the observer's Drop.
    pub(crate) async fn shutdown(&self) {
        self.state.closed.store(true, Ordering::Release);
        self.state
            .view
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        self.close_pools_and_clear();
        let observer = self
            .observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(observer) = observer {
            observer.shutdown().await;
        }
    }

    async fn ensure_watching(&self) -> Result<(), ProviderError> {
        // Lifecycle mutation methods are caller-serialized; no provider lock is
        // held across the observer's initial network list.
        if let Some(observer) = self
            .observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
        {
            let view = observer.view();
            let mut current = self
                .state
                .view
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if current.is_none() {
                *current = Some(view);
            }
            return Ok(());
        }

        let weak_state = Arc::downgrade(&self.state);
        let callback: Arc<dyn Fn(&str) + Send + Sync> = Arc::new(move |service: &str| {
            if let Some(state) = weak_state.upgrade() {
                state.refresh(service);
            }
        });
        let observer =
            EndpointSliceObserver::start(&self.client, self.namespace.clone(), callback).await?;
        let view = observer.view();
        *self
            .observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(observer);
        *self
            .state
            .view
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(view);
        Ok(())
    }

    fn follow(&self, spec: &FunctionSpec) {
        let service = service_for_spec(spec);
        let per_pod = per_replica_concurrency(spec.concurrency);
        let pods = {
            let mut functions = self.state.functions();
            match functions.get(&service) {
                Some(existing) => Arc::clone(existing),
                None => {
                    let pods = Arc::new(FunctionPods::new(per_pod));
                    functions.insert(service.clone(), Arc::clone(&pods));
                    pods
                }
            }
        };
        pods.settings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .per_pod = per_pod;
        // Slices listed before this function existed produced no event for it;
        // read the current complete view now that the pool is installed.
        self.state.refresh(&service);
    }

    /// Recovery metadata for a failed provision that may have written remote
    /// resources. Uses the same object-name derivation as successful results.
    pub(crate) fn recovery_result(&self, spec: &FunctionSpec) -> ProvisionResult {
        self.provision_result(spec)
    }

    fn provision_result(&self, spec: &FunctionSpec) -> ProvisionResult {
        let resource = service_for_spec(spec);
        ProvisionResult {
            endpoint_url: None,
            backend_id: BACKEND_ID.to_string(),
            effective_execution_mode: ExecutionMode::Deployment,
            degradation_reason: None,
            deployment_objects: BTreeMap::from([
                ("deployment".to_string(), resource.clone()),
                ("service".to_string(), resource),
                ("namespace".to_string(), self.namespace.clone()),
            ]),
        }
    }

    fn close_pools_and_clear(&self) {
        let pods: Vec<Arc<FunctionPods>> = self
            .state
            .functions()
            .drain()
            .map(|(_, pods)| pods)
            .collect();
        for pods in pods {
            pods.pool.close();
        }
    }
}

impl Drop for KubernetesProvider {
    fn drop(&mut self) {
        self.state.closed.store(true, Ordering::Release);
        self.state
            .view
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        self.close_pools_and_clear();
        if let Some(observer) = self
            .observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            drop(observer);
        }
    }
}

#[cfg(all(test, any(feature = "k8s-deployment-provider", feature = "autoscaler")))]
mod tests {
    use super::*;
    use crate::kubernetes_http_fixture::{Fixture, Reply};
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::Instant;

    #[test]
    fn ready_fallback_expires_twenty_seconds_after_observation() {
        let observed_at = Instant::now();
        let observation = ReplicaObservation {
            status: ReplicaStatus {
                desired_replicas: 1,
                ready_replicas: 1,
            },
            observed_at,
            had_endpoint: true,
        };
        let deadline = observed_at + Duration::from_secs(20);
        assert_eq!(
            observation.fallback_deadline(deadline - Duration::from_nanos(1)),
            Some(deadline)
        );
        assert_eq!(observation.fallback_deadline(deadline), None);
        assert_eq!(
            ReplicaObservation {
                had_endpoint: false,
                ..observation
            }
            .fallback_deadline(observed_at),
            None
        );
    }

    #[tokio::test]
    async fn a_deployment_get_after_deprovision_cannot_restore_the_retired_pods() {
        use crate::kubernetes_http_fixture::Gate;
        use tokio::time::{sleep, timeout};

        const LIMIT: Duration = Duration::from_secs(3);
        let fixture = Fixture::start().await;
        let config = kube::Config::new(format!("http://{}", fixture.addr).parse().unwrap());
        let provider = KubernetesProvider::new(
            SharedTokenClient::for_watch(config).unwrap(),
            "probe".into(),
            KubernetesResourceBuilder::new(None, None),
        );
        let name = "echo";
        let service = resource_name(name);
        let path = format!("/apis/apps/v1/namespaces/probe/deployments/{service}");
        let spec = serde_json::from_value(json!({"name": name, "image": "unused"})).unwrap();
        let deployment = |replicas| {
            Reply::Json(
                200,
                json!({
                    "apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "metadata": {"name": service, "generation": 1},
                    "spec": {"replicas": replicas, "selector": {}, "template": {}},
                    "status": {"readyReplicas": replicas, "observedGeneration": 1},
                }),
            )
        };
        fixture.set_contains("DELETE", "/namespaces/probe/", Reply::Status(200));
        fixture.set_method_reply("GET", &path, deployment(1));

        let deployment_gets = || {
            fixture
                .requests()
                .iter()
                .filter(|request| request.method == "GET" && request.path() == path)
                .count()
        };
        for replace_before_reply in [false, true] {
            let previous_gets = deployment_gets();
            let gate = Arc::new(Gate::new(2));
            fixture.push(
                "GET",
                &path,
                Reply::Gate {
                    gate: Arc::clone(&gate),
                    response: Box::new(deployment(9)),
                },
            );
            provider.follow(&spec);
            let retired = Arc::downgrade(&provider.state.functions()[&service]);

            let remove = async {
                while deployment_gets() == previous_gets {
                    sleep(Duration::from_millis(5)).await;
                }
                provider.deprovision(name).await.unwrap();
                assert!(provider.state.functions().is_empty());
                assert!(retired.upgrade().is_some());

                let replacement = if replace_before_reply {
                    provider.follow(&spec);
                    let pods = Arc::clone(&provider.state.functions()[&service]);
                    assert!(pods.readiness_probe.lock().await.is_none());
                    assert_eq!(
                        provider
                            .replica_status(name)
                            .await
                            .unwrap()
                            .desired_replicas,
                        1
                    );
                    Some(pods)
                } else {
                    None
                };
                gate.arrive_and_wait().await;
                replacement
            };
            let (old_read, replacement) = timeout(LIMIT, async {
                tokio::join!(provider.replica_status(name), remove)
            })
            .await
            .expect("held Deployment GET and deprovision must finish");
            old_read.expect("the held GET was delivered successfully");
            assert!(retired.upgrade().is_none());
            assert_eq!(
                deployment_gets() - previous_gets,
                if replace_before_reply { 2 } else { 1 }
            );

            if let Some(pods) = replacement {
                assert!(Arc::ptr_eq(&provider.state.functions()[&service], &pods));
                let probe = pods.readiness_probe.lock().await.unwrap();
                assert!(probe.succeeded);
                assert_eq!(probe.observation.unwrap().status.desired_replicas, 1);
            } else {
                assert!(provider.state.functions().is_empty());
            }
        }

        provider.shutdown().await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_releases_all_tracked_service_records() {
        let config = kube::Config::new("http://127.0.0.1:1".parse().unwrap());
        let provider = KubernetesProvider::new(
            SharedTokenClient::for_watch(config).unwrap(),
            "probe".into(),
            KubernetesResourceBuilder::new(None, None),
        );
        let records = ["one", "two"].map(|name| {
            let spec = serde_json::from_value(json!({"name": name, "image": "unused"})).unwrap();
            provider.follow(&spec);
            Arc::downgrade(&provider.state.functions()[&resource_name(name)])
        });
        assert_eq!(provider.state.functions().len(), records.len());
        assert!(records.iter().all(|record| record.upgrade().is_some()));

        provider.shutdown().await;

        assert!(provider.state.functions().is_empty());
        assert!(records.iter().all(|record| record.upgrade().is_none()));
    }

    #[tokio::test]
    async fn deprovision_drops_the_observed_service_records_under_name_churn() {
        let fixture = Fixture::start().await;
        let config = kube::Config::new(format!("http://{}", fixture.addr).parse().unwrap());
        let provider = KubernetesProvider::new(
            SharedTokenClient::for_watch(config).unwrap(),
            "probe".into(),
            KubernetesResourceBuilder::new(None, None),
        );
        fixture.set_contains("DELETE", "/namespaces/probe/", Reply::Status(200));

        for index in 0..1_000 {
            let name = format!("deleted-{index}");
            let service = resource_name(&name);
            let spec = serde_json::from_value(json!({"name": name, "image": "unused"})).unwrap();
            fixture.set_method_reply(
                "GET",
                &format!("/apis/apps/v1/namespaces/probe/deployments/{service}"),
                Reply::Json(
                    200,
                    json!({
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": service, "generation": 1},
                        "spec": {"replicas": 1, "selector": {}, "template": {}},
                        "status": {"readyReplicas": 1, "observedGeneration": 1},
                    }),
                ),
            );
            provider.follow(&spec);
            let status = provider.replica_status(&name).await.unwrap();
            assert_eq!(status.desired_replicas, 1);
            let pods = Arc::clone(&provider.state.functions()[&service]);
            let probe = pods.readiness_probe.lock().await.unwrap();
            assert!(probe.succeeded);
            assert_eq!(probe.observation.unwrap().status.ready_replicas, 1);
            let retired = Arc::downgrade(&pods);
            drop(pods);

            for _ in 0..2 {
                provider.deprovision(&name).await.unwrap();
                assert!(provider.state.functions().is_empty());
                assert!(retired.upgrade().is_none(), "{service} is still owned");
            }
        }

        provider.shutdown().await;
        fixture.shutdown().await;
    }
}
