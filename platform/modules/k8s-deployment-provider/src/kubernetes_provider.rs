//! Kubernetes lifecycle, replica admission and EndpointSlice observations.
//!
//! One explicit namespace, one compact EndpointSlice observer and one
//! service-to-pool index. This module reuses the accepted resource manager,
//! resource builder, shared token client, observer and ordinary replica pool;
//! it does not add a public provider, bootstrap choice, second function
//! registry or lifecycle authority.

#[cfg(not(test))]
use crate::kubernetes_bootstrap::ProviderEnvironment;
use crate::kubernetes_client::SharedTokenClient;
#[cfg(not(test))]
use crate::kubernetes_client::SourceFacadeError;
use crate::kubernetes_endpoints::{EndpointSliceObserver, EndpointSliceView};
use crate::kubernetes_resource_manager::{
    KubernetesResourceManager, LimitsTarget, PartialDeprovision, ResourceOperationError,
};
use crate::kubernetes_resources::{KubernetesResourceBuilder, resource_name};
use crate::kubernetes_usage::KubeletUsageReader;
use k8s_openapi::api::core::v1::Pod;
use kube::runtime::watcher;
#[cfg(not(test))]
use nanofaas_core_api::java_text::java_is_blank;
use nanofaas_core_api::log_events::{Level, stderr};
use nanofaas_execution_runtime::deployment::{
    ImageInventoryError, ImageInventorySnapshot, ImageValidationError, ProvisionResult,
    ReplicaStatus, ResourceStatus,
};
use nanofaas_execution_runtime::managed_replica_pool::{
    ManagedReplicaLease, ManagedReplicaPool, per_replica_concurrency, pool_global_limit,
};
use nanofaas_execution_runtime::resource_limits::ContainerLimits;
use nanofaas_execution_runtime::usage::FunctionUsage;
use nanofaas_protocol::{ExecutionMode, FunctionSpec};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::task::JoinSet;

pub(crate) const BACKEND_ID: &str = "k8s";

/// Java ReplicaStatusSnapshot's 5 s freshness window plus 15 s stale allowance.
const MAX_READY_FALLBACK_AGE: std::time::Duration = std::time::Duration::from_secs(20);

fn service_for_spec(spec: &FunctionSpec) -> String {
    resource_name(spec.name.as_deref().unwrap_or_default())
}

fn routes_match(pods: &[Pod], desired: i32, backends: &[String]) -> bool {
    let mut addresses = std::collections::HashSet::new();
    for backend in backends {
        let Ok(uri) = backend.parse::<hyper::Uri>() else {
            return false;
        };
        let Some(host) = uri.host() else {
            return false;
        };
        addresses.insert(host.trim_matches(['[', ']']).to_owned());
    }
    let mut active = 0;
    for pod in pods
        .iter()
        .filter(|pod| pod.metadata.deletion_timestamp.is_none())
    {
        let Some(status) = &pod.status else {
            return false;
        };
        let mut found = status
            .pod_ip
            .as_ref()
            .is_some_and(|ip| addresses.remove(ip));
        for ip in status.pod_ips.iter().flatten() {
            found |= addresses.remove(&ip.ip);
        }
        if !found {
            return false;
        }
        active += 1;
    }
    active == desired && addresses.is_empty()
}

#[derive(Debug)]
pub struct ProviderError(pub(crate) ProviderFailure);

#[derive(Debug)]
pub(crate) enum ProviderFailure {
    Watch(watcher::Error),
    Resource(ResourceOperationError),
    Deprovision(PartialDeprovision),
}

/// Provider construction failure from documented environment inputs. Source
/// selection and unsupported credential modes fail here before any listener is
/// bound; there is no silent fallback to another credential.
#[cfg(not(test))]
#[derive(Debug)]
pub struct ProviderBootstrapError(BootstrapFailure);

#[cfg(not(test))]
#[derive(Debug)]
enum BootstrapFailure {
    Environment(crate::kubernetes_bootstrap::ProviderEnvironmentError),
    Client(SourceFacadeError),
}

#[cfg(not(test))]
impl std::fmt::Display for ProviderBootstrapError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            BootstrapFailure::Environment(error) => write!(formatter, "{error}"),
            BootstrapFailure::Client(error) => write!(formatter, "{error}"),
        }
    }
}

#[cfg(not(test))]
impl std::error::Error for ProviderBootstrapError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.0 {
            BootstrapFailure::Environment(error) => Some(error),
            BootstrapFailure::Client(error) => Some(error),
        }
    }
}

impl std::fmt::Display for ProviderError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            ProviderFailure::Watch(error) => write!(formatter, "endpoint slice watch: {error}"),
            ProviderFailure::Resource(error) => write!(formatter, "resource operation: {error:?}"),
            ProviderFailure::Deprovision(partial) => {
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
        match &self.0 {
            ProviderFailure::Watch(error) => Some(error),
            ProviderFailure::Resource(_) | ProviderFailure::Deprovision(_) => None,
        }
    }
}

impl ProviderError {
    /// Resources known to remain after a partial remote write/cleanup. `None`
    /// means no remote write reached the resource manager or cleanup succeeded.
    pub fn cleanup_resources(&self) -> Option<Vec<String>> {
        match &self.0 {
            ProviderFailure::Deprovision(partial) => Some(partial.remaining_resources()),
            ProviderFailure::Resource(ResourceOperationError::ProvisionRollback {
                cleanup_failures,
                ..
            }) => Some(
                cleanup_failures
                    .iter()
                    .map(|failure| failure.resource_id())
                    .collect(),
            ),
            ProviderFailure::Watch(_) | ProviderFailure::Resource(_) => None,
        }
    }
}

impl From<watcher::Error> for ProviderError {
    fn from(error: watcher::Error) -> Self {
        Self(ProviderFailure::Watch(error))
    }
}

impl From<ResourceOperationError> for ProviderError {
    fn from(error: ResourceOperationError) -> Self {
        Self(ProviderFailure::Resource(error))
    }
}

impl From<PartialDeprovision> for ProviderError {
    fn from(error: PartialDeprovision) -> Self {
        Self(ProviderFailure::Deprovision(error))
    }
}

struct PoolSettings {
    per_pod: i32,
    /// Set once the function's limits were changed: pods are born with the
    /// template's, which are no longer the function's.
    limits: Option<LimitsTarget>,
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
    /// Held while pods are resized, so that older limits are never applied
    /// after newer ones.
    resizing: tokio::sync::Mutex<()>,
    resize_queued: AtomicBool,
}

#[derive(Clone, Copy)]
struct ReadinessProbe {
    revision: u64,
    transition: Option<u64>,
    checked_transition: Option<u64>,
    completed: tokio::time::Instant,
    succeeded: bool,
    observation: Option<ReplicaObservation>,
}

#[derive(Clone, Copy)]
struct ReplicaObservation {
    status: ReplicaStatus,
    observed_at: tokio::time::Instant,
    had_endpoint: bool,
}

#[derive(Debug)]
pub struct InitialReadFailed;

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
                limits: None,
                replica_revision: 0,
                replica_writes: 0,
            }),
            backends: AtomicUsize::new(0),
            readiness_probe: tokio::sync::Mutex::new(None),
            resizing: tokio::sync::Mutex::new(()),
            resize_queued: AtomicBool::new(false),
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
    /// Passes over new pods; shutdown takes and ends them.
    resizes: Mutex<JoinSet<()>>,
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

    /// Resizes the pods created since the last pass, off the watch. At most one
    /// pass runs and one waits for a function; the periodic resync retries what
    /// failed.
    fn resize_new_pods(self: &Arc<Self>, service: &str, resources: &KubernetesResourceManager) {
        let Some(pods) = self.functions().get(service).cloned() else {
            return;
        };
        if pods.settings().limits.is_none() || pods.resize_queued.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut resizes = self
            .resizes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_closed() {
            return;
        }
        while resizes.try_join_next().is_some() {}
        let (state, resources, service) = (Arc::clone(self), resources.clone(), service.to_owned());
        resizes.spawn(async move {
            let _resizing = pods.resizing.lock().await;
            // Before the pods are listed: a change from here on queues another pass.
            pods.resize_queued.store(false, Ordering::Release);
            let target = pods.settings().limits.clone();
            if let Some(target) = target
                && state.is_current(&service, &pods)
                && let Err(error) = resources.resize_pods(&target).await
            {
                stderr(
                    Level::Warn,
                    format_args!("New pods may still have the limits of their template: {error}"),
                );
            }
        });
    }

    fn take_resizes(&self) -> JoinSet<()> {
        std::mem::take(
            &mut *self
                .resizes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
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
        self.refresh_and_check(service, |_| true);
    }

    fn refresh_and_check(&self, service: &str, check: impl FnOnce(&[String]) -> bool) -> bool {
        if self.is_closed() {
            return false;
        }
        let Some(pods) = self.functions().get(service).cloned() else {
            return false;
        };
        let settings = pods
            .settings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_closed() || !self.is_current(service, &pods) {
            return false;
        }
        let Some(view) = self
            .view
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
        else {
            return false;
        };

        let backends = view.ready_backends(service);
        let matches = check(&backends);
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
        matches
    }
}

/// Concrete Kubernetes provider. The catalog transaction runs one lifecycle
/// mutation of a function at a time, but provisions several functions together:
/// what they share is the observer, which one of them starts. Admission and
/// watch callbacks are concurrent-safe.
pub struct KubernetesProvider {
    client: SharedTokenClient,
    namespace: String,
    validation_namespace: String,
    resource_manager: KubernetesResourceManager,
    builder: KubernetesResourceBuilder,
    observer: Mutex<Option<EndpointSliceObserver>>,
    /// Held while the observer starts, so that the others wait for it.
    observer_start: tokio::sync::Mutex<()>,
    usage: KubeletUsageReader,
    state: Arc<ProviderState>,
}

impl KubernetesProvider {
    /// Observes images reported by the Kubernetes nodes for peer discovery.
    pub async fn image_inventory(
        &self,
        timeout: std::time::Duration,
        limit: usize,
    ) -> Result<ImageInventorySnapshot, ImageInventoryError> {
        self.resource_manager.image_inventory(timeout, limit).await
    }

    /// Builds the provider from the documented product environment inputs.
    /// The configured namespace/callback URL come from the validated startup
    /// configuration; kubeconfig, ServiceAccount, in-cluster endpoint and
    /// POD_NAMESPACE selection live in the provider-owned environment adapter.
    #[cfg(not(test))]
    pub async fn from_environment(
        configured_namespace: Option<&str>,
        image_pull_policy: Option<&str>,
        app_armor: bool,
    ) -> Result<Self, ProviderBootstrapError> {
        let environment = ProviderEnvironment::current()
            .map_err(|error| ProviderBootstrapError(BootstrapFailure::Environment(error)))?;
        let client = SharedTokenClient::from_bootstrap(environment.bootstrap_sources())
            .await
            .map_err(|error| ProviderBootstrapError(BootstrapFailure::Client(error)))?;
        let namespace = environment.provider_namespace(configured_namespace);
        let builder = KubernetesResourceBuilder::new(image_pull_policy).with_app_armor(app_armor);
        let kube_client = client.client();
        let validation_namespace = configured_namespace
            .filter(|value| !java_is_blank(value))
            .or_else(|| {
                let namespace = kube_client.default_namespace();
                (!java_is_blank(namespace)).then_some(namespace)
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
            usage: KubeletUsageReader::new(&client, &namespace),
            client,
            validation_namespace: namespace.clone(),
            namespace,
            resource_manager,
            builder,
            observer: Mutex::new(None),
            observer_start: tokio::sync::Mutex::new(()),
            state: Arc::new(ProviderState {
                functions: Mutex::new(HashMap::new()),
                view: Mutex::new(None),
                resizes: Mutex::default(),
                closed: AtomicBool::new(false),
            }),
        }
    }

    pub fn backend_id(&self) -> &'static str {
        BACKEND_ID
    }

    #[cfg(test)]
    #[allow(dead_code, reason = "used by host lifecycle integration tests")]
    pub(crate) fn is_available(&self) -> bool {
        true
    }

    #[cfg(test)]
    #[allow(dead_code, reason = "used by host lifecycle integration tests")]
    pub(crate) fn supports(spec: &FunctionSpec) -> bool {
        spec.execution_mode == Some(ExecutionMode::Deployment)
    }

    /// Samples admission and the count used by readiness before refresh completes.
    /// The caller and watch task must run on the same thread.
    #[cfg(test)]
    #[allow(dead_code, reason = "used by host lifecycle integration tests")]
    pub(crate) fn sample_next_pool_update() -> tokio::sync::oneshot::Receiver<(bool, usize)> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        assert!(AFTER_POOL_UPDATE.replace(Some(sender)).is_none());
        receiver
    }

    pub async fn validate_registration_image(
        &self,
        spec: &FunctionSpec,
    ) -> Result<(), ImageValidationError> {
        self.resource_manager
            .validate_image(&self.builder, spec, &self.validation_namespace)
            .await
    }

    pub async fn provision(&self, spec: &FunctionSpec) -> Result<ProvisionResult, ProviderError> {
        let _write = self.track_replica_write(&service_for_spec(spec));
        self.ensure_watching().await?;
        self.resource_manager.provision(&self.builder, spec).await?;
        self.follow(spec);
        Ok(self.provision_result(spec))
    }

    pub async fn reconcile(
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

    pub async fn update_spec(&self, spec: &FunctionSpec) -> Result<(), ProviderError> {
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

    /// Deployment availability can precede removal of old EndpointSlice routes.
    pub async fn await_rollout(&self, spec: &FunctionSpec) -> Result<(), ProviderError> {
        let service = service_for_spec(spec);
        let name = spec.name.as_deref().unwrap_or_default();
        let desired = self
            .resource_manager
            .await_rollout(&self.builder, spec)
            .await?;
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let pods = self
                    .resource_manager
                    .function_pods(name)
                    .await
                    .map_err(ResourceOperationError::from)?;
                if self
                    .state
                    .refresh_and_check(&service, |backends| routes_match(&pods, desired, backends))
                {
                    return Ok(());
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        })
        .await
        .map_err(|_| {
            ResourceOperationError::InvalidResource("Function routes have not converged")
        })?
    }

    pub fn validate_deprovision_target(
        &self,
        spec: &FunctionSpec,
        deployment_objects: &BTreeMap<String, String>,
    ) -> Result<(), ProviderError> {
        self.resource_manager
            .persisted_names(spec, deployment_objects)?;
        Ok(())
    }

    pub async fn deprovision(&self, function_name: &str) -> Result<(), ProviderError> {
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

    pub async fn set_replicas(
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

    /// What the kubelets have measured of the pods of a function, answered by `deadline`
    /// with what is known by then.
    pub async fn usage(
        &self,
        function_name: &str,
        deadline: tokio::time::Instant,
    ) -> FunctionUsage {
        self.usage.usage(function_name, deadline).await
    }

    pub async fn replica_status(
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

    /// Kubernetes lowers the memory of a running pod only from 1.34. The outer
    /// error is a cluster that does not answer, the inner one a refusal.
    pub async fn check_lowered_memory(
        &self,
        spec: &FunctionSpec,
    ) -> Result<Result<(), String>, String> {
        let (_, target) = self.limits_target(spec)?;
        self.resource_manager.check_lowered_memory(&target).await
    }

    /// Gives the running pods the limits of `spec`, in place. Pods created later
    /// are born with the template's and get them when their endpoint appears.
    pub async fn set_resources(&self, spec: &FunctionSpec) -> Result<(), String> {
        let (pods, target) = self.limits_target(spec)?;
        let _resizing = pods.resizing.lock().await;
        pods.settings().limits = Some(target.clone());
        self.resource_manager.resize_pods(&target).await
    }

    /// After a restart: the pods may still have the limits of their template,
    /// or previous ones.
    pub fn restore_resources(&self, spec: &FunctionSpec) {
        if let Ok((pods, target)) = self.limits_target(spec) {
            pods.settings().limits = Some(target);
            self.state
                .resize_new_pods(&service_for_spec(spec), &self.resource_manager);
        }
    }

    pub async fn resource_status(&self, spec: &FunctionSpec) -> Result<ResourceStatus, String> {
        let (_, target) = self.limits_target(spec)?;
        self.resource_manager.resource_status(&target).await
    }

    fn limits_target(
        &self,
        spec: &FunctionSpec,
    ) -> Result<(Arc<FunctionPods>, LimitsTarget), String> {
        let function = spec.name.clone().unwrap_or_default();
        let pods = self
            .state
            .functions()
            .get(&resource_name(&function))
            .cloned();
        let Some(pods) = pods else {
            return Err(format!(
                "Function '{function}' is not deployed on backend '{BACKEND_ID}'"
            ));
        };
        let limits = ContainerLimits::of(spec.resources.as_ref());
        Ok((pods, LimitsTarget { function, limits }))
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
                observed_at: completed,
                had_endpoint: _pods.backends.load(Ordering::Acquire) > 0,
            }),
            Err(_) => probe
                .filter(|prior| prior.revision == revision)
                .and_then(|prior| prior.observation),
        };
        *probe = Some(ReadinessProbe {
            revision,
            transition: _transition,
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
    pub async fn wake_up_ready(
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
    #[allow(dead_code, reason = "used by host lifecycle integration tests")]
    pub(crate) fn view_for_test(&self) -> Option<EndpointSliceView> {
        self.state
            .view
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Synchronous admission. The service map is locked only long enough to
    /// clone the pool handle; the pool performs no HTTP or outer-capacity wait.
    pub fn acquire(&self, function_name: &str) -> Option<ManagedReplicaLease> {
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
    pub async fn shutdown(&self) {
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
        self.state.take_resizes().shutdown().await;
    }

    async fn ensure_watching(&self) -> Result<(), ProviderError> {
        let _starting = self.observer_start.lock().await;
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
        let resources = self.resource_manager.clone();
        let callback: Arc<dyn Fn(&str) + Send + Sync> = Arc::new(move |service: &str| {
            if let Some(state) = weak_state.upgrade() {
                state.refresh(service);
                state.resize_new_pods(service, &resources);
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
    pub fn recovery_result(&self, spec: &FunctionSpec) -> ProvisionResult {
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
        drop(self.state.take_resizes());
    }
}

#[cfg(test)]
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
            KubernetesResourceBuilder::new(None),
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
            KubernetesResourceBuilder::new(None),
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
            KubernetesResourceBuilder::new(None),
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
