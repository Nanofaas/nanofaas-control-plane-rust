//! Concrete multi-function Docker lifecycle entry point.
//!
//! One shared runtime and a narrow function map of per-function
//! `DockerProvider` handles. The catalog owns the desired spec/replica count
//! and serializes lifecycle mutations; this type stores no desired state.
//! The map lock is released before every runtime or readiness await. A failed
//! registration releases a provider only when it owns no cleanup identity;
//! uncertain rollbacks and pending removals remain retryable.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(feature = "container-deployment-provider")]
use std::{ffi::OsStr, path::PathBuf};

use nanofaas_protocol::{ExecutionMode, FunctionSpec};

#[cfg(feature = "container-deployment-provider")]
use crate::cli_container::CliContainerRuntime;
#[cfg(feature = "container-deployment-provider")]
use crate::config::ContainerLocalConfig;
use crate::container_names::{ContainerIdentity, container_prefix, validate_namespace};
use crate::container_one_shot::{OneShotLease, enabled_for};
#[cfg(feature = "container-deployment-provider")]
use crate::container_ports::HostPortAllocator;
use crate::container_readiness::ReadinessProbe;
use crate::deployment_result::{ProvisionResult, ReplicaStatus};
#[cfg(feature = "container-deployment-provider")]
use crate::docker_engine::DockerEngineClient;
#[cfg(any(offload_one_shot, test))]
use crate::docker_provider::{AdmissionPause, ResumeAdmission};
use crate::docker_provider::{
    BACKEND_ID, DockerPlacement, DockerProvider, DockerProviderError, OrdinaryLease,
};
use crate::docker_runtime::DockerRuntime;
use crate::java_text::java_is_blank;

/// Facade-owned durable keys and error type. Consumers of the lifecycle do not
/// import provider internals; they use these concrete lifecycle-level values.
pub(crate) const DEPLOYMENT_PREFIX_KEY: &str = crate::docker_provider::DEPLOYMENT_PREFIX_KEY;
pub(crate) const RUNTIME_ADAPTER_KEY: &str = "containerRuntimeAdapter";
pub(crate) type DockerLifecycleError = DockerProviderError;

pub(crate) enum DockerLease {
    Ordinary(OrdinaryLease),
    OneShot(OneShotLease),
}

impl crate::deployment_result::DispatchReplica for DockerLease {
    fn endpoint_url(&self) -> String {
        Self::endpoint_url(self)
    }

    fn mark_dispatched(&mut self) -> bool {
        Self::mark_dispatched(self)
    }
}

impl DockerLease {
    pub(crate) fn endpoint_url(&self) -> String {
        match self {
            Self::Ordinary(lease) => lease.endpoint_url().to_owned(),
            Self::OneShot(lease) => lease.endpoint_url(),
        }
    }

    pub(crate) fn mark_dispatched(&mut self) -> bool {
        match self {
            Self::Ordinary(lease) => lease.mark_dispatched(),
            Self::OneShot(lease) => lease.mark_dispatched(),
        }
    }
}

pub(crate) struct DockerLifecycle {
    runtime: DockerRuntime,
    placement: DockerPlacement,
    namespace: Option<String>,
    readiness: ReadinessProbe,
    readiness_deadline: Duration,
    readiness_poll: Duration,
    cpuset: Option<String>,
    strict_memory: bool,
    providers: Mutex<BTreeMap<String, Arc<DockerProvider>>>,
}

#[cfg(any(test, feature = "p2p-membership-preview"))]
impl crate::deployment_result::ImageInventorySource for DockerLifecycle {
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
        self.runtime.image_inventory(timeout, limit).await
    }
}

impl crate::deployment_result::ReplicaObserver for DockerLifecycle {
    type Target<'a> = (&'a str, i32);
    type Snapshot = ReplicaStatus;

    async fn observe_replicas(
        &self,
        target: Self::Target<'_>,
    ) -> Result<Self::Snapshot, crate::deployment_result::LifecycleOperationFailed> {
        use crate::deployment_result::LifecycleOperationFailed;

        self.replica_status(target.0, target.1)
            .await
            .ok_or(LifecycleOperationFailed)
    }
}

impl crate::deployment_result::ReplicaAdmission for DockerLifecycle {
    type Lease = DockerLease;

    fn try_acquire_replica(
        &self,
        attempt: crate::deployment_result::ReplicaAttempt<'_>,
    ) -> Option<Self::Lease> {
        self.acquire(attempt.function, attempt.execution_id, attempt.attempt)
    }
}

impl crate::deployment_result::ReplicaReleaseWait for DockerLifecycle {
    async fn wait_for_releasing_replica(
        &self,
        attempt: crate::deployment_result::ReplicaAttempt<'_>,
        deadline: tokio::time::Instant,
    ) -> Option<Self::Lease> {
        self.acquire_releasing_one_shot(
            attempt.function,
            attempt.execution_id,
            attempt.attempt,
            deadline,
        )
        .await
    }
}

impl DockerLifecycle {
    pub(crate) fn new(
        runtime: impl Into<DockerRuntime>,
        placement: DockerPlacement,
        namespace: Option<&str>,
        readiness: ReadinessProbe,
        cpuset: Option<String>,
        strict_memory: bool,
    ) -> Result<Self, DockerProviderError> {
        if matches!(&placement, DockerPlacement::Network(name) if java_is_blank(name)) {
            return Err(DockerProviderError::InvalidSpec(
                "named network must not be empty".to_owned(),
            ));
        }
        if let Some(namespace) = namespace {
            validate_namespace(namespace).map_err(DockerProviderError::Identity)?;
        }
        Ok(Self {
            runtime: runtime.into(),
            placement,
            namespace: namespace.map(str::to_owned),
            readiness,
            readiness_deadline: Duration::from_secs(20),
            readiness_poll: Duration::from_millis(250),
            cpuset,
            strict_memory,
            providers: Mutex::new(BTreeMap::new()),
        })
    }

    #[cfg(feature = "container-deployment-provider")]
    pub(crate) async fn from_config(
        settings: &ContainerLocalConfig,
        docker_host: Option<&OsStr>,
    ) -> Result<Self, DockerProviderError> {
        let use_engine = settings.runtime_adapter.eq_ignore_ascii_case("docker-java");
        if let Some(namespace) = settings.namespace.as_deref() {
            validate_namespace(namespace).map_err(DockerProviderError::Identity)?;
        }
        let placement = match settings
            .network_name
            .as_deref()
            .filter(|name| !java_is_blank(name))
        {
            Some(name) if use_engine => DockerPlacement::Network(name.to_owned()),
            Some(_) => {
                return Err(DockerProviderError::InvalidSpec(
                    "container-local named network requires docker-java".to_owned(),
                ));
            }
            None => {
                let host = settings.bind_host.as_str();
                let host = host
                    .strip_prefix('[')
                    .and_then(|host| host.strip_suffix(']'))
                    .unwrap_or(host);
                let ip = tokio::net::lookup_host((host, 0))
                    .await
                    .ok()
                    .and_then(|mut addresses| addresses.next())
                    .ok_or_else(|| {
                        DockerProviderError::InvalidSpec(
                            "container-local bind-host must resolve to an IP address".to_owned(),
                        )
                    })?
                    .ip();
                DockerPlacement::Host {
                    ip,
                    ports: Arc::new(HostPortAllocator::default()),
                }
            }
        };
        let now = std::time::Instant::now();
        for (property, value) in [
            ("readiness-timeout", settings.readiness_timeout),
            ("readiness-poll-interval", settings.readiness_poll_interval),
        ] {
            if value.is_zero() || now.checked_add(value).is_none() {
                return Err(DockerProviderError::InvalidSpec(format!(
                    "container-local {property} must be a positive representable duration"
                )));
            }
        }
        let readiness = ReadinessProbe::new()
            .map_err(|error| DockerProviderError::InvalidSpec(error.to_string()))?;
        let runtime = if use_engine {
            DockerEngineClient::connect(engine_socket_path(docker_host)?)
                .await?
                .into()
        } else {
            let cli = CliContainerRuntime::new(&settings.runtime_adapter);
            cli.version().await.map_err(DockerProviderError::Cli)?;
            DockerRuntime::Cli(Arc::new(cli))
        };
        let mut lifecycle = Self::new(
            runtime,
            placement,
            settings.namespace.as_deref(),
            readiness,
            settings.cpuset.clone(),
            settings.strict_memory,
        )?;
        lifecycle.readiness_deadline = settings.readiness_timeout;
        lifecycle.readiness_poll = settings.readiness_poll_interval;
        Ok(lifecycle)
    }

    pub(crate) fn backend_id(&self) -> &'static str {
        BACKEND_ID
    }

    pub(crate) fn acquire(
        &self,
        function: &str,
        execution_id: &str,
        attempt: i32,
    ) -> Option<DockerLease> {
        let provider = self.existing(function)?;
        if provider.is_one_shot() {
            provider
                .acquire_one_shot(execution_id, attempt)
                .map(DockerLease::OneShot)
        } else {
            provider.acquire_ordinary().map(DockerLease::Ordinary)
        }
    }

    pub(crate) async fn acquire_releasing_one_shot(
        &self,
        function: &str,
        execution_id: &str,
        attempt: i32,
        deadline: tokio::time::Instant,
    ) -> Option<DockerLease> {
        self.existing(function)?
            .acquire_releasing_one_shot(execution_id, attempt, deadline)
            .await
            .map(DockerLease::OneShot)
    }

    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    pub(crate) async fn execution_evidence(&self, lease: &DockerLease) -> bool {
        match lease {
            DockerLease::Ordinary(_) => false,
            DockerLease::OneShot(lease) => lease.execution_evidence(&self.readiness).await,
        }
    }

    #[cfg(all(test, unix, feature = "forecasting", offload_profiles))]
    pub(crate) fn test_invocation_endpoint(&self, url: &str) -> Option<String> {
        self.readiness.test_invocation_endpoint(url)
    }

    pub(crate) fn begin_shutdown(&self) {
        let providers: Vec<Arc<DockerProvider>> = self
            .providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect();
        for provider in providers {
            provider.begin_shutdown();
        }
    }

    /// Join every per-function receipt observer. Providers are cloned before
    /// awaiting so the lifecycle map lock is never held across a task join.
    pub(crate) async fn join_shutdown(&self) -> Result<(), String> {
        let providers: Vec<Arc<DockerProvider>> = self
            .providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect();
        let mut failure = None;
        for provider in providers {
            if let Err(error) = provider.join_shutdown().await
                && failure.is_none()
            {
                failure = Some(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    pub(crate) fn prefix_for(&self, function: &str) -> String {
        container_prefix(function, self.namespace.as_deref())
    }

    pub(crate) fn recovery_objects(&self, function: &str) -> BTreeMap<String, String> {
        let mut objects =
            BTreeMap::from([(DEPLOYMENT_PREFIX_KEY.to_owned(), self.prefix_for(function))]);
        self.add_runtime_adapter(&mut objects);
        objects
    }

    fn add_runtime_adapter(&self, objects: &mut BTreeMap<String, String>) {
        if let Some(adapter) = self.runtime.cli_adapter() {
            objects.insert(
                RUNTIME_ADAPTER_KEY.to_owned(),
                adapter.to_string_lossy().into_owned(),
            );
        }
    }

    pub(crate) fn validate_runtime_adapter(
        &self,
        saved: Option<&str>,
    ) -> Result<(), DockerLifecycleError> {
        if let Some(adapter) = self.runtime.cli_adapter() {
            if saved.is_none() {
                return Err(DockerProviderError::Identity(
                    "persisted container runtime adapter is missing",
                ));
            }
            if saved.is_some_and(|saved| std::ffi::OsStr::new(saved) == adapter) {
                return Ok(());
            }
        } else if saved.is_none_or(|saved| saved == "docker-java") {
            return Ok(());
        }
        Err(DockerProviderError::Identity(
            "persisted container runtime adapter does not match the configured adapter",
        ))
    }

    /// The map lock covers only lookup/insertion and provider construction,
    /// which performs no Engine or readiness I/O. The function name is derived
    /// from the spec; there is no independent function/spec identity.
    fn provider_for(
        &self,
        function: &str,
        saved_prefix: &str,
        one_shot: bool,
    ) -> Result<Arc<DockerProvider>, DockerProviderError> {
        let mut providers = self
            .providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = providers.get(function) {
            if existing.saved_prefix() != saved_prefix || existing.is_one_shot() != one_shot {
                return Err(DockerProviderError::Identity(
                    "persisted container identity does not match the provider",
                ));
            }
            return Ok(Arc::clone(existing));
        }
        let mut provider = DockerProvider::new(
            self.runtime.clone(),
            function,
            self.namespace.as_deref(),
            saved_prefix,
            self.placement.clone(),
            self.readiness.clone(),
            one_shot,
        )?
        .with_runtime_constraints(self.cpuset.clone(), self.strict_memory);
        provider.readiness_deadline = self.readiness_deadline;
        provider.readiness_poll = self.readiness_poll;
        let provider = Arc::new(provider);
        provider.start_release_observer();
        providers.insert(function.to_owned(), Arc::clone(&provider));
        Ok(provider)
    }

    /// Fresh registration derives the prefix internally.
    pub(crate) async fn provision(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        callback_url: Option<&str>,
    ) -> Result<ProvisionResult, DockerProviderError> {
        let function = function_name(spec)?;
        let prefix = self.prefix_for(function);
        let provider = self.provider_for(function, &prefix, enabled_for(spec))?;
        match provider
            .provision(spec, desired_replicas, callback_url)
            .await
        {
            Ok(mut result) => {
                self.add_runtime_adapter(&mut result.deployment_objects);
                Ok(result)
            }
            Err(error) => {
                if provider.is_vacant() {
                    self.release(function, &provider);
                }
                Err(error)
            }
        }
    }

    /// Recovery and delete require a validated nonblank persisted prefix.
    pub(crate) async fn reconcile(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        callback_url: Option<&str>,
        saved_prefix: &str,
    ) -> Result<ProvisionResult, DockerProviderError> {
        if spec
            .execution_mode
            .is_some_and(|mode| mode != ExecutionMode::Deployment)
        {
            return Err(DockerProviderError::InvalidSpec(
                "persisted Docker deployment specifies a different execution mode".to_owned(),
            ));
        }
        let provider = self.provider_for(function_name(spec)?, saved_prefix, enabled_for(spec))?;
        let mut result = provider
            .reconcile(spec, desired_replicas, callback_url)
            .await?;
        self.add_runtime_adapter(&mut result.deployment_objects);
        Ok(result)
    }

    /// Read the persisted identity after validating the runtime adapter.
    pub(crate) fn persisted_prefix<'a>(
        &self,
        objects: &'a BTreeMap<String, String>,
    ) -> Result<&'a str, DockerLifecycleError> {
        self.validate_runtime_adapter(objects.get(RUNTIME_ADAPTER_KEY).map(String::as_str))?;
        objects
            .get(DEPLOYMENT_PREFIX_KEY)
            .filter(|prefix| !java_is_blank(prefix))
            .ok_or(DockerLifecycleError::Identity(
                "persisted container prefix is missing or blank",
            ))
            .map(String::as_str)
    }

    /// Validate that the persisted prefix belongs to this function and the
    /// configured namespace before any detach or Engine mutation. A prefix from
    /// another function, namespace or a blank value is not owned by this
    /// lifecycle and must not be deleted.
    pub(crate) fn validate_deprovision_target(
        &self,
        spec: &FunctionSpec,
        saved_prefix: &str,
    ) -> Result<(), DockerLifecycleError> {
        ContainerIdentity::for_saved(
            function_name(spec)?,
            self.namespace.as_deref(),
            saved_prefix,
        )
        .map(|_| ())
        .map_err(DockerProviderError::Identity)
    }

    pub(crate) async fn deprovision(
        &self,
        spec: &FunctionSpec,
        saved_prefix: &str,
    ) -> Result<(), DockerProviderError> {
        let function = function_name(spec)?;
        let provider = self.provider_for(function, saved_prefix, enabled_for(spec))?;
        match provider.deprovision().await {
            Ok(()) => {
                self.release(function, &provider);
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Scale the existing deployment, even when its observed indexes have
    /// gaps. The catalog supplies the desired count and serializes mutations.
    pub(crate) async fn set_replicas(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        callback_url: Option<&str>,
    ) -> Result<(), DockerProviderError> {
        let provider = self.existing(function_name(spec)?).ok_or_else(|| {
            DockerProviderError::InvalidSpec("function has no Docker deployment".to_owned())
        })?;
        if provider.is_one_shot() != enabled_for(spec) {
            return Err(DockerProviderError::InvalidSpec(
                "function one-shot profile does not match the deployment".to_owned(),
            ));
        }
        provider.scale_down(spec, desired_replicas).await?;
        provider
            .scale_up(spec, desired_replicas, callback_url)
            .await
    }

    pub(crate) async fn update_spec(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        rollout: bool,
        callback_url: Option<&str>,
    ) -> Result<(), DockerProviderError> {
        let provider = self.existing(function_name(spec)?).ok_or_else(|| {
            DockerProviderError::InvalidSpec("function has no Docker deployment".to_owned())
        })?;
        provider
            .update_spec(spec, desired_replicas, rollout, callback_url)
            .await
    }

    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn pause_one_shot_admission(&self, function: &str) -> Option<AdmissionPause> {
        self.existing(function)?.pause_admission()
    }

    #[cfg(test)]
    pub(crate) fn resume_one_shot_admission(
        &self,
        function: &str,
        token: &AdmissionPause,
        mode: ResumeAdmission,
    ) -> bool {
        self.existing(function)
            .is_some_and(|provider| provider.resume_admission(token, mode, None))
    }

    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn resume_one_shot_retained(
        &self,
        function: &str,
        token: &AdmissionPause,
        resume_before: Option<tokio::time::Instant>,
        expires_at: Option<tokio::time::Instant>,
    ) -> bool {
        self.existing(function).is_some_and(|provider| {
            provider.resume_admission_before(
                token,
                ResumeAdmission::RetainOccupied,
                resume_before,
                expires_at,
            )
        })
    }

    pub(crate) fn has_one_shot_profile(spec: &FunctionSpec) -> bool {
        enabled_for(spec)
    }

    #[cfg(any(offload_one_shot, all(test, feature = "forecasting", offload_profiles)))]
    pub(crate) fn manages_one_shot(&self, function: &str) -> bool {
        self.existing(function)
            .is_some_and(|provider| provider.is_one_shot())
    }

    pub(crate) async fn replica_status(
        &self,
        function: &str,
        desired_replicas: i32,
    ) -> Option<ReplicaStatus> {
        let provider = self.existing(function)?;
        let status = provider.observe_replica_status(desired_replicas).await?;
        self.existing(function)
            .filter(|current| Arc::ptr_eq(current, &provider))
            .map(|_| status)
    }

    fn existing(&self, function: &str) -> Option<Arc<DockerProvider>> {
        self.providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(function)
            .cloned()
    }

    fn release(&self, function: &str, provider: &Arc<DockerProvider>) {
        let mut providers = self
            .providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if providers
            .get(function)
            .is_some_and(|current| Arc::ptr_eq(current, provider))
        {
            provider.begin_shutdown();
            providers.remove(function);
        }
    }

    #[cfg(test)]
    pub(crate) fn tracked_count(&self) -> usize {
        self.providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
}

/// DOCKER_HOST is the Engine bootstrap, not a provider configuration alias.
/// Only an absolute `unix://` path is accepted; non-Unicode values are errors.
#[cfg(feature = "container-deployment-provider")]
fn engine_socket_path(docker_host: Option<&OsStr>) -> Result<PathBuf, DockerProviderError> {
    let Some(host) = docker_host else {
        return Ok(PathBuf::from("/var/run/docker.sock"));
    };
    let host = host.to_str().ok_or_else(|| {
        DockerProviderError::InvalidSpec("DOCKER_HOST must be valid Unicode".to_owned())
    })?;
    let path = host
        .strip_prefix("unix://")
        .filter(|path| !path.is_empty())
        .ok_or_else(|| {
            DockerProviderError::InvalidSpec(
                "DOCKER_HOST must be unix://<absolute socket path>".to_owned(),
            )
        })?;
    let path = PathBuf::from(path);
    if !path.is_absolute() {
        return Err(DockerProviderError::InvalidSpec(
            "DOCKER_HOST Unix socket path must be absolute".to_owned(),
        ));
    }
    Ok(path)
}

fn function_name(spec: &FunctionSpec) -> Result<&str, DockerProviderError> {
    spec.name
        .as_deref()
        .filter(|name| !java_is_blank(name))
        .ok_or_else(|| {
            DockerProviderError::InvalidSpec("function name must not be blank".to_owned())
        })
}
