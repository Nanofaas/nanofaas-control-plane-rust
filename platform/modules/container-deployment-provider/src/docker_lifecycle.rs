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

use std::{ffi::OsStr, path::PathBuf};

use nanofaas_protocol::{ExecutionMode, FunctionSpec, ResourceQuantity};

use super::cli_container::CliContainerRuntime;

use super::container_names::{ContainerIdentity, container_prefix, validate_namespace};
use nanofaas_execution_runtime::container_one_shot::{OneShotLease, enabled_for};

use nanofaas_execution_runtime::container_ports::HostPortAllocator;
use nanofaas_execution_runtime::container_readiness::ReadinessProbe;
use nanofaas_execution_runtime::deployment::{ProvisionResult, ReplicaStatus, ResourceStatus};
use nanofaas_execution_runtime::resource_limits::check_container_limits;
use nanofaas_execution_runtime::usage::FunctionUsage;

use super::docker_engine::DockerEngineClient;

use super::docker_provider::{AdmissionPause, ResumeAdmission};
use super::docker_provider::{
    BACKEND_ID, DockerPlacement, DockerProvider, DockerProviderError, OrdinaryLease,
};
use super::docker_runtime::DockerRuntime;
use nanofaas_core_api::java_text::java_is_blank;

/// Facade-owned durable keys and error type. Consumers of the lifecycle do not
/// import provider internals; they use these concrete lifecycle-level values.
pub const DEPLOYMENT_PREFIX_KEY: &str = super::docker_provider::DEPLOYMENT_PREFIX_KEY;
pub const RUNTIME_ADAPTER_KEY: &str = "containerRuntimeAdapter";
pub type DockerLifecycleError = DockerProviderError;

pub enum DockerLease {
    Ordinary(OrdinaryLease),
    OneShot(OneShotLease),
}

impl DockerLease {
    pub fn endpoint_url(&self) -> String {
        match self {
            Self::Ordinary(lease) => lease.endpoint_url().to_owned(),
            Self::OneShot(lease) => lease.endpoint_url(),
        }
    }

    pub fn mark_dispatched(&mut self) -> bool {
        match self {
            Self::Ordinary(lease) => lease.mark_dispatched(),
            Self::OneShot(lease) => lease.mark_dispatched(),
        }
    }
}

pub struct DockerLifecycle {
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

/// Startup inputs already parsed into control-plane configuration values.
#[derive(Clone, Copy)]
pub struct DockerSettings<'a> {
    pub runtime_adapter: &'a str,
    pub namespace: Option<&'a str>,
    pub network_name: Option<&'a str>,
    pub bind_host: &'a str,
    pub readiness_timeout: Duration,
    pub readiness_poll_interval: Duration,
    pub cpuset: Option<&'a str>,
    pub strict_memory: bool,
}

impl DockerLifecycle {
    pub fn new(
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

    pub async fn from_settings(
        settings: DockerSettings<'_>,
        docker_host: Option<&OsStr>,
    ) -> Result<Self, DockerProviderError> {
        let use_engine = settings.runtime_adapter.eq_ignore_ascii_case("docker-java");
        if let Some(namespace) = settings.namespace {
            validate_namespace(namespace).map_err(DockerProviderError::Identity)?;
        }
        let placement = match settings.network_name.filter(|name| !java_is_blank(name)) {
            Some(name) if use_engine => DockerPlacement::Network(name.to_owned()),
            Some(_) => {
                return Err(DockerProviderError::InvalidSpec(
                    "container-local named network requires docker-java".to_owned(),
                ));
            }
            None => {
                let host = settings.bind_host;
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
            let cli = CliContainerRuntime::new(settings.runtime_adapter);
            cli.version().await.map_err(DockerProviderError::Cli)?;
            DockerRuntime::Cli(Arc::new(cli))
        };
        let mut lifecycle = Self::new(
            runtime,
            placement,
            settings.namespace,
            readiness,
            settings.cpuset.map(str::to_owned),
            settings.strict_memory,
        )?;
        lifecycle.readiness_deadline = settings.readiness_timeout;
        lifecycle.readiness_poll = settings.readiness_poll_interval;
        Ok(lifecycle)
    }

    pub async fn image_inventory(
        &self,
        timeout: Duration,
        limit: usize,
    ) -> Result<
        nanofaas_execution_runtime::deployment::ImageInventorySnapshot,
        nanofaas_execution_runtime::deployment::ImageInventoryError,
    > {
        self.runtime.image_inventory(timeout, limit).await
    }

    pub fn backend_id(&self) -> &'static str {
        BACKEND_ID
    }

    pub fn acquire(&self, function: &str, execution_id: &str, attempt: i32) -> Option<DockerLease> {
        let provider = self.existing(function)?;
        if provider.is_one_shot() {
            provider
                .acquire_one_shot(execution_id, attempt)
                .map(DockerLease::OneShot)
        } else {
            provider.acquire_ordinary().map(DockerLease::Ordinary)
        }
    }

    pub async fn acquire_releasing_one_shot(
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

    pub async fn execution_evidence(&self, lease: &DockerLease) -> bool {
        match lease {
            DockerLease::Ordinary(_) => false,
            DockerLease::OneShot(lease) => lease.execution_evidence(&self.readiness).await,
        }
    }

    #[cfg(any(
        feature = "test-support",
        all(test, feature = "container-deployment-provider")
    ))]
    pub fn test_invocation_endpoint(&self, url: &str) -> Option<String> {
        self.readiness.test_invocation_endpoint(url)
    }

    pub fn begin_shutdown(&self) {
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
    pub async fn join_shutdown(&self) -> Result<(), String> {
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

    pub fn prefix_for(&self, function: &str) -> String {
        container_prefix(function, self.namespace.as_deref())
    }

    pub fn recovery_objects(&self, function: &str) -> BTreeMap<String, String> {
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

    pub fn validate_runtime_adapter(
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
    pub async fn provision(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
    ) -> Result<ProvisionResult, DockerProviderError> {
        let function = function_name(spec)?;
        let prefix = self.prefix_for(function);
        let provider = self.provider_for(function, &prefix, enabled_for(spec))?;
        match provider.provision(spec, desired_replicas).await {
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
    pub async fn reconcile(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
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
        let mut result = provider.reconcile(spec, desired_replicas).await?;
        self.add_runtime_adapter(&mut result.deployment_objects);
        Ok(result)
    }

    /// Read the persisted identity after validating the runtime adapter.
    pub fn persisted_prefix<'a>(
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
    pub fn validate_deprovision_target(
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

    pub async fn deprovision(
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
    pub async fn set_replicas(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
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
        provider.scale_up(spec, desired_replicas).await
    }

    pub async fn update_spec(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        rollout: bool,
    ) -> Result<(), DockerProviderError> {
        let provider = self.existing(function_name(spec)?).ok_or_else(|| {
            DockerProviderError::InvalidSpec("function has no Docker deployment".to_owned())
        })?;
        provider.update_spec(spec, desired_replicas, rollout).await
    }

    /// Refuse limits the runtime can never apply.
    pub async fn validate_limits(&self, limits: &ResourceQuantity) -> Result<(), String> {
        let host = match limits.cpu {
            Some(_) => self.runtime.host_cpus().await,
            None => None,
        };
        check_container_limits(limits, host.map(|cpus| (cpus, BACKEND_ID)))
    }

    pub async fn set_resources(&self, spec: &FunctionSpec) -> Result<(), DockerProviderError> {
        self.deployed(spec)?.set_resources(spec).await
    }

    pub fn resource_status(
        &self,
        spec: &FunctionSpec,
    ) -> Result<ResourceStatus, DockerProviderError> {
        Ok(self.deployed(spec)?.resource_status(spec))
    }

    pub async fn usage(&self, function: &str, deadline: tokio::time::Instant) -> FunctionUsage {
        match self.existing(function) {
            Some(provider) => provider.usage(deadline).await,
            None => {
                let reason = DockerProviderError::NotDeployed(function.to_owned());
                FunctionUsage::unavailable(reason.to_string())
            }
        }
    }

    fn deployed(&self, spec: &FunctionSpec) -> Result<Arc<DockerProvider>, DockerProviderError> {
        let function = function_name(spec)?;
        self.existing(function)
            .ok_or_else(|| DockerProviderError::NotDeployed(function.to_owned()))
    }

    pub fn pause_one_shot_admission(&self, function: &str) -> Option<AdmissionPause> {
        self.existing(function)?.pause_admission()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn resume_one_shot_admission(
        &self,
        function: &str,
        token: &AdmissionPause,
        mode: ResumeAdmission,
    ) -> bool {
        self.existing(function)
            .is_some_and(|provider| provider.resume_admission(token, mode, None))
    }

    pub fn resume_one_shot_retained(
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

    pub fn has_one_shot_profile(spec: &FunctionSpec) -> bool {
        enabled_for(spec)
    }

    pub fn manages_one_shot(&self, function: &str) -> bool {
        self.existing(function)
            .is_some_and(|provider| provider.is_one_shot())
    }

    pub async fn replica_status(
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

    #[cfg(any(test, feature = "test-support"))]
    pub fn tracked_count(&self) -> usize {
        self.providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
}

/// DOCKER_HOST is the Engine bootstrap, not a provider configuration alias.
/// Only an absolute `unix://` path is accepted; non-Unicode values are errors.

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
