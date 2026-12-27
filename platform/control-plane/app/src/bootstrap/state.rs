use crate::capacity::CapacityRegistry;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
use crate::catalog::CatalogEntry;
use crate::catalog::{Catalog, CatalogLimits};
use crate::catalog_coordinator::{CatalogCoordinator, MutationError};
#[cfg(feature = "concurrency-control")]
use crate::concurrency_governor::{ConcurrencyGovernor, ControllerMetrics};
use crate::config::{Config, ConfigError, LogLevel};
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
use crate::containerd_lifecycle::{
    ContainerdAdmission, ContainerdConfig, ContainerdDriver, ContainerdSettings,
    from_settings as build_containerd_config,
};
#[cfg(test)]
use crate::delivery_body_cache::{DELIVERY_BODY_CACHE_CAPACITY, DeliveryViewKey, EncodedBody};
use crate::delivery_body_cache::{DeliveryBodyCache, DeliveryBodyKey};
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
use crate::deployment_result::ReplicaObserver;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
use crate::deployment_result::{
    CONTAINERD_BACKEND_ID, JournaledLifecycle, RecoveredJournal, RecoveryAction,
};
#[cfg(all(unix, feature = "container-deployment-provider"))]
use crate::docker_lifecycle::DockerLifecycle;
use crate::execution_runtime_api::FunctionGeneration;
#[cfg(all(test, feature = "forecasting"))]
use crate::forecast_observations::{ForecastModel, ForecastObservations, ForecastSample};
#[cfg(all(test, feature = "forecasting"))]
use crate::forecast_oracle::OracleForecastStore;
#[cfg(feature = "forecasting")]
use crate::forecasting::Forecasting;
use crate::function_usage::{self, FunctionUsageMetrics};
use crate::hidden_hpa_metric;
use crate::http_pool::MaintenancePolicy;
use crate::http_server::HttpServerMetrics;
use crate::invocation::{InvocationShared, InvocationSnapshot};
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
use crate::invocation_metrics::WakeUpMetrics;
use crate::invocation_metrics::{ExecutionMetrics, FunctionMetrics, function_timers};
#[cfg(feature = "k8s-deployment-provider")]
use crate::kubernetes_provider::KubernetesProvider;
use crate::log_event::LogEvent;
use crate::metric_history::{Configuration, MetricHistory};
use crate::persistence::ModuleRecordStore;
use crate::process::ProcessMetrics;
use crate::prometheus::MetricSource;
#[cfg(queue_runtime)]
use crate::queue::{QueueRuntime, QueueSnapshot};
#[cfg(queue_runtime)]
use crate::queue_metrics::QueueMetrics;
#[cfg(feature = "sync-queue")]
use crate::queue_metrics::SyncQueueMetrics;
use crate::rate::RateLimiter;
use crate::registry::{
    DispatchLookup, FunctionUpdateRequest, Registry, RegistryStats, UpdateResult,
};
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use crate::replica_reads::{ReadPath, ReplicaMetrics, ReplicaReads};
use crate::resolve::ResolvedFunctionSpec;
#[cfg(feature = "runtime-config")]
use crate::runtime_config::RuntimeConfigMetrics;
#[cfg(feature = "autoscaler")]
use crate::scaling_metrics::ScalingMetrics;
use axum::body::Bytes;
use nanofaas_core_services::module_records::FileModuleRecordStore;
use nanofaas_protocol::{FunctionResponse, ScalingConfig};
use std::collections::HashMap;
use std::fmt;
#[cfg(any(test, feature = "forecasting"))]
use std::sync::Weak;
#[cfg(feature = "concurrency-control")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::task::JoinHandle;

#[cfg(all(
    feature = "autoscaler",
    any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    )
))]
#[path = "../adapters/autoscaler/autoscaler.rs"]
mod autoscaler;

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) fn configure_containerd(
    settings: crate::config::ContainerdDeploymentConfig,
) -> Result<ContainerdConfig, String> {
    settings.validate().map_err(|error| error.to_string())?;
    build_containerd_config(ContainerdSettings {
        socket_path: settings.socket_path,
        namespace: settings.namespace,
        runtime_binary: settings.runtime_binary,
        network_name: settings.network_name,
        cni_plugin_directory: settings.cni_plugin_directory,
        cni_config_directory: settings.cni_config_directory,
        cni_cache_directory: settings.cni_cache_directory,
        state_directory: settings.state_directory,
        registry_hosts_directory: settings.registry_hosts_directory,
        cni_plugin_timeout: settings.cni_plugin_timeout,
        stop_timeout: settings.stop_timeout,
        availability_timeout: settings.availability_timeout,
        systemd_cgroup: settings.systemd_cgroup,
        cgroups_path: settings.cgroups_path,
        cpuset: settings.cpuset,
        readiness_timeout: settings.readiness_timeout,
        readiness_poll_interval: settings.readiness_poll_interval,
    })
}

/// Startup failure. A catalog load/validation failure is reported before any
/// listener is bound.
#[derive(Debug)]
pub enum AppStateError {
    Config(ConfigError),
    Catalog(String),
    Registry(String),
    ClientBuild,
    #[cfg(feature = "forecasting")]
    Forecasting(String),
    /// The optional managed provider could not be constructed from its
    /// documented environment inputs. Authentication/source failures are
    /// reported before any listener is bound.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        all(feature = "containerd-backend", target_os = "linux")
    ))]
    Provider(String),
    #[cfg(queue_runtime)]
    Queue(String),
}

impl fmt::Display for AppStateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => write!(formatter, "{error}"),
            Self::Catalog(message) => write!(formatter, "{message}"),
            Self::Registry(message) => write!(formatter, "{message}"),
            Self::ClientBuild => formatter.write_str("failed to build the upstream HTTP client"),
            #[cfg(feature = "forecasting")]
            Self::Forecasting(error) => {
                write!(formatter, "failed to initialize forecasting: {error}")
            }
            #[cfg(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider",
                all(feature = "containerd-backend", target_os = "linux")
            ))]
            Self::Provider(message) => write!(formatter, "{message}"),
            #[cfg(queue_runtime)]
            Self::Queue(message) => write!(formatter, "{message}"),
        }
    }
}

impl std::error::Error for AppStateError {}

impl From<ConfigError> for AppStateError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

/// Whether a provider managed by this process runs the functions.
fn managed_provider(invocation: &InvocationShared) -> bool {
    let _ = invocation;
    #[cfg(feature = "k8s-deployment-provider")]
    let kubernetes = invocation.managed_provider.is_some();
    #[cfg(not(feature = "k8s-deployment-provider"))]
    let kubernetes = false;

    #[cfg(all(unix, feature = "container-deployment-provider"))]
    let docker = invocation.managed_container.is_some();
    #[cfg(not(all(unix, feature = "container-deployment-provider")))]
    let docker = false;

    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    let containerd = invocation.containerd_admission.is_some();
    #[cfg(not(all(feature = "containerd-backend", target_os = "linux")))]
    let containerd = false;

    kubernetes || docker || containerd
}

#[derive(Clone)]
pub struct AppState {
    inner: Arc<AppStateInner>,
}

struct AppStateInner {
    config: Config,
    registry: Arc<Mutex<Registry>>,
    invocation: Arc<InvocationShared>,
    background: Mutex<Option<JoinHandle<()>>>,
    #[cfg(feature = "p2p-discovery")]
    peer_messaging: Mutex<Option<crate::p2p_messaging::PeerMessaging>>,
    #[cfg(feature = "concurrency-control")]
    governor: Mutex<Option<Arc<ConcurrencyGovernor>>>,
    /// Set before shutdown aborts or removes any governor. A later
    /// `start_background` call must not create a new task after this boundary.
    #[cfg(feature = "concurrency-control")]
    shutdown_started: AtomicBool,
    catalog: Option<Arc<CatalogCoordinator>>,
    module_records: Option<Arc<dyn ModuleRecordStore>>,
    /// The async-queue module's single engine and worker. Admission and
    /// shutdown own its lifetime; the invocation store keeps only a weak edge.
    #[cfg(queue_runtime)]
    queue: Arc<QueueRuntime>,
    /// Weak shared envelopes for invocation POST responses. Bounded metadata,
    /// no strong body retention.
    delivery_bodies: Mutex<DeliveryBodyCache>,
    /// One GLOBAL fixed epoch-second limiter shared by every function and every
    /// HTTP invocation request. Retries and callbacks are not HTTP invocations
    /// and never consume its quota.
    rate_limiter: RateLimiter,
    http_metrics: Arc<HttpServerMetrics>,
    /// What the process measures. Components that start with the server add theirs there.
    metric_sources: Vec<Arc<dyn MetricSource>>,
    metric_history: Arc<MetricHistory>,
    function_usage: Option<Arc<FunctionUsageMetrics>>,
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    #[allow(dead_code)] // only a provider's functions have replicas to read
    replica_reads: Arc<ReplicaReads>,
    #[cfg(feature = "runtime-config")]
    runtime_config: Option<Arc<crate::runtime_config::RuntimeConfig>>,
    #[cfg(feature = "forecasting")]
    forecast: Option<Arc<Forecasting>>,
    #[cfg(offload_profiles)]
    offload_profiles: Arc<crate::service_profiles::ServiceProfileStore>,
    #[cfg(offload_one_shot)]
    offload_inputs: Arc<crate::offload_settings::OneShotConfigurationStore>,
    #[cfg(all(test, offload_one_shot))]
    offload_input_freezes: std::sync::atomic::AtomicUsize,
    #[cfg(offload_one_shot)]
    offload_invocation: std::sync::OnceLock<crate::offload_invocation::OffloadIngress>,
}

#[cfg(any(test, feature = "p2p-membership-preview"))]
impl crate::core_api::FunctionCatalogView for AppState {
    fn catalog_failed(&self) -> bool {
        self.catalog_failed()
    }

    fn node_catalog_projection<T>(
        &self,
        limit: usize,
        project: impl FnMut(&FunctionResponse) -> T,
    ) -> Option<Vec<T>> {
        self.with_registry(|registry| registry.node_catalog_projection(limit, project))
    }
}

impl AppState {
    /// Builds the state and restores the durable catalog before any listener is
    /// bound. The blocking load runs on `spawn_blocking`; the async reactor is
    /// never used for filesystem I/O.
    pub async fn new(config: Config) -> Result<Self, AppStateError> {
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Some(settings) = config.containerd.clone() {
            config.validate()?;
            let provider = tokio::task::spawn_blocking(move || configure_containerd(settings))
                .await
                .map_err(|error| AppStateError::Provider(error.to_string()))?
                .map_err(AppStateError::Provider)?;
            return Self::new_with_containerd_provider(config, Arc::new(provider)).await;
        }
        // The production binary composes the provider from the documented
        // environment inputs before any listener is bound. Test builds keep the
        // explicit private constructor below so existing core tests never read
        // a developer's kubeconfig or home directory.
        #[cfg(all(feature = "k8s-deployment-provider", not(test)))]
        let provider = Some(Arc::new(
            crate::kubernetes_provider::KubernetesProvider::from_environment(
                config.k8s_namespace.as_deref(),
                config.k8s_image_pull_policy.as_deref(),
                config.k8s_app_armor,
            )
            .await
            .map_err(|error| AppStateError::Provider(error.to_string()))?,
        ));
        #[cfg(all(test, feature = "k8s-deployment-provider"))]
        let provider: Option<Arc<KubernetesProvider>> = None;
        #[cfg(all(feature = "container-deployment-provider", not(test)))]
        let container_provider = {
            let lifecycle = crate::docker_lifecycle::from_config(
                &config.container_local,
                std::env::var_os("DOCKER_HOST").as_deref(),
            )
            .await
            .map_err(|error| AppStateError::Provider(error.to_string()))?;
            Some(Arc::new(lifecycle))
        };
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        #[cfg(all(test, unix, feature = "container-deployment-provider"))]
        let container_provider: Option<Arc<DockerLifecycle>> = None;
        Self::build(
            config,
            #[cfg(feature = "k8s-deployment-provider")]
            provider,
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            container_provider,
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            None,
        )
        .await
    }

    #[cfg(all(test, feature = "k8s-deployment-provider"))]
    pub(crate) async fn new_with_managed_provider(
        config: Config,
        provider: Arc<KubernetesProvider>,
    ) -> Result<Self, AppStateError> {
        Self::build(
            config,
            Some(provider),
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            None,
            #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
            None,
        )
        .await
    }

    #[cfg(all(test, feature = "forecasting"))]
    pub(crate) fn with_forecasting(
        mut self,
        observations: ForecastObservations,
        oracle: Arc<OracleForecastStore>,
        epoch_nanos: fn() -> i128,
    ) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("unpublished application state");
        inner.forecast = Some(Arc::new(
            Forecasting::with_clock(
                observations,
                oracle,
                epoch_nanos,
                #[cfg(feature = "forecasting")]
                &inner.config.forecasting,
            )
            .expect("bundled forecasting fixtures initialize"),
        ));
        self
    }

    #[cfg(all(test, unix, feature = "container-deployment-provider"))]
    pub(crate) async fn new_with_container_provider(
        config: Config,
        provider: Arc<DockerLifecycle>,
    ) -> Result<Self, AppStateError> {
        Self::build(
            config,
            #[cfg(feature = "k8s-deployment-provider")]
            None,
            Some(provider),
            #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
            None,
        )
        .await
    }

    /// Private composition for the ordinary containerd path. The same
    /// coordinator owns registration and the same invocation owner dispatches
    /// the published endpoint. The private startup profile can select it.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub(crate) async fn new_with_containerd_provider(
        config: Config,
        containerd: Arc<ContainerdConfig>,
    ) -> Result<Self, AppStateError> {
        Self::build(
            config,
            #[cfg(feature = "k8s-deployment-provider")]
            None,
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            None,
            Some(containerd),
        )
        .await
    }

    async fn build(
        config: Config,
        #[cfg(feature = "k8s-deployment-provider")] provider: Option<Arc<KubernetesProvider>>,
        #[cfg(all(unix, feature = "container-deployment-provider"))] container_provider: Option<
            Arc<DockerLifecycle>,
        >,
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))] containerd: Option<
            Arc<ContainerdConfig>,
        >,
    ) -> Result<Self, AppStateError> {
        let config = config.normalized();
        config.validate()?;
        #[cfg(feature = "forecasting")]
        let forecast = config
            .forecasting
            .enabled
            .then(|| Forecasting::new(&config.forecasting))
            .transpose()
            .map_err(AppStateError::Forecasting)?
            .map(Arc::new);

        let catalog_limits = CatalogLimits {
            max_functions: config.max_functions,
            max_bytes: config.catalog_max_bytes,
        };
        let catalog = if config.experimental_in_memory {
            None
        } else {
            Some(Catalog::new(config.catalog_path.clone()))
        };
        let mut registry = match &catalog {
            None => Registry::new(),
            Some(catalog) => {
                let catalog = catalog.clone();
                let loaded = tokio::task::spawn_blocking(move || catalog.load(catalog_limits))
                    .await
                    .map_err(|error| {
                        AppStateError::Catalog(format!(
                            "function catalog load task failed: {error}"
                        ))
                    })?
                    .map_err(|error| AppStateError::Catalog(error.to_string()))?;
                Registry::restore(loaded, config.max_functions, config.max_registry_bytes)
                    .map_err(|error| AppStateError::Registry(error.to_string()))?
            }
        };
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        let mut restore_pending = Vec::new();
        #[cfg(feature = "k8s-deployment-provider")]
        if let (Some(provider), Some(storage)) = (&provider, &catalog) {
            let names = registry.recovery_names_for(provider.backend_id());
            if !names.is_empty() {
                for name in names {
                    let mut entry = registry
                        .recovery_entry(&name)
                        .expect("known recovery record");
                    match crate::catalog_coordinator::reconcile_managed_entry(
                        &crate::managed_deployment::ManagedBackend::Kubernetes(provider),
                        &mut entry,
                    )
                    .await
                    {
                        Ok(()) => {
                            registry
                                .replace_entry(&name, entry, config.max_registry_bytes)
                                .map_err(|error| AppStateError::Registry(error.to_string()))?;
                            #[cfg(any(
                                feature = "k8s-deployment-provider",
                                all(test, feature = "autoscaler")
                            ))]
                            registry.await_initial_readiness(&name);
                        }
                        Err(error) => {
                            registry.mark_restore_failed(&name, error.to_string());
                            let generation = registry
                                .generation(&name)
                                .expect("known recovery generation");
                            restore_pending.push((name, generation));
                        }
                    }
                }
                let storage = storage.clone();
                let entries = registry.catalog_entries();
                tokio::task::spawn_blocking(move || storage.save(&entries, catalog_limits))
                    .await
                    .map_err(|error| AppStateError::Catalog(error.to_string()))?
                    .map_err(|error| AppStateError::Catalog(error.to_string()))?;
            }
        }
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        if let (Some(provider), Some(storage)) = (&container_provider, &catalog) {
            let names = registry.recovery_names_for(provider.backend_id());
            if !names.is_empty() {
                for name in names {
                    let mut entry = registry
                        .recovery_entry(&name)
                        .expect("known recovery record");
                    match crate::catalog_coordinator::reconcile_managed_entry(
                        &crate::managed_deployment::ManagedBackend::Docker(provider),
                        &mut entry,
                    )
                    .await
                    {
                        Ok(()) => {
                            registry
                                .replace_entry(&name, entry, config.max_registry_bytes)
                                .map_err(|error| AppStateError::Registry(error.to_string()))?;
                        }
                        Err(error) => {
                            registry.mark_restore_failed(&name, error.to_string());
                            let generation = registry
                                .generation(&name)
                                .expect("known recovery generation");
                            restore_pending.push((name, generation));
                        }
                    }
                }
                let storage = storage.clone();
                let entries = registry.catalog_entries();
                tokio::task::spawn_blocking(move || storage.save(&entries, catalog_limits))
                    .await
                    .map_err(|error| AppStateError::Catalog(error.to_string()))?
                    .map_err(|error| AppStateError::Catalog(error.to_string()))?;
            }
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        let containerd_admission = containerd
            .as_ref()
            .map(|_| Arc::<ContainerdAdmission>::default());
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let (Some(provider), Some(storage), Some(admission)) =
            (&containerd, &catalog, &containerd_admission)
        {
            reconcile_containerd_catalog(
                &mut registry,
                &ContainerdDriver {
                    config: provider,
                    admission: Some(admission),
                },
                storage,
                catalog_limits,
                config.max_registry_bytes,
            )
            .await?;
        }
        // Only AVAILABLE restored specs own capacity and address references.
        // Hidden unavailable recovery records stay hidden and get no dispatch
        // capacity. Install happens before any listener is bound.
        let capacity = Arc::new(CapacityRegistry::with_timers(function_timers(
            config.metric_selection(),
        )));
        let http_metrics = Arc::new(HttpServerMetrics::new(
            config.metrics_export.exposes_prometheus(),
            config.metric_selection(),
        ));
        let restored_available = registry.list();
        for function in &restored_available {
            let id = registry
                .generation(&function.name)
                .expect("available restored record has an identity");
            let candidate = FunctionGeneration::new(&function.name, id)
                .expect("validated restored generation is positive and nonblank");
            let (chosen, _) = capacity.install_generation(
                &function.name,
                candidate,
                function.concurrency,
                function.queue_size,
            );
            registry.set_generation(&function.name, chosen.id);
        }
        let registry = Arc::new(Mutex::new(registry));
        let invocation = InvocationShared::with_capacity(
            config.clone(),
            capacity.clone(),
            Arc::clone(&capacity),
        )
        .map_err(|_| AppStateError::ClientBuild)?;
        #[cfg(feature = "k8s-deployment-provider")]
        let invocation = {
            let mut invocation = invocation;
            Arc::get_mut(&mut invocation)
                .expect("unpublished invocation state")
                .managed_provider = provider.clone();
            invocation
        };
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        let invocation = {
            let mut invocation = invocation;
            Arc::get_mut(&mut invocation)
                .expect("unpublished invocation state")
                .managed_container = container_provider.clone();
            invocation
        };
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        let invocation = {
            let mut invocation = invocation;
            Arc::get_mut(&mut invocation)
                .expect("unpublished invocation state")
                .containerd_admission = containerd_admission;
            invocation
        };
        for function in restored_available {
            invocation
                .pool()
                .set_reference(&function.name, function.endpoint_url.as_deref());
        }
        #[cfg(queue_runtime)]
        let queue = QueueRuntime::start(&invocation, Arc::clone(&capacity), &config)
            .map_err(|error| AppStateError::Queue(error.to_string()))?;
        let needs_coordinator = catalog.is_some();
        #[cfg(feature = "k8s-deployment-provider")]
        let needs_coordinator = needs_coordinator || provider.is_some();
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        let needs_coordinator = needs_coordinator || container_provider.is_some();
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        let needs_coordinator = needs_coordinator || containerd.is_some();
        let catalog = needs_coordinator.then(|| {
            CatalogCoordinator::new(
                catalog,
                #[cfg(feature = "k8s-deployment-provider")]
                provider,
                #[cfg(all(unix, feature = "container-deployment-provider"))]
                container_provider,
                #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
                containerd,
                catalog_limits,
                Arc::clone(&registry),
                config.max_registry_bytes,
                config.max_lifetime,
                config.function_defaults,
                Arc::clone(&invocation),
                Arc::clone(&capacity),
            )
        });
        #[cfg(any(
            feature = "k8s-deployment-provider",
            all(feature = "autoscaler", feature = "container-deployment-provider")
        ))]
        if let Some(catalog) = &catalog {
            let _ = invocation.wake_up_catalog.set(Arc::downgrade(catalog));
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if let Some(catalog) = &catalog {
            #[cfg(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            let interval = config.restore_retry_interval;
            #[cfg(not(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )))]
            let interval = std::time::Duration::from_secs(30);
            catalog.start_restore_retries(restore_pending, interval);
        }
        #[cfg(feature = "runtime-config")]
        let runtime_config = config.runtime_config_enabled.then(|| {
            crate::runtime_config::start(
                Arc::clone(&invocation),
                #[cfg(queue_runtime)]
                Arc::clone(&queue),
                #[cfg(feature = "forecasting")]
                forecast.clone(),
            )
        });
        #[allow(unused_mut)] // only a build with a provider adds more
        let mut metric_sources: Vec<Arc<dyn MetricSource>> = vec![
            Arc::new(ProcessMetrics::new(config.metrics_profile)),
            Arc::clone(&http_metrics) as _,
            Arc::new(ExecutionMetrics(Arc::clone(&invocation))),
            Arc::new(FunctionMetrics(Arc::clone(&capacity))),
            #[cfg(queue_runtime)]
            Arc::new(QueueMetrics {
                queue: Arc::clone(&queue),
                workload: Arc::clone(&capacity),
            }),
            #[cfg(feature = "sync-queue")]
            Arc::new(SyncQueueMetrics {
                queue: Arc::clone(&queue),
                max_depth: config.sync_queue.max_depth,
            }),
            #[cfg(feature = "autoscaler")]
            Arc::new(ScalingMetrics {
                capacity: Arc::clone(&capacity),
                registry: Arc::clone(&registry),
            }),
            #[cfg(feature = "concurrency-control")]
            Arc::new(ControllerMetrics(Arc::clone(&capacity))),
            #[cfg(feature = "runtime-config")]
            Arc::new(RuntimeConfigMetrics(runtime_config.clone())),
        ];
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        ))]
        let replica_reads = Arc::new(ReplicaReads::default());
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        ))]
        if managed_provider(&invocation) {
            metric_sources.push(Arc::new(ReplicaMetrics {
                reads: Arc::clone(&replica_reads),
                registry: Arc::clone(&registry),
            }));
            #[cfg(any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            metric_sources.push(Arc::new(WakeUpMetrics(Arc::clone(&capacity))));
        }
        let mut function_usage = None;
        if managed_provider(&invocation) {
            let catalog = catalog.clone();
            let usage = Arc::new(FunctionUsageMetrics::new(Box::new(
                move |name, deadline| {
                    let catalog = catalog.clone();
                    Box::pin(async move { catalog?.usage(&name, deadline).await })
                },
            )));
            metric_sources.push(Arc::clone(&usage) as _);
            // Each reading costs a call to the backend for every function.
            let selection = config.metric_selection();
            let exposed = config.metrics_export.exposes_prometheus();
            let read = |family| exposed && selection.shows(family) || selection.keeps(family);
            function_usage = function_usage::FAMILIES.iter().any(read).then_some(usage);
        }
        let metric_history = Arc::new(MetricHistory::new(config.metrics_keep.clone()));
        let state = Self {
            inner: Arc::new(AppStateInner {
                module_records: (!config.experimental_in_memory).then(|| {
                    Arc::new(FileModuleRecordStore::new(&config.catalog_path))
                        as Arc<dyn ModuleRecordStore>
                }),
                config,
                registry,
                invocation,
                background: Mutex::new(None),
                #[cfg(feature = "p2p-discovery")]
                peer_messaging: Mutex::new(None),
                #[cfg(feature = "concurrency-control")]
                governor: Mutex::new(None),
                #[cfg(feature = "concurrency-control")]
                shutdown_started: AtomicBool::new(false),
                catalog,
                #[cfg(queue_runtime)]
                queue,
                delivery_bodies: Mutex::new(DeliveryBodyCache::default()),
                rate_limiter: RateLimiter::now(),
                http_metrics,
                metric_sources,
                metric_history,
                function_usage,
                #[cfg(any(
                    test,
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider",
                    feature = "containerd-backend"
                ))]
                replica_reads,
                #[cfg(feature = "runtime-config")]
                runtime_config,
                #[cfg(feature = "forecasting")]
                forecast,
                #[cfg(offload_profiles)]
                offload_profiles: Arc::default(),
                #[cfg(offload_one_shot)]
                offload_inputs: Arc::default(),
                #[cfg(all(test, offload_one_shot))]
                offload_input_freezes: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(offload_one_shot)]
                offload_invocation: std::sync::OnceLock::new(),
            }),
        };
        // Unavailable ones too: a cluster out of reach at startup hides what scales on it.
        for entry in state.with_registry(|registry| registry.catalog_entries()) {
            let name = entry.spec.name.as_deref().unwrap_or_default();
            state.warn_of_hidden_hpa_metrics(name, entry.spec.scaling_config.as_ref());
        }
        Ok(state)
    }

    pub(crate) fn warn_of_hidden_hpa_metrics(
        &self,
        function: &str,
        scaling: Option<&ScalingConfig>,
    ) {
        let families = self.metric_sources().iter().map(|it| it.families());
        let families: Vec<_> = families.flatten().collect();
        let warnings = hidden_hpa_metric::warnings(
            function,
            scaling,
            &families,
            self.config().metric_selection(),
        );
        for warning in &warnings {
            LogEvent::new(LogLevel::Warn, hidden_hpa_metric::LOGGER, warning)
                .emit(&self.config().logging);
        }
    }

    #[cfg(offload_one_shot)]
    pub(crate) fn attach_offload_ingress(
        &self,
        ingress: crate::offload_invocation::OffloadIngress,
    ) {
        assert!(
            self.inner.offload_invocation.set(ingress).is_ok(),
            "one offload ingress per application"
        );
    }

    #[cfg(offload_one_shot)]
    pub(crate) fn offload_ingress(&self) -> Option<&crate::offload_invocation::OffloadIngress> {
        self.inner.offload_invocation.get()
    }

    #[cfg(offload_one_shot)]
    pub(crate) fn offload_inputs(
        &self,
    ) -> &Arc<crate::offload_settings::OneShotConfigurationStore> {
        &self.inner.offload_inputs
    }

    #[cfg(offload_one_shot)]
    pub(crate) fn offload_catalog_generations(&self) -> std::collections::BTreeMap<String, u64> {
        self.with_registry(|registry| registry.forecast_generations())
            .into_iter()
            .map(|generation| (generation.function, generation.id))
            .collect()
    }

    #[cfg(offload_profiles)]
    pub(crate) fn offload_profiles(&self) -> &Arc<crate::service_profiles::ServiceProfileStore> {
        &self.inner.offload_profiles
    }

    #[cfg(offload_one_shot)]
    pub(crate) fn configure_one_shot_inputs(
        &self,
        expected: i64,
        settings: crate::offload_settings::OneShotSettings,
        peers_available: bool,
    ) -> Result<Arc<crate::offload_settings::Snapshot>, crate::offload_epoch_input::InputError>
    {
        use crate::offload_epoch_input::{InputError, validate_calibration};
        use crate::offload_settings::SettingsError;
        let store = self.offload_inputs();
        if expected
            != store
                .snapshot()
                .as_ref()
                .map_or(0, |snapshot| snapshot.revision)
        {
            return Err(InputError::Settings(SettingsError::RevisionConflict));
        }
        let registrations = self.offload_registrations(&settings);
        validate_calibration(&settings, self.offload_profiles(), &registrations)?;
        if !settings.fits_operational_budget() {
            return Err(InputError::Settings(SettingsError::Invalid));
        }
        store
            .replace(
                expected,
                settings,
                peers_available,
                self.inner.forecast.is_some(),
            )
            .map_err(InputError::Settings)
    }

    #[cfg(offload_one_shot)]
    pub(crate) fn freeze_one_shot_inputs(
        &self,
        snapshot: &crate::offload_settings::Snapshot,
        peer: &str,
        start: i128,
        end: i128,
    ) -> Result<crate::offload_epoch_input::PreparedEpoch, crate::offload_epoch_input::InputError>
    {
        use crate::offload_epoch_input::{InputError, prepare};
        #[cfg(all(test, offload_one_shot))]
        self.inner
            .offload_input_freezes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let forecast = self
            .inner
            .forecast
            .as_ref()
            .ok_or(InputError::ForecastSourceUnavailable)?;
        let window = forecast.window(&self.config().forecasting.node_id, peer, start, end);
        let registrations = self.offload_registrations(&snapshot.settings);
        let window = crate::offload_epoch_forecast::ForecastAdapter(&window);
        prepare(snapshot, self.offload_profiles(), &window, &registrations)
    }

    #[cfg(all(test, offload_one_shot))]
    pub(crate) fn offload_input_freeze_count(&self) -> usize {
        self.inner
            .offload_input_freezes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(offload_one_shot)]
    fn offload_registrations<'a>(
        &self,
        settings: &'a crate::offload_settings::OneShotSettings,
    ) -> std::collections::BTreeMap<&'a str, crate::offload_epoch_input::ReplicaRegistration> {
        use crate::offload_epoch_input::ReplicaRegistration;
        let mut registrations: std::collections::BTreeMap<_, _> = self.with_registry(|registry| {
            settings
                .functions
                .keys()
                .filter_map(|name| {
                    let record = registry.replica_target(name).ok()?;
                    let mut function = record.response.clone();
                    // A profile holds for the resources the replicas run with.
                    function.resources = record.entry.effective_spec().resources.clone();
                    Some((
                        name.as_str(),
                        ReplicaRegistration {
                            function,
                            generation: record.generation,
                            physical_control: !record.pending_update
                                && DockerLifecycle::has_one_shot_profile(&record.entry.spec),
                        },
                    ))
                })
                .collect()
        });
        let provider = self.inner.invocation.managed_container.as_ref();
        for (name, registration) in &mut registrations {
            registration.physical_control &= provider.is_some_and(|provider| {
                registration.function.deployment_backend.as_deref() == Some(provider.backend_id())
                    && provider.manages_one_shot(name)
            });
        }
        registrations
    }

    #[cfg(feature = "forecasting")]
    pub(crate) fn forecast_oracle_routes(&self) -> Option<axum::Router<Self>> {
        self.inner
            .forecast
            .as_ref()
            .map(|forecast| forecast.oracle_routes())
    }

    #[cfg(all(test, feature = "forecasting", offload_profiles))]
    pub(crate) fn forecast_oracle(&self) -> Option<&Arc<OracleForecastStore>> {
        self.inner
            .forecast
            .as_ref()
            .map(|forecast| forecast.oracle())
    }

    #[cfg(feature = "forecasting")]
    fn refresh_forecast_observations(&self) {
        if let Some(forecast) = &self.inner.forecast {
            let now = forecast.now();
            let generations = self.with_registry(|registry| registry.forecast_generations());
            forecast.reconcile(&generations, now);
        }
    }

    #[cfg(feature = "forecasting")]
    pub(crate) fn record_forecast_arrival(&self, name: &str, generation: u64) {
        if let Some(forecast) = &self.inner.forecast {
            forecast.record(name, generation);
        }
    }

    #[cfg(all(test, feature = "forecasting"))]
    pub(crate) fn forecast_sample(
        &self,
        generation: &FunctionGeneration,
        model: ForecastModel,
        now: i128,
    ) -> Option<ForecastSample> {
        let forecast = self.inner.forecast.as_ref()?;
        Some(forecast.sample(generation, model, now))
    }

    pub(crate) fn has_managed_provider(&self) -> bool {
        managed_provider(&self.inner.invocation)
    }

    /// One shared blocking store per persistent control plane. Absent in memory-only mode.
    pub fn module_records(&self) -> Option<Arc<dyn ModuleRecordStore>> {
        self.inner.module_records.clone()
    }

    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    /// Get the shared P2P client after server startup, when discovery is enabled.
    #[cfg(feature = "p2p-discovery")]
    pub fn peer_messaging(&self) -> Option<crate::p2p_messaging::PeerMessaging> {
        self.inner
            .peer_messaging
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .filter(|messaging| messaging.is_live())
            .cloned()
    }

    #[cfg(feature = "p2p-discovery")]
    pub(crate) fn publish_peer_messaging(&self, messaging: crate::p2p_messaging::PeerMessaging) {
        *self
            .inner
            .peer_messaging
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(messaging);
    }

    pub(crate) fn allow_invocation_rate(&self) -> bool {
        #[cfg(feature = "runtime-config")]
        if self.inner.runtime_config.is_some() {
            return self
                .inner
                .rate_limiter
                .allow(self.inner.invocation.admission_limits().rate_max_per_second);
        }
        self.inner
            .rate_limiter
            .allow(self.config().rate_max_per_second)
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn runtime_config(&self) -> Option<&Arc<crate::runtime_config::RuntimeConfig>> {
        self.inner.runtime_config.as_ref()
    }

    pub fn registry_stats(&self) -> RegistryStats {
        self.with_registry(|registry| registry.stats())
    }

    pub fn invocation_snapshot(&self) -> InvocationSnapshot {
        self.inner.invocation.snapshot()
    }

    /// True after a post-rename catalog commit failure. The process fails
    /// closed: readiness is DOWN and no further mutation or invocation is
    /// admitted until restart.
    pub fn catalog_failed(&self) -> bool {
        self.inner
            .catalog
            .as_ref()
            .is_some_and(|catalog| catalog.is_failed())
    }

    pub fn is_ready(&self) -> bool {
        !self.catalog_failed()
    }

    pub(crate) fn dispatch_lookup(&self, name: &str) -> DispatchLookup {
        self.with_registry(|registry| registry.dispatch_lookup(name))
    }

    pub(crate) async fn register_function(
        &self,
        spec: ResolvedFunctionSpec,
    ) -> Result<FunctionResponse, MutationError> {
        if let Some(catalog) = &self.inner.catalog {
            return catalog.register(spec).await;
        }
        let max_functions = self.inner.config.max_functions;
        let max_registry_bytes = self.inner.config.max_registry_bytes;
        let (response, opened) = self
            .with_registry(|registry| {
                let response = registry.register(spec, max_functions, max_registry_bytes)?;
                let id = registry
                    .generation(&response.name)
                    .expect("registered record has an identity");
                let candidate = FunctionGeneration::new(&response.name, id)
                    .expect("registered generation is positive and nonblank");
                let (chosen, opened) = self.inner.invocation.capacity().install_generation(
                    &response.name,
                    candidate,
                    response.concurrency,
                    response.queue_size,
                );
                registry.set_generation(&response.name, chosen.id);
                // Keep volatile mutation order coherent with the registry lock.
                // This pool-only effect never takes an invocation or registry lock.
                self.inner
                    .invocation
                    .pool()
                    .set_reference(&response.name, response.endpoint_url.as_deref());
                Ok((response, opened))
            })
            .map_err(MutationError::Registry)?;
        if opened {
            self.inner
                .invocation
                .capacity()
                .notify_capacity_available(&response.name);
        }
        Ok(response)
    }

    pub(crate) async fn update_function(
        &self,
        name: &str,
        request: FunctionUpdateRequest,
    ) -> Result<UpdateResult, MutationError> {
        if let Some(catalog) = &self.inner.catalog {
            return catalog.update(name, request).await;
        }
        let function_defaults = self.inner.config.function_defaults;
        let max_lifetime = self.inner.config.max_lifetime;
        let max_registry_bytes = self.inner.config.max_registry_bytes;
        let (result, opened) = self
            .with_registry(|registry| {
                let result = registry.update(
                    name,
                    &request,
                    function_defaults,
                    max_lifetime,
                    max_registry_bytes,
                )?;
                let mut opened = false;
                if result.changed {
                    let id = registry
                        .generation(name)
                        .expect("updated record has an identity");
                    let candidate = FunctionGeneration::new(name, id)
                        .expect("updated generation is positive and nonblank");
                    let (chosen, did_open) = self.inner.invocation.capacity().install_generation(
                        name,
                        candidate,
                        result.response.concurrency,
                        result.response.queue_size,
                    );
                    registry.set_generation(name, chosen.id);
                    opened = did_open;
                    self.inner.invocation.pool().set_reference(
                        &result.response.name,
                        result.response.endpoint_url.as_deref(),
                    );
                }
                Ok((result, opened))
            })
            .map_err(MutationError::Registry)?;
        if opened {
            self.inner
                .invocation
                .capacity()
                .notify_capacity_available(&result.response.name);
        }
        Ok(result)
    }

    /// The autoscaler's periodic replica read.
    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        )
    ))]
    pub(crate) async fn observe_replicas(&self, name: &str) -> Result<(i32, i32), MutationError> {
        self.replica_counts(name, ReadPath::Periodic).await
    }

    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        )
    ))]
    pub(crate) fn replica_reads_waiting(&self, targets: usize) {
        self.inner.replica_reads.set_waiting(targets);
    }

    pub(crate) fn http_metrics(&self) -> &Arc<HttpServerMetrics> {
        &self.inner.http_metrics
    }

    pub(crate) fn metric_sources(&self) -> &[Arc<dyn MetricSource>] {
        &self.inner.metric_sources
    }

    pub(crate) fn metric_history(&self) -> &Arc<MetricHistory> {
        &self.inner.metric_history
    }

    /// What the functions use, when someone sees it.
    pub(crate) fn function_usage(&self) -> Option<&Arc<FunctionUsageMetrics>> {
        self.inner.function_usage.as_ref()
    }

    /// The registered functions, with what makes their readings comparable.
    pub(crate) fn metric_configurations(&self) -> HashMap<String, Configuration> {
        let entries = self.with_registry(|registry| registry.catalog_entries());
        let configurations = entries.into_iter().filter_map(|entry| {
            let spec = entry.spec;
            let name = spec.name?;
            let generation = self.inner.invocation.capacity().active_generation(&name)?;
            let (declared, set) = (
                spec.resources.and_then(|it| it.limits),
                entry.deployment_metadata.desired_limits(),
            );
            let limits = || set.iter().chain(&declared);
            let control = spec.scaling_config.and_then(|it| it.concurrency_control);
            let settings = (spec.image, spec.env, spec.concurrency, control);
            let configuration = Configuration {
                generation: generation.id,
                backend: entry.deployment_metadata.deployment_backend,
                cpu_limit: limits().find_map(|it| it.cpu.as_ref()?.as_f64()),
                memory_limit_mib: limits().find_map(|it| it.memory_mib),
                settings: format!("{settings:?}"),
            };
            Some((name, configuration))
        });
        configurations.collect()
    }

    pub(crate) async fn remove_function(
        &self,
        name: &str,
    ) -> Result<Option<FunctionResponse>, MutationError> {
        if let Some(catalog) = &self.inner.catalog {
            // The coordinator retires waiting retries inside the owned delete
            // transaction, after the durable and visible commit. Doing it in
            // the caller would be skipped if the caller is cancelled.
            // `CatalogCoordinator` runs the durable commit, visible swap and
            // `retire_function` — including the sync estimator cleanup — inside
            // its owned task, so caller cancellation cannot skip them.
            return catalog.remove(name).await;
        }
        let removed = self
            .with_registry(|registry| {
                let old_generation = registry.generation(name);
                let removed = registry.remove(name)?;
                if removed.is_some() {
                    if let Some(id) = old_generation {
                        let generation = FunctionGeneration::new(name, id)
                            .expect("removed generation is positive and nonblank");
                        self.inner
                            .invocation
                            .capacity()
                            .retire_generation(&generation);
                    }
                    // Keep volatile mutation order coherent with the registry
                    // lock. Pool-only effects take no invocation/registry lock.
                    self.inner.invocation.pool().remove_reference(name);
                }
                Ok(removed)
            })
            .map_err(MutationError::Registry)?;
        if removed.is_some() {
            // `ExecutorBackedInvocationEnqueuer.onRemove` retires that
            // function's waiting retries immediately. The capacity gate now
            // observes the retired generation without taking the registry lock.
            // This also clears the sync estimator history for the function.
            self.inner.invocation.retire_function(name);
        }
        Ok(removed)
    }

    pub(crate) fn get_function_status(&self, name: &str) -> Option<(FunctionResponse, bool)> {
        self.with_registry(|registry| {
            let response = registry.get(name)?;
            let pending = registry.pending_update(name)?;
            Some((response, pending))
        })
    }

    #[cfg(test)]
    pub(crate) fn get_function(&self, name: &str) -> Option<FunctionResponse> {
        self.with_registry(|registry| registry.get(name))
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) async fn replica_counts(
        &self,
        name: &str,
        path: ReadPath,
    ) -> Result<(i32, i32), MutationError> {
        self.replica_counts_matching(name, None, path).await
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    async fn replica_counts_matching(
        &self,
        name: &str,
        expected: Option<u64>,
        path: ReadPath,
    ) -> Result<(i32, i32), MutationError> {
        let generation = self.with_registry(|registry| {
            let record = registry.replica_target(name)?;
            if expected.is_some_and(|id| id != record.generation) {
                return Err(MutationError::Provider);
            }
            Ok(record.generation)
        })?;
        if !self.has_managed_provider() {
            return Err(MutationError::Provider);
        }
        let read = self.inner.replica_reads.begin(path);
        let counts = self.read_replica_counts(name, generation).await?;
        self.inner.replica_reads.succeed(read, name, generation);
        Ok(counts)
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    async fn read_replica_counts(
        &self,
        name: &str,
        _generation: u64,
    ) -> Result<(i32, i32), MutationError> {
        #[cfg(feature = "k8s-deployment-provider")]
        if let Some(provider) = self.inner.invocation.managed_provider.as_ref() {
            let status = provider
                .observe_replicas(name)
                .await
                .map_err(|_| MutationError::Provider)?;
            return self.with_registry(|registry| {
                if registry.replica_target(name)?.generation != _generation {
                    return Err(MutationError::Provider);
                }
                Ok((status.desired_replicas, status.ready_replicas))
            });
        }
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        if self.inner.invocation.managed_container.is_some() {
            let target = FunctionGeneration {
                function: name.into(),
                id: _generation,
            };
            let status = self.observe_docker_replicas(&target).await?;
            return Ok((status.desired_replicas, status.ready_replicas));
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if self.inner.invocation.containerd_admission.is_some() {
            return self
                .inner
                .catalog
                .as_ref()
                .ok_or(MutationError::Provider)?
                .containerd_replica_counts(name, _generation)
                .await;
        }
        Err(MutationError::Provider)
    }

    #[cfg(offload_one_shot)]
    pub(crate) fn one_shot_desired_replicas(
        &self,
        target: &FunctionGeneration,
    ) -> Result<i32, MutationError> {
        self.with_registry(|registry| {
            let record = registry.replica_target(&target.function)?;
            if record.generation != target.id
                || record.pending_update
                || !DockerLifecycle::has_one_shot_profile(&record.entry.spec)
            {
                return Err(MutationError::Provider);
            }
            Ok(record
                .entry
                .deployment_metadata
                .desired_replicas
                .unwrap_or(1))
        })
    }

    #[cfg(offload_one_shot)]
    pub(crate) async fn prepare_one_shot_replicas(
        &self,
        target: FunctionGeneration,
        plan_epoch: i64,
        replicas: i32,
        window: impl Into<crate::catalog_coordinator::OneShotWindow>,
    ) -> Result<crate::catalog_coordinator::PreparedOneShot, MutationError> {
        self.inner
            .catalog
            .as_ref()
            .ok_or(MutationError::Provider)?
            .prepare_one_shot(target, plan_epoch, replicas, window.into())
            .await
    }

    #[cfg(offload_one_shot)]
    pub(crate) async fn publish_one_shot_replicas(
        &self,
        change: crate::catalog_coordinator::PreparedOneShot,
    ) -> Result<(), MutationError> {
        self.inner
            .catalog
            .as_ref()
            .ok_or(MutationError::Provider)?
            .publish_one_shot(change)
            .await
    }

    #[cfg(offload_one_shot)]
    pub(crate) async fn release_one_shot_replicas(
        &self,
        target: FunctionGeneration,
        plan_epoch: i64,
    ) -> Result<(), MutationError> {
        self.inner
            .catalog
            .as_ref()
            .ok_or(MutationError::Provider)?
            .release_one_shot(target, plan_epoch)
            .await
    }

    /// An epoch must not use a count obtained before the function or its
    /// desired count changed. The provider fences its own runtime identities.
    #[cfg(all(unix, feature = "container-deployment-provider"))]
    pub(crate) async fn observe_docker_replicas(
        &self,
        target: &FunctionGeneration,
    ) -> Result<crate::deployment_result::ReplicaStatus, MutationError> {
        let provider = self
            .inner
            .invocation
            .managed_container
            .as_ref()
            .ok_or(MutationError::Provider)?;
        let current = || {
            self.with_registry(|registry| {
                let record = registry.replica_target(&target.function)?;
                let one_shot = DockerLifecycle::has_one_shot_profile(&record.entry.spec);
                if record.generation != target.id
                    || (one_shot && (record.pending_update || record.pending_scale.is_some()))
                {
                    return Err(MutationError::Provider);
                }
                Ok((
                    record
                        .entry
                        .deployment_metadata
                        .desired_replicas
                        .unwrap_or(1),
                    one_shot,
                ))
            })
        };
        let (desired, one_shot) = current()?;
        let status = provider
            .observe_replicas((target.function.as_str(), desired))
            .await
            .map_err(|_| MutationError::Provider)?;
        if one_shot && current()? != (desired, one_shot) {
            return Err(MutationError::Provider);
        }
        Ok(status)
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) async fn set_function_resources(
        &self,
        name: &str,
        limits: nanofaas_protocol::ResourceQuantity,
    ) -> Result<nanofaas_protocol::ResourceQuantity, MutationError> {
        self.inner
            .catalog
            .as_ref()
            .ok_or(MutationError::Provider)?
            .set_resources(name, limits)
            .await
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) async fn resource_status(
        &self,
        name: &str,
    ) -> Result<
        (
            nanofaas_protocol::ResourceQuantity,
            crate::deployment_result::ResourceStatus,
        ),
        MutationError,
    > {
        self.inner
            .catalog
            .as_ref()
            .ok_or(MutationError::Provider)?
            .resource_status(name)
            .await
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) async fn scale_function(
        &self,
        name: &str,
        replicas: i32,
    ) -> Result<(), MutationError> {
        self.inner
            .catalog
            .as_ref()
            .ok_or(MutationError::Provider)?
            .scale(name, replicas)
            .await
    }

    #[cfg(test)]
    pub(crate) fn autoscale_target(&self, name: &str) -> Option<crate::registry::AutoscaleTarget> {
        self.with_registry(|registry| {
            crate::registry::AutoscaleTarget::read(registry.replica_target(name).ok()?)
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
        &self,
        observed: crate::registry::AutoscaleTarget,
        replicas: i32,
        scale_up: bool,
    ) -> Result<(), MutationError> {
        self.inner
            .catalog
            .as_ref()
            .ok_or(MutationError::Provider)?
            .autoscale(observed, replicas, scale_up)
            .await
    }

    pub(crate) fn list_functions(&self) -> Vec<FunctionResponse> {
        self.with_registry(|registry| registry.list())
    }

    #[cfg(any(
        test,
        all(
            feature = "p2p-membership-preview",
            any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )
        )
    ))]
    pub(crate) async fn node_image_inventory(
        &self,
        timeout: std::time::Duration,
        limit: usize,
    ) -> Option<(
        &'static str,
        Result<
            crate::deployment_result::ImageInventorySnapshot,
            crate::deployment_result::ImageInventoryError,
        >,
    )> {
        use crate::deployment_result::ImageInventorySource;

        #[cfg(feature = "k8s-deployment-provider")]
        if let Some(provider) = &self.inner.invocation.managed_provider {
            return Some((
                provider.inventory_backend(),
                provider.node_image_inventory(timeout, limit).await,
            ));
        }
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        if let Some(provider) = &self.inner.invocation.managed_container {
            return Some((
                provider.inventory_backend(),
                provider.node_image_inventory(timeout, limit).await,
            ));
        }
        None
    }

    #[cfg(feature = "p2p-membership-preview")]
    pub(crate) fn workload_metrics(&self) -> &impl crate::core_api::WorkloadMetricsSource {
        self.inner.invocation.capacity().as_ref()
    }

    pub(crate) fn invocation(&self) -> &Arc<InvocationShared> {
        &self.inner.invocation
    }

    #[cfg(queue_runtime)]
    pub(crate) fn queue(&self) -> &Arc<QueueRuntime> {
        &self.inner.queue
    }

    /// Public queue observation for the async-queue module.
    #[cfg(queue_runtime)]
    pub fn queue_snapshot(&self) -> QueueSnapshot {
        self.inner.queue.public_snapshot()
    }

    /// Returns the shared encoded envelope for `key`, serializing once on a
    /// miss. The cache lock is held across the lookup and the miss encoding so
    /// concurrent same-key deliveries cannot allocate duplicate buffers; no
    /// invocation or registry lock is held here and there is no await.
    pub(crate) fn encoded_delivery_body<E>(
        &self,
        key: DeliveryBodyKey,
        encode: impl FnOnce() -> Result<Vec<u8>, E>,
    ) -> Result<Bytes, E> {
        let mut cache = self
            .inner
            .delivery_bodies
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.get_or_encode(key, encode)
    }

    #[cfg(test)]
    pub(crate) fn delivery_body_cache_len(&self) -> usize {
        self.inner
            .delivery_bodies
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    #[cfg(test)]
    pub(crate) fn delivery_body_cache_weak(
        &self,
        key: &DeliveryBodyKey,
    ) -> Option<Weak<EncodedBody>> {
        self.inner
            .delivery_bodies
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .weak(key)
    }

    /// Starts one owned background task holding both the retention sweep and
    /// the outbound pool maintenance future. The pool maintenance subscribes
    /// to the pool's own shutdown channel and is stopped by `pool.close()`; the
    /// retention loop exits with maintenance. The task holds only a weak
    /// invocation reference, so it cannot keep `AppState` alive.
    pub fn start_background(&self) {
        #[cfg(feature = "concurrency-control")]
        if self.inner.shutdown_started.load(Ordering::Acquire) {
            return;
        }
        let mut background = self
            .inner
            .background
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if background.is_some() {
            return;
        }
        let weak = Arc::downgrade(&self.inner.invocation);
        #[cfg(feature = "forecasting")]
        let forecast_state = self.inner.forecast.as_ref().map(|_| {
            self.refresh_forecast_observations();
            Arc::downgrade(&self.inner)
        });
        let maintenance_policy = MaintenancePolicy {
            eviction_interval: Duration::from_millis(
                self.inner.config.http_pool_eviction_interval_ms,
            ),
            inactive_scan_interval: Duration::from_millis(
                self.inner.config.http_pool_inactive_scan_interval_ms,
            ),
            inactivity: Duration::from_millis(self.inner.config.http_pool_inactivity_ms),
        };
        let maintenance = self
            .inner
            .invocation
            .pool()
            .maintenance(maintenance_policy)
            .expect("the accepted maintenance policy is positive");
        #[cfg(all(
            feature = "autoscaler",
            any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )
        ))]
        let autoscaling = autoscaler::run(
            Arc::downgrade(&self.inner),
            self.inner.config.autoscaler_poll_interval,
        );
        #[cfg(not(all(
            feature = "autoscaler",
            any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )
        )))]
        let autoscaling = std::future::pending::<()>();
        let task = tokio::spawn(async move {
            let retention = async move {
                let mut interval = tokio::time::interval(Duration::from_millis(500));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                #[cfg(feature = "forecasting")]
                let mut next_forecast_refresh =
                    tokio::time::Instant::now() + Duration::from_secs(1);
                loop {
                    interval.tick().await;
                    let Some(invocation) = weak.upgrade() else {
                        break;
                    };
                    if invocation.is_closed() {
                        break;
                    }
                    invocation.sweep_now();
                    #[cfg(feature = "forecasting")]
                    {
                        let now = tokio::time::Instant::now();
                        if now >= next_forecast_refresh
                            && let Some(inner) = forecast_state.as_ref().and_then(Weak::upgrade)
                        {
                            AppState { inner }.refresh_forecast_observations();
                            next_forecast_refresh = now + Duration::from_secs(1);
                        }
                    }
                }
            };
            tokio::select! {
                _ = retention => {},
                _ = maintenance => {},
                _ = autoscaling => {},
            }
        });
        *background = Some(task);
        drop(background);

        #[cfg(feature = "concurrency-control")]
        {
            let mut governor = self
                .inner
                .governor
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self.inner.shutdown_started.load(Ordering::Acquire) {
                return;
            }
            if governor.is_none() {
                let owner = Arc::downgrade(&self.inner);
                let governor_task = ConcurrencyGovernor::start(
                    Arc::new(crate::concurrency_governor::HostCatalog(Arc::clone(
                        &self.inner.registry,
                    ))),
                    Arc::clone(self.inner.invocation.capacity()),
                    Arc::clone(&self.inner.queue),
                    crate::config::controller_poll_duration(
                        self.inner.config.concurrency_control_poll_interval_ms,
                    ),
                    self.inner
                        .config
                        .concurrency_control_default_target_in_flight_per_pod,
                    self.inner.config.concurrency_control_total_budget,
                    move |name, generation| {
                        let owner = owner.clone();
                        async move {
                            #[cfg(any(
                                test,
                                feature = "k8s-deployment-provider",
                                feature = "container-deployment-provider",
                                feature = "containerd-backend"
                            ))]
                            {
                                let state = AppState {
                                    inner: owner.upgrade()?,
                                };
                                state
                                    .replica_counts_matching(
                                        &name,
                                        Some(generation),
                                        ReadPath::Periodic,
                                    )
                                    .await
                                    .ok()
                                    .map(|(_, ready)| ready)
                            }
                            #[cfg(not(any(
                                test,
                                feature = "k8s-deployment-provider",
                                feature = "container-deployment-provider",
                                feature = "containerd-backend"
                            )))]
                            {
                                let _ = (owner, name, generation);
                                None
                            }
                        }
                    },
                )
                .expect("concurrency governor task must start");
                *governor = Some(governor_task);
            }
        }
    }

    /// Stops new admissions, closes the outbound pool and its maintenance
    /// future, closes catalog mutation admission and signals every execution
    /// coordinator to drain its owned transports. Accepted mutations are
    /// joined by [`AppState::join_catalog_mutations`]; physical ownership is
    /// observed by [`AppState::join_shutdown`].
    pub fn begin_shutdown(&self) {
        self.begin_shutdown_with_catalog(true);
    }

    pub(crate) fn begin_shutdown_with_catalog(&self, close_catalog: bool) {
        #[cfg(feature = "runtime-config")]
        if let Some(admin) = self.runtime_config() {
            admin.begin_shutdown();
        }

        #[cfg(feature = "concurrency-control")]
        {
            self.inner.shutdown_started.store(true, Ordering::Release);
            let governor = self
                .inner
                .governor
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            if let Some(governor) = governor {
                governor.abort();
            }
        }
        self.inner.invocation.pool().close();
        if close_catalog {
            self.close_catalog();
        }
        // Admission is closed and every live record is drained before the
        // engine delivers its removal callouts. No queued admission can slip
        // into the disposed engine.
        self.inner.invocation.begin_shutdown();
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        if let Some(provider) = &self.inner.invocation.managed_container {
            provider.begin_shutdown();
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Some(admission) = &self.inner.invocation.containerd_admission {
            admission.begin_shutdown();
        }
        #[cfg(queue_runtime)]
        self.inner.queue.dispose();
    }

    pub(crate) fn close_catalog(&self) {
        if let Some(catalog) = &self.inner.catalog {
            catalog.begin_shutdown();
        }
    }

    pub(crate) async fn join_invocation_owners(&self) -> Result<(), String> {
        let mut failure = None;
        for task in self.inner.invocation.take_shutdown_handles() {
            if let Err(error) = task.await
                && !error.is_cancelled()
                && failure.is_none()
            {
                failure = Some(format!("execution coordinator failed: {error}"));
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Joins every accepted catalog mutation. The caller bounds the wait; a
    /// task panic is reported rather than silently ignored.
    pub async fn join_catalog_mutations(&self) -> Result<(), String> {
        match &self.inner.catalog {
            Some(catalog) => catalog.join().await,
            None => Ok(()),
        }
    }

    /// Joins the owned retention/maintenance task and every execution
    /// coordinator retained by shutdown. Awaiting the handles observes the
    /// actual drop of lease drivers, input references and concurrency slots;
    /// there is no sleep-based drain.
    pub async fn join_shutdown(&self) -> Result<(), String> {
        let background = self
            .inner
            .background
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let mut failure = match background {
            Some(task) => task
                .await
                .err()
                .map(|error| format!("background task failed: {error}")),
            None => None,
        };
        #[cfg(feature = "concurrency-control")]
        {
            let governor = self
                .inner
                .governor
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            if let Some(governor) = governor {
                match governor.close().await {
                    Ok(()) => {
                        let mut slot = self
                            .inner
                            .governor
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if slot
                            .as_ref()
                            .is_some_and(|current| Arc::ptr_eq(current, &governor))
                        {
                            slot.take();
                        }
                    }
                    Err(message) if failure.is_none() => {
                        failure = Some(format!("concurrency governor close failed: {message}"));
                    }
                    Err(_) => {}
                }
            }
        }
        let invocations = self.join_invocation_owners().await;
        if failure.is_none() {
            failure = invocations.err();
        }
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        if let Some(provider) = &self.inner.invocation.managed_container
            && let Err(error) = provider.join_shutdown().await
            && failure.is_none()
        {
            failure = Some(error);
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Some(admission) = &self.inner.invocation.containerd_admission
            && let Err(error) = admission.join_shutdown().await
            && failure.is_none()
        {
            failure = Some(error);
        }
        // The engine was disposed by `begin_shutdown`; close awaits the owned
        // worker task. A cancelled close keeps the worker in its mutex.
        #[cfg(queue_runtime)]
        if let Err(error) = self.inner.queue.close().await
            && failure.is_none()
        {
            failure = Some(format!("scheduler worker close failed: {error:?}"));
        }
        #[cfg(feature = "runtime-config")]
        if let Some(admin) = self.runtime_config()
            && let Err(error) = admin.join_shutdown().await
            && failure.is_none()
        {
            failure = Some(format!("runtime-config worker failed: {error}"));
        }
        failure.map_or(Ok(()), Err)
    }

    fn with_registry<T>(&self, operation: impl FnOnce(&mut Registry) -> T) -> T {
        let mut registry: MutexGuard<'_, Registry> = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        operation(&mut registry)
    }

    #[cfg(all(test, offload_one_shot))]
    pub(crate) fn hold_registry_for_offload_test(&self, hold: impl FnOnce()) {
        self.with_registry(|_| hold());
    }

    #[cfg(test)]
    pub(crate) fn arm_catalog_fault(&self, point: crate::catalog::test_hooks::FaultPoint) {
        self.inner
            .catalog
            .as_ref()
            .expect("catalog fault hooks require persistent mode")
            .arm_fault(point);
    }

    #[cfg(test)]
    pub(crate) fn arm_catalog_pause(&self, pause: Arc<crate::catalog_coordinator::TestPause>) {
        self.inner
            .catalog
            .as_ref()
            .expect("catalog pause hooks require persistent mode")
            .arm_pause(pause);
    }

    #[cfg(test)]
    pub(crate) fn catalog_retained_task_count(&self) -> usize {
        self.inner
            .catalog
            .as_ref()
            .expect("catalog task diagnostics require persistent mode")
            .retained_task_count()
    }

    #[cfg(test)]
    pub(crate) fn catalog_available_admissions(&self) -> usize {
        self.inner
            .catalog
            .as_ref()
            .expect("catalog admission diagnostics require persistent mode")
            .available_admissions()
    }
}

#[cfg(all(test, feature = "concurrency-control"))]
#[path = "../../../../modules/concurrency-control/tests/support/concurrency_shared_budget.rs"]
mod concurrency_shared_budget_tests;

#[cfg(all(test, feature = "concurrency-control", feature = "async-queue"))]
#[path = "../../../../modules/concurrency-control/tests/support/concurrency_sojourn.rs"]
mod concurrency_sojourn_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog_coordinator::{MAX_PENDING_MUTATIONS, MutationError, TestPause};
    use crate::registry::RegistryError;
    use crate::resolve::resolve;
    use axum::body::Body;
    use axum::http::{Request, StatusCode, header::CONTENT_TYPE};
    use http_body_util::BodyExt;
    use serde_json::json;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};
    use tower::ServiceExt;

    #[cfg(all(feature = "forecasting", feature = "forecasting-wasm"))]
    #[tokio::test(flavor = "current_thread")]
    async fn wasm_guest_is_not_constructed_when_forecasting_is_disabled() {
        use crate::config::{ForecastProvider, ForecastingConfig};
        use crate::forecasting_wasm::construction_attempts_on_this_thread;

        let mut config = Config {
            experimental_in_memory: true,
            forecasting: ForecastingConfig {
                enabled: false,
                node_id: "edge".into(),
                provider: ForecastProvider::HoltWasm,
                window: Duration::from_secs(1),
                max_age: Duration::from_secs(30),
                ..ForecastingConfig::default()
            },
            ..Config::default()
        };
        let before = construction_attempts_on_this_thread();
        let disabled = AppState::new(config.clone()).await.unwrap();
        assert!(disabled.inner.forecast.is_none());
        assert_eq!(construction_attempts_on_this_thread(), before);
        disabled.begin_shutdown();
        disabled.join_shutdown().await.unwrap();

        config.forecasting.enabled = true;
        let enabled = AppState::new(config).await.unwrap();
        assert!(enabled.inner.forecast.is_some());
        assert_eq!(construction_attempts_on_this_thread(), before + 1);
        enabled.begin_shutdown();
        enabled.join_shutdown().await.unwrap();
    }

    // A failing assertion must not strand a spawn_blocking task on its gate.
    struct ReleasePause(Arc<TestPause>);
    impl Drop for ReleasePause {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "nanofaas-state-{label}-{}-{}",
                std::process::id(),
                SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&path).expect("create test directory");
            Self { path }
        }

        fn catalog(&self) -> PathBuf {
            self.path.join("functions.json")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn persistent_config(catalog_path: PathBuf) -> Config {
        Config {
            experimental_in_memory: false,
            catalog_path,
            ..Config::default()
        }
    }

    fn resolved(name: &str) -> ResolvedFunctionSpec {
        resolve(
            serde_json::from_value(json!({
                "name": name,
                "image": "unused",
                "executionMode": "EXTERNAL",
                "endpointUrl": "http://127.0.0.1:1/",
                "maxRetries": 0
            }))
            .expect("spec JSON"),
            crate::config::FunctionDefaults::default(),
            Duration::from_secs(30 * 60),
        )
        .expect("valid spec")
    }

    fn resolved_local(name: &str) -> ResolvedFunctionSpec {
        resolve(
            serde_json::from_value(json!({
                "name": name,
                "image": "unused",
                "executionMode": "ECHO",
                "maxRetries": 0
            }))
            .expect("spec JSON"),
            crate::config::FunctionDefaults::default(),
            Duration::from_secs(30 * 60),
        )
        .expect("valid spec")
    }

    fn write_managed_catalog(dir: &TempDir, name: &str) {
        std::fs::write(
            dir.catalog(),
            serde_json::json!({
                "schemaVersion": 1,
                "functions": [{
                    "spec": {
                        "name": name,
                        "image": "unused",
                        "executionMode": "DEPLOYMENT",
                        "endpointUrl": "http://127.0.0.1:1/invoke",
                        "timeoutMs": 1000,
                        "concurrency": 1,
                        "queueSize": 10,
                        "maxRetries": 0
                    },
                    "deploymentMetadata": {
                        "requestedExecutionMode": "DEPLOYMENT",
                        "effectiveExecutionMode": "DEPLOYMENT",
                        "deploymentBackend": "k8s",
                        "effectiveEndpointUrl": "http://127.0.0.1:1/invoke",
                        "deploymentObjects": {
                            "deployment": "deployments/probe/fn-managed",
                            "service": "services/probe/fn-managed"
                        },
                        "desiredReplicas": 1
                    }
                }]
            })
            .to_string(),
        )
        .expect("write managed recovery catalog");
    }

    async fn response_json(response: axum::response::Response) -> serde_json::Value {
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        serde_json::from_slice(&body).expect("JSON response")
    }

    async fn wait_until(mut predicate: impl FnMut() -> bool, label: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if predicate() {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {label}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn the_history_sees_what_makes_two_readings_of_a_function_comparable() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let call = async |method: &str, path: &str, body: serde_json::Value| {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()));
            let router = crate::api::router(state.clone());
            let answer = router.oneshot(request.unwrap()).await.unwrap();
            assert!(answer.status().is_success(), "{method} {path}");
        };
        let function = json!({"name": "f", "image": "one", "executionMode": "EXTERNAL",
                              "endpointUrl": "http://f",
                              "resources": {"limits": {"cpu": 0.5, "memoryMiB": 64}}});
        let now = || state.metric_configurations().remove("f").unwrap();

        call("POST", "/v1/functions", function.clone()).await;
        let first = now();
        assert_eq!(
            (first.cpu_limit, first.memory_limit_mib),
            (Some(0.5), Some(64))
        );
        assert_eq!(now(), first);

        call("PATCH", "/v1/functions/f", json!({"concurrency": 9})).await;
        let patched = now();
        assert_ne!(patched.settings, first.settings);
        assert_eq!(patched.generation, first.generation);

        state.remove_function("f").await.unwrap();
        assert!(state.metric_configurations().is_empty());
        call("POST", "/v1/functions", function).await;
        assert_ne!(now().generation, first.generation);
    }

    #[tokio::test]
    async fn pre_rename_fault_leaves_old_catalog_and_visible_state() {
        let dir = TempDir::new("pre-rename");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        state.register_function(resolved("kept")).await.unwrap();
        let before = std::fs::read(dir.catalog()).unwrap();

        state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
        let error = state
            .register_function(resolved("blocked"))
            .await
            .expect_err("the injected file-sync failure must fail the mutation");
        assert!(matches!(error, MutationError::SaveFailed(_)), "{error:?}");
        assert!(state.get_function("blocked").is_none());
        assert!(state.get_function("kept").is_some());
        assert_eq!(std::fs::read(dir.catalog()).unwrap(), before);
        assert!(state.is_ready());

        state.register_function(resolved("blocked")).await.unwrap();
        assert!(state.get_function("blocked").is_some());
    }

    #[tokio::test]
    async fn commit_uncertain_fails_closed_and_readiness_is_down() {
        let dir = TempDir::new("commit-uncertain");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        state.register_function(resolved("old")).await.unwrap();

        state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterRename);
        let error = state
            .register_function(resolved("new"))
            .await
            .expect_err("the injected post-rename failure must be uncertain");
        assert!(
            matches!(error, MutationError::CommitUncertain(_)),
            "{error:?}"
        );
        assert!(state.catalog_failed());
        assert!(!state.is_ready());
        // No rollback is reported and the visible registry is not swapped.
        assert!(state.get_function("new").is_none());
        assert!(state.get_function("old").is_some());
        // The rename did replace the durable file; the process must not keep
        // serving as if it had rolled back.
        assert!(
            std::fs::read_to_string(dir.catalog())
                .unwrap()
                .contains("\"name\":\"new\"")
        );

        let second = state
            .register_function(resolved("later"))
            .await
            .expect_err("mutations must fail closed");
        assert!(
            matches!(second, MutationError::CommitUncertain(_)),
            "{second:?}"
        );
        let delete = state
            .remove_function("old")
            .await
            .expect_err("deletes must fail closed");
        assert!(
            matches!(delete, MutationError::CommitUncertain(_)),
            "{delete:?}"
        );

        let invoke = crate::api::router(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/functions/old:invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"input":1}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(invoke.status(), 503);

        let readiness = crate::management::management_router(state.clone())
            .oneshot(
                Request::builder()
                    .uri("/actuator/health/readiness")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(readiness.status(), 503);
        let liveness = crate::management::management_router(state.clone())
            .oneshot(
                Request::builder()
                    .uri("/actuator/health/liveness")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(liveness.status(), 200);
    }

    #[tokio::test]
    async fn local_admission_is_refused_after_an_uncertain_catalog_commit() {
        let dir = TempDir::new("local-fail-closed");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        state
            .register_function(resolved_local("identity"))
            .await
            .unwrap();

        state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterRename);
        let error = state
            .register_function(resolved_local("other"))
            .await
            .expect_err("the injected post-rename failure must be uncertain");
        assert!(
            matches!(error, MutationError::CommitUncertain(_)),
            "{error:?}"
        );
        assert!(state.catalog_failed());

        let invoke = crate::api::router(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/functions/identity:invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"input":1}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            invoke.status(),
            503,
            "ECHO must not be admitted after a failed catalog commit"
        );
        let snapshot = state.invocation_snapshot();
        assert_eq!(snapshot.executions_global, 0);
        assert_eq!(snapshot.input_bytes_global, 0);
    }

    #[tokio::test]
    async fn owned_mutation_survives_a_dropped_caller() {
        let dir = TempDir::new("dropped-caller");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        let pause = TestPause::new();
        let _release_on_failure = ReleasePause(Arc::clone(&pause));
        state.arm_catalog_pause(Arc::clone(&pause));

        let caller = {
            let state = state.clone();
            tokio::spawn(async move { state.register_function(resolved("owned")).await })
        };
        wait_until(|| pause.has_entered(), "the owned save to start").await;
        caller.abort();
        let _ = caller.await;
        pause.release();

        let state_reader = state.clone();
        wait_until(
            move || state_reader.get_function("owned").is_some(),
            "the owned mutation to publish",
        )
        .await;
        assert!(
            std::fs::read_to_string(dir.catalog())
                .unwrap()
                .contains("\"name\":\"owned\"")
        );
    }

    #[tokio::test]
    async fn shutdown_joins_an_accepted_save() {
        let dir = TempDir::new("shutdown-save");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        let pause = TestPause::new();
        let _release_on_failure = ReleasePause(Arc::clone(&pause));
        state.arm_catalog_pause(Arc::clone(&pause));

        let caller = {
            let state = state.clone();
            tokio::spawn(async move { state.register_function(resolved("shutdown")).await })
        };
        wait_until(|| pause.has_entered(), "the owned save to start").await;

        state.begin_shutdown();
        let mut first_join = Box::pin(state.join_catalog_mutations());
        assert!(futures_util::poll!(&mut first_join).is_pending());
        drop(first_join);
        let mut resumed_join = Box::pin(state.join_catalog_mutations());
        assert!(futures_util::poll!(&mut resumed_join).is_pending());
        assert!(matches!(
            state.register_function(resolved("late")).await,
            Err(MutationError::Closed)
        ));
        pause.release();
        resumed_join.await.expect("accepted mutation must finish");
        caller.await.expect("caller task").expect("registration");
        assert!(state.get_function("shutdown").is_some());
        assert!(
            std::fs::read_to_string(dir.catalog())
                .unwrap()
                .contains("\"name\":\"shutdown\"")
        );
    }

    #[tokio::test]
    async fn unavailable_recovery_records_count_toward_capacity_and_reserve_names() {
        let dir = TempDir::new("capacity");
        std::fs::write(
            dir.catalog(),
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"managed","image":"unused",
              "executionMode":"DEPLOYMENT","endpointUrl":"http://127.0.0.1:1/invoke",
              "timeoutMs":1000,"concurrency":1,"queueSize":10,"maxRetries":0},
              "deploymentMetadata":{"requestedExecutionMode":"DEPLOYMENT",
              "effectiveExecutionMode":"DEPLOYMENT","deploymentBackend":"k8s",
              "effectiveEndpointUrl":"http://127.0.0.1:1/invoke","deploymentObjects":{},
              "desiredReplicas":1}}]}"#,
        )
        .unwrap();
        let state = AppState::new(Config {
            max_functions: 1,
            ..persistent_config(dir.catalog())
        })
        .await
        .unwrap();
        assert_eq!(state.registry_stats().functions, 1);
        assert!(state.get_function("managed").is_none());
        assert!(state.list_functions().is_empty());
        assert_eq!(
            state.invocation().capacity().entry_count(),
            0,
            "hidden unavailable recovery records must not get dispatch capacity"
        );

        let capacity = state
            .register_function(resolved("other"))
            .await
            .expect_err("the unavailable record must consume the count budget");
        assert!(
            matches!(
                capacity,
                MutationError::Registry(RegistryError::CountCapacity)
            ),
            "{capacity:?}"
        );
        let reserved = state
            .register_function(resolved("managed"))
            .await
            .expect_err("the unavailable name must be reserved");
        assert!(
            matches!(
                reserved,
                MutationError::Registry(RegistryError::Pending { .. })
            ),
            "{reserved:?}"
        );
        let delete = state
            .remove_function("managed")
            .await
            .expect_err("a managed recovery record must not be forgotten");
        assert!(
            matches!(
                delete,
                MutationError::Registry(RegistryError::ManagedUnavailable { .. })
            ),
            "{delete:?}"
        );
        assert_eq!(state.registry_stats().functions, 1);
    }

    #[tokio::test]
    async fn removal_pending_reserves_name_refuses_mutation_and_retains_recovery() {
        let dir = TempDir::new("removal-pending");
        write_managed_catalog(&dir, "managed");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        let before = state.registry_stats();
        let resources = vec![
            "deployments/probe/fn-managed".to_string(),
            "services/probe/fn-managed".to_string(),
        ];
        assert!(state.with_registry(|registry| {
            registry.mark_removal_pending("managed", resources.clone())
        }));
        assert!(!state.with_registry(|registry| {
            registry.mark_removal_pending("missing", resources.clone())
        }));

        assert!(state.get_function("managed").is_none());
        assert!(state.list_functions().is_empty());
        assert_eq!(state.registry_stats().functions, 1);
        assert!(
            state.registry_stats().bytes > before.bytes,
            "removal diagnostics must be retained and accounted"
        );

        let register = state
            .register_function(resolved("managed"))
            .await
            .expect_err("pending removal reserves the name");
        assert!(
            matches!(
                register,
                MutationError::Registry(RegistryError::RemovalPending {
                    ref name,
                    ref remaining_resources,
                }) if name == "managed" && remaining_resources == &resources
            ),
            "{register:?}"
        );

        let update = state
            .update_function(
                "managed",
                FunctionUpdateRequest {
                    concurrency: Some(2),
                    timeout_ms: None,
                    max_retries: None,
                    concurrency_control: None,
                    ..Default::default()
                },
            )
            .await
            .expect_err("pending removal refuses PATCH");
        assert!(
            matches!(
                update,
                MutationError::Registry(RegistryError::RemovalPending { .. })
            ),
            "{update:?}"
        );

        let delete = state
            .remove_function("managed")
            .await
            .expect_err("ordinary removal must not forget recovery resources");
        assert!(
            matches!(
                delete,
                MutationError::Registry(RegistryError::RemovalPending { .. })
            ),
            "{delete:?}"
        );

        match state.dispatch_lookup("managed") {
            DispatchLookup::RemovalPending {
                name,
                remaining_resources,
            } => {
                assert_eq!(name, "managed");
                assert_eq!(remaining_resources, resources);
            }
            other => panic!("expected removal-pending dispatch lookup, got {other:?}"),
        }

        let entries = state.with_registry(|registry| registry.catalog_entries());
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0]
                .deployment_metadata
                .deployment_objects
                .get("deployment")
                .map(String::as_str),
            Some("deployments/probe/fn-managed")
        );
    }

    #[tokio::test]
    async fn application_pending_and_missing_controls_remain_distinct() {
        let dir = TempDir::new("application-pending");
        write_managed_catalog(&dir, "managed");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();

        let register = state
            .register_function(resolved("managed"))
            .await
            .expect_err("application-unavailable name is reserved");
        assert!(
            matches!(
                register,
                MutationError::Registry(RegistryError::Pending { .. })
            ),
            "{register:?}"
        );
        let update = state
            .update_function(
                "managed",
                FunctionUpdateRequest {
                    concurrency: Some(2),
                    timeout_ms: None,
                    max_retries: None,
                    concurrency_control: None,
                    ..Default::default()
                },
            )
            .await
            .expect_err("application-unavailable refuses PATCH");
        assert!(
            matches!(
                update,
                MutationError::Registry(RegistryError::Pending { .. })
            ),
            "{update:?}"
        );
        let delete = state
            .remove_function("managed")
            .await
            .expect_err("managed recovery deletion remains guarded");
        assert!(
            matches!(
                delete,
                MutationError::Registry(RegistryError::ManagedUnavailable { .. })
            ),
            "{delete:?}"
        );
        assert!(matches!(
            state.dispatch_lookup("managed"),
            DispatchLookup::Unavailable { .. }
        ));
        assert!(matches!(
            state.dispatch_lookup("missing"),
            DispatchLookup::Missing
        ));
        assert_eq!(state.remove_function("missing").await.unwrap(), None);
    }

    #[tokio::test]
    async fn removal_pending_bounds_diagnostics_without_rewriting_recovery() {
        let dir = TempDir::new("removal-bounds");
        write_managed_catalog(&dir, "managed");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        let mut resources: Vec<String> = (0..65).map(|index| format!("resource-{index}")).collect();
        resources[0] = "é".repeat(600);
        resources[1] = " \t".to_string();
        assert!(
            state.with_registry(|registry| registry.mark_removal_pending("managed", resources))
        );

        let register = state
            .register_function(resolved("managed"))
            .await
            .expect_err("bounded pending removal still reserves the name");
        let MutationError::Registry(RegistryError::RemovalPending {
            remaining_resources,
            ..
        }) = register
        else {
            panic!("expected removal-pending error, got {register:?}");
        };
        assert_eq!(remaining_resources.len(), 64);
        assert_eq!(remaining_resources[0].chars().count(), 512);
        assert_eq!(
            remaining_resources[1],
            "provider state could not be verified"
        );
        assert_eq!(remaining_resources[63], "resource-63");

        let entries = state.with_registry(|registry| registry.catalog_entries());
        assert_eq!(
            entries[0]
                .deployment_metadata
                .deployment_objects
                .get("deployment")
                .map(String::as_str),
            Some("deployments/probe/fn-managed"),
            "bounded diagnostics must not rewrite durable recovery identifiers"
        );
    }

    #[tokio::test]
    async fn removal_marker_is_volatile_across_catalog_save_and_reload() {
        let dir = TempDir::new("removal-reload");
        write_managed_catalog(&dir, "managed");
        let state = AppState::new(Config {
            max_functions: 2,
            ..persistent_config(dir.catalog())
        })
        .await
        .unwrap();
        assert!(state.with_registry(|registry| {
            registry
                .mark_removal_pending("managed", vec!["deployments/probe/fn-managed".to_string()])
        }));
        state.register_function(resolved("other")).await.unwrap();
        let saved = std::fs::read_to_string(dir.catalog()).unwrap();
        assert!(!saved.contains("remainingResources"));
        assert!(!saved.contains("removalPending"));
        drop(state);

        let reloaded = AppState::new(Config {
            max_functions: 2,
            ..persistent_config(dir.catalog())
        })
        .await
        .unwrap();
        assert!(reloaded.get_function("managed").is_none());
        let register = reloaded
            .register_function(resolved("managed"))
            .await
            .expect_err("reloaded managed recovery still reserves its name");
        assert!(
            matches!(
                register,
                MutationError::Registry(RegistryError::Pending { .. })
            ),
            "{register:?}"
        );
    }

    #[tokio::test]
    async fn removal_pending_api_maps_mutations_and_both_invocation_branches() {
        let dir = TempDir::new("removal-api");
        write_managed_catalog(&dir, "managed");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        assert!(state.with_registry(|registry| {
            registry.mark_removal_pending(
                "managed",
                vec![
                    "deployments/probe/fn-managed".to_string(),
                    "services/probe/fn-managed".to_string(),
                ],
            )
        }));
        let router = crate::api::router(state.clone());
        let expected = "Removal of function 'managed' is pending: its deployment backend still owns \
                        [deployments/probe/fn-managed, services/probe/fn-managed]. The function \
                        admits no invocation and cannot be changed; retry DELETE \
                        /v1/functions/managed to resume the cleanup.";

        for request in [
            Request::post("/v1/functions/managed:invoke")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"input":"x"}"#))
                .unwrap(),
            Request::post("/v1/functions/managed:enqueue")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"input":"x"}"#))
                .unwrap(),
            Request::post("/v1/functions")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "name": "managed",
                        "image": "unused",
                        "executionMode": "EXTERNAL",
                        "endpointUrl": "http://127.0.0.1:1/",
                        "maxRetries": 0
                    })
                    .to_string(),
                ))
                .unwrap(),
            Request::builder()
                .method("PATCH")
                .uri("/v1/functions/managed")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"concurrency":2}"#))
                .unwrap(),
            Request::delete("/v1/functions/managed")
                .body(Body::empty())
                .unwrap(),
        ] {
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body = response_json(response).await;
            assert_eq!(body["error"], "FUNCTION_REMOVAL_PENDING");
            assert_eq!(body["message"], expected);
        }

        let response = router
            .clone()
            .oneshot(
                Request::get("/v1/functions/managed")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        for request in [
            Request::get("/v1/functions/missing")
                .body(Body::empty())
                .unwrap(),
            Request::delete("/v1/functions/missing")
                .body(Body::empty())
                .unwrap(),
            Request::post("/v1/functions/missing:invoke")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"input":"x"}"#))
                .unwrap(),
        ] {
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
        }
    }

    #[tokio::test]
    async fn removal_marker_survives_budget_pressure_without_dropping_recovery() {
        let dir = TempDir::new("removal-budget");
        write_managed_catalog(&dir, "managed");
        let probe = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        let exact = probe.registry_stats().bytes;
        drop(probe);

        let state = AppState::new(Config {
            max_registry_bytes: exact,
            ..persistent_config(dir.catalog())
        })
        .await
        .unwrap();
        assert_eq!(state.registry_stats().bytes, exact);
        assert!(state.with_registry(|registry| {
            registry
                .mark_removal_pending("managed", vec!["deployments/probe/fn-managed".to_string()])
        }));
        assert_eq!(state.registry_stats().functions, 1);
        assert!(
            state.registry_stats().bytes > exact,
            "removal diagnostics are accounted even past the configured budget"
        );
        let register = state
            .register_function(resolved("other"))
            .await
            .expect_err("the retained marker consumes the byte budget");
        assert!(
            matches!(
                register,
                MutationError::Registry(RegistryError::ByteCapacity)
            ),
            "{register:?}"
        );
        assert_eq!(state.registry_stats().functions, 1);
    }

    #[tokio::test]
    async fn application_pending_api_control_keeps_its_existing_code() {
        let dir = TempDir::new("application-api");
        write_managed_catalog(&dir, "managed");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        let response = crate::api::router(state)
            .oneshot(
                Request::post("/v1/functions/managed:invoke")
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"input":"x"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = response_json(response).await;
        assert_eq!(body["error"], "FUNCTION_APPLICATION_PENDING");
    }

    #[tokio::test]
    async fn repeated_mutations_leave_no_retained_task_backlog() {
        let dir = TempDir::new("repeated");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        for _ in 0..32 {
            state.register_function(resolved("churn")).await.unwrap();
            state.remove_function("churn").await.unwrap();
        }
        assert!(
            state.catalog_retained_task_count() <= 1,
            "completed mutation handles must be reaped on the production path"
        );
        assert_eq!(state.catalog_available_admissions(), MAX_PENDING_MUTATIONS);
        state.join_catalog_mutations().await.unwrap();
        assert_eq!(state.registry_stats().functions, 0);
        assert_eq!(state.registry_stats().bytes, 0);
    }

    #[tokio::test]
    async fn deleted_function_names_do_not_accumulate_in_the_metric_owner() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let capacity = state.invocation().capacity();
        for index in 0..1_000 {
            let name = format!("deleted-{index}");
            state.register_function(resolved(&name)).await.unwrap();
            let generation = capacity.active_generation(&name).unwrap();
            capacity.record_completion_if_generation(
                &name,
                generation.id,
                crate::capacity::CompletionObservation {
                    success: true,
                    start: None,
                },
            );
            assert_eq!(capacity.application_metric_snapshot()[&name].success, 1);
            assert!(state.remove_function(&name).await.unwrap().is_some());
            assert_eq!(capacity.entry_count(), 0, "retained an entry for {name}");
        }

        assert_eq!(state.registry_stats().functions, 0);
        assert_eq!(state.registry_stats().bytes, 0);
        assert_eq!(capacity.retired_generation_count(), 0);
        assert!(capacity.application_metric_snapshot().is_empty());
        state.begin_shutdown();
        state.join_catalog_mutations().await.unwrap();
        state.join_shutdown().await.unwrap();
    }

    fn delivery_key(execution_id: &str, status_code: Option<i32>) -> DeliveryBodyKey {
        DeliveryBodyKey {
            execution_id: execution_id.to_string(),
            view: DeliveryViewKey::Invocation(status_code),
        }
    }

    fn terminal_delivery_key(execution_id: &str) -> DeliveryBodyKey {
        DeliveryBodyKey {
            execution_id: execution_id.to_string(),
            view: DeliveryViewKey::TerminalExecutionStatus,
        }
    }

    #[tokio::test]
    async fn delivery_cache_shares_one_owner_without_reserializing() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let key = delivery_key("shared", None);
        let mut encodes = 0;
        let first = state
            .encoded_delivery_body(key.clone(), || {
                encodes += 1;
                Ok::<_, ()>(br#"{"v":1}"#.to_vec())
            })
            .unwrap();
        let second = state
            .encoded_delivery_body(key.clone(), || {
                encodes += 1;
                Ok::<_, ()>(br#"{"v":2}"#.to_vec())
            })
            .unwrap();

        assert_eq!(encodes, 1, "a live cache hit must not reserialize");
        assert_eq!(first.as_ref(), second.as_ref());
        assert_eq!(
            first.as_ptr(),
            second.as_ptr(),
            "same key must share the encoded allocation"
        );
        assert_eq!(state.delivery_body_cache_len(), 1);
    }

    #[tokio::test]
    async fn delivery_cache_keys_by_effective_status() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let fresh = state
            .encoded_delivery_body(delivery_key("same-id", Some(0)), || {
                Ok::<_, ()>(br#"{"statusCode":0}"#.to_vec())
            })
            .unwrap();
        let archived = state
            .encoded_delivery_body(delivery_key("same-id", None), || {
                Ok::<_, ()>(br#"{"statusCode":null}"#.to_vec())
            })
            .unwrap();

        assert_ne!(
            fresh.as_ptr(),
            archived.as_ptr(),
            "fresh callback status 0 and archived null are distinct envelopes"
        );
        assert_eq!(fresh.as_ref(), br#"{"statusCode":0}"#);
        assert_eq!(archived.as_ref(), br#"{"statusCode":null}"#);
        assert_eq!(state.delivery_body_cache_len(), 2);
    }

    #[tokio::test]
    async fn delivery_cache_distinguishes_invocation_from_terminal_status() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        // The same execution id with the same effective status still has two
        // schemas: the invocation envelope and the terminal status envelope.
        let invocation = state
            .encoded_delivery_body(delivery_key("same-id", None), || {
                Ok::<_, ()>(br#"{"executionId":"same-id","status":"success"}"#.to_vec())
            })
            .unwrap();
        let terminal = state
            .encoded_delivery_body(terminal_delivery_key("same-id"), || {
                Ok::<_, ()>(
                    br#"{"executionId":"same-id","status":"success","startedAt":"x"}"#.to_vec(),
                )
            })
            .unwrap();

        assert_ne!(
            invocation.as_ptr(),
            terminal.as_ptr(),
            "invocation and status envelopes must not share a cached body"
        );
        assert_eq!(state.delivery_body_cache_len(), 2);
    }

    #[tokio::test]
    async fn frame_bytes_own_the_encoded_body_after_the_body_is_dropped() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let key = delivery_key("owner", None);
        let bytes = state
            .encoded_delivery_body(key.clone(), || Ok::<_, ()>(b"owned-body".to_vec()))
            .unwrap();
        let weak = state
            .delivery_body_cache_weak(&key)
            .expect("the miss must publish a weak owner");
        assert!(weak.upgrade().is_some());

        let mut body = Body::from(bytes.clone());
        let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(
            body.frame().await.is_none(),
            "the body must have reached EOF"
        );
        drop(body);
        drop(bytes);
        assert!(
            weak.upgrade().is_some(),
            "a surviving transport frame must keep the encoded owner alive"
        );

        let transport_clone = frame.clone();
        drop(frame);
        assert!(
            weak.upgrade().is_some(),
            "a cloned frame still owns the bytes"
        );
        drop(transport_clone);
        assert!(
            weak.upgrade().is_none(),
            "the last Bytes clone must release the encoded owner"
        );
    }

    #[tokio::test]
    async fn dead_owner_is_replaced_on_the_next_miss() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let key = delivery_key("dead", None);
        let first = state
            .encoded_delivery_body(key.clone(), || Ok::<_, ()>(vec![1]))
            .unwrap();
        drop(first);
        assert!(
            state
                .delivery_body_cache_weak(&key)
                .expect("weak metadata")
                .upgrade()
                .is_none()
        );

        let second = state
            .encoded_delivery_body(key.clone(), || Ok::<_, ()>(vec![2]))
            .unwrap();
        assert_eq!(second.as_ref(), &[2], "a dead owner must reserialize");
        assert_eq!(state.delivery_body_cache_len(), 1);
        assert!(
            state
                .delivery_body_cache_weak(&key)
                .expect("weak metadata")
                .upgrade()
                .is_some()
        );
    }

    #[tokio::test]
    async fn delivery_cache_is_bounded_and_sweeps_dead_metadata() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let keys: Vec<DeliveryBodyKey> = (0..DELIVERY_BODY_CACHE_CAPACITY + 4)
            .map(|index| delivery_key(&format!("id-{index}"), None))
            .collect();
        let mut held = Vec::new();
        for (index, key) in keys.iter().enumerate() {
            held.push(
                state
                    .encoded_delivery_body(key.clone(), || Ok::<_, ()>(vec![index as u8]))
                    .unwrap(),
            );
        }
        assert_eq!(
            state.delivery_body_cache_len(),
            DELIVERY_BODY_CACHE_CAPACITY,
            "the metadata table must stay bounded"
        );

        let evicted = keys
            .iter()
            .position(|key| state.delivery_body_cache_weak(key).is_none())
            .expect("a bounded cache must evict some metadata entry");
        let old = &held[evicted];
        let replacement = state
            .encoded_delivery_body(keys[evicted].clone(), || Ok::<_, ()>(vec![0xAB]))
            .unwrap();
        assert_eq!(
            replacement.as_ref(),
            &[0xAB],
            "an evicted key must reserialize"
        );
        assert_ne!(
            replacement.as_ptr(),
            old.as_ptr(),
            "the still-live old owner must not be reused for different bytes"
        );
        assert_eq!(
            state.delivery_body_cache_len(),
            DELIVERY_BODY_CACHE_CAPACITY
        );

        drop(held);
        drop(replacement);
        state
            .encoded_delivery_body(delivery_key("fresh", None), || Ok::<_, ()>(vec![7]))
            .unwrap();
        assert_eq!(
            state.delivery_body_cache_len(),
            1,
            "dead entries must be swept on a miss"
        );
    }
}

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../tests/support/managed_router_fallback.rs"]
mod managed_router_fallback;

#[cfg(test)]
#[path = "../../tests/support/http_pool_lifecycle_review.rs"]
mod http_pool_lifecycle_review;

#[cfg(all(test, feature = "async-queue"))]
#[path = "../../../../modules/async-queue/tests/support/async_state_root_review.rs"]
mod async_state_root_review;

#[cfg(all(test, feature = "concurrency-control", queue_runtime))]
mod governor_shutdown_review {
    use super::*;
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    #[tokio::test]
    async fn cancelled_application_shutdown_retains_governor_join_ownership() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        state.start_background();
        let maintenance = state.inner.background.lock().unwrap().take().unwrap();
        maintenance.abort();
        let _ = maintenance.await;
        assert!(state.inner.governor.lock().unwrap().is_some());

        let mut closing = Box::pin(state.join_shutdown());
        let first_poll = poll_fn(|cx| Poll::Ready(closing.as_mut().poll(cx))).await;
        assert!(
            first_poll.is_pending(),
            "governor task has not processed its abort yet"
        );
        drop(closing);
        assert!(
            state.inner.governor.lock().unwrap().is_some(),
            "cancelling the caller must retain the governor owner for a later join"
        );

        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn start_background_after_shutdown_does_not_create_a_governor() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        state.begin_shutdown();
        state.start_background();
        assert!(state.inner.governor.lock().unwrap().is_none());
        state.join_shutdown().await.unwrap();
    }
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
async fn reconcile_containerd_catalog(
    registry: &mut Registry,
    provider: &impl JournaledLifecycle,
    storage: &Catalog,
    limits: CatalogLimits,
    max_registry_bytes: usize,
) -> Result<(), AppStateError> {
    let entries: Vec<_> = registry
        .recovery_names_for(CONTAINERD_BACKEND_ID)
        .into_iter()
        .map(|name| {
            let entry = registry
                .recovery_entry(&name)
                .expect("known recovery record");
            (name, entry)
        })
        .collect();
    // Structural ownership validation runs across the whole catalog before any
    // daemon effect, including mismatched and malformed decoded records.
    let classified = provider
        .recovery_actions(
            entries
                .iter()
                .map(|(_, entry)| &entry.deployment_metadata.deployment_objects),
            limits.max_bytes,
        )
        .map_err(AppStateError::Catalog)?;

    let mut changed = false;
    let mut pending_admissions = Vec::new();
    for ((name, entry), phase) in entries.into_iter().zip(classified) {
        let unavailable = match phase {
            RecoveryAction::Unavailable(reason) => reason.to_owned(),
            RecoveryAction::Cleanup => {
                match provider
                    .cleanup_saved_removal(
                        &entry.deployment_metadata.deployment_objects,
                        limits.max_bytes,
                    )
                    .await
                {
                    Ok(resources) if resources.is_empty() => {
                        registry.detach(&name);
                        changed = true;
                        continue;
                    }
                    Ok(resources) => {
                        assert!(registry.mark_removal_pending(&name, resources));
                        continue;
                    }
                    Err(reason) => reason,
                }
            }
            RecoveryAction::Restore => {
                match reconcile_containerd_desired(
                    registry,
                    provider,
                    storage,
                    limits,
                    max_registry_bytes,
                    &name,
                    entry,
                )
                .await?
                {
                    Ok((restored, concurrency)) => {
                        changed |= restored.changed;
                        if restored.endpoint.is_some() {
                            pending_admissions.push((name, restored.membership, concurrency));
                        }
                        continue;
                    }
                    Err(reason) => reason,
                }
            }
        };
        registry.mark_restore_failed(&name, unavailable);
    }

    // Published attempts are durable before admission opens. The helper may
    // already have saved a Replacing intent before its per-attempt RPC.
    if changed {
        save_containerd_entries(storage, registry, limits).await?;
    }
    for (name, members, configured_concurrency) in pending_admissions {
        if !provider.publish(members, &name, configured_concurrency) {
            registry.mark_restore_failed(
                &name,
                "containerd admission closed during recovery".to_owned(),
            );
        }
    }
    Ok(())
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
async fn reconcile_containerd_desired<P: JournaledLifecycle>(
    registry: &mut Registry,
    provider: &P,
    storage: &Catalog,
    limits: CatalogLimits,
    max_registry_bytes: usize,
    name: &str,
    mut entry: CatalogEntry,
) -> Result<Result<(RecoveredJournal<P::Ready>, Option<i32>), String>, AppStateError> {
    let desired = entry.deployment_metadata.desired_replicas.unwrap_or(1);
    let Ok(desired) = u32::try_from(desired) else {
        return Ok(Err("invalid containerd desired replica count".to_owned()));
    };
    let spec = entry.effective_spec().into_owned();
    let (plan, must_save) = match provider
        .prepare_recovery(
            &spec,
            &mut entry.deployment_metadata.deployment_objects,
            desired,
            limits.max_bytes,
        )
        .await
    {
        Ok(prepared) => prepared,
        Err(reason) => return Ok(Err(reason)),
    };
    if must_save {
        registry
            .replace_entry(name, entry.clone(), max_registry_bytes)
            .map_err(|error| AppStateError::Registry(error.to_string()))?;
        registry.mark_restore_failed(
            name,
            "containerd replacement is pending readiness".to_owned(),
        );
        save_containerd_entries(storage, registry, limits).await?;
    }
    let mut restored = match provider
        .finish_recovery(
            plan,
            &spec,
            &mut entry.deployment_metadata.deployment_objects,
            limits.max_bytes,
        )
        .await
    {
        Ok(restored) => restored,
        Err(reason) => return Ok(Err(reason)),
    };
    // An adopted replica may predate the saved limits. A refusal is only logged:
    // the replicas are serving, and failing here would take the whole function
    // down for its limits.
    if entry.deployment_metadata.desired_limits().is_some()
        && let Err(error) = provider
            .set_resources(
                &spec,
                &entry.deployment_metadata.deployment_objects,
                limits.max_bytes,
            )
            .await
    {
        nanofaas_core_api::log_events::stderr(
            nanofaas_core_api::log_events::Level::Warn,
            format_args!("{error}; set the limits again to retry"),
        );
    }
    restored.changed |= entry.spec.endpoint_url != restored.endpoint
        || entry.deployment_metadata.effective_endpoint_url != restored.endpoint;
    entry.spec.endpoint_url.clone_from(&restored.endpoint);
    entry
        .deployment_metadata
        .effective_endpoint_url
        .clone_from(&restored.endpoint);
    let concurrency = entry.spec.concurrency;
    registry
        .replace_entry(name, entry, max_registry_bytes)
        .map_err(|error| AppStateError::Registry(error.to_string()))?;
    Ok(Ok((restored, concurrency)))
}

#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
tokio::task_local! {
    static CONTAINERD_STARTUP_SAVE_FAULT:
        std::cell::Cell<Option<(usize, crate::catalog::test_hooks::FaultPoint)>>;
}

#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
pub(crate) async fn with_containerd_startup_save_fault<F: std::future::Future>(
    prior_saves: usize,
    point: crate::catalog::test_hooks::FaultPoint,
    startup: F,
) -> F::Output {
    CONTAINERD_STARTUP_SAVE_FAULT
        .scope(std::cell::Cell::new(Some((prior_saves, point))), startup)
        .await
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
async fn save_containerd_entries(
    storage: &Catalog,
    registry: &Registry,
    limits: CatalogLimits,
) -> Result<(), AppStateError> {
    let storage = storage.clone();
    let entries = registry.catalog_entries();
    #[cfg(test)]
    let fault = CONTAINERD_STARTUP_SAVE_FAULT
        .try_with(|fault| {
            let (prior_saves, point) = fault.get()?;
            if prior_saves == 0 {
                fault.set(None);
                Some(point)
            } else {
                fault.set(Some((prior_saves - 1, point)));
                None
            }
        })
        .unwrap_or_default();
    tokio::task::spawn_blocking(move || {
        #[cfg(test)]
        if let Some(point) = fault {
            crate::catalog::test_hooks::arm(point);
        }
        let result = storage.save(&entries, limits);
        #[cfg(test)]
        if fault.is_some() {
            crate::catalog::test_hooks::disarm();
        }
        result
    })
    .await
    .map_err(|error| AppStateError::Catalog(error.to_string()))?
    .map_err(|error| AppStateError::Catalog(error.to_string()))
}
