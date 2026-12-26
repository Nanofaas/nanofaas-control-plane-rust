use crate::prometheus::Selection;
use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const DEFAULT_API_LISTEN: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8080);
pub const DEFAULT_MANAGEMENT_LISTEN: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8081);
pub const DEFAULT_MAX_FUNCTIONS: usize = 1024;
pub const DEFAULT_MAX_REGISTRY_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_MAX_REGISTRATION_BODY_BYTES: usize = 1024 * 1024;
/// The Java `nanofaas.registry.path` default (`application.yml`), resolved
/// relative to the process working directory.
pub const DEFAULT_CATALOG_PATH: &str = "build/nanofaas/functions.json";
/// Provisional bound on the serialized catalog document. This is deliberately
/// separate from `max_registry_bytes`: the snapshot carries explicit nulls and
/// recovery metadata, and serialized bytes are not a heap/allocator measurement.
pub const DEFAULT_CATALOG_MAX_BYTES: usize = 8 * 1024 * 1024;

// Invocation admission limits. The values are the Java `compat` defaults from
// `application.yml`; the per-function shares may not exceed their global quota.
pub const DEFAULT_INGRESS_BODY_BYTES: usize = 1_048_576;
pub const DEFAULT_INGRESS_DRAIN_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_EXECUTIONS_GLOBAL: usize = 4096;
pub const DEFAULT_EXECUTIONS_PER_FUNCTION: usize = 512;
pub const DEFAULT_INPUT_BYTES_GLOBAL: usize = 134_217_728;
pub const DEFAULT_INPUT_BYTES_PER_FUNCTION: usize = 33_554_432;
pub const DEFAULT_WAITERS_GLOBAL: usize = 8192;
pub const DEFAULT_WAITERS_PER_FUNCTION: usize = 1024;
pub const DEFAULT_RETAINED_INPUT_MAX_DEPTH: usize = 32;
pub const DEFAULT_RETAINED_INPUT_MAX_ENTRIES: usize = 16_384;
pub const DEFAULT_RETAINED_INPUT_MAX_NODES: usize = 65_536;
pub const DEFAULT_RETAINED_INPUT_MAX_BYTES: usize = 1_048_576;
/// Java `nanofaas.invocation-capacity.max-input-references`: the canonical base
/// owner plus every physical attempt that may read one execution's retained
/// input. It is a positive Java `int`; it limits readers, not payload bytes.
pub const DEFAULT_MAX_INPUT_REFERENCES: usize = 64;
pub const DEFAULT_MAX_LIFETIME: Duration = Duration::from_secs(30 * 60);
/// Java `nanofaas.execution-store.ttl`: retention of a readable outcome and of
/// its idempotency-key tombstone. Five minutes.
pub const DEFAULT_TTL: Duration = Duration::from_secs(5 * 60);
/// Java `nanofaas.execution-store.sync-ttl`: retention of a keyless synchronous
/// outcome only.
pub const DEFAULT_SYNC_OUTCOME_TTL: Duration = Duration::from_secs(30);
/// Java `nanofaas.execution-store.max-keys`: the bounded idempotency-key slots.
pub const DEFAULT_MAX_KEYS: usize = 100_000;
pub const DEFAULT_OUTCOME_BYTES: usize = 11_600_000;
pub const DEFAULT_MAX_RESPONSE_BODY_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_HTTP_POOL_IDLE_TIMEOUT_MS: u64 = 30_000;
/// Java `HttpClientProperties` defaults. The pending-acquire fallback is twice
/// the normalized physical cap; `1_000` is the value for the default `500`.
pub const DEFAULT_HTTP_POOL_CONNECT_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_HTTP_POOL_MAX_CONNECTIONS: usize = 500;
pub const DEFAULT_HTTP_POOL_PENDING_ACQUIRE_MAX_COUNT: usize = 1_000;
pub const DEFAULT_HTTP_POOL_PENDING_ACQUIRE_TIMEOUT_MS: u64 = 45_000;
/// Maximum connection lifetime; zero disables lifetime expiry.
pub const DEFAULT_HTTP_POOL_MAX_LIFE_TIME_MS: u64 = 0;
pub const DEFAULT_HTTP_POOL_EVICTION_INTERVAL_MS: u64 = 5_000;
pub const DEFAULT_HTTP_POOL_INACTIVE_SCAN_INTERVAL_MS: u64 = 5_000;
pub const DEFAULT_HTTP_POOL_INACTIVITY_MS: u64 = 30_000;
pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;
pub const DEFAULT_SHUTDOWN_DRAIN_MS: u64 = 5_000;
/// Java `nanofaas.rate.max-per-second`: a GLOBAL fixed epoch-second admission
/// limit. It is a signed `int`; zero and negative values are valid and refuse
/// every invocation without failing startup.
pub const DEFAULT_RATE_MAX_PER_SECOND: i32 = 1_000_000;

#[cfg(feature = "autoscaler")]
pub(crate) const DEFAULT_AUTOSCALER_POLL_INTERVAL_MS: u64 = 5_000;
#[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
pub(crate) const DEFAULT_DEPLOYMENT_WAKE_UP_TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
pub(crate) const DEFAULT_DEPLOYMENT_WAKE_UP_POLL_INTERVAL: Duration = Duration::from_millis(250);
#[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
pub(crate) const DEFAULT_READY_OBSERVATION_MAX_AGE: Duration = Duration::from_secs(5);
#[cfg(feature = "concurrency-control")]
pub const DEFAULT_CONCURRENCY_CONTROL_POLL_INTERVAL_MS: u64 = 5_000;
#[cfg(feature = "concurrency-control")]
pub const DEFAULT_CONCURRENCY_CONTROL_DEFAULT_TARGET: i32 = 2;

/// Java `ConcurrencyControlProperties.totalBudgetOrDefault`: a positive
/// configured value, otherwise `max(8, availableProcessors() * 4)`. The host
/// count is discovered at runtime and never embedded in the default.
#[cfg(feature = "concurrency-control")]
pub fn default_concurrency_control_total_budget() -> i32 {
    let processors = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1);
    let processors = i32::try_from(processors).unwrap_or(i32::MAX);
    processors.saturating_mul(4).max(8)
}

/// Java `TimeUnit.MILLISECONDS.toNanos` saturation, applied before the
/// controller builds its Tokio interval. Long.MAX_VALUE milliseconds therefore
/// becomes Long.MAX_VALUE nanoseconds, not an unrepresentable millisecond
/// deadline and not an arbitrary shorter period.
#[cfg(any(feature = "autoscaler", feature = "concurrency-control"))]
pub(crate) fn controller_poll_duration(millis: u64) -> Duration {
    let nanos = u128::from(millis)
        .saturating_mul(1_000_000)
        .min(i64::MAX as u128);
    Duration::from_nanos(nanos as u64)
}

// Java `nanofaas.defaults` (`FunctionDefaults`). The resolver applies these to
// omitted function fields; explicit request fields always win. D13 deliberately
// validates them at startup even though the Java record itself does not.
pub const DEFAULT_FUNCTION_TIMEOUT_MS: i32 = 30_000;
pub const DEFAULT_FUNCTION_CONCURRENCY: i32 = 4;
pub const DEFAULT_FUNCTION_QUEUE_SIZE: i32 = 100;
pub const DEFAULT_FUNCTION_MAX_RETRIES: i32 = 3;

// Retry policy. The Java `RetryProperties` defaults are 100 ms and 2 s; the
// direct retry scheduler's `maxOutstanding` is
// `RETRY_POOL_MAX_SIZE + RETRY_POOL_QUEUE_CAPACITY` = 8 + 256 = 264.
pub const DEFAULT_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(100);
pub const DEFAULT_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(2);
pub const DEFAULT_RETRY_MAX_OUTSTANDING: usize = 264;

/// Java `FunctionCatalogProperties.restoreRetryInterval` default. The enabled
/// provider retries only failed startup reconciles at this cadence.
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub const DEFAULT_RESTORE_RETRY_INTERVAL: Duration = Duration::from_secs(30);

/// Java `nanofaas.defaults`: values substituted by the resolver when a
/// function registration omits `timeoutMs`, `concurrency`, `queueSize` or
/// `maxRetries`. This is the single source of those defaults; explicit request
/// fields continue to win. The record itself carries no Java validation, but
/// D13 requires the startup layer to reject invalid configured values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct FunctionDefaults {
    pub timeout_ms: i32,
    pub concurrency: i32,
    pub queue_size: i32,
    pub max_retries: i32,
}

impl Default for FunctionDefaults {
    fn default() -> Self {
        Self {
            timeout_ms: DEFAULT_FUNCTION_TIMEOUT_MS,
            concurrency: DEFAULT_FUNCTION_CONCURRENCY,
            queue_size: DEFAULT_FUNCTION_QUEUE_SIZE,
            max_retries: DEFAULT_FUNCTION_MAX_RETRIES,
        }
    }
}

/// Java `SchedulerConfiguration.AdmissionProfile`. Capability, profile and
/// strategy are independent axes; an explicit `SYNC_QUEUE` profile is accepted
/// even when this build has no sync gateway.
#[cfg(queue_runtime)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum AdmissionProfile {
    FunctionQueue,
    SyncQueue,
    Direct,
}

/// Java derives the default profile from the registered strategy ids, preferring
/// per-function. Both-module builds register both; sync-only registers shared.
#[cfg(queue_runtime)]
impl Default for AdmissionProfile {
    fn default() -> Self {
        #[cfg(any(feature = "async-queue", external_queue))]
        {
            Self::FunctionQueue
        }
        #[cfg(all(
            not(any(feature = "async-queue", external_queue)),
            feature = "sync-queue"
        ))]
        {
            Self::SyncQueue
        }
    }
}

/// The strategy ids this artifact actually registers.
#[cfg(queue_runtime)]
pub(crate) fn registered_strategy_ids() -> &'static [&'static str] {
    #[cfg(external_queue)]
    const IDS: &[&str] = crate::external_queue::IDS;
    #[cfg(not(external_queue))]
    const IDS: &[&str] = &[
        #[cfg(feature = "async-queue")]
        crate::async_strategy::STRATEGY.id(),
        #[cfg(feature = "sync-queue")]
        crate::sync_strategy::STRATEGY.id(),
    ];
    IDS
}

#[cfg(queue_runtime)]
pub(crate) fn default_initial_strategy() -> String {
    registered_strategy_ids()[0].to_string()
}

/// Java `SyncQueueProperties` defaults from `application.yml`.
#[cfg(feature = "sync-queue")]
pub const DEFAULT_SYNC_QUEUE_ENABLED: bool = true;
#[cfg(feature = "sync-queue")]
pub const DEFAULT_SYNC_QUEUE_ADMISSION_ENABLED: bool = true;
#[cfg(feature = "sync-queue")]
pub const DEFAULT_SYNC_QUEUE_MAX_DEPTH: i32 = 200;
#[cfg(feature = "sync-queue")]
pub const DEFAULT_SYNC_QUEUE_MAX_ESTIMATED_WAIT_NANOS: i128 = 2_000_000_000;
#[cfg(feature = "sync-queue")]
pub const DEFAULT_SYNC_QUEUE_MAX_QUEUE_WAIT_NANOS: i128 = 2_000_000_000;
#[cfg(feature = "sync-queue")]
pub const DEFAULT_SYNC_QUEUE_RETRY_AFTER_SECONDS: i32 = 2;
#[cfg(feature = "sync-queue")]
pub const DEFAULT_SYNC_QUEUE_THROUGHPUT_WINDOW_NANOS: i128 = 30_000_000_000;
#[cfg(feature = "sync-queue")]
pub const DEFAULT_SYNC_QUEUE_PER_FUNCTION_MIN_SAMPLES: i32 = 50;

/// The eight Java `sync-queue.*` settings. Durations keep the exact signed
/// nanosecond totals from `boot_duration`; a negative or zero duration is valid
/// configuration, and only `null` is rejected.
#[cfg(feature = "sync-queue")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct SyncQueueConfig {
    pub enabled: bool,
    pub admission_enabled: bool,
    pub max_depth: i32,
    pub max_estimated_wait_nanos: i128,
    pub max_queue_wait_nanos: i128,
    pub retry_after_seconds: i32,
    pub throughput_window_nanos: i128,
    pub per_function_min_samples: i32,
}

#[cfg(feature = "sync-queue")]
impl Default for SyncQueueConfig {
    fn default() -> Self {
        Self {
            enabled: DEFAULT_SYNC_QUEUE_ENABLED,
            admission_enabled: DEFAULT_SYNC_QUEUE_ADMISSION_ENABLED,
            max_depth: DEFAULT_SYNC_QUEUE_MAX_DEPTH,
            max_estimated_wait_nanos: DEFAULT_SYNC_QUEUE_MAX_ESTIMATED_WAIT_NANOS,
            max_queue_wait_nanos: DEFAULT_SYNC_QUEUE_MAX_QUEUE_WAIT_NANOS,
            retry_after_seconds: DEFAULT_SYNC_QUEUE_RETRY_AFTER_SECONDS,
            throughput_window_nanos: DEFAULT_SYNC_QUEUE_THROUGHPUT_WINDOW_NANOS,
            per_function_min_samples: DEFAULT_SYNC_QUEUE_PER_FUNCTION_MIN_SAMPLES,
        }
    }
}

#[cfg(feature = "container-deployment-provider")]
pub(crate) const DEFAULT_CONTAINER_READINESS_TIMEOUT: Duration = Duration::from_secs(20);
#[cfg(feature = "container-deployment-provider")]
pub(crate) const DEFAULT_CONTAINER_READINESS_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Java `nanofaas.container-local` settings used by the local Docker provider.
#[cfg(feature = "container-deployment-provider")]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ContainerLocalConfig {
    pub runtime_adapter: String,
    pub network_name: Option<String>,
    pub bind_host: String,
    pub namespace: Option<String>,
    pub cpuset: Option<String>,
    pub strict_memory: bool,
    pub readiness_timeout: Duration,
    pub readiness_poll_interval: Duration,
}

#[cfg(feature = "container-deployment-provider")]
impl Default for ContainerLocalConfig {
    fn default() -> Self {
        Self {
            runtime_adapter: "docker".to_owned(),
            network_name: None,
            bind_host: "127.0.0.1".to_owned(),
            namespace: None,
            cpuset: None,
            strict_memory: false,
            readiness_timeout: DEFAULT_CONTAINER_READINESS_TIMEOUT,
            readiness_poll_interval: DEFAULT_CONTAINER_READINESS_POLL_INTERVAL,
        }
    }
}

/// Java `nanofaas.containerd` defaults. These settings are compiled only for
/// the private Linux `containerd-backend` feature; the public core, Docker and
/// Kubernetes profiles continue to reject the inputs by name.
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_NAMESPACE: &str = "nanofaas";
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_RUNTIME_BINARY: &str = "crun";
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_NETWORK_NAME: &str = "nanofaas";
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_CNI_PLUGIN_DIRECTORY: &str = "/opt/cni/bin";
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_CGROUPS_PATH: &str = "user.slice";
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_CNI_PLUGIN_TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_STOP_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_AVAILABILITY_TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_READINESS_TIMEOUT: Duration = Duration::from_secs(20);
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub const DEFAULT_CONTAINERD_READINESS_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// The resolved Java `nanofaas.containerd` settings. Paths are absolute and
/// already include the rootless environment fallbacks, so the provider facade
/// only maps them to its runtime ownership structures.
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ContainerdDeploymentConfig {
    pub socket_path: PathBuf,
    pub namespace: String,
    pub runtime_binary: String,
    pub network_name: String,
    pub cni_plugin_directory: PathBuf,
    pub cni_config_directory: PathBuf,
    pub cni_cache_directory: PathBuf,
    pub state_directory: PathBuf,
    pub registry_hosts_directory: Option<PathBuf>,
    pub cni_plugin_timeout: Duration,
    pub stop_timeout: Duration,
    pub availability_timeout: Duration,
    pub systemd_cgroup: bool,
    pub cgroups_path: String,
    pub cpuset: Option<String>,
    pub readiness_timeout: Duration,
    pub readiness_poll_interval: Duration,
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
impl ContainerdDeploymentConfig {
    /// Validates the provider boundary values before the facade constructs a
    /// recovery location. Java requires every path to be absolute; this build
    /// additionally requires the UTF-8 representation used by the durable
    /// recovery record and rejects a blank namespace.
    pub fn validate(&self) -> Result<(), ConfigError> {
        for (name, path) in [
            ("socket-path", &self.socket_path),
            ("cni-plugin-directory", &self.cni_plugin_directory),
            ("cni-config-directory", &self.cni_config_directory),
            ("cni-cache-directory", &self.cni_cache_directory),
            ("state-directory", &self.state_directory),
        ] {
            validate_containerd_path(name, path)?;
        }
        if let Some(path) = &self.registry_hosts_directory {
            validate_containerd_path("registry-hosts-directory", path)?;
        }
        if crate::java_text::java_is_blank(&self.namespace) || self.namespace.contains('\0') {
            return Err(ConfigError::InvalidContainerd(
                "nanofaas.containerd.namespace must be non-empty and contain no NUL".to_owned(),
            ));
        }
        for (name, value) in [
            (
                "nanofaas.containerd.cni-plugin-timeout",
                self.cni_plugin_timeout,
            ),
            ("nanofaas.containerd.stop-timeout", self.stop_timeout),
            (
                "nanofaas.containerd.availability-timeout",
                self.availability_timeout,
            ),
            (
                "nanofaas.containerd.readiness-timeout",
                self.readiness_timeout,
            ),
            (
                "nanofaas.containerd.readiness-poll-interval",
                self.readiness_poll_interval,
            ),
        ] {
            if value.is_zero() {
                return Err(ConfigError::InvalidContainerd(format!(
                    "{name} must be positive"
                )));
            }
            if value.as_nanos() > i64::MAX as u128 {
                return Err(ConfigError::DurationOutOfRange(name));
            }
        }
        Ok(())
    }
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
fn validate_containerd_path(name: &str, path: &Path) -> Result<(), ConfigError> {
    if !path.is_absolute() {
        return Err(ConfigError::InvalidContainerd(format!(
            "nanofaas.containerd.{name} must be an absolute path"
        )));
    }
    if !path.to_str().is_some_and(|text| !text.contains('\0')) {
        return Err(ConfigError::InvalidContainerd(format!(
            "nanofaas.containerd.{name} must be valid UTF-8 and contain no NUL"
        )));
    }
    Ok(())
}

/// Raw canonical inputs before the Java `ContainerdProperties` constructor
/// defaults and rootless environment fallbacks are applied. A missing path is
/// distinct from an explicitly configured one, so `HOME` and
/// `XDG_RUNTIME_DIR` are consulted only when their corresponding path is
/// actually missing.
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainerdDeploymentOverrides {
    pub socket_path: Option<PathBuf>,
    pub namespace: Option<String>,
    pub runtime_binary: Option<String>,
    pub network_name: Option<String>,
    pub cni_plugin_directory: Option<PathBuf>,
    pub cni_config_directory: Option<PathBuf>,
    pub cni_cache_directory: Option<PathBuf>,
    pub state_directory: Option<PathBuf>,
    pub registry_hosts_directory: Option<PathBuf>,
    pub cni_plugin_timeout: Option<Duration>,
    pub stop_timeout: Option<Duration>,
    pub availability_timeout: Option<Duration>,
    pub systemd_cgroup: Option<bool>,
    pub cgroups_path: Option<String>,
    pub cpuset: Option<String>,
    pub readiness_timeout: Option<Duration>,
    pub readiness_poll_interval: Option<Duration>,
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
impl ContainerdDeploymentOverrides {
    /// Applies the Java constructor defaults. `xdg_runtime_dir` is read only
    /// for a missing socket path and `home` only for a missing rootless
    /// directory, matching `ContainerdProperties` rather than requiring both
    /// variables eagerly.
    pub fn resolve(
        self,
        xdg_runtime_dir: Option<&str>,
        home: Option<&str>,
    ) -> Result<ContainerdDeploymentConfig, ConfigError> {
        fn required<'a>(name: &str, value: Option<&'a str>) -> Result<&'a str, ConfigError> {
            match value {
                Some(value) if !crate::java_text::java_is_blank(value) => Ok(value),
                _ => Err(ConfigError::InvalidContainerd(format!(
                    "{name} is required for rootless containerd defaults; configure it or set explicit nanofaas.containerd paths"
                ))),
            }
        }
        let socket_path = self
            .socket_path
            .filter(|path| !path.to_str().is_some_and(crate::java_text::java_is_blank));
        let socket_path = match socket_path {
            Some(path) => path,
            None => {
                let runtime = required("XDG_RUNTIME_DIR", xdg_runtime_dir)?;
                PathBuf::from(runtime).join("containerd/containerd.sock")
            }
        };
        let needs_home = self.cni_config_directory.is_none()
            || self.cni_cache_directory.is_none()
            || self.state_directory.is_none();
        let home = if needs_home {
            Some(required("HOME", home)?)
        } else {
            None
        };
        let home = || home.expect("HOME is resolved whenever a rootless directory is missing");

        let text = |value: Option<String>, fallback: &str| {
            value
                .filter(|value| !crate::java_text::java_is_blank(value))
                .unwrap_or_else(|| fallback.to_owned())
        };

        let config = ContainerdDeploymentConfig {
            socket_path,
            namespace: text(self.namespace, DEFAULT_CONTAINERD_NAMESPACE),
            runtime_binary: text(self.runtime_binary, DEFAULT_CONTAINERD_RUNTIME_BINARY),
            network_name: text(self.network_name, DEFAULT_CONTAINERD_NETWORK_NAME),
            cni_plugin_directory: self
                .cni_plugin_directory
                .unwrap_or_else(|| PathBuf::from(DEFAULT_CONTAINERD_CNI_PLUGIN_DIRECTORY)),
            cni_config_directory: self
                .cni_config_directory
                .unwrap_or_else(|| PathBuf::from(home()).join(".config/cni/net.d")),
            cni_cache_directory: self
                .cni_cache_directory
                .unwrap_or_else(|| PathBuf::from(home()).join(".local/share/nanofaas/cni")),
            state_directory: self
                .state_directory
                .unwrap_or_else(|| PathBuf::from(home()).join(".local/share/nanofaas/containerd")),
            registry_hosts_directory: self.registry_hosts_directory,
            cni_plugin_timeout: self
                .cni_plugin_timeout
                .unwrap_or(DEFAULT_CONTAINERD_CNI_PLUGIN_TIMEOUT),
            stop_timeout: self.stop_timeout.unwrap_or(DEFAULT_CONTAINERD_STOP_TIMEOUT),
            availability_timeout: self
                .availability_timeout
                .unwrap_or(DEFAULT_CONTAINERD_AVAILABILITY_TIMEOUT),
            systemd_cgroup: self.systemd_cgroup.unwrap_or(true),
            cgroups_path: text(self.cgroups_path, DEFAULT_CONTAINERD_CGROUPS_PATH),
            cpuset: self
                .cpuset
                .filter(|value| !crate::java_text::java_is_blank(value)),
            readiness_timeout: self
                .readiness_timeout
                .unwrap_or(DEFAULT_CONTAINERD_READINESS_TIMEOUT),
            readiness_poll_interval: self
                .readiness_poll_interval
                .unwrap_or(DEFAULT_CONTAINERD_READINESS_POLL_INTERVAL),
        };
        config.validate()?;
        Ok(config)
    }
}

#[cfg(feature = "forecasting")]
pub use crate::forecasting_module::server::api::ForecastProvider;

/// Experimental control-plane configuration.
///
/// The registry limits are internal provisional bounds for the M1 slice, not
/// Java parity values. The invocation limits mirror the Java `compat` defaults
/// and are explicit so capacity behaviour is testable.
#[cfg(feature = "forecasting")]
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct ForecastingConfig {
    pub enabled: bool,
    pub node_id: String,
    pub provider: ForecastProvider,
    pub alpha: f64,
    pub window: Duration,
    pub max_age: Duration,
    pub max_functions: usize,
    pub history: usize,
    pub holt_level: f64,
    pub holt_trend: f64,
    pub holt_damping: f64,
    pub ari_order: usize,
}

#[cfg(feature = "forecasting")]
impl Default for ForecastingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            node_id: String::new(),
            provider: ForecastProvider::Ewma,
            alpha: 0.5,
            window: Duration::ZERO,
            max_age: Duration::ZERO,
            max_functions: 1000,
            history: 360,
            holt_level: 0.4,
            holt_trend: 0.4,
            holt_damping: 0.95,
            ari_order: 6,
        }
    }
}

#[cfg(feature = "forecasting")]
impl ForecastingConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        if !self.enabled {
            return Ok(());
        }
        let unit = |value: f64| value > 0.0 && value <= 1.0;
        for (property, valid) in [
            ("node-id", !crate::java_text::java_is_blank(&self.node_id)),
            (
                "window",
                !self.window.is_zero()
                    && self.window.subsec_nanos() == 0
                    && u64::try_from(self.window.as_nanos()).is_ok(),
            ),
            ("max-age", !self.max_age.is_zero()),
            ("max-functions", self.max_functions > 0),
            ("history", (4..=100_000).contains(&self.history)),
            ("alpha", unit(self.alpha)),
            ("holt.level", unit(self.holt_level)),
            ("holt.trend", unit(self.holt_trend)),
            ("holt.damping", unit(self.holt_damping)),
            (
                "ari.order",
                (1..=64).contains(&self.ari_order) && 2 * self.ari_order + 2 <= self.history,
            ),
        ] {
            if !valid {
                return Err(ConfigError::InvalidForecasting(property));
            }
        }
        Ok(())
    }
}

#[cfg(feature = "p2p-membership-preview")]
pub(crate) const DEFAULT_P2P_PING_INTERVAL: Duration = Duration::from_secs(1);
#[cfg(feature = "p2p-membership-preview")]
pub(crate) const DEFAULT_P2P_PING_TIMEOUT: Duration = Duration::from_secs(2);

#[cfg(feature = "p2p-membership-preview")]
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct P2pMembershipConfig {
    pub enabled: bool,
    pub admin_enabled: bool,
    pub share_functions: bool,
    pub share_images: bool,
    pub share_resources: bool,
    pub port: u16,
    pub external_host: Option<String>,
    pub node_id: Option<String>,
    pub seeds: Vec<String>,
    pub max_neighbors: Option<usize>,
    pub max_latency_ms: Option<f64>,
    pub state_file: Option<PathBuf>,
    pub state_record: Option<String>,
    pub invocation_uri: Option<String>,
    pub ping_interval: Duration,
    pub ping_timeout: Duration,
}

#[cfg(feature = "p2p-membership-preview")]
impl Default for P2pMembershipConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            admin_enabled: false,
            share_functions: false,
            share_images: false,
            share_resources: false,
            port: 0,
            external_host: None,
            node_id: None,
            seeds: Vec::new(),
            max_neighbors: None,
            max_latency_ms: None,
            state_file: None,
            state_record: None,
            invocation_uri: None,
            ping_interval: DEFAULT_P2P_PING_INTERVAL,
            ping_timeout: DEFAULT_P2P_PING_TIMEOUT,
        }
    }
}

#[cfg(offload_one_shot)]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct OneShotRuntimeConfig {
    pub enabled: bool,
    pub peer_timeout: Duration,
    pub preparation_budget: Duration,
    pub drain_grace: Duration,
    pub clock_threshold: Option<Duration>,
    pub clock_max_age: Duration,
}

#[cfg(offload_one_shot)]
impl Default for OneShotRuntimeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            peer_timeout: Duration::ZERO,
            preparation_budget: Duration::ZERO,
            drain_grace: Duration::from_secs(30),
            clock_threshold: None,
            clock_max_age: Duration::ZERO,
        }
    }
}

/// Startup policy for ordinary eager and pressure forwarding.
#[cfg(feature = "ordinary-offload-preview")]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct OrdinaryOffloadConfig {
    pub enabled: bool,
    pub pressure_enabled: bool,
    pub target_url: Option<String>,
}

#[cfg(feature = "ordinary-offload-preview")]
impl Default for OrdinaryOffloadConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            pressure_enabled: true,
            target_url: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[cfg_attr(
    all(not(feature = "forecasting"), not(feature = "p2p-membership-preview")),
    derive(Eq)
)]
pub struct Config {
    pub api_listen: SocketAddr,
    pub management_listen: SocketAddr,
    pub max_functions: usize,
    pub max_registry_bytes: usize,
    pub max_registration_body_bytes: usize,
    /// Where the durable function catalog lives. Defaults to the Java
    /// `nanofaas.registry.path` value, relative to the process working
    /// directory. `NANOFAAS_REGISTRY_PATH` supplies the same default when the
    /// command-line override is absent; `--catalog-path` wins over the
    /// environment.
    pub catalog_path: PathBuf,
    /// Bound on the serialized catalog document, distinct from the in-memory
    /// registry byte gauge.
    pub catalog_max_bytes: usize,
    /// Explicit volatile test mode. It never loads or writes the catalog file
    /// and is rejected when combined with an explicit catalog path.
    pub experimental_in_memory: bool,
    #[serde(serialize_with = "profile_name")]
    pub metrics_profile: MetricsProfile,
    pub metrics_export: MetricsExport,
    pub logging: LoggingConfig,
    /// GLOBAL per-epoch-second admission limit for the HTTP invocation routes.
    /// A signed Java `int`; nonpositive values are valid configuration that
    /// refuses invocations. It is deliberately not a positive-capacity limit.
    pub rate_max_per_second: i32,
    #[cfg(feature = "runtime-config")]
    pub runtime_config_enabled: bool,
    #[cfg(feature = "p2p-membership-preview")]
    pub p2p_membership: P2pMembershipConfig,
    #[cfg(offload_one_shot)]
    pub offload_one_shot: OneShotRuntimeConfig,
    /// The global ordinary eager/pressure gates and fallback target. It does
    /// not affect the private one-shot route or per-function wire types.
    #[cfg(feature = "ordinary-offload-preview")]
    pub ordinary_offload: OrdinaryOffloadConfig,
    #[cfg(feature = "forecasting")]
    pub forecasting: ForecastingConfig,
    /// `nanofaas.concurrency-control.poll-interval-ms`, normalized to a
    /// positive value (default 5000).
    #[cfg(feature = "concurrency-control")]
    pub concurrency_control_poll_interval_ms: u64,
    #[cfg(feature = "autoscaler")]
    pub autoscaler_poll_interval: Duration,
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    pub deployment_wake_up_timeout: Duration,
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    pub deployment_wake_up_poll_interval: Duration,
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    pub deployment_ready_observation_max_age: Duration,
    /// `nanofaas.concurrency-control.default-target-in-flight-per-pod`,
    /// normalized to a positive value (default 2). This is the coordinator's
    /// adaptive fallback, not an initialization override.
    #[cfg(feature = "concurrency-control")]
    pub concurrency_control_default_target_in_flight_per_pod: i32,
    /// `nanofaas.concurrency-control.total-budget`, normalized to a positive
    /// value; unset derives from the visible processor count.
    #[cfg(feature = "concurrency-control")]
    pub concurrency_control_total_budget: i32,
    /// Java `nanofaas.defaults`: resolver fallbacks for omitted function fields.
    pub function_defaults: FunctionDefaults,
    /// Java `nanofaas.admission.profile`. Derived from the registered strategy
    /// set when omitted.
    #[cfg(queue_runtime)]
    pub admission_profile: AdmissionProfile,
    /// Java `nanofaas.invocation.async-enabled`. Blank inherits the profile
    /// default (`profile == FUNCTION_QUEUE`).
    #[cfg(queue_runtime)]
    pub async_enabled: bool,
    /// Java `nanofaas.scheduler.strategy`, preserved untrimmed. Validated
    /// against the strategies this artifact registers.
    #[cfg(queue_runtime)]
    pub initial_strategy: String,
    /// The eight `sync-queue.*` settings from the sync module.
    #[cfg(feature = "sync-queue")]
    pub sync_queue: SyncQueueConfig,

    /// Largest accepted `:invoke`/`:enqueue` body. Checked before parsing.
    pub ingress_body_bytes: usize,
    /// Hard ceiling on bytes read from an oversized inbound body while the
    /// remainder is drained so the connection can stay reusable.
    pub ingress_drain_bytes: usize,
    pub executions_global: usize,
    pub executions_per_function: usize,
    pub input_bytes_global: usize,
    pub input_bytes_per_function: usize,
    pub waiters_global: usize,
    pub waiters_per_function: usize,
    pub retained_input_max_depth: usize,
    pub retained_input_max_entries: usize,
    pub retained_input_max_nodes: usize,
    pub retained_input_max_bytes: usize,
    /// Per-execution canonical-input reader cap. The canonical base owner
    /// counts as one reference; each in-flight physical attempt takes one more.
    pub max_input_references: usize,
    pub max_lifetime: Duration,
    /// Keyed-outcome and idempotency-key terminal retention. Separate from the
    /// shorter keyless synchronous retention.
    pub ttl: Duration,
    pub sync_outcome_ttl: Duration,
    /// Bound on idempotency-key bindings; one slot per entry.
    pub max_keys: usize,
    pub outcome_bytes: usize,
    pub max_response_body_bytes: usize,
    /// Per-attempt TCP connect timeout. DNS resolution stays outside this
    /// timer; TLS keeps its separate fixed handshake deadline.
    pub http_pool_connect_timeout_ms: u64,
    /// Maximum connection lifetime; zero disables lifetime expiry.
    pub http_pool_max_life_time_ms: u64,
    /// Idle-entry expiry checked on acquisition, release and background scans.
    pub http_pool_idle_timeout_ms: u64,
    /// Outbound physical cap per destination. Never preallocated.
    pub http_pool_max_connections: usize,
    /// Bounded pending-acquire queue per destination.
    pub http_pool_pending_acquire_max_count: usize,
    /// Pending-acquire timeout. A dispatch's own function deadline may still
    /// fire first.
    pub http_pool_pending_acquire_timeout_ms: u64,
    /// Independent background idle-eviction cadence.
    pub http_pool_eviction_interval_ms: u64,
    /// Independent empty-destination scan cadence.
    pub http_pool_inactive_scan_interval_ms: u64,
    /// Empty-destination inactivity before disposal.
    pub http_pool_inactivity_ms: u64,
    /// Inbound API connection ceiling; management has eight separate slots.
    /// This is unrelated to the canonical outbound HTTP-client pool limit.
    pub max_connections: usize,
    pub shutdown_drain_ms: u64,
    /// Initial retry delay; the Java `nanofaas.retry.initial-backoff` default.
    pub retry_initial_backoff: Duration,
    /// Maximum retry delay; the Java `nanofaas.retry.max-backoff` default.
    pub retry_max_backoff: Duration,
    /// Bound on executions waiting for or dispatching a retry. The Java direct
    /// scheduler fixes this at 264 (`8 + 256`); it is explicit here so the
    /// bound is testable and cannot grow without an accepted change.
    pub retry_max_outstanding: usize,
    /// Java `nanofaas.k8s.namespace`: the provider resource namespace override.
    /// A blank value falls through to `POD_NAMESPACE` and then `default`; the
    /// value is preserved raw and is distinct from the kube client context
    /// namespace.
    #[cfg(feature = "k8s-deployment-provider")]
    pub k8s_namespace: Option<String>,
    /// Pull policy shared by registration validation and function Deployment.
    #[cfg(feature = "k8s-deployment-provider")]
    pub k8s_image_pull_policy: Option<String>,
    #[cfg(feature = "k8s-deployment-provider")]
    pub k8s_app_armor: bool,
    /// Java `nanofaas.registry.restore-retry-interval`: positive cadence for
    /// retrying failed startup reconciles. No periodic task starts on a clean
    /// start.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    pub restore_retry_interval: Duration,
    #[cfg(feature = "container-deployment-provider")]
    pub container_local: ContainerLocalConfig,
    /// The private Linux containerd provider settings. `Some` means the
    /// canonical `nanofaas.deployment.default-backend=containerd` selected the
    /// ordinary provider; `None` leaves the core startup composition unchanged.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub containerd: Option<ContainerdDeploymentConfig>,
}

/// A profile is the level of the metrics it shows.
pub use nanofaas_core_api::metrics::Level as MetricsProfile;

fn profile_name<S: serde::Serializer>(
    profile: &MetricsProfile,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(profile.label())
}

/// Spring's switches for the management endpoints and for groups of meters.
/// They change what is served. Controllers keep reading their own measurements.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct MetricsExport {
    /// `management.endpoints.web.exposure.include`; empty exposes only health.
    pub exposure_include: Vec<String>,
    pub exposure_exclude: Vec<String>,
    /// `management.endpoint.prometheus.enabled`
    pub prometheus_enabled: bool,
    /// `management.prometheus.metrics.export.enabled`
    pub export_enabled: bool,
    /// `management.metrics.enable.<meter>`, keyed by Micrometer meter name.
    pub enable: BTreeMap<String, bool>,
}

impl Default for MetricsExport {
    fn default() -> Self {
        Self {
            exposure_include: vec!["health".into(), "prometheus".into()],
            exposure_exclude: Vec::new(),
            prometheus_enabled: true,
            export_enabled: true,
            enable: BTreeMap::new(),
        }
    }
}

/// Families whose Micrometer meter has a dotted name in Java. Only these can be
/// switched by prefix: the other meters contain underscores, not dots, and
/// match by their whole name.
const DOTTED_FAMILIES: &[&str] = &[
    "application_",
    "disk_",
    "http_server_",
    "logback_",
    "nanofaas_offload_",
    "process_",
    "reactor_netty_",
    "system_",
];

impl MetricsExport {
    fn exposes(&self, endpoint: &str) -> bool {
        let lists = |list: &[String]| list.iter().any(|id| id == "*" || id == endpoint);
        let included = if self.exposure_include.is_empty() {
            endpoint == "health"
        } else {
            lists(&self.exposure_include)
        };
        included && !lists(&self.exposure_exclude)
    }

    pub(crate) fn exposes_health(&self) -> bool {
        self.exposes("health")
    }

    pub(crate) fn exposes_prometheus(&self) -> bool {
        self.prometheus_enabled && self.export_enabled && self.exposes("prometheus")
    }

    /// Micrometer's rule: the most specific setting wins, then `all`.
    pub(crate) fn allows(&self, family: &str) -> bool {
        if self.enable.is_empty() {
            return true;
        }
        let configured = if family.starts_with("reactor_netty_http_server_connections")
            && !family.ends_with("_active")
        {
            // The one meter whose name loses a segment on export.
            self.nearest("reactor.netty.http.server.connections.total")
        } else if DOTTED_FAMILIES
            .iter()
            .any(|group| family.starts_with(group))
        {
            self.nearest(&family.replace('_', "."))
        } else {
            ["", "_total", "_max", "_seconds", "_seconds_max"]
                .iter()
                .filter_map(|suffix| family.strip_suffix(suffix))
                .find_map(|meter| self.enable.get(meter))
                .or_else(|| self.enable.get(&format!("{family}_info")))
        };
        configured
            .or_else(|| self.enable.get("all"))
            .copied()
            .unwrap_or(true)
    }

    fn nearest(&self, meter: &str) -> Option<&bool> {
        let mut name = meter;
        loop {
            if let Some(enabled) = self.enable.get(name) {
                return Some(enabled);
            }
            name = name.rsplit_once('.')?.0;
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct LoggingConfig {
    pub queue_observation: bool,
    pub format: LogFormat,
    pub level: LogLevel,
    pub service: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            queue_observation: false,
            format: LogFormat::Text,
            level: LogLevel::Info,
            service: "control-plane".into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    Text,
    Json,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    Fatal,
    Off,
}

impl LogLevel {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "TRACE",
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
            Self::Fatal => "FATAL",
            Self::Off => "OFF",
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            api_listen: DEFAULT_API_LISTEN,
            management_listen: DEFAULT_MANAGEMENT_LISTEN,
            max_functions: DEFAULT_MAX_FUNCTIONS,
            max_registry_bytes: DEFAULT_MAX_REGISTRY_BYTES,
            max_registration_body_bytes: DEFAULT_MAX_REGISTRATION_BODY_BYTES,
            catalog_path: PathBuf::from(DEFAULT_CATALOG_PATH),
            catalog_max_bytes: DEFAULT_CATALOG_MAX_BYTES,
            experimental_in_memory: false,
            metrics_profile: MetricsProfile::Basic,
            metrics_export: MetricsExport::default(),
            logging: LoggingConfig::default(),
            rate_max_per_second: DEFAULT_RATE_MAX_PER_SECOND,
            #[cfg(feature = "runtime-config")]
            runtime_config_enabled: false,
            #[cfg(feature = "p2p-membership-preview")]
            p2p_membership: P2pMembershipConfig::default(),
            #[cfg(offload_one_shot)]
            offload_one_shot: OneShotRuntimeConfig::default(),
            #[cfg(feature = "ordinary-offload-preview")]
            ordinary_offload: OrdinaryOffloadConfig::default(),
            #[cfg(feature = "forecasting")]
            forecasting: ForecastingConfig::default(),
            #[cfg(feature = "concurrency-control")]
            concurrency_control_poll_interval_ms: DEFAULT_CONCURRENCY_CONTROL_POLL_INTERVAL_MS,
            #[cfg(feature = "autoscaler")]
            autoscaler_poll_interval: Duration::from_millis(DEFAULT_AUTOSCALER_POLL_INTERVAL_MS),
            #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
            deployment_wake_up_timeout: DEFAULT_DEPLOYMENT_WAKE_UP_TIMEOUT,
            #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
            deployment_wake_up_poll_interval: DEFAULT_DEPLOYMENT_WAKE_UP_POLL_INTERVAL,
            #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
            deployment_ready_observation_max_age: DEFAULT_READY_OBSERVATION_MAX_AGE,
            #[cfg(feature = "concurrency-control")]
            concurrency_control_default_target_in_flight_per_pod:
                DEFAULT_CONCURRENCY_CONTROL_DEFAULT_TARGET,
            #[cfg(feature = "concurrency-control")]
            concurrency_control_total_budget: default_concurrency_control_total_budget(),
            function_defaults: FunctionDefaults::default(),
            #[cfg(queue_runtime)]
            admission_profile: AdmissionProfile::default(),
            #[cfg(queue_runtime)]
            async_enabled: AdmissionProfile::default() == AdmissionProfile::FunctionQueue,
            #[cfg(queue_runtime)]
            initial_strategy: default_initial_strategy(),
            #[cfg(feature = "sync-queue")]
            sync_queue: SyncQueueConfig::default(),
            ingress_body_bytes: DEFAULT_INGRESS_BODY_BYTES,
            ingress_drain_bytes: DEFAULT_INGRESS_DRAIN_BYTES,
            executions_global: DEFAULT_EXECUTIONS_GLOBAL,
            executions_per_function: DEFAULT_EXECUTIONS_PER_FUNCTION,
            input_bytes_global: DEFAULT_INPUT_BYTES_GLOBAL,
            input_bytes_per_function: DEFAULT_INPUT_BYTES_PER_FUNCTION,
            waiters_global: DEFAULT_WAITERS_GLOBAL,
            waiters_per_function: DEFAULT_WAITERS_PER_FUNCTION,
            retained_input_max_depth: DEFAULT_RETAINED_INPUT_MAX_DEPTH,
            retained_input_max_entries: DEFAULT_RETAINED_INPUT_MAX_ENTRIES,
            retained_input_max_nodes: DEFAULT_RETAINED_INPUT_MAX_NODES,
            retained_input_max_bytes: DEFAULT_RETAINED_INPUT_MAX_BYTES,
            max_input_references: DEFAULT_MAX_INPUT_REFERENCES,
            max_lifetime: DEFAULT_MAX_LIFETIME,
            ttl: DEFAULT_TTL,
            sync_outcome_ttl: DEFAULT_SYNC_OUTCOME_TTL,
            max_keys: DEFAULT_MAX_KEYS,
            outcome_bytes: DEFAULT_OUTCOME_BYTES,
            max_response_body_bytes: DEFAULT_MAX_RESPONSE_BODY_BYTES,
            http_pool_connect_timeout_ms: DEFAULT_HTTP_POOL_CONNECT_TIMEOUT_MS,
            http_pool_max_life_time_ms: DEFAULT_HTTP_POOL_MAX_LIFE_TIME_MS,
            http_pool_idle_timeout_ms: DEFAULT_HTTP_POOL_IDLE_TIMEOUT_MS,
            http_pool_max_connections: DEFAULT_HTTP_POOL_MAX_CONNECTIONS,
            http_pool_pending_acquire_max_count: DEFAULT_HTTP_POOL_PENDING_ACQUIRE_MAX_COUNT,
            http_pool_pending_acquire_timeout_ms: DEFAULT_HTTP_POOL_PENDING_ACQUIRE_TIMEOUT_MS,
            http_pool_eviction_interval_ms: DEFAULT_HTTP_POOL_EVICTION_INTERVAL_MS,
            http_pool_inactive_scan_interval_ms: DEFAULT_HTTP_POOL_INACTIVE_SCAN_INTERVAL_MS,
            http_pool_inactivity_ms: DEFAULT_HTTP_POOL_INACTIVITY_MS,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            shutdown_drain_ms: DEFAULT_SHUTDOWN_DRAIN_MS,
            retry_initial_backoff: DEFAULT_RETRY_INITIAL_BACKOFF,
            retry_max_backoff: DEFAULT_RETRY_MAX_BACKOFF,
            retry_max_outstanding: DEFAULT_RETRY_MAX_OUTSTANDING,
            #[cfg(feature = "k8s-deployment-provider")]
            k8s_namespace: None,
            #[cfg(feature = "k8s-deployment-provider")]
            k8s_image_pull_policy: None,
            #[cfg(feature = "k8s-deployment-provider")]
            k8s_app_armor: false,
            #[cfg(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            restore_retry_interval: DEFAULT_RESTORE_RETRY_INTERVAL,
            #[cfg(feature = "container-deployment-provider")]
            container_local: ContainerLocalConfig::default(),
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            containerd: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    AmbiguousCatalogMode,
    InvalidCatalogPath,
    InvalidLimit(&'static str),
    InvalidFunctionDefault {
        property: &'static str,
        minimum: i32,
    },
    ConnectionLimitOutOfRange,
    DurationOutOfRange(&'static str),
    #[cfg(feature = "forecasting")]
    InvalidForecasting(&'static str),
    InvalidRetryOrdering,
    #[cfg(queue_runtime)]
    InvalidInitialStrategy,
    #[cfg(feature = "sync-queue")]
    InvalidSyncQueueProperty {
        property: &'static str,
        minimum: i32,
    },
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    InvalidContainerd(String),
    #[cfg(feature = "p2p-membership-preview")]
    InvalidP2p(&'static str),
    #[cfg(offload_one_shot)]
    InvalidOffloadOneShot(&'static str),
    ClientBuild,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AmbiguousCatalogMode => write!(
                formatter,
                "--experimental-in-memory is volatile and cannot be combined with an explicit catalog path"
            ),
            #[cfg(feature = "forecasting")]
            Self::InvalidForecasting(property) => {
                write!(formatter, "invalid nanofaas.forecasting.{property}")
            }
            #[cfg(feature = "p2p-membership-preview")]
            Self::InvalidP2p(message) => formatter.write_str(message),
            #[cfg(offload_one_shot)]
            Self::InvalidOffloadOneShot(message) => formatter.write_str(message),
            Self::InvalidCatalogPath => formatter.write_str("catalog path must not be empty"),
            Self::InvalidLimit(name) => {
                write!(formatter, "invalid limit {name}: must be greater than zero")
            }
            Self::InvalidFunctionDefault { property, minimum } => write!(
                formatter,
                "invalid {property}: must be greater than or equal to {minimum}"
            ),
            Self::ConnectionLimitOutOfRange => write!(
                formatter,
                "invalid max_connections (--max-api-connections): must not exceed {}",
                tokio::sync::Semaphore::MAX_PERMITS
            ),
            Self::DurationOutOfRange(name) => write!(
                formatter,
                "invalid duration {name}: exceeds the Java nanosecond range"
            ),
            Self::InvalidRetryOrdering => write!(
                formatter,
                "invalid retry configuration: retry_max_backoff must be greater than or equal to retry_initial_backoff"
            ),
            #[cfg(queue_runtime)]
            Self::InvalidInitialStrategy => write!(
                formatter,
                "invalid initial scheduler strategy: this build registers only {}",
                registered_strategy_ids().join(", ")
            ),
            #[cfg(feature = "sync-queue")]
            Self::InvalidSyncQueueProperty { property, minimum } => write!(
                formatter,
                "invalid {property}: must be greater than or equal to {minimum}"
            ),
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            Self::InvalidContainerd(message) => formatter.write_str(message),
            Self::ClientBuild => {
                write!(formatter, "failed to build the upstream HTTP client")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    /// Which metrics Prometheus is shown.
    pub(crate) fn metric_selection(&self) -> Selection<'_> {
        Selection {
            profile: self.metrics_profile,
            enable: &self.metrics_export.enable,
        }
    }

    /// Applies Java `ExecutionStoreProperties` normalization: a keyless
    /// synchronous retention longer than the readable-outcome ttl is reduced to
    /// that ttl, because nothing can read it for longer.
    pub fn normalized(mut self) -> Self {
        if self.sync_outcome_ttl > self.ttl {
            self.sync_outcome_ttl = self.ttl;
        }
        self
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        #[cfg(feature = "container-deployment-provider")]
        for (name, value) in [
            (
                "nanofaas.container-local.readiness-timeout",
                self.container_local.readiness_timeout,
            ),
            (
                "nanofaas.container-local.readiness-poll-interval",
                self.container_local.readiness_poll_interval,
            ),
        ] {
            if value.is_zero() {
                return Err(ConfigError::InvalidLimit(name));
            }
            if value.as_nanos() > i64::MAX as u128 {
                return Err(ConfigError::DurationOutOfRange(name));
            }
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        if let Some(settings) = &self.containerd {
            if cfg!(any(
                feature = "container-deployment-provider",
                feature = "k8s-deployment-provider"
            )) {
                return Err(ConfigError::InvalidContainerd(
                    "the private containerd selection requires a build without another deployment provider".to_owned(),
                ));
            }
            if self.experimental_in_memory {
                return Err(ConfigError::InvalidContainerd(
                    "containerd requires a durable function catalog".to_owned(),
                ));
            }
            settings.validate()?;
        }
        #[cfg(feature = "forecasting")]
        self.forecasting.validate()?;
        #[cfg(feature = "p2p-membership-preview")]
        if self.p2p_membership.enabled {
            for (name, value) in [
                (
                    "nanofaas.p2p.ping-interval",
                    self.p2p_membership.ping_interval,
                ),
                (
                    "nanofaas.p2p.ping-timeout",
                    self.p2p_membership.ping_timeout,
                ),
            ] {
                if value.is_zero() {
                    return Err(ConfigError::InvalidLimit(name));
                }
                if value.as_nanos() > i64::MAX as u128 {
                    return Err(ConfigError::DurationOutOfRange(name));
                }
            }
            let Some(host) = self.p2p_membership.external_host.as_deref() else {
                return Err(ConfigError::InvalidP2p(
                    "nanofaas.p2p.external-host is required for the membership preview",
                ));
            };
            let valid_host = match host.parse::<std::net::IpAddr>() {
                Ok(ip) => !ip.is_unspecified(),
                Err(_) => {
                    !host.is_empty()
                        && host.bytes().all(|byte| {
                            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_')
                        })
                }
            };
            if !valid_host {
                return Err(ConfigError::InvalidP2p(
                    "nanofaas.p2p.external-host requires a hostname or non-wildcard IP address",
                ));
            }
        }

        #[cfg(offload_one_shot)]
        if self.offload_one_shot.enabled {
            let settings = &self.offload_one_shot;
            if !self.p2p_membership.enabled || self.p2p_membership.invocation_uri.is_none() {
                return Err(ConfigError::InvalidOffloadOneShot(
                    "the one-shot preview requires P2P and an invocation URI",
                ));
            }
            if !self.forecasting.enabled {
                return Err(ConfigError::InvalidOffloadOneShot(
                    "the one-shot preview requires forecasting",
                ));
            }
            if settings.peer_timeout.is_zero() {
                return Err(ConfigError::InvalidOffloadOneShot(
                    "nanofaas.offload.one-shot.peer-timeout is required",
                ));
            }
            if settings.preparation_budget.is_zero() {
                return Err(ConfigError::InvalidOffloadOneShot(
                    "nanofaas.offload.one-shot.preparation-budget is required",
                ));
            }
            if settings.clock_max_age.is_zero() {
                return Err(ConfigError::InvalidOffloadOneShot(
                    "nanofaas.offload.one-shot.clock-max-age is required",
                ));
            }
            if settings.clock_threshold.is_none() {
                return Err(ConfigError::InvalidOffloadOneShot(
                    "nanofaas.offload.one-shot.clock-threshold is required",
                ));
            }
        }

        // Volatile mode must not name a catalog file: an explicit path would be
        // ambiguous about whether the process persists anything. The Java
        // default path is tolerated because it is the unmodified default and
        // volatile mode never opens it.
        if self.catalog_path.as_os_str().is_empty() {
            return Err(ConfigError::InvalidCatalogPath);
        }
        if self.experimental_in_memory && self.catalog_path != Path::new(DEFAULT_CATALOG_PATH) {
            return Err(ConfigError::AmbiguousCatalogMode);
        }
        if self.max_connections > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(ConfigError::ConnectionLimitOutOfRange);
        }
        // D13: the Java `FunctionDefaults` record has no validation, but the
        // Rust startup path applies the same bounds as explicit request fields
        // and names the canonical property in the error. The timeout/retry
        // budget against max-lifetime remains a per-resolved-function check.
        for (property, value, minimum) in [
            (
                "nanofaas.defaults.timeout-ms",
                self.function_defaults.timeout_ms,
                1,
            ),
            (
                "nanofaas.defaults.concurrency",
                self.function_defaults.concurrency,
                1,
            ),
            (
                "nanofaas.defaults.queue-size",
                self.function_defaults.queue_size,
                1,
            ),
            (
                "nanofaas.defaults.max-retries",
                self.function_defaults.max_retries,
                0,
            ),
        ] {
            if value < minimum {
                return Err(ConfigError::InvalidFunctionDefault { property, minimum });
            }
        }
        #[cfg(feature = "autoscaler")]
        if self.autoscaler_poll_interval.is_zero() {
            return Err(ConfigError::InvalidLimit("autoscaler_poll_interval"));
        }
        #[cfg(feature = "concurrency-control")]
        {
            if self.concurrency_control_poll_interval_ms == 0 {
                return Err(ConfigError::InvalidLimit(
                    "concurrency_control_poll_interval_ms",
                ));
            }
            if self.concurrency_control_default_target_in_flight_per_pod <= 0 {
                return Err(ConfigError::InvalidLimit(
                    "concurrency_control_default_target_in_flight_per_pod",
                ));
            }
            if self.concurrency_control_total_budget <= 0 {
                return Err(ConfigError::InvalidLimit(
                    "concurrency_control_total_budget",
                ));
            }
        }
        for (name, value) in [
            ("max_functions", self.max_functions),
            ("max_registry_bytes", self.max_registry_bytes),
            (
                "max_registration_body_bytes",
                self.max_registration_body_bytes,
            ),
            ("catalog_max_bytes", self.catalog_max_bytes),
            ("ingress_body_bytes", self.ingress_body_bytes),
            ("ingress_drain_bytes", self.ingress_drain_bytes),
            ("executions_global", self.executions_global),
            ("executions_per_function", self.executions_per_function),
            ("input_bytes_global", self.input_bytes_global),
            ("input_bytes_per_function", self.input_bytes_per_function),
            ("waiters_global", self.waiters_global),
            ("waiters_per_function", self.waiters_per_function),
            ("retained_input_max_depth", self.retained_input_max_depth),
            (
                "retained_input_max_entries",
                self.retained_input_max_entries,
            ),
            ("retained_input_max_nodes", self.retained_input_max_nodes),
            ("retained_input_max_bytes", self.retained_input_max_bytes),
            ("max_input_references", self.max_input_references),
            ("outcome_bytes", self.outcome_bytes),
            ("max_response_body_bytes", self.max_response_body_bytes),
            ("http_pool_max_connections", self.http_pool_max_connections),
            (
                "http_pool_pending_acquire_max_count",
                self.http_pool_pending_acquire_max_count,
            ),
            ("max_connections", self.max_connections),
            ("retry_max_outstanding", self.retry_max_outstanding),
            ("max_keys", self.max_keys),
        ] {
            if value == 0 {
                return Err(ConfigError::InvalidLimit(name));
            }
        }
        for (name, value) in [
            ("max_lifetime", self.max_lifetime),
            ("ttl", self.ttl),
            ("sync_outcome_ttl", self.sync_outcome_ttl),
            ("retry_initial_backoff", self.retry_initial_backoff),
            ("retry_max_backoff", self.retry_max_backoff),
        ] {
            if value.is_zero() {
                return Err(ConfigError::InvalidLimit(name));
            }
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if self.restore_retry_interval.is_zero() {
            return Err(ConfigError::InvalidLimit("restore_retry_interval"));
        }
        for (name, value) in [
            (
                "http_pool_connect_timeout_ms",
                self.http_pool_connect_timeout_ms,
            ),
            ("http_pool_idle_timeout_ms", self.http_pool_idle_timeout_ms),
            (
                "http_pool_pending_acquire_timeout_ms",
                self.http_pool_pending_acquire_timeout_ms,
            ),
            (
                "http_pool_eviction_interval_ms",
                self.http_pool_eviction_interval_ms,
            ),
            (
                "http_pool_inactive_scan_interval_ms",
                self.http_pool_inactive_scan_interval_ms,
            ),
            ("http_pool_inactivity_ms", self.http_pool_inactivity_ms),
            ("shutdown_drain_ms", self.shutdown_drain_ms),
        ] {
            if value == 0 {
                return Err(ConfigError::InvalidLimit(name));
            }
        }
        #[cfg(queue_runtime)]
        if !registered_strategy_ids().contains(&self.initial_strategy.as_str()) {
            // Java's StrategyRegistry validates the explicit, untrimmed id
            // against the registered strategies; an unavailable id fails
            // startup.
            return Err(ConfigError::InvalidInitialStrategy);
        }
        #[cfg(feature = "sync-queue")]
        for (property, value, minimum) in [
            ("sync-queue.max-depth", self.sync_queue.max_depth, 1),
            (
                "sync-queue.retry-after-seconds",
                self.sync_queue.retry_after_seconds,
                1,
            ),
            (
                "sync-queue.per-function-min-samples",
                self.sync_queue.per_function_min_samples,
                1,
            ),
        ] {
            if value < minimum {
                return Err(ConfigError::InvalidSyncQueueProperty { property, minimum });
            }
        }
        if self.retry_max_backoff < self.retry_initial_backoff {
            return Err(ConfigError::InvalidRetryOrdering);
        }
        // Java `IdempotencyStore` converts `maxLifetime` and `ttl` with
        // `Duration.toNanos()`, whose `long` result must not overflow. The
        // same bound applies to the clamped sync retention because it cannot
        // exceed the ttl. Retry delays deliberately stay unbounded here:
        // `RetryBackoff` works on seconds plus nanos and treats an
        // unrepresentable `Instant` as "never".
        let nanosecond_limit = i64::MAX as u128;
        #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
        if self.deployment_ready_observation_max_age.is_zero() {
            return Err(ConfigError::InvalidLimit(
                "nanofaas.deployment.wakeup.ready-observation-max-age",
            ));
        }
        // Wake-up also uses Java's signed nanosecond range (#329).
        #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
        for (name, value) in [
            (
                "nanofaas.deployment.wakeup.timeout",
                self.deployment_wake_up_timeout,
            ),
            (
                "nanofaas.deployment.wakeup.poll-interval",
                self.deployment_wake_up_poll_interval,
            ),
        ] {
            if value.is_zero() {
                return Err(ConfigError::InvalidLimit(name));
            }
            if value.as_nanos() > nanosecond_limit {
                return Err(ConfigError::DurationOutOfRange(name));
            }
        }
        for (name, value) in [
            ("ttl", self.ttl),
            ("sync_outcome_ttl", self.sync_outcome_ttl),
            ("max_lifetime", self.max_lifetime),
        ] {
            if value.as_nanos() > nanosecond_limit {
                return Err(ConfigError::DurationOutOfRange(name));
            }
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if self.restore_retry_interval.as_nanos() > nanosecond_limit {
            return Err(ConfigError::DurationOutOfRange("restore_retry_interval"));
        }
        // Java `InvocationCapacityProperties.validate`: the WebFlux codec limit
        // is a signed 32-bit integer, and a retained input must fit inside the
        // per-function canonical-input budget.
        if self.ingress_body_bytes > i32::MAX as usize {
            return Err(ConfigError::InvalidLimit("ingress_body_bytes"));
        }
        if self.retained_input_max_bytes > self.input_bytes_per_function {
            return Err(ConfigError::InvalidLimit("retained_input_max_bytes"));
        }
        if self.ingress_drain_bytes < self.ingress_body_bytes {
            return Err(ConfigError::InvalidLimit("ingress_drain_bytes"));
        }
        for (name, per_function, global) in [
            (
                "executions_per_function",
                self.executions_per_function,
                self.executions_global,
            ),
            (
                "input_bytes_per_function",
                self.input_bytes_per_function,
                self.input_bytes_global,
            ),
            (
                "waiters_per_function",
                self.waiters_per_function,
                self.waiters_global,
            ),
        ] {
            if per_function > global {
                return Err(ConfigError::InvalidLimit(name));
            }
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "concurrency-control"))]
mod concurrency_control_poll_tests {
    use super::*;

    #[test]
    fn poll_millis_saturate_to_java_long_nanos() {
        assert_eq!(
            controller_poll_duration(9_223_372_036_854),
            Duration::from_nanos(9_223_372_036_854_000_000)
        );
        assert_eq!(
            controller_poll_duration(9_223_372_036_855),
            Duration::from_nanos(i64::MAX as u64)
        );
        assert_eq!(
            controller_poll_duration(i64::MAX as u64),
            Duration::from_nanos(i64::MAX as u64)
        );
        assert_eq!(
            controller_poll_duration(5_000),
            Duration::from_millis(5_000)
        );
    }
}

#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
mod containerd_config_tests {
    use super::*;

    #[test]
    fn explicit_paths_need_neither_rootless_environment_variable() {
        let config = ContainerdDeploymentOverrides {
            socket_path: Some("/run/operator.sock".into()),
            cni_config_directory: Some("/etc/fixture-cni".into()),
            cni_cache_directory: Some("/var/cache/fixture".into()),
            state_directory: Some("/var/lib/fixture".into()),
            systemd_cgroup: Some(false),
            ..Default::default()
        }
        .resolve(None, None)
        .unwrap();
        assert_eq!(config.socket_path, Path::new("/run/operator.sock"));
        assert_eq!(config.cni_cache_directory, Path::new("/var/cache/fixture"));
        assert!(!config.systemd_cgroup);
    }

    #[test]
    fn blank_socket_uses_xdg_and_other_defaults_use_home() {
        let config = ContainerdDeploymentOverrides {
            socket_path: Some("\t ".into()),
            ..Default::default()
        }
        .resolve(Some("/run/operator"), Some("/home/operator"))
        .unwrap();
        assert_eq!(
            config.socket_path,
            Path::new("/run/operator/containerd/containerd.sock")
        );
        assert_eq!(
            config.cni_config_directory,
            Path::new("/home/operator/.config/cni/net.d")
        );
        assert_eq!(
            config.cni_cache_directory,
            Path::new("/home/operator/.local/share/nanofaas/cni")
        );
        assert_eq!(
            config.state_directory,
            Path::new("/home/operator/.local/share/nanofaas/containerd")
        );
        assert_eq!(config.namespace, "nanofaas");
        assert_eq!(config.runtime_binary, "crun");
        assert_eq!(config.network_name, "nanofaas");
        assert_eq!(config.registry_hosts_directory, None);
        assert_eq!(config.cgroups_path, "user.slice");
        assert_eq!(config.availability_timeout, Duration::from_secs(3));
        assert_eq!(config.readiness_poll_interval, Duration::from_millis(250));
        assert!(config.systemd_cgroup);
    }

    #[test]
    fn fallback_errors_and_invalid_inputs_are_explicit() {
        let message = |input: ContainerdDeploymentOverrides, xdg, home| {
            input.resolve(xdg, home).unwrap_err().to_string()
        };
        assert!(
            message(Default::default(), None, Some("/home/operator")).contains("XDG_RUNTIME_DIR")
        );
        assert!(message(Default::default(), Some("/run/operator"), None).contains("HOME"));
        for (invalid, setting) in [
            (
                ContainerdDeploymentOverrides {
                    socket_path: Some("relative.sock".into()),
                    ..Default::default()
                },
                "socket-path",
            ),
            (
                ContainerdDeploymentOverrides {
                    state_directory: Some("/state/invalid\0".into()),
                    ..Default::default()
                },
                "state-directory",
            ),
            (
                ContainerdDeploymentOverrides {
                    registry_hosts_directory: Some("relative/certs.d".into()),
                    ..Default::default()
                },
                "registry-hosts-directory",
            ),
            (
                ContainerdDeploymentOverrides {
                    stop_timeout: Some(Duration::ZERO),
                    ..Default::default()
                },
                "stop-timeout",
            ),
        ] {
            assert!(
                message(invalid, Some("/run/operator"), Some("/home/operator")).contains(setting)
            );
        }
    }
}

#[cfg(test)]
mod metrics_export_tests {
    use super::MetricsExport;

    fn export(settings: &[(&str, bool)]) -> MetricsExport {
        MetricsExport {
            enable: settings
                .iter()
                .map(|(name, enabled)| ((*name).to_owned(), *enabled))
                .collect(),
            ..MetricsExport::default()
        }
    }

    /// Each case was observed on the Java server.
    #[test]
    fn meters_are_switched_by_micrometer_name() {
        let http = export(&[("http", false)]);
        assert!(!http.allows("http_server_requests_seconds"));
        assert!(!http.allows("http_server_requests_seconds_max"));
        assert!(http.allows("reactor_netty_http_server_connections"));

        let mixed = export(&[
            ("all", false),
            ("process.cpu", true),
            ("execution_store_size", true),
        ]);
        assert!(mixed.allows("process_cpu_usage"));
        assert!(mixed.allows("process_cpu_time_ns_total"));
        assert!(!mixed.allows("process_uptime_seconds"));
        assert!(mixed.allows("execution_store_size"));
        assert!(!mixed.allows("execution_in_flight_records"));

        // An underscore is not a hierarchy separator.
        let prefix = export(&[("execution", false), ("nanofaas", false)]);
        assert!(prefix.allows("execution_store_size"));
        assert!(prefix.allows("nanofaas_http_pool_connections"));
        assert!(!prefix.allows("nanofaas_offload_total"));

        let suffixed = export(&[("function_latency_ms", false), ("function_e2e", false)]);
        assert!(!suffixed.allows("function_latency_ms_seconds"));
        assert!(!suffixed.allows("function_latency_ms_seconds_max"));
        assert!(suffixed.allows("function_e2e_latency_ms_seconds"));

        let total = export(&[("reactor.netty.http.server.connections.total", false)]);
        assert!(!total.allows("reactor_netty_http_server_connections"));
        assert!(total.allows("reactor_netty_http_server_connections_active"));
    }

    #[test]
    fn exposure_follows_include_then_exclude() {
        let expose = |include: &[&str], exclude: &[&str]| {
            let export = MetricsExport {
                exposure_include: include.iter().map(|id| (*id).to_owned()).collect(),
                exposure_exclude: exclude.iter().map(|id| (*id).to_owned()).collect(),
                ..MetricsExport::default()
            };
            (export.exposes_health(), export.exposes_prometheus())
        };
        assert_eq!(expose(&["health"], &[]), (true, false));
        assert_eq!(expose(&["prometheus"], &[]), (false, true));
        assert_eq!(expose(&["*"], &[]), (true, true));
        assert_eq!(expose(&["*"], &["prometheus"]), (true, false));
        assert_eq!(expose(&[], &[]), (true, false));
        assert_eq!(expose(&["*"], &["*"]), (false, false));
    }
}
