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
/// Java `nanofaas.k8s.callback-url` default from `application.yml`.
#[cfg(feature = "k8s-deployment-provider")]
pub const DEFAULT_K8S_CALLBACK_URL: &str =
    "http://control-plane.default.svc.cluster.local:8080/v1/internal/executions";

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
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum AdmissionProfile {
    FunctionQueue,
    SyncQueue,
    Direct,
}

/// Java derives the default profile from the registered strategy ids, preferring
/// per-function. Both-module builds register both; sync-only registers shared.
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
impl Default for AdmissionProfile {
    fn default() -> Self {
        #[cfg(feature = "async-queue")]
        {
            Self::FunctionQueue
        }
        #[cfg(all(not(feature = "async-queue"), feature = "sync-queue"))]
        {
            Self::SyncQueue
        }
    }
}

/// The strategy ids this artifact actually registers.
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
pub(crate) fn registered_strategy_ids() -> &'static [&'static str] {
    #[cfg(all(feature = "async-queue", feature = "sync-queue"))]
    {
        &["per-function", "shared-queue"]
    }
    #[cfg(all(feature = "async-queue", not(feature = "sync-queue")))]
    {
        &["per-function"]
    }
    #[cfg(all(feature = "sync-queue", not(feature = "async-queue")))]
    {
        &["shared-queue"]
    }
}

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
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
    pub callback_url: Option<String>,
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
            callback_url: None,
            cpuset: None,
            strict_memory: false,
            readiness_timeout: DEFAULT_CONTAINER_READINESS_TIMEOUT,
            readiness_poll_interval: DEFAULT_CONTAINER_READINESS_POLL_INTERVAL,
        }
    }
}

/// Experimental control-plane configuration.
///
/// The registry limits are internal provisional bounds for the M1 slice, not
/// Java parity values. The invocation limits mirror the Java `compat` defaults
/// and are explicit so capacity behaviour is testable.
#[cfg(feature = "forecasting")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ForecastProvider {
    Ewma,
    Oracle,
    Holt,
    Ari,
    #[cfg(feature = "forecasting-wasm")]
    #[serde(rename = "holt_wasm")]
    HoltWasm,
}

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

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[cfg_attr(not(feature = "forecasting"), derive(Eq))]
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
    pub metrics_profile: MetricsProfile,
    /// GLOBAL per-epoch-second admission limit for the HTTP invocation routes.
    /// A signed Java `int`; nonpositive values are valid configuration that
    /// refuses invocations. It is deliberately not a positive-capacity limit.
    pub rate_max_per_second: i32,
    #[cfg(feature = "runtime-config")]
    pub runtime_config_enabled: bool,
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
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub admission_profile: AdmissionProfile,
    /// Java `nanofaas.invocation.async-enabled`. Blank inherits the profile
    /// default (`profile == FUNCTION_QUEUE`).
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub async_enabled: bool,
    /// Java `nanofaas.scheduler.strategy`, preserved untrimmed. Validated
    /// against the strategies this artifact registers.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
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
    /// Java `nanofaas.k8s.callback-url`, passed to the provider's resource
    /// builder. A blank value omits the `CALLBACK_URL` pod environment.
    #[cfg(feature = "k8s-deployment-provider")]
    pub k8s_callback_url: String,
    /// Pull policy shared by registration validation and function Deployment.
    #[cfg(feature = "k8s-deployment-provider")]
    pub k8s_image_pull_policy: Option<String>,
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
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MetricsProfile {
    #[default]
    Basic,
    Advanced,
    Soak,
}

impl MetricsProfile {
    /// ADVANCED and SOAK share the original non-BASIC histogram filter.
    pub(crate) fn is_detailed(self) -> bool {
        self != Self::Basic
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
            rate_max_per_second: DEFAULT_RATE_MAX_PER_SECOND,
            #[cfg(feature = "runtime-config")]
            runtime_config_enabled: false,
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
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            admission_profile: AdmissionProfile::default(),
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            async_enabled: AdmissionProfile::default() == AdmissionProfile::FunctionQueue,
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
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
            k8s_callback_url: DEFAULT_K8S_CALLBACK_URL.to_string(),
            #[cfg(feature = "k8s-deployment-provider")]
            k8s_image_pull_policy: None,
            #[cfg(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            restore_retry_interval: DEFAULT_RESTORE_RETRY_INTERVAL,
            #[cfg(feature = "container-deployment-provider")]
            container_local: ContainerLocalConfig::default(),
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
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    InvalidInitialStrategy,
    #[cfg(feature = "sync-queue")]
    InvalidSyncQueueProperty {
        property: &'static str,
        minimum: i32,
    },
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
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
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
            Self::ClientBuild => {
                write!(formatter, "failed to build the upstream HTTP client")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

impl Config {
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
        #[cfg(feature = "forecasting")]
        self.forecasting.validate()?;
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
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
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
