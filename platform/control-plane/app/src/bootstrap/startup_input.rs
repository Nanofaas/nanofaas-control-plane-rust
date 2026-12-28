//! Recognized startup inputs and effective-value selection for M2 Task 5b3a.
//!
//! The Java control plane binds canonical properties from command-line
//! arguments, the environment, `application.yml` and property-class defaults,
//! in that order. This build has no `application.yml`: the defaults live in
//! [`Config`]. The canonical keys mapped here are the inputs whose mechanisms
//! already exist in the Rust core; module-gated keys are added only when their
//! feature is compiled. Every other inventory key stays
//! explicitly unsupported and is diagnosed by name; none is silently accepted.
//!
//! The layer only selects and maps values. Normalization follows the Java
//! property classes: the execution-store counts and the HTTP codec/idle values
//! fall back to their defaults when nonpositive, while the invocation-capacity
//! limits stay strict and are validated by [`Config::validate`].

use crate::boot_duration::{ParsedDuration, parse as parse_boot_duration};
#[cfg(queue_runtime)]
use crate::config::AdmissionProfile;
#[cfg(queue_runtime)]
use crate::config::default_initial_strategy;
use crate::config::{
    Config, DEFAULT_HTTP_POOL_CONNECT_TIMEOUT_MS, DEFAULT_HTTP_POOL_EVICTION_INTERVAL_MS,
    DEFAULT_HTTP_POOL_INACTIVE_SCAN_INTERVAL_MS, DEFAULT_HTTP_POOL_INACTIVITY_MS,
    DEFAULT_HTTP_POOL_MAX_CONNECTIONS, DEFAULT_HTTP_POOL_PENDING_ACQUIRE_TIMEOUT_MS,
    DEFAULT_MAX_KEYS, DEFAULT_MAX_LIFETIME, DEFAULT_RETRY_INITIAL_BACKOFF,
    DEFAULT_RETRY_MAX_BACKOFF, DEFAULT_SYNC_OUTCOME_TTL, DEFAULT_TTL, LogFormat, LogLevel,
    MetricsProfile,
};
#[cfg(feature = "concurrency-control")]
use crate::config::{
    DEFAULT_CONCURRENCY_CONTROL_DEFAULT_TARGET, DEFAULT_CONCURRENCY_CONTROL_POLL_INTERVAL_MS,
    default_concurrency_control_total_budget,
};
use crate::java_text::java_is_blank;
use crate::spring_number::{spring_integer, spring_long};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

/// Java `ExecutionStoreProperties.DEFAULT_MAX_OUTCOMES`; only used to derive
/// the default outcome byte budget when `max-outcome-bytes` is nonpositive.
const DEFAULT_MAX_OUTCOMES: i64 = 100_000;
/// Java `ExecutionStoreProperties.COMPACT_OUTCOME_BYTES`.
const COMPACT_OUTCOME_BYTES: i64 = 116;
/// Java `HttpClientProperties.DEFAULT_MAX_IN_MEMORY_MB`.
const DEFAULT_HTTP_MAX_IN_MEMORY_MB: i32 = 16;
/// Java `HttpClientProperties.DEFAULT_MAX_IDLE_TIME_MS`.
const DEFAULT_HTTP_MAX_IDLE_MS: i32 = 30_000;
const ASYNC_ENABLED_ENV_ALIAS: &str = "NANOFAAS_INVOCATION_ASYNC_ENABLED";

/// Canonical properties supported in this build.
/// Each row is `(canonical property, canonical environment spelling)`.
const SUPPORTED_INPUTS: &[(&str, &str)] = &[
    ("server.port", "SERVER_PORT"),
    ("management.server.port", "MANAGEMENT_SERVER_PORT"),
    ("nanofaas.registry.path", "NANOFAAS_REGISTRY_PATH"),
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    (
        "nanofaas.registry.restore-retry-interval",
        "NANOFAAS_REGISTRY_RESTORERETRYINTERVAL",
    ),
    ("nanofaas.metrics.profile", "NANOFAAS_METRICS_PROFILE"),
    ("nanofaas.metrics.keep", "NANOFAAS_METRICS_KEEP"),
    (
        "management.endpoints.web.exposure.include",
        "MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE",
    ),
    (
        "management.endpoints.web.exposure.exclude",
        "MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_EXCLUDE",
    ),
    (
        "management.endpoint.prometheus.enabled",
        "MANAGEMENT_ENDPOINT_PROMETHEUS_ENABLED",
    ),
    (
        "management.prometheus.metrics.export.enabled",
        "MANAGEMENT_PROMETHEUS_METRICS_EXPORT_ENABLED",
    ),
    ("nanofaas.log.format", "NANOFAAS_LOG_FORMAT"),
    ("nanofaas.queue-observation", "NANOFAAS_QUEUE_OBSERVATION"),
    ("nanofaas.log.level", "NANOFAAS_LOG_LEVEL"),
    ("nanofaas.log.service", "NANOFAAS_LOG_SERVICE"),
    ("nanofaas.rate.max-per-second", "NANOFAAS_RATE_MAXPERSECOND"),
    #[cfg(feature = "runtime-config")]
    (
        "nanofaas.admin.runtime-config.enabled",
        "NANOFAAS_ADMIN_RUNTIMECONFIG_ENABLED",
    ),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.enabled", "NANOFAAS_P2P_ENABLED"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.ping-interval", "NANOFAAS_P2P_PINGINTERVAL"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.ping-timeout", "NANOFAAS_P2P_PINGTIMEOUT"),
    #[cfg(feature = "ordinary-offload-preview")]
    ("nanofaas.offload.enabled", "NANOFAAS_OFFLOAD_ENABLED"),
    #[cfg(feature = "ordinary-offload-preview")]
    (
        "nanofaas.offload.pressure-enabled",
        "NANOFAAS_OFFLOAD_PRESSUREENABLED",
    ),
    #[cfg(feature = "ordinary-offload-preview")]
    ("nanofaas.offload.target-url", "NANOFAAS_OFFLOAD_TARGETURL"),
    #[cfg(any(feature = "ordinary-offload-preview", offload_one_shot))]
    (
        "nanofaas.offload.one-shot.enabled",
        "NANOFAAS_OFFLOAD_ONESHOT_ENABLED",
    ),
    #[cfg(offload_one_shot)]
    (
        "nanofaas.offload.one-shot.peer-timeout",
        "NANOFAAS_OFFLOAD_ONESHOT_PEERTIMEOUT",
    ),
    #[cfg(offload_one_shot)]
    (
        "nanofaas.offload.one-shot.preparation-budget",
        "NANOFAAS_OFFLOAD_ONESHOT_PREPARATIONBUDGET",
    ),
    #[cfg(offload_one_shot)]
    (
        "nanofaas.offload.one-shot.drain-grace",
        "NANOFAAS_OFFLOAD_ONESHOT_DRAINGRACE",
    ),
    #[cfg(offload_one_shot)]
    (
        "nanofaas.offload.one-shot.clock-threshold",
        "NANOFAAS_OFFLOAD_ONESHOT_CLOCKTHRESHOLD",
    ),
    #[cfg(offload_one_shot)]
    (
        "nanofaas.offload.one-shot.clock-max-age",
        "NANOFAAS_OFFLOAD_ONESHOT_CLOCKMAXAGE",
    ),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.port", "NANOFAAS_P2P_PORT"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.external-host", "NANOFAAS_P2P_EXTERNALHOST"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.node-id", "NANOFAAS_P2P_NODEID"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.seeds", "NANOFAAS_P2P_SEEDS"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.max-neighbors", "NANOFAAS_P2P_MAXNEIGHBORS"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.max-latency-ms", "NANOFAAS_P2P_MAXLATENCYMS"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.state-file", "NANOFAAS_P2P_STATEFILE"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.state-record", "NANOFAAS_P2P_STATERECORD"),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.invocation-uri", "NANOFAAS_P2P_INVOCATIONURI"),
    #[cfg(feature = "p2p-membership-preview")]
    (
        "nanofaas.p2p.share-resources",
        "NANOFAAS_P2P_SHARERESOURCES",
    ),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.share-images", "NANOFAAS_P2P_SHAREIMAGES"),
    #[cfg(feature = "p2p-membership-preview")]
    (
        "nanofaas.p2p.share-functions",
        "NANOFAAS_P2P_SHAREFUNCTIONS",
    ),
    #[cfg(feature = "p2p-membership-preview")]
    ("nanofaas.p2p.admin.enabled", "NANOFAAS_P2P_ADMIN_ENABLED"),
    (
        "nanofaas.defaults.timeout-ms",
        "NANOFAAS_DEFAULTS_TIMEOUTMS",
    ),
    (
        "nanofaas.defaults.concurrency",
        "NANOFAAS_DEFAULTS_CONCURRENCY",
    ),
    (
        "nanofaas.defaults.queue-size",
        "NANOFAAS_DEFAULTS_QUEUESIZE",
    ),
    (
        "nanofaas.defaults.max-retries",
        "NANOFAAS_DEFAULTS_MAXRETRIES",
    ),
    (
        "nanofaas.execution-store.max-keys",
        "NANOFAAS_EXECUTIONSTORE_MAXKEYS",
    ),
    (
        "nanofaas.execution-store.max-outcomes",
        "NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES",
    ),
    (
        "nanofaas.execution-store.max-outcome-bytes",
        "NANOFAAS_EXECUTIONSTORE_MAXOUTCOMEBYTES",
    ),
    (
        "nanofaas.invocation-capacity.ingress-body-bytes",
        "NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES",
    ),
    (
        "nanofaas.invocation-capacity.executions-global",
        "NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSGLOBAL",
    ),
    (
        "nanofaas.invocation-capacity.executions-per-function",
        "NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSPERFUNCTION",
    ),
    (
        "nanofaas.invocation-capacity.canonical-input-bytes-global",
        "NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESGLOBAL",
    ),
    (
        "nanofaas.invocation-capacity.canonical-input-bytes-per-function",
        "NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESPERFUNCTION",
    ),
    (
        "nanofaas.invocation-capacity.waiters-global",
        "NANOFAAS_INVOCATIONCAPACITY_WAITERSGLOBAL",
    ),
    (
        "nanofaas.invocation-capacity.waiters-per-function",
        "NANOFAAS_INVOCATIONCAPACITY_WAITERSPERFUNCTION",
    ),
    (
        "nanofaas.invocation-capacity.max-input-references",
        "NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES",
    ),
    (
        "nanofaas.invocation-capacity.retained-input-max-depth",
        "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXDEPTH",
    ),
    (
        "nanofaas.invocation-capacity.retained-input-max-container-entries",
        "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXCONTAINERENTRIES",
    ),
    (
        "nanofaas.invocation-capacity.retained-input-max-visited-nodes",
        "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXVISITEDNODES",
    ),
    (
        "nanofaas.invocation-capacity.retained-input-max-bytes-per-execution",
        "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXBYTESPEREXECUTION",
    ),
    (
        "nanofaas.http-client.max-in-memory-size-mb",
        "NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB",
    ),
    (
        "nanofaas.http-client.max-idle-time-ms",
        "NANOFAAS_HTTPCLIENT_MAXIDLETIMEMS",
    ),
    (
        "nanofaas.http-client.connect-timeout-ms",
        "NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS",
    ),
    (
        "nanofaas.http-client.max-connections",
        "NANOFAAS_HTTPCLIENT_MAXCONNECTIONS",
    ),
    (
        "nanofaas.http-client.pending-acquire-max-count",
        "NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT",
    ),
    (
        "nanofaas.http-client.pending-acquire-timeout-ms",
        "NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS",
    ),
    (
        "nanofaas.http-client.max-life-time-ms",
        "NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS",
    ),
    (
        "nanofaas.http-client.eviction-interval-ms",
        "NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS",
    ),
    (
        "nanofaas.http-client.inactive-pool-dispose-interval-ms",
        "NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS",
    ),
    (
        "nanofaas.http-client.pool-inactivity-ms",
        "NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS",
    ),
    (
        "nanofaas.execution-store.ttl",
        "NANOFAAS_EXECUTIONSTORE_TTL",
    ),
    (
        "nanofaas.execution-store.sync-ttl",
        "NANOFAAS_EXECUTIONSTORE_SYNCTTL",
    ),
    (
        "nanofaas.execution-store.max-lifetime",
        "NANOFAAS_EXECUTIONSTORE_MAXLIFETIME",
    ),
    (
        "nanofaas.retry.initial-backoff",
        "NANOFAAS_RETRY_INITIALBACKOFF",
    ),
    ("nanofaas.retry.max-backoff", "NANOFAAS_RETRY_MAXBACKOFF"),
];

/// Queue-module selection inputs. They are recognized when either queue
/// feature is compiled; otherwise the same properties fail closed through
/// [`UNSUPPORTED_INPUTS`].
#[cfg(queue_runtime)]
const QUEUE_INPUTS: &[(&str, &str)] = &[
    ("nanofaas.admission.profile", "NANOFAAS_ADMISSION_PROFILE"),
    (
        "nanofaas.invocation.async-enabled",
        "NANOFAAS_INVOCATION_ASYNCENABLED",
    ),
    ("nanofaas.scheduler.strategy", "NANOFAAS_SCHEDULER_STRATEGY"),
];

#[cfg(not(queue_runtime))]
const QUEUE_INPUTS: &[(&str, &str)] = &[];

/// The eight `sync-queue.*` settings are recognized only with the sync module.
#[cfg(feature = "sync-queue")]
const SYNC_INPUTS: &[(&str, &str)] = &[
    ("sync-queue.enabled", "SYNCQUEUE_ENABLED"),
    ("sync-queue.admission-enabled", "SYNCQUEUE_ADMISSIONENABLED"),
    ("sync-queue.max-depth", "SYNCQUEUE_MAXDEPTH"),
    (
        "sync-queue.max-estimated-wait",
        "SYNCQUEUE_MAXESTIMATEDWAIT",
    ),
    ("sync-queue.max-queue-wait", "SYNCQUEUE_MAXQUEUEWAIT"),
    (
        "sync-queue.retry-after-seconds",
        "SYNCQUEUE_RETRYAFTERSECONDS",
    ),
    ("sync-queue.throughput-window", "SYNCQUEUE_THROUGHPUTWINDOW"),
    (
        "sync-queue.per-function-min-samples",
        "SYNCQUEUE_PERFUNCTIONMINSAMPLES",
    ),
];

#[cfg(not(feature = "sync-queue"))]
const SYNC_INPUTS: &[(&str, &str)] = &[];

#[cfg(feature = "concurrency-control")]
const CONTROLLER_INPUTS: &[(&str, &str)] = &[
    (
        "nanofaas.concurrency-control.poll-interval-ms",
        "NANOFAAS_CONCURRENCYCONTROL_POLLINTERVALMS",
    ),
    (
        "nanofaas.concurrency-control.default-target-in-flight-per-pod",
        "NANOFAAS_CONCURRENCYCONTROL_DEFAULTTARGETINFLIGHTPERPOD",
    ),
    (
        "nanofaas.concurrency-control.total-budget",
        "NANOFAAS_CONCURRENCYCONTROL_TOTALBUDGET",
    ),
];

#[cfg(not(feature = "concurrency-control"))]
const CONTROLLER_INPUTS: &[(&str, &str)] = &[];

const SCALING_INPUTS: &[(&str, &str)] = &[
    #[cfg(feature = "autoscaler")]
    (
        "nanofaas.scaling.poll-interval-ms",
        "NANOFAAS_SCALING_POLLINTERVALMS",
    ),
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    (
        "nanofaas.deployment.wakeup.timeout",
        "NANOFAAS_DEPLOYMENT_WAKEUP_TIMEOUT",
    ),
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    (
        "nanofaas.deployment.wakeup.poll-interval",
        "NANOFAAS_DEPLOYMENT_WAKEUP_POLLINTERVAL",
    ),
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    (
        "nanofaas.deployment.wakeup.ready-observation-max-age",
        "NANOFAAS_DEPLOYMENT_WAKEUP_READYOBSERVATIONMAXAGE",
    ),
];

/// Provider inputs accepted only when the managed Kubernetes provider is
/// compiled. The core-only binary keeps rejecting them by name.
#[cfg(feature = "k8s-deployment-provider")]
const PROVIDER_INPUTS: &[(&str, &str)] = &[
    ("nanofaas.k8s.namespace", "NANOFAAS_K8S_NAMESPACE"),
    ("nanofaas.k8s.app-armor", "NANOFAAS_K8S_APPARMOR"),
    (
        "nanofaas.k8s.image-pull-policy",
        "NANOFAAS_K8S_IMAGEPULLPOLICY",
    ),
];

#[cfg(not(feature = "k8s-deployment-provider"))]
const PROVIDER_INPUTS: &[(&str, &str)] = &[];

#[cfg(feature = "container-deployment-provider")]
const CONTAINER_INPUTS: &[(&str, &str)] = &[
    (
        "nanofaas.container-local.runtime-adapter",
        "NANOFAAS_CONTAINERLOCAL_RUNTIMEADAPTER",
    ),
    (
        "nanofaas.container-local.network-name",
        "NANOFAAS_CONTAINERLOCAL_NETWORKNAME",
    ),
    (
        "nanofaas.container-local.bind-host",
        "NANOFAAS_CONTAINERLOCAL_BINDHOST",
    ),
    (
        "nanofaas.container-local.namespace",
        "NANOFAAS_CONTAINERLOCAL_NAMESPACE",
    ),
    (
        "nanofaas.container-local.cpuset",
        "NANOFAAS_CONTAINERLOCAL_CPUSET",
    ),
    (
        "nanofaas.container-local.strict-memory",
        "NANOFAAS_CONTAINERLOCAL_STRICTMEMORY",
    ),
    (
        "nanofaas.container-local.readiness-timeout",
        "NANOFAAS_CONTAINERLOCAL_READINESSTIMEOUT",
    ),
    (
        "nanofaas.container-local.readiness-poll-interval",
        "NANOFAAS_CONTAINERLOCAL_READINESSPOLLINTERVAL",
    ),
];

#[cfg(not(feature = "container-deployment-provider"))]
const CONTAINER_INPUTS: &[(&str, &str)] = &[];

#[cfg(feature = "forecasting")]
const FORECAST_INPUTS: &[(&str, &str)] = &[
    (
        "nanofaas.forecasting.enabled",
        "NANOFAAS_FORECASTING_ENABLED",
    ),
    (
        "nanofaas.forecasting.node-id",
        "NANOFAAS_FORECASTING_NODEID",
    ),
    (
        "nanofaas.forecasting.provider",
        "NANOFAAS_FORECASTING_PROVIDER",
    ),
    ("nanofaas.forecasting.window", "NANOFAAS_FORECASTING_WINDOW"),
    (
        "nanofaas.forecasting.max-age",
        "NANOFAAS_FORECASTING_MAXAGE",
    ),
    ("nanofaas.forecasting.alpha", "NANOFAAS_FORECASTING_ALPHA"),
    (
        "nanofaas.forecasting.max-functions",
        "NANOFAAS_FORECASTING_MAXFUNCTIONS",
    ),
    (
        "nanofaas.forecasting.history",
        "NANOFAAS_FORECASTING_HISTORY",
    ),
    (
        "nanofaas.forecasting.holt.level",
        "NANOFAAS_FORECASTING_HOLT_LEVEL",
    ),
    (
        "nanofaas.forecasting.holt.trend",
        "NANOFAAS_FORECASTING_HOLT_TREND",
    ),
    (
        "nanofaas.forecasting.holt.damping",
        "NANOFAAS_FORECASTING_HOLT_DAMPING",
    ),
    (
        "nanofaas.forecasting.ari.order",
        "NANOFAAS_FORECASTING_ARI_ORDER",
    ),
];

#[cfg(not(feature = "forecasting"))]
const FORECAST_INPUTS: &[(&str, &str)] = &[];

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
const CONTAINERD_INPUTS: &[(&str, &str)] = &[
    (
        "nanofaas.deployment.default-backend",
        "NANOFAAS_DEPLOYMENT_DEFAULTBACKEND",
    ),
    (
        "nanofaas.containerd.socket-path",
        "NANOFAAS_CONTAINERD_SOCKETPATH",
    ),
    (
        "nanofaas.containerd.namespace",
        "NANOFAAS_CONTAINERD_NAMESPACE",
    ),
    (
        "nanofaas.containerd.runtime-binary",
        "NANOFAAS_CONTAINERD_RUNTIMEBINARY",
    ),
    (
        "nanofaas.containerd.network-name",
        "NANOFAAS_CONTAINERD_NETWORKNAME",
    ),
    (
        "nanofaas.containerd.cni-plugin-directory",
        "NANOFAAS_CONTAINERD_CNIPLUGINDIRECTORY",
    ),
    (
        "nanofaas.containerd.cni-config-directory",
        "NANOFAAS_CONTAINERD_CNICONFIGDIRECTORY",
    ),
    (
        "nanofaas.containerd.cni-cache-directory",
        "NANOFAAS_CONTAINERD_CNICACHEDIRECTORY",
    ),
    (
        "nanofaas.containerd.state-directory",
        "NANOFAAS_CONTAINERD_STATEDIRECTORY",
    ),
    (
        "nanofaas.containerd.registry-hosts-directory",
        "NANOFAAS_CONTAINERD_REGISTRYHOSTSDIRECTORY",
    ),
    (
        "nanofaas.containerd.cni-plugin-timeout",
        "NANOFAAS_CONTAINERD_CNIPLUGINTIMEOUT",
    ),
    (
        "nanofaas.containerd.stop-timeout",
        "NANOFAAS_CONTAINERD_STOPTIMEOUT",
    ),
    (
        "nanofaas.containerd.availability-timeout",
        "NANOFAAS_CONTAINERD_AVAILABILITYTIMEOUT",
    ),
    (
        "nanofaas.containerd.readiness-timeout",
        "NANOFAAS_CONTAINERD_READINESSTIMEOUT",
    ),
    (
        "nanofaas.containerd.readiness-poll-interval",
        "NANOFAAS_CONTAINERD_READINESSPOLLINTERVAL",
    ),
    (
        "nanofaas.containerd.systemd-cgroup",
        "NANOFAAS_CONTAINERD_SYSTEMDCGROUP",
    ),
    (
        "nanofaas.containerd.cgroups-path",
        "NANOFAAS_CONTAINERD_CGROUPSPATH",
    ),
    ("nanofaas.containerd.cpuset", "NANOFAAS_CONTAINERD_CPUSET"),
];

#[cfg(not(all(feature = "containerd-backend", target_os = "linux")))]
const CONTAINERD_INPUTS: &[(&str, &str)] = &[];

/// Configuration retained for compatibility with deployments of older releases.
const REMOVED_CALLBACK_INPUTS: &[(&str, &str)] = &[
    ("nanofaas.k8s.callback-url", "NANOFAAS_K8S_CALLBACKURL"),
    (
        "nanofaas.container-local.callback-url",
        "NANOFAAS_CONTAINERLOCAL_CALLBACKURL",
    ),
    (
        "nanofaas.containerd.callback-url",
        "NANOFAAS_CONTAINERD_CALLBACKURL",
    ),
];

fn supported_inputs() -> impl Iterator<Item = (&'static str, &'static str)> {
    SUPPORTED_INPUTS
        .iter()
        .copied()
        .chain(QUEUE_INPUTS.iter().copied())
        .chain(SYNC_INPUTS.iter().copied())
        .chain(CONTROLLER_INPUTS.iter().copied())
        .chain(SCALING_INPUTS.iter().copied())
        .chain(PROVIDER_INPUTS.iter().copied())
        .chain(CONTAINER_INPUTS.iter().copied())
        .chain(CONTAINERD_INPUTS.iter().copied())
        .chain(FORECAST_INPUTS.iter().copied())
}

/// Inventory keys recognized but not implemented in this increment. They fail
/// closed with the property name and the next area that owns them.
struct UnsupportedInput {
    property: &'static str,
    env: &'static str,
    area: &'static str,
}

const UNSUPPORTED_INPUTS: &[UnsupportedInput] = &[
    UnsupportedInput {
        // Java refuses it too: the application already sets `enabled`.
        property: "management.endpoint.prometheus.access",
        env: "MANAGEMENT_ENDPOINT_PROMETHEUS_ACCESS",
        area: "use management.endpoint.prometheus.enabled",
    },
    UnsupportedInput {
        property: "nanofaas.registry.restore-retry-interval",
        env: "NANOFAAS_REGISTRY_RESTORERETRYINTERVAL",
        area: "provider reconciliation (M4)",
    },
    UnsupportedInput {
        property: "nanofaas.scheduler.strategy",
        env: "NANOFAAS_SCHEDULER_STRATEGY",
        area: "scheduler modules (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "nanofaas.admission.profile",
        env: "NANOFAAS_ADMISSION_PROFILE",
        area: "the async-queue module (not built in this binary)",
    },
    UnsupportedInput {
        property: "nanofaas.invocation.async-enabled",
        env: "NANOFAAS_INVOCATION_ASYNCENABLED",
        area: "the async-queue module (not built in this binary)",
    },
    UnsupportedInput {
        property: "nanofaas.invocation.async-enabled",
        env: ASYNC_ENABLED_ENV_ALIAS,
        area: "the async-queue module (not built in this binary)",
    },
    #[cfg(not(all(feature = "containerd-backend", target_os = "linux")))]
    UnsupportedInput {
        property: "nanofaas.deployment.default-backend",
        env: "NANOFAAS_DEPLOYMENT_DEFAULTBACKEND",
        area: "deployment provider modules (M4)",
    },
    #[cfg(not(any(feature = "autoscaler", feature = "k8s-deployment-provider")))]
    UnsupportedInput {
        property: "nanofaas.deployment.wakeup.timeout",
        env: "NANOFAAS_DEPLOYMENT_WAKEUP_TIMEOUT",
        area: "deployment provider modules (M4)",
    },
    #[cfg(not(any(feature = "autoscaler", feature = "k8s-deployment-provider")))]
    UnsupportedInput {
        property: "nanofaas.deployment.wakeup.poll-interval",
        env: "NANOFAAS_DEPLOYMENT_WAKEUP_POLLINTERVAL",
        area: "deployment provider modules (M4)",
    },
    #[cfg(not(any(feature = "autoscaler", feature = "k8s-deployment-provider")))]
    UnsupportedInput {
        property: "nanofaas.deployment.wakeup.ready-observation-max-age",
        env: "NANOFAAS_DEPLOYMENT_WAKEUP_READYOBSERVATIONMAXAGE",
        area: "deployment provider modules (M4)",
    },
    #[cfg(not(feature = "runtime-config"))]
    UnsupportedInput {
        property: "nanofaas.admin.runtime-config.enabled",
        env: "NANOFAAS_ADMIN_RUNTIMECONFIG_ENABLED",
        area: "the runtime-config module (not built in the core-only binary)",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.enabled",
        env: "NANOFAAS_P2P_ENABLED",
        area: "the private p2p-membership-preview feature",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.port",
        env: "NANOFAAS_P2P_PORT",
        area: "the private p2p-membership-preview feature",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.external-host",
        env: "NANOFAAS_P2P_EXTERNALHOST",
        area: "the private p2p-membership-preview feature",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.node-id",
        env: "NANOFAAS_P2P_NODEID",
        area: "the private p2p-membership-preview feature",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.seeds",
        env: "NANOFAAS_P2P_SEEDS",
        area: "the private p2p-membership-preview feature",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.max-neighbors",
        env: "NANOFAAS_P2P_MAXNEIGHBORS",
        area: "the p2p-discovery module",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.max-latency-ms",
        env: "NANOFAAS_P2P_MAXLATENCYMS",
        area: "the p2p-discovery module",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.ping-interval",
        env: "NANOFAAS_P2P_PINGINTERVAL",
        area: "the p2p-discovery module",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.ping-timeout",
        env: "NANOFAAS_P2P_PINGTIMEOUT",
        area: "the p2p-discovery module",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.invocation-uri",
        env: "NANOFAAS_P2P_INVOCATIONURI",
        area: "the private p2p-membership-preview feature",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.state-file",
        env: "NANOFAAS_P2P_STATEFILE",
        area: "the p2p-discovery module",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.state-record",
        env: "NANOFAAS_P2P_STATERECORD",
        area: "the p2p-discovery module",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.admin.enabled",
        env: "NANOFAAS_P2P_ADMIN_ENABLED",
        area: "the p2p-discovery module",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.share-functions",
        env: "NANOFAAS_P2P_SHAREFUNCTIONS",
        area: "the p2p-discovery module (not built in the core-only binary)",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.share-images",
        env: "NANOFAAS_P2P_SHAREIMAGES",
        area: "the p2p-discovery module (not built in the core-only binary)",
    },
    #[cfg(not(feature = "p2p-membership-preview"))]
    UnsupportedInput {
        property: "nanofaas.p2p.share-resources",
        env: "NANOFAAS_P2P_SHARERESOURCES",
        area: "the p2p-discovery module (not built in the core-only binary)",
    },
    #[cfg(not(feature = "ordinary-offload-preview"))]
    UnsupportedInput {
        property: "nanofaas.offload.enabled",
        env: "NANOFAAS_OFFLOAD_ENABLED",
        area: "the private ordinary-offload-preview feature",
    },
    #[cfg(not(feature = "ordinary-offload-preview"))]
    UnsupportedInput {
        property: "nanofaas.offload.pressure-enabled",
        env: "NANOFAAS_OFFLOAD_PRESSUREENABLED",
        area: "the private ordinary-offload-preview feature",
    },
    #[cfg(not(feature = "ordinary-offload-preview"))]
    UnsupportedInput {
        property: "nanofaas.offload.target-url",
        env: "NANOFAAS_OFFLOAD_TARGETURL",
        area: "the private ordinary-offload-preview feature",
    },
    UnsupportedInput {
        property: "nanofaas.k8s.app-armor",
        env: "NANOFAAS_K8S_APPARMOR",
        area: "the k8s-deployment-provider module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "nanofaas.k8s.namespace",
        env: "NANOFAAS_K8S_NAMESPACE",
        area: "the k8s-deployment-provider module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "nanofaas.k8s.image-pull-policy",
        env: "NANOFAAS_K8S_IMAGEPULLPOLICY",
        area: "the k8s-deployment-provider module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "nanofaas.concurrency-control.poll-interval-ms",
        env: "NANOFAAS_CONCURRENCYCONTROL_POLLINTERVALMS",
        area: "the concurrency-control module (not built in this binary)",
    },
    UnsupportedInput {
        property: "nanofaas.concurrency-control.default-target-in-flight-per-pod",
        env: "NANOFAAS_CONCURRENCYCONTROL_DEFAULTTARGETINFLIGHTPERPOD",
        area: "the concurrency-control module (not built in this binary)",
    },
    UnsupportedInput {
        property: "nanofaas.concurrency-control.total-budget",
        env: "NANOFAAS_CONCURRENCYCONTROL_TOTALBUDGET",
        area: "the concurrency-control module (not built in this binary)",
    },
    #[cfg(not(feature = "autoscaler"))]
    UnsupportedInput {
        property: "nanofaas.scaling.poll-interval-ms",
        env: "NANOFAAS_SCALING_POLLINTERVALMS",
        area: "the autoscaler module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "nanofaas.scaling.default-min-replicas",
        env: "NANOFAAS_SCALING_DEFAULTMINREPLICAS",
        area: "the autoscaler module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "nanofaas.scaling.default-max-replicas",
        env: "NANOFAAS_SCALING_DEFAULTMAXREPLICAS",
        area: "the autoscaler module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "sync-queue.enabled",
        env: "SYNCQUEUE_ENABLED",
        area: "the sync-queue module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "sync-queue.admission-enabled",
        env: "SYNCQUEUE_ADMISSIONENABLED",
        area: "the sync-queue module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "sync-queue.max-depth",
        env: "SYNCQUEUE_MAXDEPTH",
        area: "the sync-queue module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "sync-queue.max-estimated-wait",
        env: "SYNCQUEUE_MAXESTIMATEDWAIT",
        area: "the sync-queue module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "sync-queue.max-queue-wait",
        env: "SYNCQUEUE_MAXQUEUEWAIT",
        area: "the sync-queue module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "sync-queue.retry-after-seconds",
        env: "SYNCQUEUE_RETRYAFTERSECONDS",
        area: "the sync-queue module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "sync-queue.throughput-window",
        env: "SYNCQUEUE_THROUGHPUTWINDOW",
        area: "the sync-queue module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "sync-queue.per-function-min-samples",
        env: "SYNCQUEUE_PERFUNCTIONMINSAMPLES",
        area: "the sync-queue module (not built in the core-only binary)",
    },
    UnsupportedInput {
        property: "spring.jackson.deserialization.fail-on-unknown-properties",
        env: "SPRING_JACKSON_DESERIALIZATION_FAILONUNKNOWNPROPERTIES",
        area: "Spring configuration is not read; this build always rejects unknown JSON fields",
    },
    UnsupportedInput {
        property: "spring.autoconfigure.exclude",
        env: "SPRING_AUTOCONFIGURE_EXCLUDE",
        area: "Spring auto-configuration is not emulated",
    },
    UnsupportedInput {
        property: "spring.profiles.active",
        env: "SPRING_PROFILES_ACTIVE",
        area: "Spring profiles are not emulated",
    },
    UnsupportedInput {
        property: "spring.config.location",
        env: "SPRING_CONFIG_LOCATION",
        area: "Spring external configuration locations are not read",
    },
    UnsupportedInput {
        property: "server.ssl.enabled",
        env: "SERVER_SSL_ENABLED",
        area: "server-side TLS is not implemented",
    },
    UnsupportedInput {
        property: "logging.config",
        env: "LOGGING_CONFIG",
        area: "Spring logging configuration is not read",
    },
    UnsupportedInput {
        property: "logging.level",
        env: "LOGGING_LEVEL",
        area: "Spring logging levels are not read",
    },
    UnsupportedInput {
        property: "java.tool.options",
        env: "JAVA_TOOL_OPTIONS",
        area: "JVM options have no Rust equivalent",
    },
    UnsupportedInput {
        property: "jdk.java.options",
        env: "JDK_JAVA_OPTIONS",
        area: "JVM options have no Rust equivalent",
    },
];

/// Process environment, captured once so CLI overrides can suppress a
/// malformed lower-priority value without parsing it.
pub struct Environment {
    entries: Vec<(String, String)>,
}

impl Environment {
    pub fn current() -> Self {
        let entries = std::env::vars_os()
            .map(|(key, value)| {
                (
                    key.to_string_lossy().into_owned(),
                    value.to_string_lossy().into_owned(),
                )
            })
            .collect();
        Self { entries }
    }

    #[cfg(test)]
    fn from_pairs(pairs: &[(&str, &str)]) -> Self {
        Self {
            entries: pairs
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
        }
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
    }

    fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }
}

/// Validated startup inputs. `Config::normalized` and `Config::validate` still
/// run in the startup path, exactly as before this layer existed.
pub struct StartupInputs {
    pub config: Config,
    pub dump_config: bool,
    pub removed_callback_properties: BTreeSet<&'static str>,
}

struct ParseState {
    config: Config,
    dump_config: bool,
    explicit_catalog_path: bool,
    explicit: BTreeSet<&'static str>,
    max_keys: i64,
    max_outcomes: i64,
    max_outcome_bytes: i64,
    http_max_in_memory_mb: i32,
    http_max_idle_ms: i32,
    /// Raw nullable Java `Integer` staging. An empty source binds to `0` here
    /// and the Java constructor normalization runs once in [`finalize`]. This
    /// keeps the pending-capacity derivation dependent on the normalized
    /// physical cap rather than on the order of the inputs.
    http_connect_timeout_ms: i32,
    http_max_connections: i32,
    http_pending_acquire_max_count: i32,
    http_pending_acquire_timeout_ms: i32,
    http_max_life_time_ms: i32,
    http_eviction_interval_ms: i32,
    http_inactive_scan_interval_ms: i32,
    http_pool_inactivity_ms: i32,
    #[cfg(all(feature = "ordinary-offload-preview", not(offload_one_shot)))]
    one_shot_requested: bool,
    #[cfg(queue_runtime)]
    admission_profile: Option<AdmissionProfile>,
    #[cfg(queue_runtime)]
    async_enabled: Option<bool>,
    #[cfg(queue_runtime)]
    initial_strategy: Option<String>,
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    containerd_selected: bool,
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    containerd: crate::config::ContainerdDeploymentOverrides,
}

impl ParseState {
    fn new() -> Self {
        Self {
            config: Config::default(),
            dump_config: false,
            explicit_catalog_path: false,
            explicit: BTreeSet::new(),
            max_keys: 0,
            max_outcomes: DEFAULT_MAX_OUTCOMES,
            max_outcome_bytes: 0,
            http_max_in_memory_mb: DEFAULT_HTTP_MAX_IN_MEMORY_MB,
            http_max_idle_ms: DEFAULT_HTTP_MAX_IDLE_MS,
            http_connect_timeout_ms: 0,
            http_max_connections: 0,
            http_pending_acquire_max_count: 0,
            http_pending_acquire_timeout_ms: 0,
            http_max_life_time_ms: 0,
            http_eviction_interval_ms: 0,
            http_inactive_scan_interval_ms: 0,
            http_pool_inactivity_ms: 0,
            #[cfg(all(feature = "ordinary-offload-preview", not(offload_one_shot)))]
            one_shot_requested: false,
            #[cfg(queue_runtime)]
            admission_profile: None,
            #[cfg(queue_runtime)]
            async_enabled: None,
            #[cfg(queue_runtime)]
            initial_strategy: None,
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            containerd_selected: false,
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            containerd: crate::config::ContainerdDeploymentOverrides::default(),
        }
    }
}

/// Parses command-line arguments and the environment into an effective
/// configuration. Precedence is command line (last occurrence wins, including
/// the pre-existing Rust aliases) over environment over defaults. A malformed
/// environment value for a property the command line set is never parsed.
pub fn parse(args: &[String], environment: &Environment) -> Result<StartupInputs, String> {
    let mut state = ParseState::new();
    let mut removed_callback_properties = BTreeSet::new();
    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];
        let Some(body) = argument.strip_prefix("--") else {
            return if argument.starts_with('-') {
                Err(format!("unsupported option {argument}"))
            } else {
                Err(format!("unexpected argument {argument}"))
            };
        };
        let (name, inline) = match body.split_once('=') {
            Some((name, value)) => (name, Some(value)),
            None => (body, None),
        };
        if let Some((property, _)) = REMOVED_CALLBACK_INPUTS.iter().find(|(key, _)| *key == name) {
            required_value(args, &mut index, inline, name)?;
            removed_callback_properties.insert(*property);
        } else if let Some(meter) = meter_switch(name) {
            let value = required_value(args, &mut index, inline, name)?;
            let enabled = parse_spring_bool(&format!("--{name}"), value)?;
            let switches = &mut state.config.metrics_export.enable;
            switches.insert(meter.to_owned(), enabled);
        } else if let Some(property) = supported_property(name) {
            let value = required_value(args, &mut index, inline, name)?;
            apply_canonical_value(property, value, &format!("--{name}"), &mut state)?;
        } else if let Some(input) = unsupported_property(name) {
            return Err(format!(
                "--{} is not implemented in this build: {}",
                input.property, input.area
            ));
        } else {
            match name {
                "experimental-in-memory" => {
                    reject_inline(argument, inline)?;
                    state.config.experimental_in_memory = true;
                }
                "dump-config" => {
                    reject_inline(argument, inline)?;
                    state.dump_config = true;
                }
                "metrics-profile" => {
                    let value = required_value(args, &mut index, inline, name)?;
                    state.config.metrics_profile = parse_metrics_profile(value)?;
                    state.explicit.insert("nanofaas.metrics.profile");
                }
                "listen" => {
                    let value = required_value(args, &mut index, inline, name)?;
                    state.config.api_listen = parse_socket_address("--listen", value)?;
                    state.explicit.insert("server.port");
                }
                "management-listen" => {
                    let value = required_value(args, &mut index, inline, name)?;
                    state.config.management_listen =
                        parse_socket_address("--management-listen", value)?;
                    state.explicit.insert("management.server.port");
                }
                "max-api-connections" => {
                    let value = required_value(args, &mut index, inline, name)?;
                    state.config.max_connections =
                        parse_positive_usize("--max-api-connections", value)?;
                }
                "retry-max-outstanding" => {
                    let value = required_value(args, &mut index, inline, name)?;
                    state.config.retry_max_outstanding =
                        parse_positive_usize("--retry-max-outstanding", value)?;
                }
                "catalog-path" => {
                    let value = required_value(args, &mut index, inline, name)?;
                    state.config.catalog_path = PathBuf::from(value);
                    state.explicit_catalog_path = true;
                    state.explicit.insert("nanofaas.registry.path");
                }
                "catalog-max-bytes" => {
                    let value = required_value(args, &mut index, inline, name)?;
                    state.config.catalog_max_bytes =
                        parse_positive_usize("--catalog-max-bytes", value)?;
                }
                _ => return Err(format!("unsupported option --{name}")),
            }
        }
        index += 1;
    }

    reject_unsupported_environment(environment)?;
    apply_environment(&mut state, environment)?;
    apply_meter_environment(&mut state, environment)?;
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    finalize_containerd(&mut state, environment)?;
    finalize(&mut state)?;
    removed_callback_properties.extend(
        REMOVED_CALLBACK_INPUTS
            .iter()
            .filter(|(_, env)| environment.get(env).is_some())
            .map(|(property, _)| *property),
    );
    Ok(StartupInputs {
        config: state.config,
        dump_config: state.dump_config,
        removed_callback_properties,
    })
}

fn supported_property(name: &str) -> Option<&'static str> {
    supported_inputs()
        .find(|(property, _)| *property == name)
        .map(|(property, _)| property)
}

/// The meter of `management.metrics.enable.<meter>` or `...enable[<meter>]`.
fn meter_switch(name: &str) -> Option<&str> {
    let rest = name.strip_prefix("management.metrics.enable")?;
    rest.strip_prefix('.')
        .or_else(|| rest.strip_prefix('[')?.strip_suffix(']'))
        .filter(|meter| !meter.is_empty())
}

/// An environment name holds no dots, so Spring reads each underscore as one.
/// Meters with an underscore in their name need the command line, as in Java.
fn apply_meter_environment(
    state: &mut ParseState,
    environment: &Environment,
) -> Result<(), String> {
    for (key, value) in environment.iter() {
        let Some(meter) = key.strip_prefix("MANAGEMENT_METRICS_ENABLE_") else {
            continue;
        };
        let meter = meter.to_ascii_lowercase().replace('_', ".");
        let switches = &mut state.config.metrics_export.enable;
        if !switches.contains_key(&meter) {
            switches.insert(meter, parse_spring_bool(key, value)?);
        }
    }
    Ok(())
}

/// Endpoint ids. One this server lacks can be excluded, but not requested.
fn parse_endpoint_ids(source: &str, value: &str, requested: bool) -> Result<Vec<String>, String> {
    let ids: Vec<String> = value
        .split(',')
        .map(|id| id.trim().to_ascii_lowercase())
        .filter(|id| !id.is_empty())
        .collect();
    match ids
        .iter()
        .find(|id| requested && !matches!(id.as_str(), "*" | "health" | "prometheus"))
    {
        Some(id) => Err(format!(
            "{source}: this server has no {id} endpoint, only health and prometheus"
        )),
        None => Ok(ids),
    }
}

fn unsupported_property(name: &str) -> Option<&'static UnsupportedInput> {
    UNSUPPORTED_INPUTS
        .iter()
        .find(|input| input.property == name)
}

fn required_value<'a>(
    args: &'a [String],
    index: &mut usize,
    inline: Option<&'a str>,
    name: &str,
) -> Result<&'a str, String> {
    if let Some(value) = inline {
        return Ok(value);
    }
    *index += 1;
    args.get(*index)
        .map(String::as_str)
        .ok_or_else(|| format!("--{name} requires a value"))
}

fn reject_inline(argument: &str, inline: Option<&str>) -> Result<(), String> {
    if inline.is_some() {
        return Err(format!("unsupported option {argument}"));
    }
    Ok(())
}

fn apply_canonical_value(
    property: &'static str,
    value: &str,
    source: &str,
    state: &mut ParseState,
) -> Result<(), String> {
    match property {
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        "nanofaas.deployment.default-backend" => {
            if !value.eq_ignore_ascii_case("containerd") {
                return Err(format!("{source} requires containerd in this profile"));
            }
            state.containerd_selected = true;
        }
        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
        property if property.starts_with("nanofaas.containerd.") => {
            apply_containerd(property, value, source, &mut state.containerd)?;
        }
        "server.port" => {
            state.config.api_listen.set_port(parse_port(source, value)?);
        }
        "management.server.port" => {
            state
                .config
                .management_listen
                .set_port(parse_port(source, value)?);
        }
        "nanofaas.registry.path" => {
            state.config.catalog_path = PathBuf::from(value);
            state.explicit_catalog_path = true;
        }
        "nanofaas.metrics.profile" => {
            state.config.metrics_profile = parse_configured_metrics(source, value)?;
        }
        "nanofaas.metrics.keep" => {
            let names = value.split(',').map(str::trim).filter(|it| !it.is_empty());
            state.config.metrics_keep = names.map(str::to_owned).collect();
        }
        "management.endpoints.web.exposure.include" => {
            state.config.metrics_export.exposure_include = parse_endpoint_ids(source, value, true)?;
        }
        "management.endpoints.web.exposure.exclude" => {
            state.config.metrics_export.exposure_exclude =
                parse_endpoint_ids(source, value, false)?;
        }
        "management.endpoint.prometheus.enabled" => {
            state.config.metrics_export.prometheus_enabled = parse_spring_bool(source, value)?;
        }
        "management.prometheus.metrics.export.enabled" => {
            state.config.metrics_export.export_enabled = parse_spring_bool(source, value)?;
        }
        "nanofaas.log.format" => {
            state.config.logging.format = match value {
                "text" => LogFormat::Text,
                "json" => LogFormat::Json,
                _ => return Err(format!("{source} must be text or json")),
            };
        }
        "nanofaas.queue-observation" => {
            state.config.logging.queue_observation = parse_spring_bool(source, value)?;
        }
        "nanofaas.log.level" => {
            state.config.logging.level = match value.to_ascii_uppercase().as_str() {
                "ALL" | "TRACE" => LogLevel::Trace,
                "DEBUG" => LogLevel::Debug,
                "INFO" => LogLevel::Info,
                "WARN" => LogLevel::Warn,
                "ERROR" => LogLevel::Error,
                "FATAL" => LogLevel::Fatal,
                "OFF" => LogLevel::Off,
                _ => return Err(format!("{source} must be a recognized log level")),
            };
        }
        "nanofaas.log.service" => {
            if !java_is_blank(value) {
                state.config.logging.service = value.to_string();
            }
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.enabled" => {
            state.config.p2p_membership.enabled = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.ping-interval" => {
            state.config.p2p_membership.ping_interval =
                parse_positive_duration(source, value, crate::config::DEFAULT_P2P_PING_INTERVAL)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.ping-timeout" => {
            state.config.p2p_membership.ping_timeout =
                parse_positive_duration(source, value, crate::config::DEFAULT_P2P_PING_TIMEOUT)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.port" => {
            state.config.p2p_membership.port = parse_port(source, value)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.external-host" => {
            state.config.p2p_membership.external_host =
                (!java_is_blank(value)).then(|| value.trim().to_owned());
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.node-id" => {
            state.config.p2p_membership.node_id = (!java_is_blank(value)).then(|| value.to_owned());
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.seeds" => {
            state.config.p2p_membership.seeds = value
                .split(',')
                .map(str::trim)
                .filter(|seed| !seed.is_empty())
                .map(str::to_owned)
                .collect();
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.max-neighbors" => {
            state.config.p2p_membership.max_neighbors = parse_p2p_max_neighbors(source, value)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.max-latency-ms" => {
            state.config.p2p_membership.max_latency_ms = parse_p2p_max_latency(source, value)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.invocation-uri" => {
            if java_is_blank(value) {
                state.config.p2p_membership.invocation_uri = None;
            } else if crate::p2p_endpoint::valid_invocation_uri(value) {
                state.config.p2p_membership.invocation_uri = Some(value.to_owned());
            } else {
                return Err(format!(
                    "{source} requires an explicit HTTP or HTTPS invocation URI"
                ));
            }
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.state-file" => {
            state.config.p2p_membership.state_file =
                (!java_is_blank(value)).then(|| PathBuf::from(value));
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.state-record" => {
            state.config.p2p_membership.state_record =
                (!java_is_blank(value)).then(|| value.to_owned());
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.admin.enabled" => {
            state.config.p2p_membership.admin_enabled = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.share-functions" => {
            state.config.p2p_membership.share_functions = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.share-images" => {
            state.config.p2p_membership.share_images = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "p2p-membership-preview")]
        "nanofaas.p2p.share-resources" => {
            state.config.p2p_membership.share_resources = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "runtime-config")]
        "nanofaas.admin.runtime-config.enabled" => {
            state.config.runtime_config_enabled = value.eq_ignore_ascii_case("true");
        }
        #[cfg(feature = "forecasting")]
        property if property.starts_with("nanofaas.forecasting.") => {
            apply_forecasting(property, value, source, &mut state.config.forecasting)?;
        }
        #[cfg(feature = "ordinary-offload-preview")]
        "nanofaas.offload.enabled" | "nanofaas.offload.pressure-enabled" => {
            // A blank Spring Boolean binds null and uses the Java default.
            let enabled = value
                .trim_matches(|character: char| character <= '\u{0020}')
                .is_empty()
                || parse_spring_bool(source, value)?;
            if property == "nanofaas.offload.enabled" {
                state.config.ordinary_offload.enabled = enabled;
            } else {
                state.config.ordinary_offload.pressure_enabled = enabled;
            }
        }
        #[cfg(feature = "ordinary-offload-preview")]
        "nanofaas.offload.target-url" => {
            state.config.ordinary_offload.target_url =
                (!java_is_blank(value)).then(|| value.to_owned());
        }
        #[cfg(all(feature = "ordinary-offload-preview", not(offload_one_shot)))]
        "nanofaas.offload.one-shot.enabled" => {
            state.one_shot_requested = parse_spring_bool(source, value)?;
        }
        #[cfg(offload_one_shot)]
        property if property.starts_with("nanofaas.offload.one-shot.") => {
            let settings = &mut state.config.offload_one_shot;
            match property {
                "nanofaas.offload.one-shot.enabled" => {
                    settings.enabled = parse_spring_bool(source, value)?;
                }
                "nanofaas.offload.one-shot.peer-timeout" => {
                    settings.peer_timeout = parse_positive_duration(source, value, Duration::ZERO)?;
                }
                "nanofaas.offload.one-shot.preparation-budget" => {
                    settings.preparation_budget =
                        parse_positive_duration(source, value, Duration::ZERO)?;
                }
                "nanofaas.offload.one-shot.drain-grace" => {
                    settings.drain_grace = parse_nonnegative_duration(source, value)?
                        .unwrap_or(Duration::from_secs(30));
                }
                "nanofaas.offload.one-shot.clock-threshold" => {
                    settings.clock_threshold = parse_nonnegative_duration(source, value)?;
                }
                "nanofaas.offload.one-shot.clock-max-age" => {
                    settings.clock_max_age =
                        parse_positive_duration(source, value, Duration::ZERO)?;
                }
                _ => unreachable!("only canonical, supported properties reach this arm"),
            }
        }
        "nanofaas.rate.max-per-second" => {
            // Java `RateLimiter.maxPerSecond` is a primitive `int` with no
            // constructor validation: zero and negative values are accepted
            // and refuse invocations at admission time. They are not
            // positive-capacity limits and must not fail startup.
            state.config.rate_max_per_second = parse_int(source, value)?;
        }
        "nanofaas.defaults.timeout-ms" => {
            // Java `FunctionDefaults` fields are primitive `int`s. The shared
            // Spring converter accepts signed decimal/hexadecimal forms; D13
            // bounds are enforced by `Config::validate` with the property name.
            state.config.function_defaults.timeout_ms = parse_int(source, value)?;
        }
        "nanofaas.defaults.concurrency" => {
            state.config.function_defaults.concurrency = parse_int(source, value)?;
        }
        "nanofaas.defaults.queue-size" => {
            state.config.function_defaults.queue_size = parse_int(source, value)?;
        }
        "nanofaas.defaults.max-retries" => {
            state.config.function_defaults.max_retries = parse_int(source, value)?;
        }
        "nanofaas.execution-store.max-keys" => {
            state.max_keys = parse_long(source, value)?;
        }
        "nanofaas.execution-store.max-outcomes" => {
            state.max_outcomes = parse_long(source, value)?;
        }
        "nanofaas.execution-store.max-outcome-bytes" => {
            state.max_outcome_bytes = parse_long(source, value)?;
        }
        "nanofaas.invocation-capacity.ingress-body-bytes" => {
            state.config.ingress_body_bytes = parse_usize_from_long(source, value)?;
        }
        "nanofaas.invocation-capacity.executions-global" => {
            state.config.executions_global = parse_usize_from_long(source, value)?;
        }
        "nanofaas.invocation-capacity.executions-per-function" => {
            state.config.executions_per_function = parse_usize_from_long(source, value)?;
        }
        "nanofaas.invocation-capacity.canonical-input-bytes-global" => {
            state.config.input_bytes_global = parse_usize_from_long(source, value)?;
        }
        "nanofaas.invocation-capacity.canonical-input-bytes-per-function" => {
            state.config.input_bytes_per_function = parse_usize_from_long(source, value)?;
        }
        "nanofaas.invocation-capacity.waiters-global" => {
            state.config.waiters_global = parse_usize_from_long(source, value)?;
        }
        "nanofaas.invocation-capacity.waiters-per-function" => {
            state.config.waiters_per_function = parse_usize_from_long(source, value)?;
        }
        "nanofaas.invocation-capacity.max-input-references" => {
            // Java `InvocationCapacityProperties.maxInputReferences` is a
            // primitive positive `int`; zero/negative fail `validate()`.
            state.config.max_input_references = parse_usize_from_int(source, value)?;
        }
        "nanofaas.invocation-capacity.retained-input-max-depth" => {
            state.config.retained_input_max_depth = parse_usize_from_int(source, value)?;
        }
        "nanofaas.invocation-capacity.retained-input-max-container-entries" => {
            state.config.retained_input_max_entries = parse_usize_from_int(source, value)?;
        }
        "nanofaas.invocation-capacity.retained-input-max-visited-nodes" => {
            state.config.retained_input_max_nodes = parse_usize_from_int(source, value)?;
        }
        "nanofaas.invocation-capacity.retained-input-max-bytes-per-execution" => {
            state.config.retained_input_max_bytes = parse_usize_from_long(source, value)?;
        }
        "nanofaas.http-client.max-in-memory-size-mb" => {
            state.http_max_in_memory_mb =
                parse_nullable_int(source, value, DEFAULT_HTTP_MAX_IN_MEMORY_MB)?;
        }
        "nanofaas.http-client.max-idle-time-ms" => {
            state.http_max_idle_ms = parse_nullable_int(source, value, DEFAULT_HTTP_MAX_IDLE_MS)?;
        }
        // The eight pool fields are nullable Java `Integer`s. Empty binds to
        // `null` (staged as 0); the constructor normalization and the derived
        // pending capacity run in `finalize`.
        "nanofaas.http-client.connect-timeout-ms" => {
            state.http_connect_timeout_ms = parse_nullable_int(source, value, 0)?;
        }
        "nanofaas.http-client.max-connections" => {
            state.http_max_connections = parse_nullable_int(source, value, 0)?;
        }
        "nanofaas.http-client.pending-acquire-max-count" => {
            state.http_pending_acquire_max_count = parse_nullable_int(source, value, 0)?;
        }
        "nanofaas.http-client.pending-acquire-timeout-ms" => {
            state.http_pending_acquire_timeout_ms = parse_nullable_int(source, value, 0)?;
        }
        "nanofaas.http-client.max-life-time-ms" => {
            state.http_max_life_time_ms = parse_nullable_int(source, value, 0)?;
        }
        "nanofaas.http-client.eviction-interval-ms" => {
            state.http_eviction_interval_ms = parse_nullable_int(source, value, 0)?;
        }
        "nanofaas.http-client.inactive-pool-dispose-interval-ms" => {
            state.http_inactive_scan_interval_ms = parse_nullable_int(source, value, 0)?;
        }
        "nanofaas.http-client.pool-inactivity-ms" => {
            state.http_pool_inactivity_ms = parse_nullable_int(source, value, 0)?;
        }
        "nanofaas.execution-store.ttl" => {
            state.config.ttl = parse_store_duration(source, value, DEFAULT_TTL)?;
        }
        "nanofaas.execution-store.sync-ttl" => {
            state.config.sync_outcome_ttl =
                parse_store_duration(source, value, DEFAULT_SYNC_OUTCOME_TTL)?;
        }
        "nanofaas.execution-store.max-lifetime" => {
            state.config.max_lifetime = parse_store_duration(source, value, DEFAULT_MAX_LIFETIME)?;
        }
        "nanofaas.retry.initial-backoff" => {
            state.config.retry_initial_backoff =
                parse_positive_duration(source, value, DEFAULT_RETRY_INITIAL_BACKOFF)?;
        }
        "nanofaas.retry.max-backoff" => {
            state.config.retry_max_backoff =
                parse_positive_duration(source, value, DEFAULT_RETRY_MAX_BACKOFF)?;
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        "nanofaas.registry.restore-retry-interval" => {
            state.config.restore_retry_interval = parse_positive_duration(
                source,
                value,
                crate::config::DEFAULT_RESTORE_RETRY_INTERVAL,
            )?;
        }
        #[cfg(feature = "k8s-deployment-provider")]
        "nanofaas.k8s.namespace" => {
            // Java preserves the raw configured value; a blank value falls
            // through to POD_NAMESPACE in the provider namespace resolution.
            state.config.k8s_namespace = Some(value.to_string());
        }
        #[cfg(feature = "k8s-deployment-provider")]
        "nanofaas.k8s.app-armor" => {
            state.config.k8s_app_armor = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "k8s-deployment-provider")]
        "nanofaas.k8s.image-pull-policy" => {
            state.config.k8s_image_pull_policy = Some(value.to_string());
        }
        #[cfg(feature = "container-deployment-provider")]
        "nanofaas.container-local.runtime-adapter" => {
            let adapter = if java_is_blank(value) {
                "docker"
            } else {
                value
            };
            state.config.container_local.runtime_adapter = adapter.to_owned();
        }
        #[cfg(feature = "container-deployment-provider")]
        "nanofaas.container-local.network-name" => {
            state.config.container_local.network_name =
                (!java_is_blank(value)).then(|| value.to_owned());
        }
        #[cfg(feature = "container-deployment-provider")]
        "nanofaas.container-local.bind-host" => {
            state.config.container_local.bind_host = if java_is_blank(value) {
                "127.0.0.1".to_owned()
            } else {
                value.to_owned()
            };
        }
        #[cfg(feature = "container-deployment-provider")]
        "nanofaas.container-local.namespace" => {
            state.config.container_local.namespace = Some(value.to_owned());
        }
        #[cfg(feature = "container-deployment-provider")]
        "nanofaas.container-local.cpuset" => {
            state.config.container_local.cpuset = (!java_is_blank(value)).then(|| value.to_owned());
        }
        #[cfg(feature = "container-deployment-provider")]
        "nanofaas.container-local.strict-memory" => {
            state.config.container_local.strict_memory = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "container-deployment-provider")]
        "nanofaas.container-local.readiness-timeout" => {
            state.config.container_local.readiness_timeout = parse_positive_duration(
                source,
                value,
                crate::config::DEFAULT_CONTAINER_READINESS_TIMEOUT,
            )?;
        }
        #[cfg(feature = "container-deployment-provider")]
        "nanofaas.container-local.readiness-poll-interval" => {
            state.config.container_local.readiness_poll_interval = parse_positive_duration(
                source,
                value,
                crate::config::DEFAULT_CONTAINER_READINESS_POLL_INTERVAL,
            )?;
        }
        #[cfg(feature = "concurrency-control")]
        "nanofaas.concurrency-control.poll-interval-ms" => {
            state.config.concurrency_control_poll_interval_ms = parse_controller_poll_interval(
                source,
                value,
                DEFAULT_CONCURRENCY_CONTROL_POLL_INTERVAL_MS,
            )?;
        }
        #[cfg(feature = "autoscaler")]
        "nanofaas.scaling.poll-interval-ms" => {
            let millis = parse_controller_poll_interval(
                source,
                value,
                crate::config::DEFAULT_AUTOSCALER_POLL_INTERVAL_MS,
            )?;
            state.config.autoscaler_poll_interval = crate::config::controller_poll_duration(millis);
        }
        #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
        "nanofaas.deployment.wakeup.timeout" => {
            state.config.deployment_wake_up_timeout = parse_positive_duration(
                source,
                value,
                crate::config::DEFAULT_DEPLOYMENT_WAKE_UP_TIMEOUT,
            )?;
        }
        #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
        "nanofaas.deployment.wakeup.poll-interval" => {
            state.config.deployment_wake_up_poll_interval = parse_positive_duration(
                source,
                value,
                crate::config::DEFAULT_DEPLOYMENT_WAKE_UP_POLL_INTERVAL,
            )?;
        }
        #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
        "nanofaas.deployment.wakeup.ready-observation-max-age" => {
            state.config.deployment_ready_observation_max_age = parse_positive_duration(
                source,
                value,
                crate::config::DEFAULT_READY_OBSERVATION_MAX_AGE,
            )?;
        }
        #[cfg(feature = "concurrency-control")]
        "nanofaas.concurrency-control.default-target-in-flight-per-pod" => {
            state
                .config
                .concurrency_control_default_target_in_flight_per_pod =
                parse_controller_override(source, value)?
                    .unwrap_or(DEFAULT_CONCURRENCY_CONTROL_DEFAULT_TARGET);
        }
        #[cfg(feature = "concurrency-control")]
        "nanofaas.concurrency-control.total-budget" => {
            state.config.concurrency_control_total_budget =
                parse_controller_override(source, value)?
                    .unwrap_or_else(default_concurrency_control_total_budget);
        }
        #[cfg(queue_runtime)]
        "nanofaas.admission.profile" => {
            state.admission_profile = parse_admission_profile(source, value)?;
        }
        #[cfg(queue_runtime)]
        "nanofaas.invocation.async-enabled" => {
            state.async_enabled = parse_async_enabled(value);
        }
        #[cfg(queue_runtime)]
        "nanofaas.scheduler.strategy" => {
            state.initial_strategy = parse_initial_strategy(value);
        }
        // The sync settings apply directly to `Config.sync_queue`; its
        // defaults are already installed and `explicit` enforces CLI-over-env
        // precedence for these keys like every other canonical property.
        #[cfg(feature = "sync-queue")]
        "sync-queue.enabled" => {
            state.config.sync_queue.enabled = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "sync-queue")]
        "sync-queue.admission-enabled" => {
            state.config.sync_queue.admission_enabled = parse_spring_bool(source, value)?;
        }
        #[cfg(feature = "sync-queue")]
        "sync-queue.max-depth" => {
            state.config.sync_queue.max_depth = parse_sync_int(source, value)?;
        }
        #[cfg(feature = "sync-queue")]
        "sync-queue.retry-after-seconds" => {
            state.config.sync_queue.retry_after_seconds = parse_sync_int(source, value)?;
        }
        #[cfg(feature = "sync-queue")]
        "sync-queue.per-function-min-samples" => {
            state.config.sync_queue.per_function_min_samples = parse_sync_int(source, value)?;
        }
        #[cfg(feature = "sync-queue")]
        "sync-queue.max-estimated-wait" => {
            state.config.sync_queue.max_estimated_wait_nanos =
                parse_sync_duration(source, property, value)?;
        }
        #[cfg(feature = "sync-queue")]
        "sync-queue.max-queue-wait" => {
            state.config.sync_queue.max_queue_wait_nanos =
                parse_sync_duration(source, property, value)?;
        }
        #[cfg(feature = "sync-queue")]
        "sync-queue.throughput-window" => {
            state.config.sync_queue.throughput_window_nanos =
                parse_sync_duration(source, property, value)?;
        }
        _ => {
            return Err(format!(
                "internal error: unrecognized supported property {property}"
            ));
        }
    }
    state.explicit.insert(property);
    Ok(())
}

#[cfg(feature = "forecasting")]
fn apply_forecasting(
    property: &str,
    value: &str,
    source: &str,
    config: &mut crate::config::ForecastingConfig,
) -> Result<(), String> {
    use crate::config::{ForecastProvider, ForecastingConfig};
    let defaults = ForecastingConfig::default();
    let number = |default| {
        if value.is_empty() {
            Ok(default)
        } else {
            value
                .trim()
                .parse::<f64>()
                .map_err(|_| format!("{source} requires a number"))
        }
    };
    let count = |default| {
        if value.is_empty() {
            Ok(default)
        } else {
            usize::try_from(parse_int(source, value)?)
                .map_err(|_| format!("{source} requires a nonnegative integer"))
        }
    };
    match property {
        "nanofaas.forecasting.enabled" => config.enabled = value.eq_ignore_ascii_case("true"),
        "nanofaas.forecasting.node-id" => config.node_id = value.to_owned(),
        "nanofaas.forecasting.provider" => {
            config.provider = match value.trim().to_ascii_lowercase().as_str() {
                "" | "ewma" => ForecastProvider::Ewma,
                "oracle" => ForecastProvider::Oracle,
                "holt" => ForecastProvider::Holt,
                "ari" => ForecastProvider::Ari,
                #[cfg(feature = "forecasting-wasm")]
                "holt_wasm" | "holt-wasm" => ForecastProvider::HoltWasm,
                #[cfg(not(feature = "forecasting-wasm"))]
                "holt_wasm" | "holt-wasm" => {
                    return Err(format!("{source} requires forecasting-wasm"));
                }
                _ => return Err(format!("{source} requires ewma, oracle, holt or ari")),
            };
        }
        "nanofaas.forecasting.window" => {
            config.window = parse_positive_duration(source, value, Duration::ZERO)?
        }
        "nanofaas.forecasting.max-age" => {
            config.max_age = parse_positive_duration(source, value, Duration::ZERO)?
        }
        "nanofaas.forecasting.alpha" => config.alpha = number(defaults.alpha)?,
        "nanofaas.forecasting.max-functions" => {
            config.max_functions = count(defaults.max_functions)?
        }
        "nanofaas.forecasting.history" => config.history = count(defaults.history)?,
        "nanofaas.forecasting.holt.level" => config.holt_level = number(defaults.holt_level)?,
        "nanofaas.forecasting.holt.trend" => config.holt_trend = number(defaults.holt_trend)?,
        "nanofaas.forecasting.holt.damping" => config.holt_damping = number(defaults.holt_damping)?,
        "nanofaas.forecasting.ari.order" => config.ari_order = count(defaults.ari_order)?,
        _ => return Err(format!("unrecognized forecasting property {property}")),
    }
    Ok(())
}

/// Spring Boot `StringToBooleanConverter` grammar used by the sync Binder:
/// `trim()` (Java chars <= U+0020), then a case-insensitive `true/on/yes/1` or
/// `false/off/no/0`. Empty and unknown text fail binding.
fn parse_spring_bool(source: &str, value: &str) -> Result<bool, String> {
    let trimmed = value.trim_matches(|character: char| character <= '\u{0020}');
    let lowered = trimmed.to_ascii_lowercase();
    match lowered.as_str() {
        "true" | "on" | "yes" | "1" => Ok(true),
        "false" | "off" | "no" | "0" => Ok(false),
        _ => Err(format!("{source} is not a valid boolean value")),
    }
}

/// Spring `Integer` binding for a primitive `int`: empty/whitespace-only fails,
/// signed decimal and hexadecimal forms use the shared converter.
#[cfg(feature = "sync-queue")]
fn parse_sync_int(source: &str, value: &str) -> Result<i32, String> {
    match spring_integer(value) {
        Ok(Some(parsed)) => Ok(parsed),
        Ok(None) | Err(()) => Err(format!("{source} is not a valid integer value")),
    }
}

/// Spring `Duration` binding: empty binds `null` and fails the record's
/// `@NotNull` constraint; every parsed signed value, including zero and
/// negative, is valid. No positivity validation is added.
#[cfg(feature = "sync-queue")]
fn parse_sync_duration(source: &str, property: &str, value: &str) -> Result<i128, String> {
    match parse_boot_duration(value) {
        Ok(ParsedDuration::Nanos(nanos)) => Ok(nanos),
        Ok(ParsedDuration::Absent) => Err(format!("{source} must not be null ({property})")),
        Err(()) => Err(format!("{source} is not a valid duration value")),
    }
}

#[cfg(queue_runtime)]
fn parse_admission_profile(source: &str, value: &str) -> Result<Option<AdmissionProfile>, String> {
    // Java `SchedulerConfiguration.admissionProfile`: a blank value inherits the
    // strategy-derived default; otherwise trim (chars <= U+0020), uppercase with
    // Locale.ROOT, replace '-' with '_', and require an enum value.
    if java_is_blank(value) {
        return Ok(None);
    }
    let trimmed = value.trim_matches(|character: char| character <= '\u{0020}');
    let normalized = trimmed.to_uppercase().replace('-', "_");
    match normalized.as_str() {
        "FUNCTION_QUEUE" => Ok(Some(AdmissionProfile::FunctionQueue)),
        "SYNC_QUEUE" => Ok(Some(AdmissionProfile::SyncQueue)),
        "DIRECT" => Ok(Some(AdmissionProfile::Direct)),
        _ => Err(format!(
            "{source} requires FUNCTION_QUEUE, SYNC_QUEUE or DIRECT, got {value}"
        )),
    }
}

#[cfg(queue_runtime)]
fn parse_async_enabled(value: &str) -> Option<bool> {
    // Java `Boolean.parseBoolean(explicit.trim())`: case-insensitive "true" is
    // the only true value; every other nonblank value is false, not an error.
    if java_is_blank(value) {
        return None;
    }
    Some(
        value
            .trim_matches(|character: char| character <= '\u{0020}')
            .eq_ignore_ascii_case("true"),
    )
}

#[cfg(queue_runtime)]
fn parse_initial_strategy(value: &str) -> Option<String> {
    // Java returns the explicit nonblank strategy untrimmed; StrategyRegistry
    // validates availability separately.
    if java_is_blank(value) {
        None
    } else {
        Some(value.to_string())
    }
}

/// Spring `Long` binding for the nullable `pollIntervalMs`: empty binds null;
/// whitespace-only fails; a positive value is used, otherwise 5000. Full
/// Long.MAX_VALUE remains valid and is not narrowed here.
#[cfg(any(feature = "autoscaler", feature = "concurrency-control"))]
fn parse_controller_poll_interval(source: &str, value: &str, default: u64) -> Result<u64, String> {
    match spring_long(value) {
        Ok(Some(parsed)) if parsed > 0 => Ok(parsed as u64),
        Ok(_) => Ok(default),
        Err(()) => Err(format!("{source} is not a valid integer value")),
    }
}

/// Spring Integer binding for nullable controller settings. Only a
/// positive override replaces the default. Whitespace-only values fail.
#[cfg(feature = "concurrency-control")]
fn parse_controller_override(source: &str, value: &str) -> Result<Option<i32>, String> {
    spring_integer(value)
        .map(|parsed| parsed.filter(|&number| number > 0))
        .map_err(|()| format!("{source} is not a valid integer value"))
}

fn apply_environment(state: &mut ParseState, environment: &Environment) -> Result<(), String> {
    apply_catalog_path(state, environment)?;
    for (property, env_name) in supported_inputs() {
        if property == "nanofaas.registry.path" || state.explicit.contains(property) {
            continue;
        }
        if let Some(value) = environment.get(env_name) {
            apply_canonical_value(property, value, env_name, state)?;
        }
    }
    // Java `NANOFAAS_INVOCATION_ASYNCENABLED` is the canonical environment
    // spelling; the hyphenated `..._ASYNC_ENABLED` is accepted as an alias, with
    // the canonical spelling winning when both are present. A command-line
    // value, including a blank one, keeps its precedence.
    #[cfg(queue_runtime)]
    if !state.explicit.contains("nanofaas.invocation.async-enabled")
        && environment
            .get("NANOFAAS_INVOCATION_ASYNCENABLED")
            .is_none()
        && let Some(value) = environment.get(ASYNC_ENABLED_ENV_ALIAS)
    {
        apply_canonical_value(
            "nanofaas.invocation.async-enabled",
            value,
            ASYNC_ENABLED_ENV_ALIAS,
            state,
        )?;
    }
    Ok(())
}

fn apply_catalog_path(state: &mut ParseState, environment: &Environment) -> Result<(), String> {
    let environment_path = environment.get("NANOFAAS_REGISTRY_PATH");
    let explicit = state.explicit_catalog_path || environment_path.is_some();
    if state.config.experimental_in_memory && explicit {
        return Err(
            "--experimental-in-memory is volatile and cannot be combined with an explicit catalog path (--catalog-path, --nanofaas.registry.path or NANOFAAS_REGISTRY_PATH)"
                .to_string(),
        );
    }
    if !state.explicit_catalog_path
        && let Some(path) = environment_path
    {
        state.config.catalog_path = PathBuf::from(path);
        state.explicit.insert("nanofaas.registry.path");
    }
    Ok(())
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
fn apply_containerd(
    property: &str,
    value: &str,
    source: &str,
    config: &mut crate::config::ContainerdDeploymentOverrides,
) -> Result<(), String> {
    use crate::config::{
        DEFAULT_CONTAINERD_AVAILABILITY_TIMEOUT, DEFAULT_CONTAINERD_CNI_PLUGIN_TIMEOUT,
        DEFAULT_CONTAINERD_READINESS_POLL_INTERVAL, DEFAULT_CONTAINERD_READINESS_TIMEOUT,
        DEFAULT_CONTAINERD_STOP_TIMEOUT,
    };
    let text = (!crate::java_text::java_is_blank(value)).then_some(value);
    match property {
        "nanofaas.containerd.socket-path" => config.socket_path = text.map(PathBuf::from),
        "nanofaas.containerd.namespace" => config.namespace = text.map(str::to_owned),
        "nanofaas.containerd.runtime-binary" => config.runtime_binary = text.map(str::to_owned),
        "nanofaas.containerd.network-name" => config.network_name = text.map(str::to_owned),
        "nanofaas.containerd.cni-plugin-directory" => {
            config.cni_plugin_directory = text.map(PathBuf::from)
        }
        "nanofaas.containerd.cni-config-directory" => {
            config.cni_config_directory = text.map(PathBuf::from)
        }
        "nanofaas.containerd.cni-cache-directory" => {
            config.cni_cache_directory = text.map(PathBuf::from)
        }
        "nanofaas.containerd.state-directory" => config.state_directory = text.map(PathBuf::from),
        "nanofaas.containerd.registry-hosts-directory" => {
            config.registry_hosts_directory = text.map(PathBuf::from)
        }
        "nanofaas.containerd.cni-plugin-timeout" => {
            config.cni_plugin_timeout = Some(parse_positive_duration(
                source,
                value,
                DEFAULT_CONTAINERD_CNI_PLUGIN_TIMEOUT,
            )?)
        }
        "nanofaas.containerd.stop-timeout" => {
            config.stop_timeout = Some(parse_positive_duration(
                source,
                value,
                DEFAULT_CONTAINERD_STOP_TIMEOUT,
            )?)
        }
        "nanofaas.containerd.availability-timeout" => {
            config.availability_timeout = Some(parse_positive_duration(
                source,
                value,
                DEFAULT_CONTAINERD_AVAILABILITY_TIMEOUT,
            )?)
        }
        "nanofaas.containerd.readiness-timeout" => {
            config.readiness_timeout = Some(parse_positive_duration(
                source,
                value,
                DEFAULT_CONTAINERD_READINESS_TIMEOUT,
            )?)
        }
        "nanofaas.containerd.readiness-poll-interval" => {
            config.readiness_poll_interval = Some(parse_positive_duration(
                source,
                value,
                DEFAULT_CONTAINERD_READINESS_POLL_INTERVAL,
            )?)
        }
        "nanofaas.containerd.systemd-cgroup" => {
            config.systemd_cgroup = text
                .map(|value| parse_spring_bool(source, value))
                .transpose()?
        }
        "nanofaas.containerd.cgroups-path" => config.cgroups_path = text.map(str::to_owned),
        "nanofaas.containerd.cpuset" => config.cpuset = text.map(str::to_owned),
        _ => return Err(format!("unrecognized containerd property {property}")),
    }
    Ok(())
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
fn finalize_containerd(state: &mut ParseState, environment: &Environment) -> Result<(), String> {
    if state.containerd_selected {
        state.config.containerd = Some(
            std::mem::take(&mut state.containerd)
                .resolve(environment.get("XDG_RUNTIME_DIR"), environment.get("HOME"))
                .map_err(|error| error.to_string())?,
        );
    } else if let Some(property) = state
        .explicit
        .iter()
        .find(|property| property.starts_with("nanofaas.containerd."))
    {
        return Err(format!(
            "{property} requires nanofaas.deployment.default-backend=containerd"
        ));
    }
    Ok(())
}

fn finalize(state: &mut ParseState) -> Result<(), String> {
    #[cfg(all(feature = "ordinary-offload-preview", not(offload_one_shot)))]
    if state.one_shot_requested {
        return Err(
            "nanofaas.offload.one-shot.enabled: one-shot requires the runtime to be built".into(),
        );
    }
    #[cfg(queue_runtime)]
    {
        state.config.admission_profile = state.admission_profile.unwrap_or_default();
        state.config.async_enabled = state
            .async_enabled
            .unwrap_or(state.config.admission_profile == AdmissionProfile::FunctionQueue);
        state.config.initial_strategy = state
            .initial_strategy
            .take()
            .unwrap_or_else(default_initial_strategy);
    }
    state.config.max_keys = normalize_max_keys(state.max_keys)?;
    state.config.outcome_bytes = derive_outcome_bytes(state.max_outcomes, state.max_outcome_bytes)?;
    state.config.max_response_body_bytes = http_in_memory_bytes(state.http_max_in_memory_mb)?;
    state.config.http_pool_idle_timeout_ms = http_max_idle_ms(state.http_max_idle_ms);
    // Java `HttpClientProperties` normalizes the physical cap first, then
    // derives the pending fallback from that normalized value. The derivation
    // uses signed `int` arithmetic, so a cap above 1073741823 wraps to a
    // negative queue size that the Reactor builder rejects; fail startup
    // instead of silently accepting it. An explicit positive pending count
    // bypasses the fallback arithmetic.
    let normalized_max_connections = http_positive_int(
        state.http_max_connections,
        DEFAULT_HTTP_POOL_MAX_CONNECTIONS as i32,
    );
    state.config.http_pool_max_connections = usize::try_from(normalized_max_connections)
        .expect("normalized HTTP physical cap is positive");
    state.config.http_pool_pending_acquire_max_count = derive_pending_capacity(
        state.http_pending_acquire_max_count,
        normalized_max_connections,
    )?;
    state.config.http_pool_connect_timeout_ms = http_positive_ms(
        state.http_connect_timeout_ms,
        DEFAULT_HTTP_POOL_CONNECT_TIMEOUT_MS as i32,
    );
    state.config.http_pool_pending_acquire_timeout_ms = http_positive_ms(
        state.http_pending_acquire_timeout_ms,
        DEFAULT_HTTP_POOL_PENDING_ACQUIRE_TIMEOUT_MS as i32,
    );
    // `nonNegativeOr`: a negative lifetime normalizes to zero (disabled);
    // zero stays zero.
    state.config.http_pool_max_life_time_ms =
        u64::try_from(state.http_max_life_time_ms.max(0)).expect("nonnegative lifetime");
    state.config.http_pool_eviction_interval_ms = http_positive_ms(
        state.http_eviction_interval_ms,
        DEFAULT_HTTP_POOL_EVICTION_INTERVAL_MS as i32,
    );
    state.config.http_pool_inactive_scan_interval_ms = http_positive_ms(
        state.http_inactive_scan_interval_ms,
        DEFAULT_HTTP_POOL_INACTIVE_SCAN_INTERVAL_MS as i32,
    );
    state.config.http_pool_inactivity_ms = http_positive_ms(
        state.http_pool_inactivity_ms,
        DEFAULT_HTTP_POOL_INACTIVITY_MS as i32,
    );
    // Java applies the canonical ingress limit to the global JSON codecs, not
    // only to invocation bodies. The existing Rust-only registration override
    // is the field that gates those other JSON readers, so the canonical
    // startup maps the ingress limit onto it. A programmatic `Config` that
    // never passes through this layer keeps its historical registration bound.
    state.config.max_registration_body_bytes = state.config.ingress_body_bytes;
    // The drain ceiling is a Rust-only total-read bound with no canonical
    // input. Raise the derived default so a canonical ingress limit above the
    // 16 MiB provisional default is still readable; an explicitly constructed
    // incompatible drain remains rejected by `Config::validate`.
    if state.config.ingress_drain_bytes < state.config.ingress_body_bytes {
        state.config.ingress_drain_bytes = state.config.ingress_body_bytes;
    }
    Ok(())
}

/// Java `ExecutionStoreProperties`: a nonpositive `max-keys` is the default.
fn normalize_max_keys(raw: i64) -> Result<usize, String> {
    if raw <= 0 {
        return Ok(DEFAULT_MAX_KEYS);
    }
    usize::try_from(raw)
        .map_err(|_| "nanofaas.execution-store.max-keys exceeds the platform usize".to_string())
}

/// Java `ExecutionStoreProperties`: a nonpositive `max-outcome-bytes` derives
/// `max-outcomes x 116`; an explicit positive budget ignores `max-outcomes`.
/// There is no separate outcome count cap.
fn derive_outcome_bytes(max_outcomes: i64, max_outcome_bytes: i64) -> Result<usize, String> {
    let bytes = if max_outcome_bytes <= 0 {
        let normalized_max_outcomes = if max_outcomes <= 0 {
            DEFAULT_MAX_OUTCOMES
        } else {
            max_outcomes
        };
        normalized_max_outcomes
            .checked_mul(COMPACT_OUTCOME_BYTES)
            .ok_or_else(|| {
                "nanofaas.execution-store.max-outcomes overflows the derived outcome byte budget"
                    .to_string()
            })?
    } else {
        max_outcome_bytes
    };
    usize::try_from(bytes).map_err(|_| {
        "nanofaas.execution-store.max-outcome-bytes exceeds the platform usize".to_string()
    })
}

/// Java `HttpClientProperties`: a nonpositive `max-in-memory-size-mb` is 16.
fn http_in_memory_bytes(mb: i32) -> Result<usize, String> {
    let normalized = if mb <= 0 {
        DEFAULT_HTTP_MAX_IN_MEMORY_MB
    } else {
        mb
    };
    let bytes = i64::from(normalized)
        .checked_mul(1024 * 1024)
        .ok_or_else(|| {
            "nanofaas.http-client.max-in-memory-size-mb overflows the byte conversion".to_string()
        })?;
    usize::try_from(bytes).map_err(|_| {
        "nanofaas.http-client.max-in-memory-size-mb exceeds the platform usize".to_string()
    })
}

/// Java `HttpClientProperties`: a nonpositive `max-idle-time-ms` is 30 s.
fn http_max_idle_ms(value: i32) -> u64 {
    http_positive_ms(value, DEFAULT_HTTP_MAX_IDLE_MS)
}

/// Java `positiveOr`: a null (staged as 0) or nonpositive value uses the
/// fallback. The result is always positive.
fn http_positive_int(value: i32, fallback: i32) -> i32 {
    if value <= 0 { fallback } else { value }
}

/// `positiveOr` for a millisecond field exposed as a native `Duration`
/// component.
fn http_positive_ms(value: i32, fallback: i32) -> u64 {
    u64::try_from(http_positive_int(value, fallback)).expect("positive millisecond value")
}

/// Java `HttpClientProperties` pending-capacity fallback:
/// `positiveOr(raw, maxConnections * 2)`. The multiplication is a signed Java
/// `int` operation, so it can wrap. A wrapped negative fallback is rejected by
/// the Reactor Netty builder, and this build fails startup with the property
/// name instead of accepting a no-op value.
fn derive_pending_capacity(raw: i32, normalized_max_connections: i32) -> Result<usize, String> {
    let pending = if raw <= 0 {
        let derived = normalized_max_connections.wrapping_mul(2);
        if derived <= 0 {
            return Err(
                "nanofaas.http-client.pending-acquire-max-count derived from twice nanofaas.http-client.max-connections overflows the Java signed int range"
                    .to_string(),
            );
        }
        derived
    } else {
        raw
    };
    usize::try_from(pending).map_err(|_| {
        "nanofaas.http-client.pending-acquire-max-count exceeds the platform usize".to_string()
    })
}

fn reject_unsupported_environment(environment: &Environment) -> Result<(), String> {
    for (key, _) in environment.iter() {
        if is_supported_env(key) {
            continue;
        }
        if let Some(input) = UNSUPPORTED_INPUTS.iter().find(|input| input.env == key) {
            return Err(format!(
                "unsupported environment input {key} ({}): {} is not implemented in this build",
                input.property, input.area
            ));
        }
        if key.starts_with("NANOFAAS_") && key != "NANOFAAS_JAVA_ROOT" {
            return Err(format!(
                "unsupported environment input {key}: this build reads only the recognized configuration inputs listed by --help"
            ));
        }
    }
    Ok(())
}

fn is_supported_env(key: &str) -> bool {
    supported_inputs().any(|(_, env)| env == key)
        || REMOVED_CALLBACK_INPUTS.iter().any(|(_, env)| *env == key)
        || (cfg!(queue_runtime) && key == ASYNC_ENABLED_ENV_ALIAS)
}

fn parse_metrics_profile(value: &str) -> Result<MetricsProfile, String> {
    match value {
        "basic" => Ok(MetricsProfile::Basic),
        "advanced" => Ok(MetricsProfile::Advanced),
        "soak" => Ok(MetricsProfile::Soak),
        _ => Err("--metrics-profile requires basic, advanced or soak".to_string()),
    }
}

/// `MetricsProfileConfiguration`: trim and case-fold the configured value.
/// BASIC, ADVANCED and SOAK are all accepted; ADVANCED shares the SOAK
/// histogram filter while SOAK-only soak gauges stay SOAK-only.
fn parse_configured_metrics(source: &str, value: &str) -> Result<MetricsProfile, String> {
    // Java `String.trim` removes only characters at or below U+0020; Unicode
    // spaces such as NBSP and U+2003 survive and fail `MetricsProfile.valueOf`.
    // `Locale.ROOT` uppercase maps U+017F (long s) to S and U+0131 (dotless i)
    // to I, so the match runs on the Unicode uppercase form.
    let trimmed = value.trim_matches(|character: char| character <= '\u{0020}');
    let normalized = trimmed.to_uppercase();
    match normalized.as_str() {
        "BASIC" => Ok(MetricsProfile::Basic),
        "ADVANCED" => Ok(MetricsProfile::Advanced),
        "SOAK" => Ok(MetricsProfile::Soak),
        _ => Err(format!(
            "{source} requires basic, advanced or soak, got {value}"
        )),
    }
}

fn parse_socket_address(option: &str, value: &str) -> Result<SocketAddr, String> {
    value
        .parse::<SocketAddr>()
        .map_err(|_| format!("{option} requires a socket address, got {value}"))
}

fn parse_port(source: &str, value: &str) -> Result<u16, String> {
    let parsed = parse_int(source, value)?;
    if !(0..=65535).contains(&parsed) {
        return Err(format!(
            "{source} requires a port in 0..=65535, got {value}"
        ));
    }
    u16::try_from(parsed).map_err(|_| format!("{source} requires a port in 0..=65535, got {value}"))
}

fn parse_int(source: &str, value: &str) -> Result<i32, String> {
    match spring_integer(value) {
        Ok(Some(parsed)) => Ok(parsed),
        _ => Err(format!("{source} requires a Java integer, got {value}")),
    }
}

/// `nanofaas.p2p.max-neighbors` is a nullable Java `Integer`: an empty source
/// binds null, and the neighbor policy accepts zero through `i32::MAX`.
#[cfg(feature = "p2p-membership-preview")]
fn parse_p2p_max_neighbors(source: &str, value: &str) -> Result<Option<usize>, String> {
    spring_integer(value)
        .and_then(|count| count.map(usize::try_from).transpose().map_err(|_| ()))
        .map_err(|()| format!("{source} requires a nonnegative Java integer, got {value}"))
}

/// `nanofaas.p2p.max-latency-ms` is a nullable latency in milliseconds: an
/// empty source binds null, and every supplied value must be finite and
/// positive.
#[cfg(feature = "p2p-membership-preview")]
fn parse_p2p_max_latency(source: &str, value: &str) -> Result<Option<f64>, String> {
    use crate::{p2p_settings::positive_latency, spring_number::spring_double};

    match spring_double(value) {
        Ok(latency) if latency.is_none_or(positive_latency) => Ok(latency),
        _ => Err(format!(
            "{source} requires a positive finite latency in milliseconds, got {value}"
        )),
    }
}

/// Java `HttpClientProperties` fields are nullable `Integer`s: an empty source
/// converts to null and the constructor applies its default. A whitespace-only
/// source is not empty to Spring's converter; it trims to an empty decimal and
/// fails. Primitive execution-store and invocation-capacity fields keep the
/// strict [`parse_int`]/[`parse_long`] path.
fn parse_nullable_int(source: &str, value: &str, fallback: i32) -> Result<i32, String> {
    match spring_integer(value) {
        Ok(None) => Ok(fallback),
        Ok(Some(parsed)) => Ok(parsed),
        Err(()) => Err(format!("{source} requires a Java integer, got {value}")),
    }
}

fn parse_long(source: &str, value: &str) -> Result<i64, String> {
    match spring_long(value) {
        Ok(Some(parsed)) => Ok(parsed),
        _ => Err(format!(
            "{source} requires a Java long integer, got {value}"
        )),
    }
}

fn parse_usize_from_int(source: &str, value: &str) -> Result<usize, String> {
    let parsed = parse_int(source, value)?;
    usize::try_from(parsed).map_err(|_| format!("{source} must not be negative, got {value}"))
}

fn parse_usize_from_long(source: &str, value: &str) -> Result<usize, String> {
    let parsed = parse_long(source, value)?;
    usize::try_from(parsed).map_err(|_| format!("{source} must not be negative, got {value}"))
}

fn parse_positive_usize(option: &str, value: &str) -> Result<usize, String> {
    match value.parse::<usize>() {
        Ok(parsed) if parsed > 0 => Ok(parsed),
        _ => Err(format!("{option} requires a positive integer, got {value}")),
    }
}

/// Java `ExecutionStoreProperties`: an absent, zero or negative duration uses
/// the constructor default. A positive duration keeps its exact precision.
fn parse_store_duration(source: &str, value: &str, default: Duration) -> Result<Duration, String> {
    match parse_boot_duration(value) {
        Ok(ParsedDuration::Absent) => Ok(default),
        Ok(ParsedDuration::Nanos(nanos)) if nanos <= 0 => Ok(default),
        Ok(ParsedDuration::Nanos(nanos)) => Ok(positive_duration(nanos)),
        Err(()) => Err(format!("{source} is not a valid duration, got {value}")),
    }
}

/// An absent duration uses the property default. Settings that require a
/// positive duration reject zero and negative values.
fn parse_positive_duration(
    source: &str,
    value: &str,
    default: Duration,
) -> Result<Duration, String> {
    match parse_boot_duration(value) {
        Ok(ParsedDuration::Absent) => Ok(default),
        Ok(ParsedDuration::Nanos(nanos)) if nanos > 0 => Ok(positive_duration(nanos)),
        Ok(ParsedDuration::Nanos(_)) => Err(format!(
            "{source} requires a positive duration, got {value}"
        )),
        Err(()) => Err(format!("{source} is not a valid duration, got {value}")),
    }
}

#[cfg(offload_one_shot)]
fn parse_nonnegative_duration(source: &str, value: &str) -> Result<Option<Duration>, String> {
    match parse_boot_duration(value) {
        Ok(ParsedDuration::Absent) => Ok(None),
        Ok(ParsedDuration::Nanos(nanos)) if nanos >= 0 => Ok(Some(positive_duration(nanos))),
        _ => Err(format!(
            "{source} requires a nonnegative duration, got {value}"
        )),
    }
}

/// Converts the parser's signed total to a native positive `Duration`. The
/// parser already enforces the JDK's `long`-seconds range, so the conversions
/// cannot fail for a positive value; the checked conversions keep the invariant
/// explicit rather than relying on an unchecked cast.
fn positive_duration(nanos: i128) -> Duration {
    let seconds = u64::try_from(nanos / 1_000_000_000)
        .expect("parser bounds positive durations to the JDK long-seconds range");
    let subsec_nanos = u32::try_from(nanos % 1_000_000_000)
        .expect("parser normalizes the sub-second part to 0..1e9");
    Duration::new(seconds, subsec_nanos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DEFAULT_CATALOG_PATH;
    #[cfg(feature = "sync-queue")]
    use crate::config::SyncQueueConfig;

    #[test]
    fn queue_observation_is_disabled_unless_requested() {
        let flag = "--nanofaas.queue-observation";
        let env = "NANOFAAS_QUEUE_OBSERVATION";
        assert!(!parse_ok(&[], &[]).logging.queue_observation);
        assert!(parse_ok(&[], &[(env, "true")]).logging.queue_observation);
        assert!(
            !parse_ok(&[flag, "false"], &[(env, "true")])
                .logging
                .queue_observation
        );
        assert!(parse_err(&[flag, "invalid"], &[]).contains("boolean"));
    }

    fn parse_ok(args: &[&str], env: &[(&str, &str)]) -> Config {
        let args: Vec<String> = args.iter().map(|value| (*value).to_string()).collect();
        let inputs = parse(&args, &Environment::from_pairs(env)).expect("valid startup inputs");
        let config = inputs.config.normalized();
        config.validate().expect("valid effective configuration");
        config
    }

    #[test]
    fn metric_switches_bind_like_spring() {
        let env = [
            (
                "MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE",
                "health, prometheus",
            ),
            ("MANAGEMENT_ENDPOINT_PROMETHEUS_ENABLED", "off"),
            ("MANAGEMENT_METRICS_ENABLE_PROCESS_CPU", "false"),
            ("MANAGEMENT_METRICS_ENABLE_ALL", "false"),
        ];
        let args = [
            "--management.metrics.enable.all=true",
            "--management.metrics.enable[execution_store_size]=false",
            "--management.prometheus.metrics.export.enabled",
            "false",
            "--management.endpoints.web.exposure.exclude=info",
        ];
        let export = parse_ok(&args, &env).metrics_export;
        assert_eq!(export.exposure_include, ["health", "prometheus"]);
        assert_eq!(export.exposure_exclude, ["info"]);
        assert!(!export.prometheus_enabled && !export.export_enabled);
        let switches: Vec<_> = export
            .enable
            .iter()
            .map(|(k, v)| (k.as_str(), *v))
            .collect();
        assert_eq!(
            switches,
            [
                ("all", true),
                ("execution_store_size", false),
                ("process.cpu", false)
            ]
        );
        for (env, expected) in [
            (("MANAGEMENT_METRICS_ENABLE_HTTP", "maybe"), "boolean"),
            (
                ("MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE", "info"),
                "no info endpoint",
            ),
            (
                ("MANAGEMENT_ENDPOINT_PROMETHEUS_ACCESS", "none"),
                "prometheus.enabled",
            ),
        ] {
            let error = parse_err(&[], &[env]);
            assert!(error.contains(expected), "{env:?}: {error}");
        }
    }

    fn parse_err(args: &[&str], env: &[(&str, &str)]) -> String {
        let args: Vec<String> = args.iter().map(|value| (*value).to_string()).collect();
        match parse(&args, &Environment::from_pairs(env)) {
            Ok(inputs) => inputs
                .config
                .normalized()
                .validate()
                .expect_err("configuration must be rejected")
                .to_string(),
            Err(error) => error,
        }
    }

    #[cfg(all(
        feature = "containerd-backend",
        target_os = "linux",
        not(any(
            feature = "container-deployment-provider",
            feature = "k8s-deployment-provider"
        ))
    ))]
    #[test]
    fn containerd_selector_uses_cli_precedence_without_implicit_activation() {
        assert!(parse_ok(&[], &[]).containerd.is_none());
        let config = parse_ok(
            &[
                "--nanofaas.deployment.default-backend=containerd",
                "--nanofaas.containerd.stop-timeout",
                "12s",
                "--nanofaas.containerd.systemd-cgroup=false",
            ],
            &[
                ("NANOFAAS_DEPLOYMENT_DEFAULTBACKEND", "invalid"),
                ("NANOFAAS_CONTAINERD_STOPTIMEOUT", "invalid"),
                ("NANOFAAS_CONTAINERD_SYSTEMDCGROUP", "invalid"),
                ("HOME", "/home/operator"),
                ("XDG_RUNTIME_DIR", "/run/operator"),
            ],
        )
        .containerd
        .unwrap();
        assert_eq!(config.stop_timeout, Duration::from_secs(12));
        assert_eq!(
            config.socket_path,
            PathBuf::from("/run/operator/containerd/containerd.sock")
        );
        assert!(!config.systemd_cgroup);
    }

    #[cfg(all(
        feature = "containerd-backend",
        target_os = "linux",
        not(any(
            feature = "container-deployment-provider",
            feature = "k8s-deployment-provider"
        ))
    ))]
    #[test]
    fn containerd_deadline_durations_stay_in_the_nanosecond_range() {
        let environment = [
            ("HOME", "/home/operator"),
            ("XDG_RUNTIME_DIR", "/run/operator"),
        ];
        let backend = "--nanofaas.deployment.default-backend=containerd";
        let properties = [
            "availability-timeout",
            "cni-plugin-timeout",
            "stop-timeout",
            "readiness-poll-interval",
            "readiness-timeout",
        ];
        for property in properties {
            let name = format!("nanofaas.containerd.{property}");
            let boundary = format!("--{name}=PT9223372036.854775807S");
            let config = parse_ok(&[backend, &boundary], &environment);
            let timeout = config.containerd.unwrap().readiness_timeout;
            assert!(tokio::time::Instant::now().checked_add(timeout).is_some());
            let too_large = format!("--{name}=PT9223372036.854775808S");
            let error = parse_err(&[backend, &too_large], &environment);
            assert!(
                error.contains(&name) && error.contains("nanosecond range"),
                "{error}"
            );
        }
    }

    #[cfg(all(
        feature = "containerd-backend",
        target_os = "linux",
        not(any(
            feature = "container-deployment-provider",
            feature = "k8s-deployment-provider"
        ))
    ))]
    #[test]
    fn containerd_binds_canonical_environment_names() {
        use std::path::Path;

        let config = parse_ok(
            &[],
            &[
                ("NANOFAAS_DEPLOYMENT_DEFAULTBACKEND", "containerd"),
                (
                    "NANOFAAS_CONTAINERD_SOCKETPATH",
                    "/run/user/4242/containerd.sock",
                ),
                ("NANOFAAS_CONTAINERD_NAMESPACE", "canonical-test"),
                ("NANOFAAS_CONTAINERD_NETWORKNAME", "canonical-net"),
                ("NANOFAAS_CONTAINERD_RUNTIMEBINARY", "test-crun"),
                ("NANOFAAS_CONTAINERD_CNIPLUGINDIRECTORY", "/test/cni/bin"),
                ("NANOFAAS_CONTAINERD_CNICONFIGDIRECTORY", "/test/cni/conf"),
                ("NANOFAAS_CONTAINERD_CNICACHEDIRECTORY", "/test/cni/cache"),
                ("NANOFAAS_CONTAINERD_STATEDIRECTORY", "/test/state"),
                (
                    "NANOFAAS_CONTAINERD_REGISTRYHOSTSDIRECTORY",
                    "/daemon/certs.d",
                ),
                ("NANOFAAS_CONTAINERD_CNIPLUGINTIMEOUT", "19s"),
                ("NANOFAAS_CONTAINERD_STOPTIMEOUT", "12s"),
                ("NANOFAAS_CONTAINERD_AVAILABILITYTIMEOUT", "5s"),
                ("NANOFAAS_CONTAINERD_SYSTEMDCGROUP", "false"),
                ("NANOFAAS_CONTAINERD_CGROUPSPATH", "canonical.slice"),
                ("NANOFAAS_CONTAINERD_CPUSET", "2-3"),
                ("NANOFAAS_CONTAINERD_READINESSTIMEOUT", "22s"),
                ("NANOFAAS_CONTAINERD_READINESSPOLLINTERVAL", "350ms"),
            ],
        )
        .containerd
        .unwrap();
        assert_eq!(
            config.socket_path,
            Path::new("/run/user/4242/containerd.sock")
        );
        assert_eq!(config.namespace, "canonical-test");
        assert_eq!(config.network_name, "canonical-net");
        assert_eq!(config.runtime_binary, "test-crun");
        assert_eq!(config.cni_plugin_directory, Path::new("/test/cni/bin"));
        assert_eq!(config.cni_config_directory, Path::new("/test/cni/conf"));
        assert_eq!(config.cni_cache_directory, Path::new("/test/cni/cache"));
        assert_eq!(config.state_directory, Path::new("/test/state"));
        assert_eq!(
            config.registry_hosts_directory.as_deref(),
            Some(Path::new("/daemon/certs.d"))
        );
        assert_eq!(config.cni_plugin_timeout, Duration::from_secs(19));
        assert_eq!(config.stop_timeout, Duration::from_secs(12));
        assert_eq!(config.availability_timeout, Duration::from_secs(5));
        assert!(!config.systemd_cgroup);
        assert_eq!(config.cgroups_path, "canonical.slice");
        assert_eq!(config.cpuset.as_deref(), Some("2-3"));
        assert_eq!(config.readiness_timeout, Duration::from_secs(22));
        assert_eq!(config.readiness_poll_interval, Duration::from_millis(350));
    }

    #[cfg(all(
        feature = "containerd-backend",
        target_os = "linux",
        not(any(
            feature = "container-deployment-provider",
            feature = "k8s-deployment-provider"
        ))
    ))]
    #[test]
    fn containerd_settings_require_selection_and_a_durable_catalog() {
        assert!(
            parse_err(
                &[],
                &[("NANOFAAS_CONTAINERD_SOCKETPATH", "/run/containerd.sock")]
            )
            .contains("requires nanofaas.deployment.default-backend=containerd")
        );
        assert!(
            parse_err(
                &[
                    "--experimental-in-memory",
                    "--nanofaas.deployment.default-backend=containerd",
                ],
                &[
                    ("HOME", "/home/operator"),
                    ("XDG_RUNTIME_DIR", "/run/operator")
                ]
            )
            .contains("requires a durable function catalog")
        );
        assert!(
            parse_err(&["--nanofaas.containerd.bind-host=127.0.0.1"], &[])
                .contains("unsupported option")
        );
    }

    #[cfg(not(all(feature = "containerd-backend", target_os = "linux")))]
    #[test]
    fn containerd_selector_is_unavailable_without_the_private_feature() {
        assert!(
            parse_err(&["--nanofaas.deployment.default-backend=containerd"], &[])
                .contains("not implemented in this build")
        );
    }

    #[test]
    fn defaults_match_the_canonical_properties() {
        let config = parse_ok(&[], &[]);
        assert_eq!(config.api_listen, "127.0.0.1:8080".parse().unwrap());
        assert_eq!(config.management_listen, "127.0.0.1:8081".parse().unwrap());
        assert_eq!(config.catalog_path, PathBuf::from(DEFAULT_CATALOG_PATH));
        assert_eq!(config.metrics_profile, MetricsProfile::Basic);
        assert_eq!(config.rate_max_per_second, 1_000_000);
        assert_eq!(config.function_defaults.timeout_ms, 30_000);
        assert_eq!(config.function_defaults.concurrency, 4);
        assert_eq!(config.function_defaults.queue_size, 100);
        assert_eq!(config.function_defaults.max_retries, 3);
        assert_eq!(config.max_keys, 100_000);
        assert_eq!(config.outcome_bytes, 11_600_000);
        assert_eq!(config.ingress_body_bytes, 1_048_576);
        assert_eq!(config.executions_global, 4_096);
        assert_eq!(config.executions_per_function, 512);
        assert_eq!(config.input_bytes_global, 134_217_728);
        assert_eq!(config.input_bytes_per_function, 33_554_432);
        assert_eq!(config.waiters_global, 8_192);
        assert_eq!(config.waiters_per_function, 1_024);
        assert_eq!(config.retained_input_max_depth, 32);
        assert_eq!(config.retained_input_max_entries, 16_384);
        assert_eq!(config.retained_input_max_nodes, 65_536);
        assert_eq!(config.retained_input_max_bytes, 1_048_576);
        assert_eq!(config.max_input_references, 64);
        assert_eq!(config.max_response_body_bytes, 16 * 1024 * 1024);
        assert_eq!(
            config.http_pool_idle_timeout_ms,
            crate::config::DEFAULT_HTTP_POOL_IDLE_TIMEOUT_MS
        );
        assert_eq!(config.ttl, Duration::from_secs(5 * 60));
        assert_eq!(config.sync_outcome_ttl, Duration::from_secs(30));
        assert_eq!(config.max_lifetime, Duration::from_secs(30 * 60));
        assert_eq!(config.retry_initial_backoff, Duration::from_millis(100));
        assert_eq!(config.retry_max_backoff, Duration::from_secs(2));
        #[cfg(feature = "k8s-deployment-provider")]
        {
            assert_eq!(config.k8s_namespace, None);
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        assert_eq!(
            config.restore_retry_interval,
            crate::config::DEFAULT_RESTORE_RETRY_INTERVAL
        );
    }

    #[test]
    fn every_canonical_environment_key_overrides_its_mechanism() {
        let config = parse_ok(
            &[],
            &[
                ("SERVER_PORT", "18090"),
                ("MANAGEMENT_SERVER_PORT", "18091"),
                (
                    "NANOFAAS_REGISTRY_PATH",
                    "/tmp/nanofaas-config/catalog.json",
                ),
                ("NANOFAAS_METRICS_PROFILE", " SoAk "),
                ("NANOFAAS_RATE_MAXPERSECOND", "0x10"),
                ("NANOFAAS_DEFAULTS_TIMEOUTMS", "0x10"),
                ("NANOFAAS_DEFAULTS_CONCURRENCY", " 7 "),
                ("NANOFAAS_DEFAULTS_QUEUESIZE", "#9"),
                ("NANOFAAS_DEFAULTS_MAXRETRIES", "2"),
                ("NANOFAAS_EXECUTIONSTORE_MAXKEYS", "7"),
                ("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "3"),
                ("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMEBYTES", "1000"),
                ("NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES", "4096"),
                ("NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSGLOBAL", "17"),
                ("NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSPERFUNCTION", "7"),
                (
                    "NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESGLOBAL",
                    "8192",
                ),
                (
                    "NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESPERFUNCTION",
                    "4096",
                ),
                ("NANOFAAS_INVOCATIONCAPACITY_WAITERSGLOBAL", "9"),
                ("NANOFAAS_INVOCATIONCAPACITY_WAITERSPERFUNCTION", "3"),
                ("NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES", "0x40"),
                ("NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXDEPTH", "8"),
                (
                    "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXCONTAINERENTRIES",
                    "100",
                ),
                (
                    "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXVISITEDNODES",
                    "200",
                ),
                (
                    "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXBYTESPEREXECUTION",
                    "1024",
                ),
                ("NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB", "2"),
                ("NANOFAAS_HTTPCLIENT_MAXIDLETIMEMS", "1234"),
                ("NANOFAAS_EXECUTIONSTORE_TTL", "2s"),
                ("NANOFAAS_EXECUTIONSTORE_SYNCTTL", "1s"),
                ("NANOFAAS_EXECUTIONSTORE_MAXLIFETIME", "10m"),
                ("NANOFAAS_RETRY_INITIALBACKOFF", "500us"),
                ("NANOFAAS_RETRY_MAXBACKOFF", "3ms"),
            ],
        );
        assert_eq!(config.api_listen, "127.0.0.1:18090".parse().unwrap());
        assert_eq!(config.management_listen, "127.0.0.1:18091".parse().unwrap());
        assert_eq!(
            config.catalog_path,
            PathBuf::from("/tmp/nanofaas-config/catalog.json")
        );
        assert_eq!(config.metrics_profile, MetricsProfile::Soak);
        assert_eq!(config.max_keys, 7);
        assert_eq!(config.outcome_bytes, 1000);
        assert_eq!(config.ingress_body_bytes, 4096);
        assert_eq!(config.executions_global, 17);
        assert_eq!(config.executions_per_function, 7);
        assert_eq!(config.input_bytes_global, 8192);
        assert_eq!(config.input_bytes_per_function, 4096);
        assert_eq!(config.waiters_global, 9);
        assert_eq!(config.waiters_per_function, 3);
        assert_eq!(config.max_input_references, 64);
        assert_eq!(config.retained_input_max_depth, 8);
        assert_eq!(config.retained_input_max_entries, 100);
        assert_eq!(config.retained_input_max_nodes, 200);
        assert_eq!(config.retained_input_max_bytes, 1024);
        assert_eq!(config.max_response_body_bytes, 2 * 1024 * 1024);
        assert_eq!(config.http_pool_idle_timeout_ms, 1234);
        assert_eq!(config.ttl, Duration::from_secs(2));
        assert_eq!(config.sync_outcome_ttl, Duration::from_secs(1));
        assert_eq!(config.max_lifetime, Duration::from_secs(10 * 60));
        assert_eq!(config.retry_initial_backoff, Duration::from_nanos(500_000));
        assert_eq!(config.retry_max_backoff, Duration::from_nanos(3_000_000));
        assert_eq!(config.rate_max_per_second, 16);
        assert_eq!(config.function_defaults.timeout_ms, 16);
        assert_eq!(config.function_defaults.concurrency, 7);
        assert_eq!(config.function_defaults.queue_size, 9);
        assert_eq!(config.function_defaults.max_retries, 2);
    }

    #[cfg(feature = "ordinary-offload-preview")]
    #[test]
    fn ordinary_offload_startup_binds_global_values_and_nullable_switch_defaults() {
        let defaults = parse_ok(&[], &[]).ordinary_offload;
        assert!(defaults.enabled && defaults.pressure_enabled);
        assert!(defaults.target_url.is_none());

        let configured = parse_ok(
            &[
                "--nanofaas.offload.enabled=",
                "--nanofaas.offload.pressure-enabled=no",
            ],
            &[
                ("NANOFAAS_OFFLOAD_ENABLED", "false"),
                ("NANOFAAS_OFFLOAD_TARGETURL", "http://cloud.example:8080/"),
            ],
        )
        .ordinary_offload;
        assert!(configured.enabled);
        assert!(!configured.pressure_enabled);
        assert_eq!(
            configured.target_url.as_deref(),
            Some("http://cloud.example:8080/")
        );
        let error = parse_err(&["--nanofaas.offload.enabled=maybe"], &[]);
        assert!(error.contains("not a valid boolean value"), "{error}");
    }

    #[cfg(all(feature = "ordinary-offload-preview", not(offload_one_shot)))]
    #[test]
    fn ordinary_offload_accepts_an_explicitly_disabled_one_shot_switch() {
        let property = "--nanofaas.offload.one-shot.enabled";
        let env = "NANOFAAS_OFFLOAD_ONESHOT_ENABLED";
        parse_ok(&[], &[(env, "false")]);
        parse_ok(&[property, "false"], &[(env, "true")]);
        parse_ok(&[property, "true", property, "false"], &[]);

        let error = parse_err(&[], &[(env, "true")]);
        assert!(error.contains("one-shot requires"), "{error}");
        let error = parse_err(&[property, "maybe"], &[]);
        assert!(error.contains("not a valid boolean value"), "{error}");
    }

    #[cfg(not(feature = "ordinary-offload-preview"))]
    #[test]
    fn ordinary_offload_global_values_require_the_preview() {
        let error = parse_err(&["--nanofaas.offload.enabled=false"], &[]);
        assert!(error.contains("not implemented"), "{error}");
        let error = parse_err(
            &[],
            &[("NANOFAAS_OFFLOAD_TARGETURL", "http://cloud.example:8080")],
        );
        assert!(error.contains("unsupported environment input"), "{error}");
    }

    #[cfg(feature = "p2p-membership-preview")]
    #[test]
    fn membership_preview_binds_canonical_inputs() {
        let config = parse_ok(
            &[
                "--nanofaas.p2p.enabled=yes",
                "--nanofaas.p2p.port=0x1f0a",
                "--nanofaas.p2p.ping-interval=250ms",
                "--nanofaas.p2p.seeds=first:7946, second:7946",
                "--nanofaas.p2p.max-neighbors=0",
            ],
            &[
                ("NANOFAAS_P2P_ENABLED", "invalid but shadowed"),
                ("NANOFAAS_P2P_EXTERNALHOST", "127.0.0.1"),
                ("NANOFAAS_P2P_NODEID", "edge-a"),
                ("NANOFAAS_P2P_PINGTIMEOUT", "500ms"),
                ("NANOFAAS_P2P_MAXNEIGHBORS", "0x8"),
                ("NANOFAAS_P2P_MAXLATENCYMS", "0x1.4p 3"),
            ],
        );
        assert!(config.p2p_membership.enabled);
        assert_eq!(config.p2p_membership.port, 7946);
        assert_eq!(
            config.p2p_membership.external_host.as_deref(),
            Some("127.0.0.1")
        );
        assert_eq!(config.p2p_membership.node_id.as_deref(), Some("edge-a"));
        assert_eq!(config.p2p_membership.seeds, ["first:7946", "second:7946"]);
        assert!(config.validate().is_ok());

        assert_eq!(
            config.p2p_membership.ping_interval,
            Duration::from_millis(250)
        );
        assert_eq!(
            config.p2p_membership.ping_timeout,
            Duration::from_millis(500)
        );
        let defaults = parse_ok(&[], &[]).p2p_membership;
        assert!(!defaults.enabled);
        assert!(!defaults.admin_enabled);
        assert_eq!(defaults.port, 0);
        assert!(defaults.seeds.is_empty());
        assert!(defaults.state_file.is_none());
        assert_eq!(defaults.ping_interval, Duration::from_secs(1));
        assert_eq!(defaults.ping_timeout, Duration::from_secs(2));
        assert_eq!(config.p2p_membership.max_neighbors, Some(0));
        assert_eq!(config.p2p_membership.max_latency_ms, Some(10.0));
        assert_eq!(defaults.max_neighbors, None);
        assert_eq!(defaults.max_latency_ms, None);

        assert!(parse_err(&["--nanofaas.p2p.enabled=true"], &[]).contains("external-host"));
        assert!(parse_err(&["--nanofaas.p2p.ping-timeout=0s"], &[]).contains("positive duration"));
    }

    #[cfg(feature = "p2p-membership-preview")]
    #[test]
    fn p2p_sharing_properties_and_environment_bind_without_enabling_membership() {
        let cli = parse_ok(
            &[
                "--nanofaas.p2p.share-functions=true",
                "--nanofaas.p2p.share-images=true",
                "--nanofaas.p2p.share-resources=false",
            ],
            &[],
        )
        .p2p_membership;
        assert_eq!(
            (cli.share_functions, cli.share_images, cli.share_resources),
            (true, true, false)
        );
        let env = parse_ok(
            &[],
            &[
                ("NANOFAAS_P2P_SHAREFUNCTIONS", "false"),
                ("NANOFAAS_P2P_SHAREIMAGES", "true"),
                ("NANOFAAS_P2P_SHARERESOURCES", "true"),
            ],
        )
        .p2p_membership;
        assert_eq!(
            (env.share_functions, env.share_images, env.share_resources),
            (false, true, true)
        );
        assert!(!cli.enabled);
        assert!(!env.enabled);
    }

    #[cfg(feature = "p2p-membership-preview")]
    #[test]
    fn membership_preview_refuses_invalid_neighbor_limits() {
        for value in ["-1", "2147483648", "one"] {
            let error = parse_err(&[], &[("NANOFAAS_P2P_MAXNEIGHBORS", value)]);
            assert!(
                error.contains("requires a nonnegative Java integer"),
                "{error}"
            );
        }
        for value in ["0", "-1", "NaN", "Infinity", "fast"] {
            let error = parse_err(&[], &[("NANOFAAS_P2P_MAXLATENCYMS", value)]);
            assert!(
                error.contains("requires a positive finite latency"),
                "{error}"
            );
        }
        let limits = parse_ok(
            &[
                "--nanofaas.p2p.max-latency-ms=",
                "--nanofaas.p2p.max-neighbors=",
            ],
            &[
                ("NANOFAAS_P2P_MAXLATENCYMS", "2"),
                ("NANOFAAS_P2P_MAXNEIGHBORS", "1"),
            ],
        )
        .p2p_membership;
        assert_eq!(limits.max_neighbors, None);
        assert_eq!(limits.max_latency_ms, None);
    }

    #[cfg(not(feature = "p2p-membership-preview"))]
    #[test]
    fn neighbor_limits_require_the_membership_preview() {
        let error = parse_err(&["--nanofaas.p2p.max-neighbors=0"], &[]);
        assert!(error.contains("not implemented"), "{error}");
        let error = parse_err(&[], &[("NANOFAAS_P2P_MAXLATENCYMS", "1")]);
        assert!(error.contains("unsupported environment input"), "{error}");
    }

    #[test]
    fn every_canonical_cli_property_overrides_defaults() {
        let config = parse_ok(
            &[
                "--server.port",
                "18090",
                "--management.server.port=18091",
                "--nanofaas.registry.path",
                "/tmp/nanofaas-config/catalog.json",
                "--nanofaas.metrics.profile= SoAk ",
                "--nanofaas.rate.max-per-second=-7",
                "--nanofaas.defaults.timeout-ms",
                "1111",
                "--nanofaas.defaults.concurrency=6",
                "--nanofaas.defaults.queue-size",
                "12",
                "--nanofaas.defaults.max-retries=2",
                "--nanofaas.execution-store.max-keys",
                "7",
                "--nanofaas.execution-store.max-outcomes=3",
                "--nanofaas.execution-store.max-outcome-bytes",
                "1000",
                "--nanofaas.invocation-capacity.ingress-body-bytes=4096",
                "--nanofaas.invocation-capacity.executions-global",
                "17",
                "--nanofaas.invocation-capacity.executions-per-function=7",
                "--nanofaas.invocation-capacity.canonical-input-bytes-global",
                "8192",
                "--nanofaas.invocation-capacity.canonical-input-bytes-per-function=4096",
                "--nanofaas.invocation-capacity.waiters-global",
                "9",
                "--nanofaas.invocation-capacity.waiters-per-function=3",
                "--nanofaas.invocation-capacity.max-input-references",
                "0x40",
                "--nanofaas.invocation-capacity.retained-input-max-depth",
                "8",
                "--nanofaas.invocation-capacity.retained-input-max-container-entries=100",
                "--nanofaas.invocation-capacity.retained-input-max-visited-nodes",
                "200",
                "--nanofaas.invocation-capacity.retained-input-max-bytes-per-execution=1024",
                "--nanofaas.http-client.max-in-memory-size-mb",
                "2",
                "--nanofaas.http-client.max-idle-time-ms=1234",
                "--nanofaas.execution-store.ttl",
                "PT1.000000001S",
                "--nanofaas.execution-store.sync-ttl=500ms",
                "--nanofaas.execution-store.max-lifetime",
                "3m",
                "--nanofaas.retry.initial-backoff=250us",
                "--nanofaas.retry.max-backoff",
                "1ms",
            ],
            &[],
        );
        assert_eq!(config.api_listen, "127.0.0.1:18090".parse().unwrap());
        assert_eq!(config.management_listen, "127.0.0.1:18091".parse().unwrap());
        assert_eq!(
            config.catalog_path,
            PathBuf::from("/tmp/nanofaas-config/catalog.json")
        );
        assert_eq!(config.metrics_profile, MetricsProfile::Soak);
        assert_eq!(config.max_keys, 7);
        assert_eq!(config.outcome_bytes, 1000);
        assert_eq!(config.ingress_body_bytes, 4096);
        assert_eq!(config.executions_global, 17);
        assert_eq!(config.executions_per_function, 7);
        assert_eq!(config.input_bytes_global, 8192);
        assert_eq!(config.input_bytes_per_function, 4096);
        assert_eq!(config.waiters_global, 9);
        assert_eq!(config.waiters_per_function, 3);
        assert_eq!(config.max_input_references, 64);
        assert_eq!(config.retained_input_max_depth, 8);
        assert_eq!(config.retained_input_max_entries, 100);
        assert_eq!(config.retained_input_max_nodes, 200);
        assert_eq!(config.retained_input_max_bytes, 1024);
        assert_eq!(config.max_response_body_bytes, 2 * 1024 * 1024);
        assert_eq!(config.http_pool_idle_timeout_ms, 1234);
        assert_eq!(config.ttl, Duration::new(1, 1));
        assert_eq!(config.sync_outcome_ttl, Duration::from_millis(500));
        assert_eq!(config.max_lifetime, Duration::from_secs(180));
        assert_eq!(config.retry_initial_backoff, Duration::from_nanos(250_000));
        assert_eq!(config.retry_max_backoff, Duration::from_nanos(1_000_000));
        assert_eq!(config.rate_max_per_second, -7);
        assert_eq!(config.function_defaults.timeout_ms, 1111);
        assert_eq!(config.function_defaults.concurrency, 6);
        assert_eq!(config.function_defaults.queue_size, 12);
        assert_eq!(config.function_defaults.max_retries, 2);
    }

    #[test]
    fn function_defaults_are_signed_java_ints_with_d13_bounds() {
        // The shared Spring converter accepts signed decimal/hexadecimal
        // forms; zero/negative pass conversion but fail D13 validation.
        for (input, expected) in [
            ("1", 1),
            ("0x10", 16),
            (" 0x10 ", 16),
            ("2147483647", i32::MAX),
        ] {
            let config = parse_ok(&[], &[("NANOFAAS_DEFAULTS_TIMEOUTMS", input)]);
            assert_eq!(config.function_defaults.timeout_ms, expected, "{input:?}");
        }

        // Signed conversion itself accepts negative decimal/hexadecimal values;
        // D13 then rejects them with the canonical property name.
        for (input, expected) in [("-1", -1), ("-0x10", -16)] {
            let parsed = parse(
                &[],
                &Environment::from_pairs(&[("NANOFAAS_DEFAULTS_TIMEOUTMS", input)]),
            )
            .expect("signed Java int conversion");
            assert_eq!(
                parsed.config.function_defaults.timeout_ms, expected,
                "{input:?}"
            );
            assert!(parsed.config.validate().is_err(), "{input:?}");
        }

        // Empty, whitespace-only, malformed and out-of-range values fail the
        // conversion and name the environment source.
        for input in ["", " ", "2147483648", "0x80000000", "not-an-int"] {
            let error = parse_err(&[], &[("NANOFAAS_DEFAULTS_TIMEOUTMS", input)]);
            assert!(
                error.contains("NANOFAAS_DEFAULTS_TIMEOUTMS"),
                "{input:?}: {error}"
            );
        }

        // D13: timeout/concurrency/queueSize >= 1; maxRetries >= 0.
        for (key, value, property) in [
            (
                "NANOFAAS_DEFAULTS_TIMEOUTMS",
                "0",
                "nanofaas.defaults.timeout-ms",
            ),
            (
                "NANOFAAS_DEFAULTS_CONCURRENCY",
                "0",
                "nanofaas.defaults.concurrency",
            ),
            (
                "NANOFAAS_DEFAULTS_QUEUESIZE",
                "0",
                "nanofaas.defaults.queue-size",
            ),
            (
                "NANOFAAS_DEFAULTS_MAXRETRIES",
                "-1",
                "nanofaas.defaults.max-retries",
            ),
        ] {
            let error = parse_err(&[], &[(key, value)]);
            assert!(
                error.contains(property),
                "{key}={value}: the error must name {property}: {error}"
            );
        }

        let zero_retries = parse_ok(&[], &[("NANOFAAS_DEFAULTS_MAXRETRIES", "0")]);
        assert_eq!(zero_retries.function_defaults.max_retries, 0);

        // CLI > environment; last CLI occurrence wins, and a malformed
        // lower-priority environment value is never parsed when the CLI set it.
        let config = parse_ok(
            &[
                "--nanofaas.defaults.timeout-ms=1111",
                "--nanofaas.defaults.timeout-ms",
                "1234",
            ],
            &[("NANOFAAS_DEFAULTS_TIMEOUTMS", "invalid")],
        );
        assert_eq!(config.function_defaults.timeout_ms, 1234);

        // An explicit CLI value still fails D13 validation.
        let error = parse_err(&["--nanofaas.defaults.concurrency=0"], &[]);
        assert!(error.contains("nanofaas.defaults.concurrency"), "{error}");
    }

    #[test]
    fn cli_overrides_malformed_environment_and_last_cli_occurrence_wins() {
        let config = parse_ok(
            &[
                "--nanofaas.execution-store.max-keys=9",
                "--nanofaas.execution-store.max-keys",
                "7",
                "--listen",
                "127.0.0.1:0",
                "--metrics-profile",
                "basic",
            ],
            &[
                ("NANOFAAS_EXECUTIONSTORE_MAXKEYS", "invalid"),
                ("SERVER_PORT", "invalid"),
                ("NANOFAAS_METRICS_PROFILE", "advanced"),
            ],
        );
        assert_eq!(config.max_keys, 7);
        assert_eq!(config.api_listen, "127.0.0.1:0".parse().unwrap());
        assert_eq!(config.metrics_profile, MetricsProfile::Basic);

        let canonical_last = parse_ok(
            &[
                "--nanofaas.execution-store.max-keys",
                "7",
                "--nanofaas.execution-store.max-keys=0",
            ],
            &[],
        );
        assert_eq!(canonical_last.max_keys, 100_000);
    }

    #[test]
    fn signed_rate_limit_accepts_zero_negative_hex_and_cli_precedence() {
        // Java `RateLimiter.maxPerSecond` is a signed primitive `int`: zero and
        // negative values are valid and refuse at admission, not at startup.
        for (input, expected) in [
            ("0", 0),
            ("-1", -1),
            ("-0x2", -2),
            ("0x10", 16),
            ("2147483647", i32::MAX),
        ] {
            let config = parse_ok(&[], &[("NANOFAAS_RATE_MAXPERSECOND", input)]);
            assert_eq!(config.rate_max_per_second, expected, "{input}");
        }

        // CLI > environment, last CLI occurrence wins, and a malformed
        // lower-priority environment value is never parsed when the CLI set it.
        let config = parse_ok(
            &[
                "--nanofaas.rate.max-per-second=9",
                "--nanofaas.rate.max-per-second",
                "-2",
            ],
            &[("NANOFAAS_RATE_MAXPERSECOND", "invalid")],
        );
        assert_eq!(config.rate_max_per_second, -2);

        // An empty source converts to null for Spring's converter; a primitive
        // `int` property cannot bind it. Out-of-range and malformed values also
        // fail startup.
        for input in ["", "2147483648", "not-an-int"] {
            let error = parse_err(&[], &[("NANOFAAS_RATE_MAXPERSECOND", input)]);
            assert!(
                error.contains("NANOFAAS_RATE_MAXPERSECOND"),
                "{input:?}: {error}"
            );
        }
    }

    #[test]
    fn max_input_references_is_a_positive_java_int_with_cli_precedence() {
        // Java `InvocationCapacityProperties.maxInputReferences` is a positive
        // primitive `int`, so the shared Spring integer converter applies:
        // hex and internal whitespace are accepted, overflow is not.
        for (input, expected) in [
            ("1", 1),
            ("2", 2),
            ("0x40", 64),
            (" 0x40 ", 64),
            ("2147483647", i32::MAX as usize),
        ] {
            let config = parse_ok(
                &[],
                &[("NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES", input)],
            );
            assert_eq!(config.max_input_references, expected, "{input:?}");
        }

        // CLI > environment; the last CLI occurrence wins, and a malformed
        // lower-priority environment value is never parsed when the CLI set it.
        let config = parse_ok(
            &[
                "--nanofaas.invocation-capacity.max-input-references=3",
                "--nanofaas.invocation-capacity.max-input-references",
                "2",
            ],
            &[("NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES", "invalid")],
        );
        assert_eq!(config.max_input_references, 2);

        // Zero passes conversion but fails the Java property's positive
        // validation; negative, empty and out-of-range values fail earlier.
        for input in ["0", "-1", "", "2147483648", "not-an-int"] {
            let error = parse_err(
                &[],
                &[("NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES", input)],
            );
            assert!(
                error.contains("NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES")
                    || error.contains("max_input_references"),
                "{input:?}: {error}"
            );
        }

        let zero = parse_err(
            &["--nanofaas.invocation-capacity.max-input-references=0"],
            &[],
        );
        assert!(zero.contains("max_input_references"), "{zero}");
        let negative = parse_err(
            &["--nanofaas.invocation-capacity.max-input-references=-1"],
            &[],
        );
        assert!(negative.contains("max-input-references"), "{negative}");
    }

    #[test]
    fn canonical_normalization_matches_java() {
        let defaults = parse_ok(
            &[],
            &[
                ("NANOFAAS_EXECUTIONSTORE_MAXKEYS", "0"),
                ("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "-2"),
                ("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMEBYTES", "-1"),
                ("NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB", "0"),
                ("NANOFAAS_HTTPCLIENT_MAXIDLETIMEMS", "-5"),
            ],
        );
        assert_eq!(defaults.max_keys, 100_000);
        assert_eq!(defaults.outcome_bytes, 11_600_000);
        assert_eq!(defaults.max_response_body_bytes, 16 * 1024 * 1024);
        assert_eq!(defaults.http_pool_idle_timeout_ms, 30_000);

        let derived = parse_ok(&[], &[("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "3")]);
        assert_eq!(derived.outcome_bytes, 3 * 116);

        let explicit_budget = parse_ok(
            &["--nanofaas.execution-store.max-outcome-bytes=1000"],
            &[("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "3")],
        );
        assert_eq!(explicit_budget.outcome_bytes, 1000);

        let canonical_cli = parse_ok(
            &[
                "--nanofaas.execution-store.max-keys=0",
                "--nanofaas.execution-store.max-outcomes=0",
            ],
            &[],
        );
        assert_eq!(canonical_cli.max_keys, 100_000);
        assert_eq!(canonical_cli.outcome_bytes, 11_600_000);
    }

    #[test]
    fn canonical_overflow_and_strict_rust_flags_are_rejected() {
        let overflow = parse_err(
            &[],
            &[("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "9223372036854775807")],
        );
        assert!(overflow.contains("overflow"), "{overflow}");

        let negative_port = parse_err(&[], &[("SERVER_PORT", "-1")]);
        assert!(negative_port.contains("SERVER_PORT"), "{negative_port}");

        let oversized_port = parse_err(&[], &[("SERVER_PORT", "65536")]);
        assert!(oversized_port.contains("SERVER_PORT"), "{oversized_port}");

        let invalid_port = parse_err(&[], &[("SERVER_PORT", "not-a-port")]);
        assert!(invalid_port.contains("SERVER_PORT"), "{invalid_port}");
    }

    #[test]
    fn ports_keep_the_listen_address_and_zero_is_valid() {
        let environment_port = parse_ok(&[], &[("SERVER_PORT", "18090")]);
        assert_eq!(
            environment_port.api_listen,
            "127.0.0.1:18090".parse().unwrap()
        );

        let management_environment_port = parse_ok(&[], &[("MANAGEMENT_SERVER_PORT", "18091")]);
        assert_eq!(
            management_environment_port.management_listen,
            "127.0.0.1:18091".parse().unwrap()
        );

        let port_after_listen =
            parse_ok(&["--listen", "0.0.0.0:9000", "--server.port", "8081"], &[]);
        assert_eq!(
            port_after_listen.api_listen,
            "0.0.0.0:8081".parse().unwrap()
        );

        let listen_after_port =
            parse_ok(&["--server.port", "8081", "--listen", "0.0.0.0:9000"], &[]);
        assert_eq!(
            listen_after_port.api_listen,
            "0.0.0.0:9000".parse().unwrap()
        );

        let ephemeral = parse_ok(&["--server.port=0"], &[]);
        assert_eq!(ephemeral.api_listen, "127.0.0.1:0".parse().unwrap());

        let environment_ephemeral = parse_ok(&[], &[("SERVER_PORT", "0")]);
        assert_eq!(
            environment_ephemeral.api_listen,
            "127.0.0.1:0".parse().unwrap()
        );

        let listen_overrides_environment =
            parse_ok(&["--listen", "127.0.0.1:0"], &[("SERVER_PORT", "18090")]);
        assert_eq!(
            listen_overrides_environment.api_listen,
            "127.0.0.1:0".parse().unwrap()
        );
    }

    #[test]
    fn capacity_limits_stay_strict_and_pairs_are_validated() {
        for (environment, expected) in [
            (
                ("NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSGLOBAL", "0"),
                "executions_global",
            ),
            (
                ("NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSGLOBAL", "7"),
                "executions_per_function",
            ),
            (
                (
                    "NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESPERFUNCTION",
                    "999999999",
                ),
                "input_bytes_per_function",
            ),
            (
                ("NANOFAAS_INVOCATIONCAPACITY_WAITERSGLOBAL", "0"),
                "waiters_global",
            ),
            (
                ("NANOFAAS_INVOCATIONCAPACITY_WAITERSGLOBAL", "3"),
                "waiters_per_function",
            ),
            (
                ("NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXDEPTH", "0"),
                "retained_input_max_depth",
            ),
            (
                ("NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES", "2147483648"),
                "ingress_body_bytes",
            ),
            (
                (
                    "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXBYTESPEREXECUTION",
                    "999999999",
                ),
                "retained_input_max_bytes",
            ),
        ] {
            let error = parse_err(&[], &[environment]);
            assert!(error.contains(expected), "{environment:?}: {error}");
        }

        // A per-function budget above its global pair is rejected even when the
        // global value is the Java default.
        let error = parse_err(
            &["--nanofaas.invocation-capacity.executions-global=7"],
            &[("NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSPERFUNCTION", "8")],
        );
        assert!(error.contains("executions_per_function"), "{error}");
    }

    #[test]
    fn java_numeric_conversion_accepts_whitespace_and_hex() {
        let config = parse_ok(
            &[],
            &[
                ("NANOFAAS_EXECUTIONSTORE_MAXKEYS", " 0x10 "),
                ("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "#3"),
                (
                    "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXDEPTH",
                    " 0x20 ",
                ),
                ("NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB", " 2 "),
                ("SERVER_PORT", " 0x1F90 "),
            ],
        );
        assert_eq!(config.max_keys, 16);
        assert_eq!(config.outcome_bytes, 3 * 116);
        assert_eq!(config.retained_input_max_depth, 32);
        assert_eq!(config.max_response_body_bytes, 2 * 1024 * 1024);
        assert_eq!(config.api_listen, "127.0.0.1:8080".parse().unwrap());

        let port = parse_ok(&[], &[("SERVER_PORT", " 0x1F90 ")]);
        assert_eq!(port.api_listen, "127.0.0.1:8080".parse().unwrap());
    }

    #[test]
    fn the_metrics_to_keep_are_a_list_of_names() {
        assert!(parse_ok(&[], &[]).metrics_keep.is_empty());
        for config in [
            parse_ok(&[], &[("NANOFAAS_METRICS_KEEP", "calls_total, depth,")]),
            parse_ok(&["--nanofaas.metrics.keep=depth,calls_total"], &[]),
        ] {
            assert_eq!(
                Vec::from_iter(config.metrics_keep),
                ["calls_total", "depth"]
            );
        }
    }

    #[test]
    fn configured_metrics_profile_trims_casefolds_and_accepts_advanced() {
        let soak = parse_ok(&[], &[("NANOFAAS_METRICS_PROFILE", " SoAk ")]);
        assert_eq!(soak.metrics_profile, MetricsProfile::Soak);

        let control_trimmed =
            parse_ok(&[], &[("NANOFAAS_METRICS_PROFILE", "\u{0001}SoAk\u{001F}")]);
        assert_eq!(control_trimmed.metrics_profile, MetricsProfile::Soak);

        // Java `Locale.ROOT` uppercase folds these characters to ASCII.
        for (input, expected) in [
            ("ſoak", MetricsProfile::Soak),
            ("basıc", MetricsProfile::Basic),
        ] {
            let config = parse_ok(&[], &[("NANOFAAS_METRICS_PROFILE", input)]);
            assert_eq!(config.metrics_profile, expected, "{input:?}");
        }

        // Unicode spaces are not removed by Java `String.trim`.
        for input in ["\u{00A0}soak", "soak\u{2003}"] {
            assert!(
                parse_err(&[], &[("NANOFAAS_METRICS_PROFILE", input)])
                    .contains("basic, advanced or soak"),
                "{input:?}"
            );
        }

        let basic = parse_ok(&["--nanofaas.metrics.profile", "BASIC"], &[]);
        assert_eq!(basic.metrics_profile, MetricsProfile::Basic);

        let advanced = parse_ok(&[], &[("NANOFAAS_METRICS_PROFILE", "advanced")]);
        assert_eq!(advanced.metrics_profile, MetricsProfile::Advanced);
        let advanced_flag = parse_ok(&["--metrics-profile", "advanced"], &[]);
        assert_eq!(advanced_flag.metrics_profile, MetricsProfile::Advanced);

        let unknown = parse_err(&[], &[("NANOFAAS_METRICS_PROFILE", "verbose")]);
        assert!(unknown.contains("basic, advanced or soak"), "{unknown}");

        let strict_flag = parse_err(&["--metrics-profile", " SoAk "], &[]);
        assert!(strict_flag.contains("--metrics-profile"), "{strict_flag}");
    }

    #[test]
    fn canonical_ingress_raises_the_derived_drain_ceiling() {
        let large = parse_ok(
            &[],
            &[("NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES", "33554432")],
        );
        assert_eq!(large.ingress_body_bytes, 33_554_432);
        assert!(large.ingress_drain_bytes >= large.ingress_body_bytes);

        let default = parse_ok(&[], &[]);
        assert_eq!(default.ingress_drain_bytes, 16 * 1024 * 1024);
    }

    #[test]
    fn registry_path_precedence_and_volatile_conflict() {
        let environment_path = parse_ok(&[], &[("NANOFAAS_REGISTRY_PATH", "/tmp/env.json")]);
        assert_eq!(
            environment_path.catalog_path,
            PathBuf::from("/tmp/env.json")
        );

        let cli_wins = parse_ok(
            &["--catalog-path", "/tmp/cli.json"],
            &[("NANOFAAS_REGISTRY_PATH", "/tmp/env.json")],
        );
        assert_eq!(cli_wins.catalog_path, PathBuf::from("/tmp/cli.json"));

        let canonical = parse_ok(
            &["--nanofaas.registry.path", "/tmp/canonical.json"],
            &[("NANOFAAS_REGISTRY_PATH", "/tmp/env.json")],
        );
        assert_eq!(canonical.catalog_path, PathBuf::from("/tmp/canonical.json"));

        let cli_volatile = parse_err(
            &[
                "--experimental-in-memory",
                "--catalog-path",
                "/tmp/cli.json",
            ],
            &[],
        );
        assert!(cli_volatile.contains("volatile"), "{cli_volatile}");

        let environment_volatile = parse_err(
            &["--experimental-in-memory"],
            &[("NANOFAAS_REGISTRY_PATH", "/tmp/env.json")],
        );
        assert!(
            environment_volatile.contains("volatile"),
            "{environment_volatile}"
        );

        let volatile_default = parse_ok(&["--experimental-in-memory"], &[]);
        assert!(volatile_default.experimental_in_memory);
        assert_eq!(
            volatile_default.catalog_path,
            PathBuf::from(DEFAULT_CATALOG_PATH)
        );
    }

    #[cfg(feature = "container-deployment-provider")]
    #[test]
    fn docker_config_uses_canonical_inputs_and_precedence() {
        let config = parse_ok(
            &[
                "--nanofaas.container-local.network-name=probe",
                "--nanofaas.container-local.strict-memory=yes",
            ],
            &[
                ("NANOFAAS_CONTAINERLOCAL_RUNTIMEADAPTER", "docker-java"),
                ("NANOFAAS_CONTAINERLOCAL_NETWORKNAME", "ignored"),
                ("NANOFAAS_CONTAINERLOCAL_BINDHOST", "::1"),
                ("NANOFAAS_CONTAINERLOCAL_NAMESPACE", "edge-1"),
                ("NANOFAAS_CONTAINERLOCAL_CPUSET", "0-3"),
                (
                    "NANOFAAS_CONTAINERLOCAL_STRICTMEMORY",
                    "invalid but overridden",
                ),
                ("NANOFAAS_CONTAINERLOCAL_READINESSTIMEOUT", "3s"),
            ],
        );
        let local = config.container_local;
        assert_eq!(local.runtime_adapter, "docker-java");
        assert_eq!(local.network_name.as_deref(), Some("probe"));
        assert_eq!(local.bind_host, "::1");
        assert_eq!(local.namespace.as_deref(), Some("edge-1"));
        assert_eq!(local.cpuset.as_deref(), Some("0-3"));
        assert!(local.strict_memory);
        assert_eq!(local.readiness_timeout, Duration::from_secs(3));
        assert_eq!(local.readiness_poll_interval, Duration::from_millis(250));
    }

    #[cfg(feature = "container-deployment-provider")]
    #[test]
    fn docker_readiness_durations_stay_in_the_nanosecond_range() {
        let config = parse_ok(
            &[
                "--nanofaas.container-local.readiness-timeout=PT9223372036.854775807S",
                "--nanofaas.container-local.readiness-poll-interval=PT9223372036.854775807S",
            ],
            &[],
        );
        let max_timeout = Duration::from_nanos(i64::MAX as u64);
        assert_eq!(config.container_local.readiness_timeout, max_timeout);
        assert_eq!(config.container_local.readiness_poll_interval, max_timeout);
        assert!(std::time::Instant::now().checked_add(max_timeout).is_some());

        for property in ["readiness-timeout", "readiness-poll-interval"] {
            let name = format!("nanofaas.container-local.{property}");
            for duration in ["PT9223372036.854775808S", "PT9223372036854775807S"] {
                let setting = format!("--{name}={duration}");
                let error = parse_err(&[&setting], &[]);
                assert!(
                    error.contains(&name) && error.contains("nanosecond range"),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn unsupported_inputs_are_diagnosed_and_generic_tool_environment_is_ignored() {
        let unknown = parse_err(&[], &[("NANOFAAS_UNKNOWN_SETTING", "1")]);
        assert!(unknown.contains("NANOFAAS_UNKNOWN_SETTING"), "{unknown}");

        #[cfg(not(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )))]
        {
            let restore = parse_err(&[], &[("NANOFAAS_REGISTRY_RESTORERETRYINTERVAL", "1s")]);
            assert!(
                restore.contains("NANOFAAS_REGISTRY_RESTORERETRYINTERVAL"),
                "{restore}"
            );
            assert!(
                restore.contains("nanofaas.registry.restore-retry-interval"),
                "{restore}"
            );
            assert!(restore.contains("M4"), "{restore}");
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        {
            let restore = parse_ok(&[], &[("NANOFAAS_REGISTRY_RESTORERETRYINTERVAL", "1s")]);
            assert_eq!(restore.restore_retry_interval, Duration::from_secs(1));
            let invalid = parse_err(&[], &[("NANOFAAS_REGISTRY_RESTORERETRYINTERVAL", "0s")]);
            assert!(invalid.contains("positive duration"), "{invalid}");
        }
        #[cfg(feature = "k8s-deployment-provider")]
        {
            let namespace = parse_ok(&[], &[("NANOFAAS_K8S_NAMESPACE", " probe ")]);
            assert_eq!(namespace.k8s_namespace.as_deref(), Some(" probe "));
        }

        #[cfg(all(feature = "async-queue", feature = "sync-queue"))]
        {
            let selected = parse_ok(&[], &[("NANOFAAS_SCHEDULER_STRATEGY", "shared-queue")]);
            assert_eq!(selected.initial_strategy, "shared-queue");
        }
        let scheduler = parse_err(&[], &[("NANOFAAS_SCHEDULER_STRATEGY", "fifo")]);
        #[cfg(not(queue_runtime))]
        {
            assert!(
                scheduler.contains("nanofaas.scheduler.strategy"),
                "{scheduler}"
            );
            assert!(scheduler.contains("scheduler modules"), "{scheduler}");
        }
        #[cfg(queue_runtime)]
        {
            assert!(
                scheduler.contains("initial scheduler strategy"),
                "an unknown strategy must fail startup: {scheduler}"
            );
        }

        let spring = parse_err(&[], &[("SPRING_PROFILES_ACTIVE", "prod")]);
        assert!(spring.contains("SPRING_PROFILES_ACTIVE"), "{spring}");
        assert!(spring.contains("spring.profiles.active"), "{spring}");

        let jvm = parse_err(&[], &[("JAVA_TOOL_OPTIONS", "-Xmx1g")]);
        assert!(jvm.contains("JAVA_TOOL_OPTIONS"), "{jvm}");

        let tool_environment = parse_ok(
            &[],
            &[
                ("JAVA_HOME", "/usr/lib/jvm/example"),
                ("PATH", "/usr/bin:/bin"),
            ],
        );
        assert_eq!(
            tool_environment.api_listen,
            "127.0.0.1:8080".parse().unwrap()
        );

        let java_root = parse_ok(&[], &[("NANOFAAS_JAVA_ROOT", "/home/example/nanofaas")]);
        assert_eq!(java_root.api_listen, "127.0.0.1:8080".parse().unwrap());
    }

    #[cfg(feature = "autoscaler")]
    #[test]
    fn autoscaler_binds_poll_interval_and_rejects_global_replica_bounds() {
        let default = Duration::from_millis(crate::config::DEFAULT_AUTOSCALER_POLL_INTERVAL_MS);
        assert_eq!(parse_ok(&[], &[]).autoscaler_poll_interval, default);
        let zero = parse_ok(&["--nanofaas.scaling.poll-interval-ms=0"], &[]);
        assert_eq!(zero.autoscaler_poll_interval, default);
        let configured = parse_ok(&["--nanofaas.scaling.poll-interval-ms=250"], &[]);
        assert_eq!(
            configured.autoscaler_poll_interval,
            Duration::from_millis(250)
        );

        for (property, env) in [
            (
                "nanofaas.scaling.default-min-replicas",
                "NANOFAAS_SCALING_DEFAULTMINREPLICAS",
            ),
            (
                "nanofaas.scaling.default-max-replicas",
                "NANOFAAS_SCALING_DEFAULTMAXREPLICAS",
            ),
        ] {
            for value in ["0", "20"] {
                let error = parse_err(&[&format!("--{property}={value}")], &[]);
                assert!(error.contains(property), "{error}");
                let error = parse_err(&[], &[(env, value)]);
                assert!(error.contains(env) && error.contains(property), "{error}");
            }
        }
    }

    #[test]
    fn unsupported_canonical_cli_properties_are_diagnosed() {
        #[cfg(not(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )))]
        {
            let restore = parse_err(&["--nanofaas.registry.restore-retry-interval=5m"], &[]);
            assert!(
                restore.contains("nanofaas.registry.restore-retry-interval"),
                "{restore}"
            );
            assert!(restore.contains("M4"), "{restore}");
        }
        #[cfg(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        {
            let restore = parse_ok(&["--nanofaas.registry.restore-retry-interval=5m"], &[]);
            assert_eq!(restore.restore_retry_interval, Duration::from_secs(5 * 60));
        }
        #[cfg(feature = "k8s-deployment-provider")]
        {
            let namespace = parse_ok(&["--nanofaas.k8s.namespace=probe"], &[]);
            assert_eq!(namespace.k8s_namespace.as_deref(), Some("probe"));
            let policy = parse_ok(
                &["--nanofaas.k8s.image-pull-policy=Never"],
                &[("NANOFAAS_K8S_IMAGEPULLPOLICY", "IfNotPresent")],
            );
            assert_eq!(policy.k8s_image_pull_policy.as_deref(), Some("Never"));
            assert!(!policy.k8s_app_armor);
            assert!(parse_ok(&[], &[("NANOFAAS_K8S_APPARMOR", "true")]).k8s_app_armor);
        }
        #[cfg(not(feature = "k8s-deployment-provider"))]
        assert!(
            parse_err(&["--nanofaas.k8s.image-pull-policy=Never"], &[])
                .contains("k8s-deployment-provider")
        );

        let spring = parse_err(&["--spring.profiles.active=prod"], &[]);
        assert!(spring.contains("spring.profiles.active"), "{spring}");
    }

    #[test]
    fn removed_callback_settings_are_reported_without_configuring_a_provider() {
        let args = [
            "--nanofaas.k8s.callback-url=http://old",
            "--nanofaas.container-local.callback-url",
            "http://old",
        ]
        .map(str::to_owned);
        let environment = Environment::from_pairs(&[
            ("NANOFAAS_K8S_CALLBACKURL", "http://overridden"),
            ("NANOFAAS_CONTAINERD_CALLBACKURL", ""),
        ]);
        let parsed = parse(&args, &environment).unwrap();
        assert_eq!(
            parsed.removed_callback_properties,
            BTreeSet::from([
                "nanofaas.k8s.callback-url",
                "nanofaas.container-local.callback-url",
                "nanofaas.containerd.callback-url",
            ]),
        );
        assert_eq!(
            serde_json::to_value(parsed.config).unwrap(),
            serde_json::to_value(parse_ok(&[], &[])).unwrap(),
        );
    }

    #[test]
    fn existing_rust_flags_remain_functional_and_strict() {
        let config = parse_ok(
            &[
                "--experimental-in-memory",
                "--catalog-max-bytes",
                "100",
                "--nanofaas.retry.initial-backoff",
                "5",
                "--nanofaas.retry.max-backoff=10ms",
                "--retry-max-outstanding",
                "3",
                "--nanofaas.execution-store.ttl",
                "1234",
            ],
            &[],
        );
        assert!(config.experimental_in_memory);
        assert_eq!(config.catalog_max_bytes, 100);
        assert_eq!(config.retry_initial_backoff, Duration::from_millis(5));
        assert_eq!(config.retry_max_backoff, Duration::from_millis(10));
        assert_eq!(config.retry_max_outstanding, 3);
        assert_eq!(config.ttl, Duration::from_millis(1234));

        assert!(
            parse_err(&["--retry-max-outstanding", "0"], &[]).contains("--retry-max-outstanding")
        );
    }

    #[test]
    fn canonical_duration_normalization_matches_the_java_properties() {
        let defaults = parse_ok(
            &[],
            &[
                ("NANOFAAS_EXECUTIONSTORE_TTL", "-1ns"),
                ("NANOFAAS_EXECUTIONSTORE_SYNCTTL", "0"),
                ("NANOFAAS_EXECUTIONSTORE_MAXLIFETIME", ""),
                ("NANOFAAS_RETRY_INITIALBACKOFF", ""),
                ("NANOFAAS_RETRY_MAXBACKOFF", ""),
            ],
        );
        assert_eq!(defaults.ttl, Duration::from_secs(5 * 60));
        assert_eq!(defaults.sync_outcome_ttl, Duration::from_secs(30));
        assert_eq!(defaults.max_lifetime, Duration::from_secs(30 * 60));
        assert_eq!(defaults.retry_initial_backoff, Duration::from_millis(100));
        assert_eq!(defaults.retry_max_backoff, Duration::from_secs(2));

        // The sync ttl clamp preserves the ttl's sub-millisecond precision.
        let clamped = parse_ok(
            &[],
            &[
                ("NANOFAAS_EXECUTIONSTORE_TTL", "PT1.000000001S"),
                ("NANOFAAS_EXECUTIONSTORE_SYNCTTL", "2s"),
            ],
        );
        assert_eq!(clamped.ttl, Duration::new(1, 1));
        assert_eq!(clamped.sync_outcome_ttl, Duration::new(1, 1));

        // A ttl shorter than the default sync ttl clamps the default too.
        let short_ttl = parse_ok(&[], &[("NANOFAAS_EXECUTIONSTORE_TTL", "1ms")]);
        assert_eq!(short_ttl.sync_outcome_ttl, Duration::from_millis(1));
    }

    #[test]
    fn retry_durations_are_strict_and_ordered() {
        for (key, value) in [
            ("NANOFAAS_RETRY_INITIALBACKOFF", "0ns"),
            ("NANOFAAS_RETRY_INITIALBACKOFF", "-1ns"),
            ("NANOFAAS_RETRY_MAXBACKOFF", "0"),
            ("NANOFAAS_RETRY_MAXBACKOFF", "-1us"),
        ] {
            let error = parse_err(&[], &[(key, value)]);
            assert!(error.contains(key), "{key}={value}: {error}");
        }

        let unordered = parse_err(&[], &[("NANOFAAS_RETRY_MAXBACKOFF", "50ms")]);
        assert!(unordered.contains("retry_max_backoff"), "{unordered}");

        let ordered = parse_ok(
            &[],
            &[
                ("NANOFAAS_RETRY_INITIALBACKOFF", "50ms"),
                ("NANOFAAS_RETRY_MAXBACKOFF", "50ms"),
            ],
        );
        assert_eq!(ordered.retry_initial_backoff, Duration::from_millis(50));
        assert_eq!(ordered.retry_max_backoff, Duration::from_millis(50));
    }

    #[test]
    fn duration_syntax_and_ranges_fail_closed() {
        for (key, value) in [
            ("NANOFAAS_EXECUTIONSTORE_TTL", "1.5s"),
            ("NANOFAAS_EXECUTIONSTORE_TTL", "1w"),
            ("NANOFAAS_EXECUTIONSTORE_TTL", " 1s"),
            ("NANOFAAS_EXECUTIONSTORE_TTL", "9223372036854775808s"),
            ("NANOFAAS_EXECUTIONSTORE_TTL", "PT9223372036854775808S"),
            ("NANOFAAS_RETRY_INITIALBACKOFF", "0x10ms"),
        ] {
            let error = parse_err(&[], &[(key, value)]);
            assert!(error.contains(key), "{key}={value}: {error}");
        }

        // The JDK nanosecond maximum remains exact rather than rounded.
        let huge = parse_ok(
            &[],
            &[("NANOFAAS_EXECUTIONSTORE_TTL", "9223372036854775807ns")],
        );
        assert_eq!(huge.ttl, Duration::new(9_223_372_036, 854_775_807));

        // Java `IdempotencyStore` converts ttl and max-lifetime with
        // `Duration.toNanos()`, so one nanosecond above the `long` maximum is
        // rejected at startup. A huge sync ttl is first clamped to the ttl.
        for (key, value, field) in [
            (
                "NANOFAAS_EXECUTIONSTORE_TTL",
                "PT9223372036.854775808S",
                "ttl",
            ),
            (
                "NANOFAAS_EXECUTIONSTORE_MAXLIFETIME",
                "PT9223372036.854775808S",
                "max_lifetime",
            ),
            ("NANOFAAS_EXECUTIONSTORE_TTL", "9223372036854775807s", "ttl"),
        ] {
            let error = parse_err(&[], &[(key, value)]);
            assert!(
                error.contains(field) && error.contains("nanosecond"),
                "{key}={value}: {error}"
            );
        }
        let clamped = parse_ok(
            &[],
            &[
                ("NANOFAAS_EXECUTIONSTORE_SYNCTTL", "9223372036854775807s"),
                ("NANOFAAS_RETRY_MAXBACKOFF", "9223372036854775807s"),
            ],
        );
        assert_eq!(clamped.sync_outcome_ttl, Duration::from_secs(5 * 60));
        assert_eq!(
            clamped.retry_max_backoff,
            Duration::from_secs(9_223_372_036_854_775_807)
        );
    }

    #[test]
    fn dump_flag_is_returned_without_touching_a_catalog() {
        let args = vec!["--dump-config".to_string()];
        let inputs = parse(&args, &Environment::from_pairs(&[])).expect("valid dump inputs");
        assert!(inputs.dump_config);
        assert_eq!(
            inputs.config.catalog_path,
            PathBuf::from(DEFAULT_CATALOG_PATH)
        );
    }

    #[test]
    fn max_keys_default_is_the_java_value() {
        assert_eq!(DEFAULT_MAX_KEYS, 100_000);
        assert_eq!(
            crate::config::DEFAULT_MAX_RESPONSE_BODY_BYTES,
            16 * 1024 * 1024
        );
    }

    fn config_json(config: &Config) -> serde_json::Value {
        serde_json::to_value(config).expect("serializable configuration")
    }

    #[test]
    fn http_pool_canonical_defaults_match_the_java_binder() {
        let config = parse_ok(&[], &[]);
        let json = config_json(&config);
        for (field, expected) in [
            ("http_pool_connect_timeout_ms", 5_000),
            ("http_pool_max_connections", 500),
            ("http_pool_pending_acquire_max_count", 1_000),
            ("http_pool_pending_acquire_timeout_ms", 45_000),
            ("http_pool_idle_timeout_ms", 30_000),
            ("http_pool_max_life_time_ms", 0),
            ("http_pool_eviction_interval_ms", 5_000),
            ("http_pool_inactive_scan_interval_ms", 5_000),
            ("http_pool_inactivity_ms", 30_000),
        ] {
            assert_eq!(json[field], expected, "{field}");
        }
    }

    #[test]
    fn http_pool_environment_inputs_are_normalized_and_mapped() {
        let config = parse_ok(
            &[],
            &[
                ("NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS", "0x10"),
                ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "7"),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", "9"),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS", "0x20"),
                ("NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS", "-1"),
                ("NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS", "123"),
                ("NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS", "456"),
                ("NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS", "789"),
            ],
        );
        let json = config_json(&config);
        for (field, expected) in [
            ("http_pool_connect_timeout_ms", 16),
            ("http_pool_max_connections", 7),
            ("http_pool_pending_acquire_max_count", 9),
            ("http_pool_pending_acquire_timeout_ms", 32),
            ("http_pool_max_life_time_ms", 0),
            ("http_pool_eviction_interval_ms", 123),
            ("http_pool_inactive_scan_interval_ms", 456),
            ("http_pool_inactivity_ms", 789),
        ] {
            assert_eq!(json[field], expected, "{field}");
        }
    }

    #[test]
    fn http_pool_cli_last_wins_and_shadows_malformed_environment() {
        let config = parse_ok(
            &[
                "--nanofaas.http-client.connect-timeout-ms=111",
                "--nanofaas.http-client.connect-timeout-ms",
                "222",
                "--nanofaas.http-client.max-connections=3",
                "--nanofaas.http-client.pending-acquire-max-count=4",
                "--nanofaas.http-client.pending-acquire-timeout-ms=5",
                "--nanofaas.http-client.max-life-time-ms=6",
                "--nanofaas.http-client.eviction-interval-ms=7",
                "--nanofaas.http-client.inactive-pool-dispose-interval-ms=8",
                "--nanofaas.http-client.pool-inactivity-ms=9",
            ],
            &[
                ("NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS", "invalid"),
                ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "invalid"),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", "invalid"),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS", "invalid"),
                ("NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS", "invalid"),
                ("NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS", "invalid"),
                (
                    "NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS",
                    "invalid",
                ),
                ("NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS", "invalid"),
            ],
        );
        let json = config_json(&config);
        for (field, expected) in [
            ("http_pool_connect_timeout_ms", 222),
            ("http_pool_max_connections", 3),
            ("http_pool_pending_acquire_max_count", 4),
            ("http_pool_pending_acquire_timeout_ms", 5),
            ("http_pool_max_life_time_ms", 6),
            ("http_pool_eviction_interval_ms", 7),
            ("http_pool_inactive_scan_interval_ms", 8),
            ("http_pool_inactivity_ms", 9),
        ] {
            assert_eq!(json[field], expected, "{field}");
        }
    }

    #[test]
    fn http_pool_nullable_empty_falls_back_but_whitespace_is_malformed() {
        let empty = parse_ok(
            &[],
            &[
                ("NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS", ""),
                ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", ""),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", ""),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS", ""),
                ("NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS", ""),
                ("NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS", ""),
                ("NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS", ""),
                ("NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS", ""),
            ],
        );
        let json = config_json(&empty);
        for (field, expected) in [
            ("http_pool_connect_timeout_ms", 5_000),
            ("http_pool_max_connections", 500),
            ("http_pool_pending_acquire_max_count", 1_000),
            ("http_pool_pending_acquire_timeout_ms", 45_000),
            ("http_pool_max_life_time_ms", 0),
            ("http_pool_eviction_interval_ms", 5_000),
            ("http_pool_inactive_scan_interval_ms", 5_000),
            ("http_pool_inactivity_ms", 30_000),
        ] {
            assert_eq!(json[field], expected, "{field}");
        }

        for key in [
            "NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS",
            "NANOFAAS_HTTPCLIENT_MAXCONNECTIONS",
            "NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT",
            "NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS",
            "NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS",
            "NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS",
            "NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS",
            "NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS",
        ] {
            let error = parse_err(&[], &[(key, " ")]);
            assert!(error.contains(key), "{key}: {error}");
            assert!(error.contains("requires a Java integer"), "{key}: {error}");
        }
    }

    #[test]
    fn http_pool_nonpositive_values_fall_back_like_java() {
        let config = parse_ok(
            &[],
            &[
                ("NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS", "0"),
                ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "-5"),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", "-1"),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS", "-1"),
                ("NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS", "-1"),
                ("NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS", "0"),
                ("NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS", "-1"),
                ("NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS", "0"),
            ],
        );
        let json = config_json(&config);
        for (field, expected) in [
            ("http_pool_connect_timeout_ms", 5_000),
            ("http_pool_max_connections", 500),
            ("http_pool_pending_acquire_max_count", 1_000),
            ("http_pool_pending_acquire_timeout_ms", 45_000),
            ("http_pool_max_life_time_ms", 0),
            ("http_pool_eviction_interval_ms", 5_000),
            ("http_pool_inactive_scan_interval_ms", 5_000),
            ("http_pool_inactivity_ms", 30_000),
        ] {
            assert_eq!(json[field], expected, "{field}");
        }
    }

    #[test]
    fn http_pool_pending_capacity_derives_and_rejects_signed_overflow() {
        // Java derives twice the normalized physical cap with signed `int`
        // arithmetic. An explicit positive pending count bypasses the derived
        // fallback even when the physical cap would overflow.
        for (max, expected) in [("1", 2), ("0", 1_000), ("-1", 1_000), ("500", 1_000)] {
            let config = parse_ok(&[], &[("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", max)]);
            assert_eq!(
                config_json(&config)["http_pool_pending_acquire_max_count"],
                expected,
                "max={max}"
            );
        }

        let boundary = parse_ok(&[], &[("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "1073741823")]);
        assert_eq!(
            config_json(&boundary)["http_pool_pending_acquire_max_count"],
            2_147_483_646
        );

        for max in ["1073741824", "2147483647"] {
            let error = parse_err(&[], &[("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", max)]);
            assert!(
                error.contains("nanofaas.http-client.pending-acquire-max-count"),
                "max={max}: {error}"
            );
            assert!(error.contains("overflow"), "max={max}: {error}");
        }

        let explicit = parse_ok(
            &[],
            &[
                ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "2147483647"),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", "1"),
            ],
        );
        assert_eq!(
            config_json(&explicit)["http_pool_pending_acquire_max_count"],
            1
        );
    }

    #[test]
    fn http_pool_java_int_boundaries_and_hex_forms() {
        for (key, field, expected) in [
            (
                "NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS",
                "http_pool_connect_timeout_ms",
                2_147_483_647,
            ),
            (
                "NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS",
                "http_pool_pending_acquire_timeout_ms",
                2_147_483_647,
            ),
            (
                "NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS",
                "http_pool_max_life_time_ms",
                2_147_483_647,
            ),
            (
                "NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS",
                "http_pool_eviction_interval_ms",
                2_147_483_647,
            ),
            (
                "NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS",
                "http_pool_inactive_scan_interval_ms",
                2_147_483_647,
            ),
            (
                "NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS",
                "http_pool_inactivity_ms",
                2_147_483_647,
            ),
        ] {
            let config = parse_ok(&[], &[(key, "2147483647")]);
            assert_eq!(config_json(&config)[field], expected, "{key}");
        }

        // The physical-cap boundary is valid only with an explicit positive
        // pending count; otherwise the derived fallback overflows.
        let max_boundary = parse_ok(
            &[],
            &[
                ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "0x7fffffff"),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", "1"),
            ],
        );
        assert_eq!(
            config_json(&max_boundary)["http_pool_max_connections"],
            2_147_483_647
        );

        for key in [
            "NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS",
            "NANOFAAS_HTTPCLIENT_MAXCONNECTIONS",
            "NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT",
            "NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS",
            "NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS",
            "NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS",
            "NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS",
            "NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS",
        ] {
            let error = parse_err(&[], &[(key, "2147483648")]);
            assert!(error.contains(key), "{key}: {error}");
        }
    }

    #[cfg(feature = "async-queue")]
    #[test]
    fn async_profile_and_capability_follow_java_string_semantics() {
        // Explicit profile: trim chars <= U+0020, uppercase Locale.ROOT,
        // replace '-' with '_'.
        for (value, expected) in [
            ("function-queue", AdmissionProfile::FunctionQueue),
            ("FUNCTION_QUEUE", AdmissionProfile::FunctionQueue),
            (" sync_queue ", AdmissionProfile::SyncQueue),
            ("direct", AdmissionProfile::Direct),
            (" DIRECT ", AdmissionProfile::Direct),
        ] {
            let config = parse_ok(&[], &[("NANOFAAS_ADMISSION_PROFILE", value)]);
            assert_eq!(config.admission_profile, expected, "{value:?}");
        }
        let error = parse_err(&[], &[("NANOFAAS_ADMISSION_PROFILE", "shared")]);
        assert!(error.contains("NANOFAAS_ADMISSION_PROFILE"), "{error}");

        // Blank inherits the strategy-derived profile default. An explicit
        // nonblank async flag uses Boolean.parseBoolean(trim).
        let config = parse_ok(&[], &[("NANOFAAS_INVOCATION_ASYNCENABLED", "")]);
        assert_eq!(config.admission_profile, AdmissionProfile::FunctionQueue);
        assert!(config.async_enabled);
        let config = parse_ok(
            &[],
            &[
                ("NANOFAAS_ADMISSION_PROFILE", "direct"),
                ("NANOFAAS_INVOCATION_ASYNCENABLED", ""),
            ],
        );
        assert_eq!(config.admission_profile, AdmissionProfile::Direct);
        assert!(!config.async_enabled);

        for (value, expected) in [
            ("true", true),
            (" TRUE ", true),
            ("false", false),
            ("yes", false),
            ("on", false),
            ("1", false),
            ("null", false),
        ] {
            let config = parse_ok(
                &[],
                &[
                    ("NANOFAAS_ADMISSION_PROFILE", "direct"),
                    ("NANOFAAS_INVOCATION_ASYNCENABLED", value),
                ],
            );
            assert_eq!(config.async_enabled, expected, "{value:?}");
        }
    }

    #[cfg(feature = "async-queue")]
    #[test]
    fn async_environment_alias_and_canonical_precedence() {
        let config = parse_ok(&[], &[("NANOFAAS_INVOCATION_ASYNC_ENABLED", "true")]);
        assert!(config.async_enabled);
        let config = parse_ok(
            &[],
            &[
                ("NANOFAAS_INVOCATION_ASYNCENABLED", "false"),
                ("NANOFAAS_INVOCATION_ASYNC_ENABLED", "true"),
            ],
        );
        assert!(
            !config.async_enabled,
            "the canonical ASYNCENABLED spelling wins"
        );
        // A command-line value, including a blank one, keeps precedence.
        let config = parse_ok(
            &["--nanofaas.invocation.async-enabled=true"],
            &[("NANOFAAS_INVOCATION_ASYNCENABLED", "false")],
        );
        assert!(config.async_enabled);
        let config = parse_ok(
            &["--nanofaas.invocation.async-enabled="],
            &[("NANOFAAS_INVOCATION_ASYNCENABLED", "true")],
        );
        assert!(
            config.async_enabled,
            "blank CLI inherits the profile default"
        );
    }

    /// The executed Spring Binder evidence for the eight sync settings. Rows
    /// record binding only: empty durations bind null and therefore fail the
    /// record's `@NotNull` at application startup, while zero/negative
    /// durations bind successfully. Integer positivity is a later validation,
    /// so `0` and `-1` are accepted by the parse step.
    #[cfg(feature = "sync-queue")]
    #[test]
    fn sync_binder_41_rows() {
        let oracle =
            include_str!("../../../../../tools/java-oracles/sync-properties-binding/results.tsv");
        let mut rows = 0;
        for line in oracle.lines().filter(|line| !line.trim().is_empty()) {
            let mut fields = line.split('\t');
            let property = fields.next().expect("property");
            let hex = fields.next().expect("hex value");
            let expected = fields.next().unwrap_or("");
            let value = decode_hex(hex);
            let argument = format!("--sync-queue.{property}={value}");
            let parsed = parse(&[argument], &Environment::from_pairs(&[]));
            rows += 1;

            if expected == "ERROR:BindException" {
                assert!(parsed.is_err(), "{property}={value:?} must fail binding");
                continue;
            }
            if expected == "null" {
                // Binding yields null, but the record's @NotNull rejects it at
                // startup; the native parse rejects it with the property name.
                assert!(
                    parsed.is_err(),
                    "{property}={value:?} must be rejected by @NotNull"
                );
                continue;
            }
            let config = parsed
                .unwrap_or_else(|error| panic!("{property}={value:?} must bind: {error}"))
                .config;
            let sync = config.sync_queue;
            match property {
                "enabled" | "admission-enabled" => {
                    let bound = if property == "enabled" {
                        sync.enabled
                    } else {
                        sync.admission_enabled
                    };
                    assert_eq!(bound.to_string(), expected, "{property}={value:?}");
                }
                "max-estimated-wait" | "max-queue-wait" | "throughput-window" => {
                    let nanos = match property {
                        "max-estimated-wait" => sync.max_estimated_wait_nanos,
                        "max-queue-wait" => sync.max_queue_wait_nanos,
                        _ => sync.throughput_window_nanos,
                    };
                    let expected_nanos = match expected {
                        "PT-0.000000001S" => -1,
                        "PT0S" => 0,
                        other => panic!("unexpected duration binding {other:?}"),
                    };
                    assert_eq!(nanos, expected_nanos, "{property}={value:?}");
                }
                "max-depth" => {
                    assert_eq!(sync.max_depth.to_string(), expected, "{property}={value:?}");
                }
                other => panic!("unexpected sync property {other}"),
            }
        }
        assert_eq!(rows, 41, "the Binder oracle has 41 rows");
    }

    #[cfg(feature = "sync-queue")]
    fn decode_hex(hex: &str) -> String {
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).expect("hex byte"))
            .collect();
        String::from_utf8(bytes).expect("oracle input is UTF-8")
    }

    #[cfg(feature = "sync-queue")]
    #[test]
    fn sync_defaults_follow_the_registered_strategy_set() {
        let config = parse_ok(&[], &[]);
        #[cfg(feature = "async-queue")]
        {
            assert_eq!(
                config.admission_profile,
                AdmissionProfile::FunctionQueue,
                "both-module builds prefer per-function"
            );
            assert_eq!(config.initial_strategy, "per-function");
            assert!(config.async_enabled);
        }
        #[cfg(not(feature = "async-queue"))]
        {
            assert_eq!(config.admission_profile, AdmissionProfile::SyncQueue);
            assert_eq!(config.initial_strategy, "shared-queue");
            assert!(!config.async_enabled);
        }
        assert_eq!(
            config.sync_queue,
            SyncQueueConfig::default(),
            "the eight original defaults"
        );
    }

    #[cfg(all(feature = "sync-queue", not(feature = "async-queue")))]
    #[test]
    fn sync_only_explicit_function_queue_keeps_the_shared_strategy() {
        let config = parse_ok(&["--nanofaas.admission.profile=FUNCTION_QUEUE"], &[]);
        assert_eq!(config.admission_profile, AdmissionProfile::FunctionQueue);
        assert_eq!(config.initial_strategy, "shared-queue");
        assert!(config.async_enabled, "profile default enables async");
    }

    #[cfg(all(feature = "sync-queue", not(feature = "async-queue")))]
    #[test]
    fn sync_only_build_accepts_both_async_enabled_environment_spellings() {
        let canonical = parse_ok(&[], &[("NANOFAAS_INVOCATION_ASYNCENABLED", "true")]);
        let alias = parse_ok(&[], &[("NANOFAAS_INVOCATION_ASYNC_ENABLED", "true")]);
        assert!(canonical.async_enabled && alias.async_enabled);
        let explicit = parse_ok(
            &[],
            &[
                ("NANOFAAS_INVOCATION_ASYNCENABLED", "false"),
                ("NANOFAAS_INVOCATION_ASYNC_ENABLED", "true"),
            ],
        );
        assert!(!explicit.async_enabled);
    }

    #[cfg(feature = "sync-queue")]
    #[test]
    fn sync_settings_accept_signed_and_zero_durations_and_name_invalid_ints() {
        let config = parse_ok(
            &[
                "--sync-queue.max-estimated-wait=-1ns",
                "--sync-queue.max-queue-wait=0",
                "--sync-queue.throughput-window=PT0S",
                "--sync-queue.max-depth=+0x10",
                "--sync-queue.retry-after-seconds=2147483647",
                "--sync-queue.per-function-min-samples=1",
            ],
            &[],
        );
        assert_eq!(config.sync_queue.max_estimated_wait_nanos, -1);
        assert_eq!(config.sync_queue.max_queue_wait_nanos, 0);
        assert_eq!(config.sync_queue.throughput_window_nanos, 0);
        assert_eq!(config.sync_queue.max_depth, 16);
        assert_eq!(config.sync_queue.retry_after_seconds, i32::MAX);
        for (property, value) in [
            ("sync-queue.max-depth", "0"),
            ("sync-queue.max-depth", "-1"),
            ("sync-queue.retry-after-seconds", "0"),
            ("sync-queue.retry-after-seconds", "1.5"),
            ("sync-queue.retry-after-seconds", "2147483648"),
            ("sync-queue.per-function-min-samples", "-1"),
        ] {
            let error = parse_err(&[&format!("--{property}={value}")], &[]);
            assert!(error.contains(property), "{property}={value}: {error}");
        }
    }

    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    #[test]
    fn wake_up_durations_accept_the_java_property_names() {
        let defaults = parse_ok(&[], &[]);
        assert_eq!(
            defaults.deployment_ready_observation_max_age,
            Duration::from_secs(5)
        );
        assert_eq!(defaults.deployment_wake_up_timeout, Duration::from_secs(30));
        assert_eq!(
            defaults.deployment_wake_up_poll_interval,
            Duration::from_millis(250)
        );
        let config = parse_ok(
            &["--nanofaas.deployment.wakeup.timeout=PT2S"],
            &[
                ("NANOFAAS_DEPLOYMENT_WAKEUP_TIMEOUT", "3s"),
                ("NANOFAAS_DEPLOYMENT_WAKEUP_POLLINTERVAL", "25ms"),
                ("NANOFAAS_DEPLOYMENT_WAKEUP_READYOBSERVATIONMAXAGE", "500ms"),
            ],
        );
        assert_eq!(config.deployment_wake_up_timeout, Duration::from_secs(2));
        assert_eq!(
            config.deployment_ready_observation_max_age,
            Duration::from_millis(500)
        );
        for value in ["0s", "-1ns"] {
            let property = "nanofaas.deployment.wakeup.ready-observation-max-age";
            assert!(parse_err(&[&format!("--{property}={value}")], &[]).contains(property));
        }
        assert_eq!(
            config.deployment_wake_up_poll_interval,
            Duration::from_millis(25)
        );
        for property in ["timeout", "poll-interval"] {
            let property = format!("nanofaas.deployment.wakeup.{property}");
            for value in ["0ms", "-1ns", "PT2562048H"] {
                let error = parse_err(&[&format!("--{property}={value}")], &[]);
                assert!(error.contains(&property), "{error}");
            }
        }
        let largest = parse_ok(
            &["--nanofaas.deployment.wakeup.timeout=9223372036854775807ns"],
            &[],
        );
        assert_eq!(
            largest.deployment_wake_up_timeout,
            Duration::from_nanos(i64::MAX as u64)
        );
    }

    #[cfg(feature = "concurrency-control")]
    #[test]
    fn concurrency_control_properties_match_the_java_binder_defaults() {
        let config = parse_ok(&[], &[]);
        assert_eq!(config.concurrency_control_poll_interval_ms, 5_000);
        assert_eq!(
            config.concurrency_control_default_target_in_flight_per_pod,
            2
        );
        assert_eq!(
            config.concurrency_control_total_budget,
            crate::config::default_concurrency_control_total_budget()
        );

        let config = parse_ok(
            &[
                "--nanofaas.concurrency-control.poll-interval-ms=0x10",
                "--nanofaas.concurrency-control.default-target-in-flight-per-pod=+5",
                "--nanofaas.concurrency-control.total-budget=0x20",
            ],
            &[],
        );
        assert_eq!(config.concurrency_control_poll_interval_ms, 16);
        assert_eq!(
            config.concurrency_control_default_target_in_flight_per_pod,
            5
        );
        assert_eq!(config.concurrency_control_total_budget, 32);

        let config = parse_ok(
            &[
                "--nanofaas.concurrency-control.poll-interval-ms=0",
                "--nanofaas.concurrency-control.default-target-in-flight-per-pod=-3",
                "--nanofaas.concurrency-control.total-budget=0",
            ],
            &[],
        );
        assert_eq!(config.concurrency_control_poll_interval_ms, 5_000);
        assert_eq!(
            config.concurrency_control_default_target_in_flight_per_pod,
            2
        );
        assert_eq!(
            config.concurrency_control_total_budget,
            crate::config::default_concurrency_control_total_budget()
        );

        let config = parse_ok(
            &[
                "--nanofaas.concurrency-control.poll-interval-ms=",
                "--nanofaas.concurrency-control.default-target-in-flight-per-pod=",
                "--nanofaas.concurrency-control.total-budget=",
            ],
            &[],
        );
        assert_eq!(config.concurrency_control_poll_interval_ms, 5_000);
        assert_eq!(
            config.concurrency_control_default_target_in_flight_per_pod,
            2
        );

        let config = parse_ok(
            &["--nanofaas.concurrency-control.poll-interval-ms=9223372036854775807"],
            &[],
        );
        assert_eq!(config.concurrency_control_poll_interval_ms, i64::MAX as u64);

        for (property, value) in [
            ("nanofaas.concurrency-control.poll-interval-ms", "   "),
            (
                "nanofaas.concurrency-control.poll-interval-ms",
                "9223372036854775808",
            ),
            ("nanofaas.concurrency-control.poll-interval-ms", "nope"),
            (
                "nanofaas.concurrency-control.default-target-in-flight-per-pod",
                "   ",
            ),
            (
                "nanofaas.concurrency-control.default-target-in-flight-per-pod",
                "2147483648",
            ),
            (
                "nanofaas.concurrency-control.default-target-in-flight-per-pod",
                "nope",
            ),
            ("nanofaas.concurrency-control.total-budget", "   "),
            ("nanofaas.concurrency-control.total-budget", "2147483648"),
            ("nanofaas.concurrency-control.total-budget", "nope"),
        ] {
            let error = parse_err(&[&format!("--{property}={value}")], &[]);
            assert!(error.contains(property), "{property}={value}: {error}");
        }

        let config = parse_ok(
            &[],
            &[
                ("NANOFAAS_CONCURRENCYCONTROL_POLLINTERVALMS", "0x20"),
                (
                    "NANOFAAS_CONCURRENCYCONTROL_DEFAULTTARGETINFLIGHTPERPOD",
                    "7",
                ),
                ("NANOFAAS_CONCURRENCYCONTROL_TOTALBUDGET", "9"),
            ],
        );
        assert_eq!(config.concurrency_control_poll_interval_ms, 32);
        assert_eq!(
            config.concurrency_control_default_target_in_flight_per_pod,
            7
        );
        assert_eq!(config.concurrency_control_total_budget, 9);
    }

    #[cfg(feature = "async-queue")]
    #[test]
    fn initial_strategy_is_untrimmed_and_must_be_available() {
        let config = parse_ok(&[], &[]);
        assert_eq!(config.initial_strategy, "per-function");
        let config = parse_ok(&["--nanofaas.scheduler.strategy=per-function"], &[]);
        assert_eq!(config.initial_strategy, "per-function");
        for value in [" per-function", "per-function "] {
            let error = parse_err(&[&format!("--nanofaas.scheduler.strategy={value}")], &[]);
            assert!(
                error.contains("initial scheduler strategy"),
                "{value:?}: {error}"
            );
        }
        #[cfg(not(feature = "sync-queue"))]
        {
            let error = parse_err(&["--nanofaas.scheduler.strategy=shared-queue"], &[]);
            assert!(
                error.contains("initial scheduler strategy"),
                "shared-queue is unavailable without the sync module: {error}"
            );
        }
        #[cfg(feature = "sync-queue")]
        {
            let config = parse_ok(&["--nanofaas.scheduler.strategy=shared-queue"], &[]);
            assert_eq!(config.initial_strategy, "shared-queue");
        }
    }
}
