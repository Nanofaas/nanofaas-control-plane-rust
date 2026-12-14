//! Wire types shared by the control plane and its future clients.
//!
//! These types mirror the public JSON shapes of the Java control plane.
//! Shared scalar decoding lives here. Callers own domain validation and storage.

pub mod java_duration;
pub mod java_integer;

use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Function environment entries retain their input insertion order.
///
/// This is deliberately separate from the sorted maps used for headers,
/// deployment metadata and other internal maps. Equality remains
/// order-insensitive, matching the existing map contract.
pub type FunctionEnv = indexmap::IndexMap<String, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecutionMode {
    Local,
    External,
    Deployment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RuntimeMode {
    Http,
    Stdio,
    File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ScalingStrategy {
    Hpa,
    Internal,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ConcurrencyControlMode {
    Fixed,
    StaticPerPod,
    AdaptivePerPod,
    Budgeted,
    Sojourn,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ResourceQuantity {
    /// A JSON number, kept as a number rather than an untyped `Value` so the
    /// integer/decimal shape of the Java `BigDecimal` echo is not flattened.
    pub cpu: Option<serde_json::Number>,
    #[serde(rename = "memoryMiB")]
    pub memory_mib: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceSpec {
    pub requests: Option<ResourceQuantity>,
    pub limits: Option<ResourceQuantity>,
}

impl<'de> Deserialize<'de> for ResourceSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        /// Java's `ResourceSpec` exposes a derived `isRequestWithinLimit`
        /// validation property annotated `@JsonIgnore`: Jackson knows the name
        /// and ignores it in both directions. Accepting (and discarding) it
        /// keeps a legacy Java snapshot loadable without weakening
        /// `deny_unknown_fields` for genuine unknown settings. The stored
        /// two-field shape is unchanged, so serialization never writes it back.
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields, rename_all = "camelCase")]
        struct Fields {
            requests: Option<ResourceQuantity>,
            limits: Option<ResourceQuantity>,
            #[serde(rename = "requestWithinLimit")]
            request_within_limit: Option<serde::de::IgnoredAny>,
        }

        let fields = Fields::deserialize(deserializer)?;
        let _ = fields.request_within_limit;
        Ok(Self {
            requests: fields.requests,
            limits: fields.limits,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ScalingMetric {
    pub r#type: Option<String>,
    pub target: Option<String>,
    pub query: Option<String>,
}

impl ScalingMetric {
    /// The queue-depth metric used when a deployment specifies no metrics.
    pub fn default_queue_depth() -> Self {
        Self {
            r#type: Some("queue_depth".into()),
            target: Some("5".into()),
            query: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ConcurrencyControlConfig {
    pub mode: Option<ConcurrencyControlMode>,
    pub target_in_flight_per_pod: Option<i32>,
    pub min_target_in_flight_per_pod: Option<i32>,
    pub max_target_in_flight_per_pod: Option<i32>,
    pub upscale_cooldown_ms: Option<i64>,
    pub downscale_cooldown_ms: Option<i64>,
    pub high_load_threshold: Option<f64>,
    pub low_load_threshold: Option<f64>,
    pub target_latency_ms: Option<i64>,
    pub weight: Option<f64>,
}

impl ConcurrencyControlConfig {
    /// Fills the defaults for the chosen mode and keeps only the fields that it uses.
    pub fn normalized(&self) -> Self {
        use ConcurrencyControlMode::{AdaptivePerPod, Budgeted, Fixed, Sojourn, StaticPerPod};

        let mode = self.mode.unwrap_or(Fixed);
        let mut normalized = Self {
            mode: Some(mode),
            ..Self::default()
        };
        let min = self.min_target_in_flight_per_pod.unwrap_or(1).max(1);
        match mode {
            Fixed => {}
            Budgeted | Sojourn => {
                normalized.min_target_in_flight_per_pod = Some(min);
                normalized.max_target_in_flight_per_pod =
                    self.max_target_in_flight_per_pod.map(|max| max.max(min));
                normalized.target_latency_ms =
                    Some(self.target_latency_ms.filter(|&ms| ms > 0).unwrap_or(250));
                if mode == Budgeted {
                    normalized.weight =
                        Some(self.weight.filter(|&weight| weight > 0.0).unwrap_or(1.0));
                }
            }
            StaticPerPod | AdaptivePerPod => {
                let max = self.max_target_in_flight_per_pod.unwrap_or(8).max(1);
                let min = min.min(max);
                normalized.min_target_in_flight_per_pod = Some(min);
                normalized.max_target_in_flight_per_pod = Some(max);
                normalized.target_in_flight_per_pod =
                    Some(self.target_in_flight_per_pod.unwrap_or(2).clamp(min, max));
                normalized.upscale_cooldown_ms = Some(self.upscale_cooldown_ms.unwrap_or(30_000));
                normalized.downscale_cooldown_ms =
                    Some(self.downscale_cooldown_ms.unwrap_or(60_000));
                normalized.high_load_threshold = Some(self.high_load_threshold.unwrap_or(0.5));
                normalized.low_load_threshold = Some(self.low_load_threshold.unwrap_or(0.15));
            }
        }
        normalized
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ScalingConfig {
    pub strategy: Option<ScalingStrategy>,
    pub min_replicas: Option<i32>,
    pub max_replicas: Option<i32>,
    pub metrics: Option<Vec<ScalingMetric>>,
    pub concurrency_control: Option<ConcurrencyControlConfig>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OffloadPolicy {
    pub enabled: Option<bool>,
    pub target_url: Option<String>,
    pub mode: Option<String>,
}

/// A registration request body.
///
/// Nullable fields are optional because the Java model accepts explicit nulls
/// and resolves defaults for them. Unknown fields are rejected, matching
/// `fail-on-unknown-properties`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct FunctionSpec {
    pub name: Option<String>,
    pub image: Option<String>,
    pub command: Option<Vec<String>>,
    pub env: Option<FunctionEnv>,
    pub resources: Option<ResourceSpec>,
    pub timeout_ms: Option<i32>,
    pub concurrency: Option<i32>,
    pub queue_size: Option<i32>,
    pub max_retries: Option<i32>,
    pub endpoint_url: Option<String>,
    pub execution_mode: Option<ExecutionMode>,
    pub runtime_mode: Option<RuntimeMode>,
    pub runtime_command: Option<String>,
    pub scaling_config: Option<ScalingConfig>,
    pub image_pull_secrets: Option<Vec<Option<String>>>,
    pub offload: Option<OffloadPolicy>,
}

/// The management API response for one registered function.
///
/// Mirrors `FunctionResponse` with `@JsonInclude(NON_NULL)`: absent optional
/// values are omitted, while resolved `command` and `env` are always present.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FunctionResponse {
    pub name: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: FunctionEnv,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resources: Option<ResourceSpec>,
    pub timeout_ms: i32,
    pub concurrency: i32,
    pub queue_size: i32,
    pub max_retries: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint_url: Option<String>,
    pub requested_execution_mode: ExecutionMode,
    pub effective_execution_mode: ExecutionMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment_backend: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub degradation_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_mode: Option<RuntimeMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scaling_config: Option<ScalingConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_pull_secrets: Option<Vec<Option<String>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offload: Option<OffloadPolicy>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deployment_objects: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HealthResponse {
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ApiError {
    pub error: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ValidationError {
    pub error: String,
    pub message: String,
    pub details: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CapabilityUnavailable {
    pub error: String,
    pub message: String,
    pub capability: String,
}

/// Java `ErrorInfo` is an unconstrained record of nullable `String` fields:
/// a callback error object may carry `null` code/message, and those nulls must
/// survive to the waiter and the archived status.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ErrorInfo {
    pub code: Option<String>,
    pub message: Option<String>,
}

/// A function result payload.
///
/// Structured JSON results keep the exact lexemes the function sent; a string
/// result is represented as a plain JSON string. The wire shape is the same as
/// the Java `Object output` field.
#[derive(Debug, Clone)]
pub enum OutputValue {
    /// JSON kept as text, embedded in the envelope without re-encoding.
    Raw(Arc<RawValue>),
    /// A plain JSON value (currently only strings, as Java emits them).
    Json(serde_json::Value),
}

impl Serialize for OutputValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Raw(raw) => raw.as_ref().serialize(serializer),
            Self::Json(value) => value.serialize(serializer),
        }
    }
}

/// The public invocation envelope.
///
/// Unlike `FunctionResponse` this mirrors the Java record with no `NON_NULL`
/// inclusion: every field is serialized, including nulls.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationResponse {
    pub execution_id: String,
    pub status: String,
    pub output: Option<OutputValue>,
    pub error: Option<ErrorInfo>,
    /// Java binds this as `Integer`: a callback may carry any signed 32-bit
    /// value. Values outside [200,599] are not applied to the HTTP response.
    pub status_code: Option<i32>,
    pub headers: Option<BTreeMap<String, String>>,
    pub encoding: Option<String>,
}

/// The public execution status record; every field is serialized.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionStatus {
    pub execution_id: String,
    pub status: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub output: Option<OutputValue>,
    pub error: Option<ErrorInfo>,
    pub cold_start: bool,
    pub init_duration_ms: Option<i64>,
    /// Same Java `Integer` binding as `InvocationResponse.status_code`.
    pub status_code: Option<i32>,
    pub headers: Option<BTreeMap<String, String>>,
    pub encoding: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationQuotaError {
    pub error: String,
    pub message: String,
    pub resource: String,
}
