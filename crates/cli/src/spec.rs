use crate::CliError;
use crate::input::{MAX_SPEC_BYTES, read_file_capped};
use nanofaas_protocol::{
    ConcurrencyControlConfig, ConcurrencyControlMode, ExecutionMode, FunctionEnv, OffloadPolicy,
    ResourceSpec, RuntimeMode, ScalingConfig,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;

/// A function spec read from YAML or JSON.
///
/// Unknown top-level fields are ignored, matching the Java CLI's
/// `YamlIO` reader. All fields are serialized, including explicit nulls, as
/// Jackson does for `FunctionSpec` records.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Spec {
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

/// The management response for one function.
///
/// Mirrors Java `FunctionDetails`/`FunctionResponse` with `NON_NULL`
/// optional fields and an empty `deploymentObjects` omitted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FunctionDetails {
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

/// The `fn list` projection: Java prints null components as `null`.
#[derive(Debug, Clone, Deserialize)]
pub struct FunctionSummary {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub image: Option<String>,
}

/// Java `InvocationRequest(input, null)` serializes all three fields,
/// including explicit nulls.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationRequest {
    pub input: Value,
    pub metadata: Option<BTreeMap<String, String>>,
    pub headers: Option<BTreeMap<String, String>>,
}

/// Java `InvocationResponse` has no `NON_NULL`, so every field is emitted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationResponse {
    pub execution_id: Option<String>,
    pub status: Option<String>,
    pub output: Option<Value>,
    pub error: Option<ErrorInfo>,
    pub status_code: Option<i32>,
    pub headers: Option<BTreeMap<String, String>>,
    pub encoding: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorInfo {
    pub code: Option<String>,
    pub message: Option<String>,
}

impl InvocationResponse {
    pub fn synthesized(status: u16, execution_id: Option<String>) -> Self {
        Self {
            execution_id,
            status: Some(
                if (200..300).contains(&status) {
                    "success"
                } else {
                    "error"
                }
                .to_string(),
            ),
            output: None,
            error: None,
            status_code: Some(i32::from(status)),
            headers: None,
            encoding: None,
        }
    }
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct FunctionPatch {
    #[serde(
        deserialize_with = "patch_integer",
        skip_serializing_if = "Option::is_none"
    )]
    concurrency: Option<i32>,
    #[serde(
        deserialize_with = "patch_integer",
        skip_serializing_if = "Option::is_none"
    )]
    timeout_ms: Option<i32>,
    #[serde(
        deserialize_with = "patch_integer",
        skip_serializing_if = "Option::is_none"
    )]
    max_retries: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    concurrency_control: Option<ConcurrencyControlConfig>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReplicaStatus {
    name: String,
    pub(crate) desired_replicas: i32,
    ready_replicas: i32,
}

pub(crate) fn read_patch(file: &Path) -> Result<FunctionPatch, CliError> {
    let message = format!("Failed to read YAML: {}", file.display());
    let bytes = read_file_capped(
        file,
        MAX_SPEC_BYTES,
        message.clone(),
        format!("Patch file exceeds {MAX_SPEC_BYTES}-byte limit"),
    )?;
    let patch: FunctionPatch = serde_yaml::from_slice(&bytes)
        .map_err(|error| CliError::Runtime(format!("{message}: {error}")))?;
    if patch.is_empty() {
        return Err(CliError::Runtime("Function update is empty".to_owned()));
    }
    Ok(patch)
}

// The Java CLI reads these nullable integers with Jackson's default scalar
// coercion. In particular, quoted integer values remain valid YAML patches.
fn patch_integer<'de, D: Deserializer<'de>>(decoder: D) -> Result<Option<i32>, D::Error> {
    use serde_yaml::Value;
    let Some(value) = Option::<Value>::deserialize(decoder)? else {
        return Ok(None);
    };
    let number = match value {
        Value::String(value) => {
            let text = value.trim_matches(|c| c <= '\u{20}');
            if text.is_empty() || text == "null" {
                return Ok(None);
            }
            text.parse().ok()
        }
        Value::Number(value) => value
            .as_f64()
            .filter(|number| (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(number))
            .map(|number| number as i32),
        _ => None,
    };
    number
        .map(Some)
        .ok_or_else(|| serde::de::Error::custom("expected a 32-bit integer or null"))
}

pub fn parse_spec(path: &Path) -> Result<Spec, CliError> {
    decode_spec(path, read_spec_document(path)?)
}

pub(crate) fn read_spec_document(path: &Path) -> Result<Value, CliError> {
    let io_message = format!("Failed to read YAML: {}", path.display());
    let cap_message = format!("Spec file exceeds {MAX_SPEC_BYTES}-byte limit");
    let bytes = read_file_capped(path, MAX_SPEC_BYTES, io_message.clone(), cap_message)?;
    serde_json::from_slice(&bytes)
        .map_err(|_| ())
        .or_else(|_| parse_yaml_spec(&bytes))
        .map_err(|_| CliError::Runtime(io_message))
}

pub(crate) fn decode_spec(path: &Path, mut document: Value) -> Result<Spec, CliError> {
    // Java's file reader ignores unknown properties at each nesting level.
    // Keep that policy at the file boundary so the shared HTTP DTOs stay strict.
    if let Some(resources) = document.get_mut("resources") {
        keep_file_fields(Some(resources), &["requests", "limits"]);
        for kind in ["requests", "limits"] {
            keep_file_fields(resources.get_mut(kind), &["cpu", "memoryMiB"]);
        }
    }
    if let Some(scaling) = document.get_mut("scalingConfig") {
        keep_file_fields(
            Some(scaling),
            &[
                "strategy",
                "minReplicas",
                "maxReplicas",
                "metrics",
                "concurrencyControl",
            ],
        );
        if let Some(metrics) = scaling.get_mut("metrics").and_then(Value::as_array_mut) {
            for metric in metrics {
                keep_file_fields(Some(metric), &["type", "target", "query"]);
            }
        }
        keep_file_fields(
            scaling.get_mut("concurrencyControl"),
            &[
                "mode",
                "targetInFlightPerPod",
                "minTargetInFlightPerPod",
                "maxTargetInFlightPerPod",
                "upscaleCooldownMs",
                "downscaleCooldownMs",
                "highLoadThreshold",
                "lowLoadThreshold",
                "targetLatencyMs",
                "weight",
            ],
        );
    }
    keep_file_fields(
        document.get_mut("offload"),
        &["enabled", "targetUrl", "mode"],
    );
    serde_json::from_value(document)
        .map_err(|_| CliError::Runtime(format!("Failed to read YAML: {}", path.display())))
}

fn keep_file_fields(value: Option<&mut Value>, known: &[&str]) {
    if let Some(fields) = value.and_then(Value::as_object_mut) {
        fields.retain(|name, _| known.contains(&name.as_str()));
    }
}

// CPU quantities have Java BigDecimal semantics, including scale. serde_yaml's
// generic Value path converts decimals through f64; read these particular
// scalars as strings as well, so their original digits survive conversion.
#[derive(Deserialize)]
struct YamlCpuSpec {
    resources: Option<YamlCpuResources>,
}

#[derive(Deserialize)]
struct YamlCpuResources {
    requests: Option<YamlCpuQuantity>,
    limits: Option<YamlCpuQuantity>,
}

#[derive(Deserialize)]
struct YamlCpuQuantity {
    cpu: Option<String>,
}

fn parse_yaml_spec(bytes: &[u8]) -> Result<Value, ()> {
    let mut value: Value = serde_yaml::from_slice(bytes).map_err(|_| ())?;
    let lexemes: YamlCpuSpec = serde_yaml::from_slice(bytes).map_err(|_| ())?;
    if let Some(resources) = lexemes.resources {
        for (kind, quantity) in [
            ("requests", resources.requests),
            ("limits", resources.limits),
        ] {
            if let Some(cpu) = quantity.and_then(|quantity| quantity.cpu) {
                let number = cpu.parse::<serde_json::Number>().map_err(|_| ())?;
                let destination = value
                    .pointer_mut(&format!("/resources/{kind}/cpu"))
                    .ok_or(())?;
                *destination = Value::Number(number);
            }
        }
    }
    Ok(value)
}

impl FunctionPatch {
    pub(crate) fn is_empty(&self) -> bool {
        self.concurrency.is_none()
            && self.timeout_ms.is_none()
            && self.max_retries.is_none()
            && self.concurrency_control.is_none()
    }
}

impl FunctionDetails {
    pub(crate) fn has_immutable_differences(&self, desired: &Spec) -> bool {
        let mode = desired.execution_mode.unwrap_or(ExecutionMode::Deployment);
        let actual_scaling = self.scaling_config.as_ref();
        let scaling_differs = desired.scaling_config.as_ref().is_some_and(|scaling| {
            differs(
                actual_scaling.and_then(|s| s.strategy.as_ref()),
                scaling.strategy.as_ref(),
            ) || differs(
                actual_scaling.and_then(|s| s.min_replicas.as_ref()),
                scaling.min_replicas.as_ref(),
            ) || differs(
                actual_scaling.and_then(|s| s.max_replicas.as_ref()),
                scaling.max_replicas.as_ref(),
            ) || differs(
                actual_scaling.and_then(|s| s.metrics.as_ref()),
                scaling.metrics.as_ref(),
            )
        });
        self.requested_execution_mode != mode
            || differs(Some(&self.image), desired.image.as_ref())
            || differs(Some(&self.command), desired.command.as_ref())
            || differs(Some(&self.env), desired.env.as_ref())
            || differs(self.resources.as_ref(), desired.resources.as_ref())
            || differs(Some(&self.queue_size), desired.queue_size.as_ref())
            || (mode != ExecutionMode::Deployment
                && differs(self.endpoint_url.as_ref(), desired.endpoint_url.as_ref()))
            || differs(self.runtime_mode.as_ref(), desired.runtime_mode.as_ref())
            || differs(
                self.runtime_command.as_ref(),
                desired.runtime_command.as_ref(),
            )
            || scaling_differs
            || differs(
                self.image_pull_secrets.as_ref(),
                desired.image_pull_secrets.as_ref(),
            )
            || differs(self.offload.as_ref(), desired.offload.as_ref())
    }

    pub(crate) fn mutable_patch(&self, desired: &Spec) -> FunctionPatch {
        let actual_control = self
            .scaling_config
            .as_ref()
            .and_then(|s| s.concurrency_control.as_ref());
        let requested_control = desired
            .scaling_config
            .as_ref()
            .and_then(|s| s.concurrency_control.as_ref());
        let deployment = desired.execution_mode.unwrap_or(ExecutionMode::Deployment)
            == ExecutionMode::Deployment;
        let concurrency_control = requested_control
            .filter(|&requested| {
                // Rust stores the supplied control block. Java normalizes it on
                // registration for DEPLOYMENT functions. Both represent this update.
                differs(actual_control, Some(requested))
                    && (!deployment || actual_control != Some(&java_deployment_control(requested)))
            })
            .cloned();
        FunctionPatch {
            concurrency: desired
                .concurrency
                .filter(|&value| value != self.concurrency),
            timeout_ms: desired.timeout_ms.filter(|&value| value != self.timeout_ms),
            max_retries: desired
                .max_retries
                .filter(|&value| value != self.max_retries),
            concurrency_control,
        }
    }

    pub(crate) fn into_spec(self) -> Spec {
        Spec {
            name: Some(self.name),
            image: Some(self.image),
            command: Some(self.command),
            env: Some(self.env),
            resources: self.resources,
            timeout_ms: Some(self.timeout_ms),
            concurrency: Some(self.concurrency),
            queue_size: Some(self.queue_size),
            max_retries: Some(self.max_retries),
            endpoint_url: self.endpoint_url,
            execution_mode: Some(self.requested_execution_mode),
            runtime_mode: self.runtime_mode,
            runtime_command: self.runtime_command,
            scaling_config: self.scaling_config,
            image_pull_secrets: self.image_pull_secrets,
            offload: self.offload,
        }
    }
}

fn differs<T: PartialEq>(actual: Option<&T>, requested: Option<&T>) -> bool {
    requested.is_some() && actual != requested
}

// Java ConcurrencyControlConfig.normalize, used only when comparing a desired
// spec against deployment details returned by a Java control plane.
fn java_deployment_control(requested: &ConcurrencyControlConfig) -> ConcurrencyControlConfig {
    use ConcurrencyControlMode::{AdaptivePerPod, Budgeted, Fixed, Sojourn, StaticPerPod};
    let mode = requested.mode.unwrap_or(Fixed);
    let mut expected = ConcurrencyControlConfig {
        mode: Some(mode),
        target_in_flight_per_pod: None,
        min_target_in_flight_per_pod: None,
        max_target_in_flight_per_pod: None,
        upscale_cooldown_ms: None,
        downscale_cooldown_ms: None,
        high_load_threshold: None,
        low_load_threshold: None,
        target_latency_ms: None,
        weight: None,
    };
    let min = requested.min_target_in_flight_per_pod.unwrap_or(1).max(1);
    match mode {
        Fixed => {}
        Budgeted | Sojourn => {
            expected.min_target_in_flight_per_pod = Some(min);
            expected.max_target_in_flight_per_pod = requested
                .max_target_in_flight_per_pod
                .map(|max| max.max(min));
            expected.target_latency_ms = Some(
                requested
                    .target_latency_ms
                    .filter(|&ms| ms > 0)
                    .unwrap_or(250),
            );
            if mode == Budgeted {
                expected.weight = Some(
                    requested
                        .weight
                        .filter(|&weight| weight > 0.0)
                        .unwrap_or(1.0),
                );
            }
        }
        StaticPerPod | AdaptivePerPod => {
            let max = requested.max_target_in_flight_per_pod.unwrap_or(8).max(1);
            let min = min.min(max);
            expected.min_target_in_flight_per_pod = Some(min);
            expected.max_target_in_flight_per_pod = Some(max);
            expected.target_in_flight_per_pod = Some(
                requested
                    .target_in_flight_per_pod
                    .unwrap_or(2)
                    .clamp(min, max),
            );
            expected.upscale_cooldown_ms = Some(requested.upscale_cooldown_ms.unwrap_or(30_000));
            expected.downscale_cooldown_ms =
                Some(requested.downscale_cooldown_ms.unwrap_or(60_000));
            expected.high_load_threshold = Some(requested.high_load_threshold.unwrap_or(0.5));
            expected.low_load_threshold = Some(requested.low_load_threshold.unwrap_or(0.15));
        }
    }
    expected
}
