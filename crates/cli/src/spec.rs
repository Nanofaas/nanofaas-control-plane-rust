use crate::CliError;
use crate::input::{MAX_SPEC_BYTES, read_file_capped};
use nanofaas_protocol::{
    ConcurrencyControlConfig, ExecutionMode, FunctionEnv, FunctionResponse, OffloadPolicy,
    ResourceSpec, RuntimeMode, ScalingConfig, ScalingMetric,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    image: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    env: Option<FunctionEnv>,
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
        self.image.is_none()
            && self.env.is_none()
            && self.concurrency.is_none()
            && self.timeout_ms.is_none()
            && self.max_retries.is_none()
            && self.concurrency_control.is_none()
    }
}

impl Spec {
    pub(crate) fn has_immutable_differences(&self, current: &FunctionResponse) -> bool {
        let mode = self.execution_mode.unwrap_or(ExecutionMode::Deployment);
        let actual_scaling = current.scaling_config.as_ref();
        let scaling_differs = self.scaling_config.as_ref().is_some_and(|scaling| {
            let actual_metrics = actual_scaling.and_then(|s| s.metrics.as_ref());
            let metrics_differ = differs(actual_metrics, scaling.metrics.as_ref())
                && !(mode == ExecutionMode::Deployment
                    && scaling.metrics.as_ref().is_some_and(Vec::is_empty)
                    && actual_metrics.map(Vec::as_slice)
                        == Some(&[ScalingMetric::default_queue_depth()]));
            differs(
                actual_scaling.and_then(|s| s.strategy.as_ref()),
                scaling.strategy.as_ref(),
            ) || differs(
                actual_scaling.and_then(|s| s.min_replicas.as_ref()),
                scaling.min_replicas.as_ref(),
            ) || differs(
                actual_scaling.and_then(|s| s.max_replicas.as_ref()),
                scaling.max_replicas.as_ref(),
            ) || metrics_differ
        });
        current.requested_execution_mode != mode
            || (!(mode == ExecutionMode::Deployment && current.managed_deployment())
                && (differs(Some(&current.image), self.image.as_ref())
                    || differs(Some(&current.env), self.env.as_ref())))
            || differs(Some(&current.command), self.command.as_ref())
            || differs(current.resources.as_ref(), self.resources.as_ref())
            || differs(Some(&current.queue_size), self.queue_size.as_ref())
            || (mode != ExecutionMode::Deployment
                && differs(current.endpoint_url.as_ref(), self.endpoint_url.as_ref()))
            || differs(current.runtime_mode.as_ref(), self.runtime_mode.as_ref())
            || differs(
                current.runtime_command.as_ref(),
                self.runtime_command.as_ref(),
            )
            || scaling_differs
            || differs(
                current.image_pull_secrets.as_ref(),
                self.image_pull_secrets.as_ref(),
            )
            || differs(current.offload.as_ref(), self.offload.as_ref())
    }

    pub(crate) fn mutable_patch(&self, current: &FunctionResponse) -> FunctionPatch {
        let actual_control = current
            .scaling_config
            .as_ref()
            .and_then(|s| s.concurrency_control.as_ref());
        let requested_control = self
            .scaling_config
            .as_ref()
            .and_then(|s| s.concurrency_control.as_ref());
        let concurrency_control = requested_control
            .filter(|&requested| {
                // Older catalogs can still return the requested block without its defaults.
                differs(actual_control, Some(requested))
                    && actual_control != Some(&requested.normalized())
            })
            .cloned();
        // GET exposes the desired template even if its rollout still needs a retry.
        let managed = current.managed_deployment()
            && self.execution_mode.unwrap_or(ExecutionMode::Deployment)
                == ExecutionMode::Deployment;
        FunctionPatch {
            image: self.image.clone().filter(|_| managed),
            env: self.env.clone().filter(|_| managed),
            concurrency: self
                .concurrency
                .filter(|&value| value != current.concurrency),
            timeout_ms: self.timeout_ms.filter(|&value| value != current.timeout_ms),
            max_retries: self
                .max_retries
                .filter(|&value| value != current.max_retries),
            concurrency_control,
        }
    }
}

impl From<FunctionResponse> for Spec {
    fn from(current: FunctionResponse) -> Self {
        Self {
            name: Some(current.name),
            image: Some(current.image),
            command: Some(current.command),
            env: Some(current.env),
            resources: current.resources,
            timeout_ms: Some(current.timeout_ms),
            concurrency: Some(current.concurrency),
            queue_size: Some(current.queue_size),
            max_retries: Some(current.max_retries),
            endpoint_url: current.endpoint_url,
            execution_mode: Some(current.requested_execution_mode),
            runtime_mode: current.runtime_mode,
            runtime_command: current.runtime_command,
            scaling_config: current.scaling_config,
            image_pull_secrets: current.image_pull_secrets,
            offload: current.offload,
        }
    }
}

fn differs<T: PartialEq>(actual: Option<&T>, requested: Option<&T>) -> bool {
    requested.is_some() && actual != requested
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn current_function() -> FunctionResponse {
        serde_json::from_value(json!({
            "name": "echo",
            "image": "img:v1",
            "command": ["run"],
            "env": {"A":"1"},
            "resources": {"requests":{"cpu":0.25,"memoryMiB":128}},
            "timeoutMs": 5000,
            "concurrency": 1,
            "queueSize": 10,
            "maxRetries": 0,
            "endpointUrl": "http://example.invalid/invoke",
            "requestedExecutionMode": "EXTERNAL",
            "effectiveExecutionMode": "EXTERNAL",
            "runtimeMode": "HTTP",
            "runtimeCommand": "serve",
            "scalingConfig": {"strategy":"INTERNAL","minReplicas":1,"maxReplicas":3,"metrics":[]},
            "imagePullSecrets": ["secret"]
        }))
        .unwrap()
    }

    #[test]
    fn managed_apply_replays_explicit_template_even_after_desired_state_is_saved() {
        let mut current = current_function();
        current.requested_execution_mode = ExecutionMode::Deployment;
        current.effective_execution_mode = ExecutionMode::Deployment;
        current.deployment_backend = Some("k8s".into());
        let mut desired = Spec::from(current.clone());
        assert!(!desired.mutable_patch(&current).is_empty());
        desired.image = Some("img:v2".into());
        desired.env = Some(FunctionEnv::new());
        assert!(!desired.has_immutable_differences(&current));
        assert_eq!(
            serde_json::to_value(desired.mutable_patch(&current)).unwrap(),
            json!({"image":"img:v2","env":{}})
        );
        current.deployment_backend = None;
        assert!(desired.has_immutable_differences(&current));
    }

    #[test]
    fn apply_requires_replacement_when_an_explicit_immutable_field_changes() {
        let current = current_function();
        let baseline = Spec::from(current.clone());
        assert!(!baseline.has_immutable_differences(&current));
        let document = serde_json::to_value(baseline).unwrap();
        for (field, replacement) in [
            ("/image", json!("img:v2")),
            ("/command", json!(["other"])),
            ("/env", json!({"B":"2"})),
            ("/resources/requests/memoryMiB", json!(256)),
            ("/queueSize", json!(99)),
            ("/endpointUrl", json!("http://other.invalid/invoke")),
            ("/executionMode", json!("DEPLOYMENT")),
            ("/executionMode", Value::Null),
            ("/runtimeMode", json!("STDIO")),
            ("/runtimeCommand", json!("other")),
            ("/scalingConfig/strategy", json!("HPA")),
            ("/scalingConfig/minReplicas", json!(2)),
            ("/scalingConfig/maxReplicas", json!(5)),
            (
                "/scalingConfig/metrics",
                json!([{"type":"cpu","target":"50","query":"rate(...)"}]),
            ),
            ("/imagePullSecrets", json!(["other-secret"])),
            ("/offload", json!({"mode":"always"})),
        ] {
            let mut changed = document.clone();
            *changed.pointer_mut(field).unwrap() = replacement;
            let requested: Spec = serde_json::from_value(changed).unwrap();
            assert!(requested.has_immutable_differences(&current), "{field}");
            assert!(requested.mutable_patch(&current).is_empty(), "{field}");
        }
    }

    #[test]
    fn apply_accepts_omitted_optional_and_provider_derived_fields() {
        let mut current = current_function();
        current.requested_execution_mode = ExecutionMode::Deployment;
        current.effective_execution_mode = ExecutionMode::Deployment;
        current.offload = Some(serde_json::from_value(json!({"mode":"always"})).unwrap());
        let mut requested = Spec::from(current.clone());
        assert!(!requested.has_immutable_differences(&current));

        requested.offload = Some(serde_json::from_value(json!({"mode":"pressure"})).unwrap());
        assert!(requested.has_immutable_differences(&current));

        requested.offload = None;
        requested.runtime_mode = None;
        requested.endpoint_url = Some("http://different.invalid/invoke".into());
        assert!(!requested.has_immutable_differences(&current));
        assert!(requested.mutable_patch(&current).is_empty());
    }

    #[test]
    fn apply_accepts_defaulted_deployment_metrics() {
        let mut current = current_function();
        current.requested_execution_mode = ExecutionMode::Deployment;
        current.effective_execution_mode = ExecutionMode::Deployment;
        current.scaling_config.as_mut().unwrap().metrics =
            Some(serde_json::from_value(json!([{"type":"queue_depth","target":"5"}])).unwrap());
        let mut desired = Spec::from(current.clone());
        desired.scaling_config.as_mut().unwrap().metrics = Some(Vec::new());
        assert!(!desired.has_immutable_differences(&current));

        current
            .scaling_config
            .as_mut()
            .unwrap()
            .metrics
            .as_mut()
            .unwrap()[0]
            .target = Some("9".into());
        assert!(desired.has_immutable_differences(&current));
    }

    #[test]
    fn apply_patch_only_contains_explicit_mutable_differences() {
        let mut current = current_function();
        current.scaling_config.as_mut().unwrap().concurrency_control =
            Some(serde_json::from_value(json!({"mode":"FIXED"})).unwrap());
        let baseline = Spec::from(current.clone());
        assert!(baseline.mutable_patch(&current).is_empty());

        let absent = Spec {
            scaling_config: Some(serde_json::from_value(json!({"strategy":"HPA"})).unwrap()),
            ..Spec::default()
        };
        assert!(absent.mutable_patch(&current).is_empty());

        let mut requested = baseline.clone();
        requested.concurrency = Some(4);
        requested.timeout_ms = Some(7000);
        requested.max_retries = Some(3);
        assert!(!requested.has_immutable_differences(&current));
        assert_eq!(
            serde_json::to_value(requested.mutable_patch(&current)).unwrap(),
            json!({"concurrency":4,"timeoutMs":7000,"maxRetries":3})
        );

        let mut requested = baseline;
        let control =
            serde_json::from_value(json!({"mode":"BUDGETED","targetLatencyMs":120})).unwrap();
        requested
            .scaling_config
            .as_mut()
            .unwrap()
            .concurrency_control = Some(control);
        let patch = requested.mutable_patch(&current);
        assert!(!requested.has_immutable_differences(&current));
        assert_eq!(
            patch.concurrency_control.as_ref(),
            requested
                .scaling_config
                .as_ref()
                .unwrap()
                .concurrency_control
                .as_ref()
        );
        assert_eq!(
            (patch.concurrency, patch.timeout_ms, patch.max_retries),
            (None, None, None)
        );
    }

    #[test]
    fn apply_does_not_repeat_a_converged_concurrency_control_patch() {
        let cases = [
            (
                ExecutionMode::Deployment,
                json!({
                    "mode":"STATIC_PER_POD","targetInFlightPerPod":2,"minTargetInFlightPerPod":1,
                    "maxTargetInFlightPerPod":8,"upscaleCooldownMs":30_000,"downscaleCooldownMs":60_000,
                    "highLoadThreshold":0.5,"lowLoadThreshold":0.15
                }),
                "STATIC_PER_POD",
            ),
            (
                ExecutionMode::Deployment,
                json!({"mode":"BUDGETED","minTargetInFlightPerPod":1,"targetLatencyMs":250,"weight":1.0}),
                "BUDGETED",
            ),
            (
                ExecutionMode::External,
                json!({"mode":"BUDGETED"}),
                "BUDGETED",
            ),
            (
                ExecutionMode::External,
                json!({"mode":"BUDGETED","minTargetInFlightPerPod":1,"targetLatencyMs":250,"weight":1.0}),
                "BUDGETED",
            ),
        ];
        for (execution_mode, stored_control, control_mode) in cases {
            let mut current = current_function();
            current.requested_execution_mode = execution_mode;
            current.effective_execution_mode = execution_mode;
            current.scaling_config.as_mut().unwrap().concurrency_control =
                Some(serde_json::from_value(stored_control).unwrap());
            let mut desired = Spec::from(current.clone());
            desired.scaling_config.as_mut().unwrap().concurrency_control =
                Some(serde_json::from_value(json!({"mode":control_mode})).unwrap());
            assert!(
                !desired.has_immutable_differences(&current),
                "{control_mode}"
            );
            assert!(desired.mutable_patch(&current).is_empty(), "{control_mode}");
        }
    }
}
