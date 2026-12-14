use crate::config::FunctionDefaults;
use crate::java_text::java_is_blank;
use nanofaas_protocol::{
    CapabilityUnavailable, ExecutionMode, FunctionEnv, FunctionResponse, FunctionSpec,
    ResourceQuantity, ResourceSpec, ScalingConfig, ScalingMetric, ScalingStrategy,
};
use std::collections::BTreeMap;
use std::time::Duration;

const SUPPORTED_INTERNAL_SCALING_METRICS: [&str; 3] = ["queue_depth", "in_flight", "rps"];

#[derive(Debug, Clone)]
pub struct ResolvedFunctionSpec {
    pub name: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: FunctionEnv,
    pub resources: Option<ResourceSpec>,
    pub timeout_ms: i32,
    pub concurrency: i32,
    pub queue_size: i32,
    pub max_retries: i32,
    pub endpoint_url: Option<String>,
    pub execution_mode: ExecutionMode,
    pub runtime_mode: Option<nanofaas_protocol::RuntimeMode>,
    pub runtime_command: Option<String>,
    pub scaling_config: Option<ScalingConfig>,
    pub image_pull_secrets: Option<Vec<Option<String>>>,
    pub offload: Option<nanofaas_protocol::OffloadPolicy>,
}

impl ResolvedFunctionSpec {
    /// The durable Java `FunctionSpec` shape after resolver defaults.
    ///
    /// Catalog publication stores the resolved spec, not the public response:
    /// recovery needs command/env/resource/scaling fields that the response
    /// omits when null. The field order matches the Java record so a loaded
    /// snapshot is rewritten deterministically.
    pub fn to_function_spec(&self) -> FunctionSpec {
        FunctionSpec {
            name: Some(self.name.clone()),
            image: Some(self.image.clone()),
            command: Some(self.command.clone()),
            env: Some(self.env.clone()),
            resources: self.resources.clone(),
            timeout_ms: Some(self.timeout_ms),
            concurrency: Some(self.concurrency),
            queue_size: Some(self.queue_size),
            max_retries: Some(self.max_retries),
            endpoint_url: self.endpoint_url.clone(),
            execution_mode: Some(self.execution_mode),
            runtime_mode: self.runtime_mode,
            runtime_command: self.runtime_command.clone(),
            scaling_config: self.scaling_config.clone(),
            image_pull_secrets: self.image_pull_secrets.clone(),
            offload: self.offload.clone(),
        }
    }

    pub fn to_response(&self) -> FunctionResponse {
        FunctionResponse {
            name: self.name.clone(),
            image: self.image.clone(),
            command: self.command.clone(),
            env: self.env.clone(),
            resources: self.resources.clone(),
            timeout_ms: self.timeout_ms,
            concurrency: self.concurrency,
            queue_size: self.queue_size,
            max_retries: self.max_retries,
            endpoint_url: self.endpoint_url.clone(),
            requested_execution_mode: self.execution_mode,
            effective_execution_mode: self.execution_mode,
            deployment_backend: None,
            degradation_reason: None,
            runtime_mode: self.runtime_mode,
            runtime_command: self.runtime_command.clone(),
            scaling_config: self.scaling_config.clone(),
            image_pull_secrets: self.image_pull_secrets.clone(),
            offload: self.offload.clone(),
            deployment_objects: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveError {
    pub message: String,
}

/// Bean Validation defaults mirrored from the Java `FunctionSpec`.
///
/// This covers the constraints used by the management API; it deliberately
/// does not emulate Spring's binding or the whole validation framework.
pub fn validate_spec(spec: &FunctionSpec) -> Vec<String> {
    let mut details = Vec::new();
    if spec.name.as_deref().is_none_or(java_is_blank) {
        details.push("name: must not be blank".to_string());
    }
    if spec.image.as_deref().is_none_or(java_is_blank) {
        details.push("image: must not be blank".to_string());
    }
    if let Some(resources) = &spec.resources {
        validate_resources(resources, &mut details);
    }
    validate_min(spec.timeout_ms, 1, "timeoutMs", &mut details);
    validate_min(spec.concurrency, 1, "concurrency", &mut details);
    validate_min(spec.queue_size, 1, "queueSize", &mut details);
    validate_min(spec.max_retries, 0, "maxRetries", &mut details);
    if let Some(scaling) = &spec.scaling_config {
        validate_min(
            scaling.min_replicas,
            0,
            "scalingConfig.minReplicas",
            &mut details,
        );
        validate_min(
            scaling.max_replicas,
            0,
            "scalingConfig.maxReplicas",
            &mut details,
        );
    }
    details
}

fn validate_min(value: Option<i32>, minimum: i32, field: &str, details: &mut Vec<String>) {
    if value.is_some_and(|value| value < minimum) {
        details.push(format!(
            "{field}: must be greater than or equal to {minimum}"
        ));
    }
}

fn validate_resources(resources: &ResourceSpec, details: &mut Vec<String>) {
    if let Some(quantity) = &resources.requests {
        validate_quantity(quantity, "resources.requests", details);
    }
    if let Some(quantity) = &resources.limits {
        validate_quantity(quantity, "resources.limits", details);
    }
    if let (Some(requests), Some(limits)) = (&resources.requests, &resources.limits) {
        let cpu_exceeds = matches!(
            (requests.cpu.as_ref().and_then(serde_json::Number::as_f64), limits.cpu.as_ref().and_then(serde_json::Number::as_f64)),
            (Some(request), Some(limit)) if request > limit
        );
        let memory_exceeds = matches!(
            (requests.memory_mib, limits.memory_mib),
            (Some(request), Some(limit)) if request > limit
        );
        if cpu_exceeds || memory_exceeds {
            details.push("resources: resource request must not exceed limit".to_string());
        }
    }
}

fn validate_quantity(quantity: &ResourceQuantity, path: &str, details: &mut Vec<String>) {
    if let Some(cpu) = &quantity.cpu {
        if !cpu
            .as_f64()
            .is_some_and(|value| value.is_finite() && value > 0.0)
        {
            details.push(format!("{path}.cpu: must be greater than 0"));
        } else if !cpu_fits_digits(cpu) {
            details.push(format!(
                "{path}.cpu: numeric value out of bounds (<9 digits>.<3 digits> expected)"
            ));
        }
    }
    if quantity.memory_mib.is_some_and(|memory| memory <= 0) {
        details.push(format!("{path}.memoryMiB: must be greater than 0"));
    }
}

fn cpu_fits_digits(value: &serde_json::Number) -> bool {
    // Match BigDecimal's precision/scale before any floating-point conversion.
    // Trailing fractional zeroes count toward Java's @Digits constraint too.
    let text = value.as_str().trim_start_matches('-');
    let (mantissa, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
    let Ok(exponent) = exponent.parse::<i64>() else {
        return false;
    };
    let fraction = mantissa.split_once('.').map_or(0, |(_, tail)| tail.len()) as i64;
    let precision = mantissa
        .bytes()
        .filter(|digit| *digit != b'.')
        .skip_while(|digit| *digit == b'0')
        .count() as i64;
    let Some(scale) = fraction.checked_sub(exponent) else {
        return false;
    };
    let Some(integer_digits) = precision.checked_sub(scale) else {
        return false;
    };
    integer_digits <= 9 && scale <= 3
}

/// Applies the Java `FunctionSpecResolver` defaults to an incoming function spec.
///
/// `defaults` is the configured `nanofaas.defaults` value; it is only used for
/// fields the request omitted. The timeout/retry budget against
/// `execution_max_lifetime` is checked after those defaults are applied.
pub fn resolve(
    spec: FunctionSpec,
    defaults: FunctionDefaults,
    execution_max_lifetime: Duration,
) -> Result<ResolvedFunctionSpec, ResolveError> {
    let name = spec.name.ok_or_else(|| ResolveError {
        message: "name is required".to_string(),
    })?;
    let image = spec.image.ok_or_else(|| ResolveError {
        message: "image is required".to_string(),
    })?;
    let execution_mode = spec.execution_mode.unwrap_or(ExecutionMode::Deployment);
    let scaling_config = if execution_mode == ExecutionMode::Deployment {
        Some(resolve_deployment_scaling(
            spec.scaling_config.unwrap_or_default(),
        )?)
    } else {
        spec.scaling_config.map(|mut scaling| {
            if let Some(control) = &scaling.concurrency_control {
                scaling.concurrency_control = Some(control.normalized());
            }
            scaling
        })
    };
    let timeout_ms = spec.timeout_ms.unwrap_or(defaults.timeout_ms);
    let max_retries = spec.max_retries.unwrap_or(defaults.max_retries);
    let budget_ms = i64::from(timeout_ms) * (i64::from(max_retries) + 1);
    // Java `FunctionSpecResolver` deliberately compares the attempt budget
    // with `maxLifetime.toMillis()`, which floors sub-millisecond precision.
    // A `Duration` whose millisecond value does not fit `long` saturates here
    // instead of panicking; Java's `toMillis()` would throw instead.
    let max_lifetime_ms = i64::try_from(execution_max_lifetime.as_millis()).unwrap_or(i64::MAX);
    if budget_ms >= max_lifetime_ms {
        return Err(ResolveError {
            message: format!(
                "timeoutMs x (maxRetries + 1) = {budget_ms} ms must be shorter than nanofaas.execution-store.max-lifetime ({max_lifetime_ms} ms): the execution would expire before its attempts could finish"
            ),
        });
    }
    Ok(ResolvedFunctionSpec {
        name,
        image,
        command: spec.command.unwrap_or_default(),
        env: spec.env.unwrap_or_default(),
        resources: spec.resources,
        timeout_ms,
        concurrency: spec.concurrency.unwrap_or(defaults.concurrency),
        queue_size: spec.queue_size.unwrap_or(defaults.queue_size),
        max_retries,
        endpoint_url: spec.endpoint_url,
        execution_mode,
        runtime_mode: spec.runtime_mode,
        runtime_command: spec.runtime_command,
        scaling_config,
        image_pull_secrets: spec.image_pull_secrets,
        offload: spec.offload,
    })
}

fn resolve_deployment_scaling(scaling: ScalingConfig) -> Result<ScalingConfig, ResolveError> {
    let strategy = scaling.strategy.unwrap_or(ScalingStrategy::Internal);
    let metrics = scaling
        .metrics
        .filter(|metrics| !metrics.is_empty())
        .unwrap_or_else(|| vec![ScalingMetric::default_queue_depth()]);
    if strategy == ScalingStrategy::Internal {
        for metric in &metrics {
            let metric_type = metric.r#type.as_deref();
            if !metric_type.is_some_and(|value| SUPPORTED_INTERNAL_SCALING_METRICS.contains(&value))
            {
                return Err(ResolveError {
                    message: format!(
                        "Unsupported INTERNAL scaling metric: {}",
                        metric_type.unwrap_or("null")
                    ),
                });
            }
        }
    }
    let min_replicas = scaling.min_replicas.unwrap_or(1);
    let max_replicas = scaling.max_replicas.unwrap_or(10);
    if min_replicas < 0 {
        return Err(ResolveError {
            message: "minReplicas must be >= 0".to_string(),
        });
    }
    if max_replicas < 1 {
        return Err(ResolveError {
            message: "maxReplicas must be >= 1".to_string(),
        });
    }
    if min_replicas > max_replicas {
        return Err(ResolveError {
            message: "minReplicas must be <= maxReplicas".to_string(),
        });
    }
    Ok(ScalingConfig {
        strategy: Some(strategy),
        min_replicas: Some(min_replicas),
        max_replicas: Some(max_replicas),
        metrics: Some(metrics),
        concurrency_control: Some(scaling.concurrency_control.unwrap_or_default().normalized()),
    })
}

/// Refusal for a validated function when the process has no managed provider.
/// An omitted execution mode has already resolved to DEPLOYMENT at this point.
pub fn capability_refusal(spec: &ResolvedFunctionSpec) -> Option<CapabilityUnavailable> {
    if spec.execution_mode != ExecutionMode::Deployment {
        return None;
    }
    Some(CapabilityUnavailable {
        error: "PORTING_CAPABILITY_UNAVAILABLE".to_string(),
        message: "Capability unavailable in experimental M1".to_string(),
        capability: "execution-mode".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn one_millisecond_budget() -> FunctionSpec {
        serde_json::from_value(json!({
            "name": "floor",
            "image": "unused",
            "executionMode": "LOCAL",
            "timeoutMs": 1,
            "maxRetries": 0
        }))
        .expect("spec JSON")
    }

    fn defaults() -> FunctionDefaults {
        FunctionDefaults::default()
    }

    #[test]
    fn attempt_budget_uses_the_java_millisecond_floor() {
        // 1.000001 ms floors to 1 ms, so a 1 ms budget does not fit.
        let error = resolve(
            one_millisecond_budget(),
            defaults(),
            Duration::from_nanos(1_000_001),
        )
        .expect_err("must reject");
        assert!(
            error.message.contains("must be shorter"),
            "{}",
            error.message
        );
        // Exactly 1 ms also floors to 1 ms and rejects.
        assert!(
            resolve(
                one_millisecond_budget(),
                defaults(),
                Duration::from_millis(1)
            )
            .is_err()
        );
        // 1.000001 seconds floors to 1000 ms, so a 1 ms budget fits.
        assert!(
            resolve(
                one_millisecond_budget(),
                defaults(),
                Duration::from_nanos(1_000_000_001)
            )
            .is_ok()
        );
        // Sub-millisecond max lifetime floors to 0 ms and rejects any budget.
        assert!(
            resolve(
                one_millisecond_budget(),
                defaults(),
                Duration::from_nanos(999_999)
            )
            .is_err()
        );
        // A millisecond value that does not fit `long` saturates instead of
        // panicking; Java's `toMillis()` would throw.
        assert!(
            resolve(
                one_millisecond_budget(),
                defaults(),
                Duration::from_secs(u64::MAX)
            )
            .is_ok()
        );
    }

    #[test]
    fn resolver_preserves_env_order_in_durable_spec_and_response() {
        let spec: FunctionSpec = serde_json::from_str(
            r#"{"name":"env","image":"unused","executionMode":"LOCAL","env":{"Z_BASE":"value","A_USE":"$(Z_BASE)","M_USE":"$(A_USE)"}}"#,
        )
        .expect("spec JSON");
        let resolved = resolve(spec, defaults(), Duration::from_secs(30 * 60)).expect("valid spec");
        assert_eq!(
            resolved.env.keys().cloned().collect::<Vec<_>>(),
            ["Z_BASE", "A_USE", "M_USE"]
        );

        let durable = resolved.to_function_spec();
        assert_eq!(
            durable
                .env
                .as_ref()
                .expect("durable env")
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            ["Z_BASE", "A_USE", "M_USE"]
        );

        let response = resolved.to_response();
        assert_eq!(
            response.env.keys().cloned().collect::<Vec<_>>(),
            ["Z_BASE", "A_USE", "M_USE"]
        );
    }

    #[test]
    fn resolver_preserves_nullable_image_pull_secrets_in_durable_spec_and_response() {
        let spec: FunctionSpec = serde_json::from_str(
            r#"{"name":"pull","image":"unused","executionMode":"LOCAL","imagePullSecrets":[null,"","  secret  ","secret",null]}"#,
        )
        .expect("spec JSON");
        let expected = serde_json::json!([null, "", "  secret  ", "secret", null]);
        let resolved = resolve(spec, defaults(), Duration::from_secs(30 * 60)).expect("valid spec");
        assert_eq!(
            serde_json::to_value(&resolved.image_pull_secrets).expect("resolved secrets"),
            expected
        );

        let durable = resolved.to_function_spec();
        assert_eq!(
            serde_json::to_value(&durable.image_pull_secrets).expect("durable secrets"),
            expected
        );

        let response = resolved.to_response();
        assert_eq!(
            serde_json::to_value(&response.image_pull_secrets).expect("response secrets"),
            expected
        );
    }

    #[test]
    fn resolver_carries_every_explicit_field_into_the_catalog_spec() {
        let spec: FunctionSpec = serde_json::from_value(json!({
            "name":"fn", "image":"img:latest", "command":["java"], "env":{"K":"V"},
            "resources":{"requests":{"cpu":0.05,"memoryMiB":128},"limits":{"cpu":1,"memoryMiB":256}},
            "timeoutMs":5000, "concurrency":2, "queueSize":50, "maxRetries":1,
            "endpointUrl":"http://svc", "executionMode":"EXTERNAL", "runtimeMode":"STDIO",
            "runtimeCommand":"cmd", "scalingConfig":{"strategy":"INTERNAL","minReplicas":1,"maxReplicas":10,"metrics":[]},
            "imagePullSecrets":["pull-secret"], "offload":{"enabled":true,"targetUrl":"http://cloud:8080","mode":"always"}
        })).unwrap();
        for (field, value) in serde_json::to_value(&spec).unwrap().as_object().unwrap() {
            assert!(!value.is_null(), "the fixture must populate {field}");
        }
        let resolved = resolve(spec.clone(), defaults(), Duration::from_secs(30 * 60)).unwrap();
        assert_eq!(resolved.to_function_spec(), spec);
    }

    #[cfg(feature = "autoscaler")]
    #[test]
    fn deployment_scaling_defaults_make_omitted_and_partial_configs_autoscale_targets() {
        use crate::catalog::CatalogEntry;
        use crate::registry::Registry;

        for (mode, scaling, strategy, maximum, target_count) in [
            ("DEPLOYMENT", serde_json::Value::Null, "INTERNAL", 10, 1),
            ("DEPLOYMENT", json!({"maxReplicas":5}), "INTERNAL", 5, 1),
            ("DEPLOYMENT", json!({"strategy":"HPA"}), "HPA", 10, 0),
            ("DEPLOYMENT", json!({"strategy":"NONE"}), "NONE", 10, 0),
            (
                "DEPLOYMENT",
                json!({"strategy":"INTERNAL","maxReplicas":5,"metrics":[]}),
                "INTERNAL",
                5,
                1,
            ),
            (
                "LOCAL",
                json!({"strategy":"INTERNAL","maxReplicas":5}),
                "INTERNAL",
                5,
                0,
            ),
        ] {
            let input: FunctionSpec = serde_json::from_value(json!({
                "name":"fn", "image":"img:latest", "executionMode":mode, "scalingConfig":scaling
            }))
            .unwrap();
            let spec = resolve(input, defaults(), Duration::from_secs(30 * 60)).unwrap();
            let mut registry = Registry::new();
            let response = registry
                .register_entry(CatalogEntry::new(spec.to_function_spec(), None), 1, 1 << 20)
                .unwrap();
            let config = serde_json::to_value(response.scaling_config).unwrap();
            assert_eq!(config["strategy"], strategy);
            assert_eq!(config["maxReplicas"], maximum);
            if mode == "DEPLOYMENT" {
                assert_eq!(config["minReplicas"], 1);
                assert_eq!(
                    config["metrics"],
                    json!([{"type":"queue_depth","target":"5","query":null}])
                );
                assert_eq!(config["concurrencyControl"]["mode"], "FIXED");
            } else {
                assert!(config["minReplicas"].is_null());
                assert!(config["metrics"].is_null());
                assert!(config["concurrencyControl"].is_null());
            }
            assert_eq!(
                registry.autoscale_targets().len(),
                target_count,
                "{mode} {scaling}"
            );
        }
    }

    #[cfg(feature = "concurrency-control")]
    #[test]
    fn deployment_static_per_pod_defaults_and_clamps_targets_before_admission() {
        use crate::concurrency_control::api::ControllerDecision;

        for (control, ready, target, min, max, effective) in [
            (json!({"mode":"STATIC_PER_POD"}), 4, 2, 1, 8, 8),
            (
                json!({"mode":"STATIC_PER_POD","targetInFlightPerPod":2}),
                4,
                2,
                1,
                8,
                8,
            ),
            (
                json!({"mode":"STATIC_PER_POD","targetInFlightPerPod":50,"minTargetInFlightPerPod":10,"maxTargetInFlightPerPod":3}),
                2,
                3,
                3,
                3,
                6,
            ),
            (
                json!({"mode":"STATIC_PER_POD","targetInFlightPerPod":3,"minTargetInFlightPerPod":3,"maxTargetInFlightPerPod":3}),
                2,
                3,
                3,
                3,
                6,
            ),
        ] {
            let input: FunctionSpec = serde_json::from_value(json!({
                "name":"fn", "image":"img:latest", "executionMode":"DEPLOYMENT", "concurrency":12,
                "scalingConfig":{"strategy":"INTERNAL","minReplicas":1,"maxReplicas":5,"concurrencyControl":control}
            })).unwrap();
            let resolved = resolve(input, defaults(), Duration::from_secs(30 * 60)).unwrap();
            let spec = resolved.to_function_spec();
            let control = spec
                .scaling_config
                .as_ref()
                .and_then(|c| c.concurrency_control.as_ref())
                .unwrap();
            assert_eq!(control.target_in_flight_per_pod, Some(target));
            assert_eq!(control.min_target_in_flight_per_pod, Some(min));
            assert_eq!(control.max_target_in_flight_per_pod, Some(max));
            assert_eq!(
                ControllerDecision::for_static(spec.concurrency.unwrap(), Some(control), ready).0,
                effective
            );
        }
    }

    #[test]
    fn external_functions_normalize_explicit_control_without_defaulting_replica_scaling() {
        for (requested, expected) in [
            (json!({"targetInFlightPerPod":60}), json!({"mode":"FIXED"})),
            (
                json!({"mode":"ADAPTIVE_PER_POD","upscaleCooldownMs":12}),
                json!({"mode":"ADAPTIVE_PER_POD","targetInFlightPerPod":2,
                    "minTargetInFlightPerPod":1,"maxTargetInFlightPerPod":8,
                    "upscaleCooldownMs":12,"downscaleCooldownMs":60_000,
                    "highLoadThreshold":0.5,"lowLoadThreshold":0.15}),
            ),
            (
                json!({"mode":"BUDGETED","targetLatencyMs":0,"weight":-1}),
                json!({"mode":"BUDGETED","targetLatencyMs":250,"weight":1.0,"minTargetInFlightPerPod":1}),
            ),
            (
                json!({"mode":"SOJOURN","minTargetInFlightPerPod":3,"maxTargetInFlightPerPod":1}),
                json!({"mode":"SOJOURN","targetLatencyMs":250,"minTargetInFlightPerPod":3,"maxTargetInFlightPerPod":3}),
            ),
        ] {
            let input: FunctionSpec = serde_json::from_value(json!({
                "name":"fn", "image":"img:latest", "executionMode":"EXTERNAL",
                "scalingConfig":{"concurrencyControl":requested}
            }))
            .unwrap();
            let expected: ScalingConfig = serde_json::from_value(json!({
                "concurrencyControl":expected
            }))
            .unwrap();
            let resolved = resolve(input, defaults(), Duration::from_secs(30 * 60)).unwrap();
            assert_eq!(resolved.scaling_config, Some(expected));
        }
    }

    #[test]
    fn resolver_rejects_invalid_replica_bounds_and_unsupported_metrics() {
        for (scaling, message) in [
            (
                json!({"strategy":"INTERNAL","minReplicas":6,"maxReplicas":5}),
                "minReplicas must be <= maxReplicas",
            ),
            (
                json!({"strategy":"INTERNAL","minReplicas":-1,"maxReplicas":5}),
                "minReplicas must be >= 0",
            ),
            (
                json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":0}),
                "maxReplicas must be >= 1",
            ),
            (
                json!({"strategy":"INTERNAL","minReplicas":1,"maxReplicas":5,"metrics":[{"type":"cpu","target":"80"}]}),
                "Unsupported INTERNAL scaling metric: cpu",
            ),
        ] {
            let spec = serde_json::from_value(json!({
                "name":"fn", "image":"img:latest", "executionMode":"DEPLOYMENT", "scalingConfig":scaling
            })).unwrap();
            let result = resolve(spec, defaults(), Duration::from_secs(30 * 60));
            assert_eq!(result.unwrap_err().message, message);
        }
    }

    #[test]
    fn omitted_fields_use_the_configured_defaults_and_explicit_fields_win() {
        let configured = FunctionDefaults {
            timeout_ms: 4321,
            concurrency: 6,
            queue_size: 12,
            max_retries: 2,
        };
        let lifetime = Duration::from_secs(30 * 60);

        let omitted: FunctionSpec = serde_json::from_value(json!({
            "name": "omitted",
            "image": "unused"
        }))
        .expect("spec JSON");
        let resolved = resolve(omitted.clone(), configured, lifetime).expect("valid spec");
        assert_eq!(resolved.name, "omitted");
        assert_eq!(resolved.execution_mode, ExecutionMode::Deployment);
        assert!(resolved.runtime_mode.is_none());
        assert!(resolved.env.is_empty());
        assert!(resolved.command.is_empty());
        assert_eq!(resolved.timeout_ms, 4321);
        assert_eq!(resolved.concurrency, 6);
        assert_eq!(resolved.queue_size, 12);
        assert_eq!(resolved.max_retries, 2);

        let explicit: FunctionSpec = serde_json::from_value(json!({
            "name": "explicit",
            "image": "unused",
            "executionMode": "LOCAL",
            "timeoutMs": 5000,
            "concurrency": 1,
            "queueSize": 2,
            "maxRetries": 1
        }))
        .expect("spec JSON");
        let resolved = resolve(explicit, configured, lifetime).expect("valid spec");
        assert_eq!(resolved.timeout_ms, 5000);
        assert_eq!(resolved.concurrency, 1);
        assert_eq!(resolved.queue_size, 2);
        assert_eq!(resolved.max_retries, 1);

        // A default that would violate the per-function budget is rejected at
        // resolution, not when the configuration is validated.
        let oversized = FunctionDefaults {
            timeout_ms: 1_800_000,
            max_retries: 0,
            ..configured
        };
        let error = resolve(omitted, oversized, Duration::from_secs(30 * 60))
            .expect_err("default budget must be checked after resolution");
        assert!(
            error.message.contains("must be shorter"),
            "{}",
            error.message
        );

        // An explicit value can override the otherwise-invalid default.
        let override_spec: FunctionSpec = serde_json::from_value(json!({
            "name": "override",
            "image": "unused",
            "executionMode": "LOCAL",
            "timeoutMs": 1,
            "maxRetries": 0
        }))
        .expect("spec JSON");
        assert!(resolve(override_spec, oversized, Duration::from_secs(30 * 60)).is_ok());
    }
}
