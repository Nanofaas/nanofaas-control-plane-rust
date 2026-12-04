//! Typed Kubernetes resource construction for tests and the optional provider.
//!
//! This module is compiled for the private test suite and the optional
//! `k8s-deployment-provider` feature. It exposes no public capability.

use crate::java_text::java_is_blank;
use k8s_openapi::api::apps::v1::{Deployment, DeploymentSpec};
use k8s_openapi::api::autoscaling::v2::{
    CrossVersionObjectReference, ExternalMetricSource, HPAScalingRules, HorizontalPodAutoscaler,
    HorizontalPodAutoscalerBehavior, HorizontalPodAutoscalerSpec, MetricIdentifier, MetricSpec,
    MetricTarget, ResourceMetricSource,
};
use k8s_openapi::api::core::v1::{
    Container, ContainerPort, EnvVar, HTTPGetAction, LocalObjectReference, PodSpec,
    PodTemplateSpec, Probe, ResourceRequirements, Service, ServicePort, ServiceSpec,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use nanofaas_protocol::{
    FunctionSpec, ResourceQuantity, ScalingConfig, ScalingMetric, ScalingStrategy,
};
use std::collections::BTreeMap;

const RESERVED_ENV: [&str; 6] = [
    "FUNCTION_NAME",
    "WARM",
    "TIMEOUT_MS",
    "EXECUTION_MODE",
    "WATCHDOG_CMD",
    "CALLBACK_URL",
];
const HANDLER_TIMEOUT_ENV: &str = "NANOFAAS_HANDLER_TIMEOUT";
const APP_LABEL: &str = "nanofaas";
const FUNCTION_LABEL: &str = "function";
const SCALE_TO_ZERO_STABILIZATION_SECONDS: i32 = 30;
// Existing API/catalog CPU validation (`resolve::cpu_fits_digits`) accepts at
// most nine integer digits and scale <= 3.
const CPU_MAX_INTEGRAL_DIGITS: i64 = 9;
const CPU_MAX_MILLI_DIGITS: i64 = CPU_MAX_INTEGRAL_DIGITS + 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BuildError {
    CpuPrecision,
    CpuQuantity,
    HpaMaxReplicasMissing,
}

pub(crate) struct KubernetesResourceBuilder {
    callback_url: Option<String>,
    image_pull_policy: String,
}

impl KubernetesResourceBuilder {
    pub(crate) fn new(callback_url: Option<&str>, image_pull_policy: Option<&str>) -> Self {
        let image_pull_policy = match image_pull_policy {
            Some(value) if !java_is_blank(value) => value.to_string(),
            _ => "Always".to_string(),
        };
        Self {
            callback_url: callback_url.map(str::to_string),
            image_pull_policy,
        }
    }

    pub(crate) fn deployment(&self, spec: &FunctionSpec) -> Result<Deployment, BuildError> {
        let name = spec.name.clone().unwrap_or_default();
        let labels = labels(&name);
        let replicas = deployment_replicas(spec);
        let template = PodTemplateSpec {
            metadata: Some(ObjectMeta {
                annotations: Some(annotations()),
                labels: Some(labels.clone()),
                ..Default::default()
            }),
            spec: Some(PodSpec {
                containers: vec![Container {
                    name: FUNCTION_LABEL.to_string(),
                    image: spec.image.clone(),
                    image_pull_policy: Some(self.image_pull_policy.clone()),
                    command: spec.command.clone().filter(|command| !command.is_empty()),
                    env: Some(self.environment(spec)),
                    ports: Some(vec![ContainerPort {
                        container_port: 8080,
                        protocol: Some("TCP".to_string()),
                        ..Default::default()
                    }]),
                    readiness_probe: Some(Probe {
                        http_get: Some(HTTPGetAction {
                            path: Some("/health".to_string()),
                            port: IntOrString::Int(8080),
                            ..Default::default()
                        }),
                        initial_delay_seconds: Some(2),
                        period_seconds: Some(5),
                        ..Default::default()
                    }),
                    resources: Some(resource_requirements(spec)?),
                    ..Default::default()
                }],
                image_pull_secrets: image_pull_secrets(spec),
                restart_policy: Some("Always".to_string()),
                ..Default::default()
            }),
        };
        Ok(Deployment {
            metadata: ObjectMeta {
                name: Some(format!("fn-{name}")),
                labels: Some(labels),
                ..Default::default()
            },
            spec: Some(DeploymentSpec {
                replicas: Some(replicas),
                selector: LabelSelector {
                    match_labels: Some(function_selector(&name)),
                    ..Default::default()
                },
                template,
                ..Default::default()
            }),
            status: None,
        })
    }

    pub(crate) fn service(&self, spec: &FunctionSpec) -> Result<Service, BuildError> {
        let name = spec.name.clone().unwrap_or_default();
        Ok(Service {
            metadata: ObjectMeta {
                annotations: Some(annotations()),
                labels: Some(labels(&name)),
                name: Some(format!("fn-{name}")),
                ..Default::default()
            },
            spec: Some(ServiceSpec {
                cluster_ip: Some("None".to_string()),
                ports: Some(vec![ServicePort {
                    port: 8080,
                    protocol: Some("TCP".to_string()),
                    target_port: Some(IntOrString::Int(8080)),
                    ..Default::default()
                }]),
                selector: Some(function_selector(&name)),
                type_: Some("ClusterIP".to_string()),
                ..Default::default()
            }),
            status: None,
        })
    }

    pub(crate) fn hpa(
        &self,
        spec: &FunctionSpec,
    ) -> Result<Option<HorizontalPodAutoscaler>, BuildError> {
        let Some(scaling) = spec.scaling_config.as_ref() else {
            return Ok(None);
        };
        if !hpa_owns_scaling(Some(scaling)) {
            return Ok(None);
        }
        let max_replicas = scaling
            .max_replicas
            .ok_or(BuildError::HpaMaxReplicasMissing)?;
        let metrics = metric_specs(scaling, spec);
        let metrics = (!metrics.is_empty()).then_some(metrics);
        let behavior = scales_to_zero(scaling).then(|| HorizontalPodAutoscalerBehavior {
            scale_down: Some(HPAScalingRules {
                stabilization_window_seconds: Some(SCALE_TO_ZERO_STABILIZATION_SECONDS),
                ..Default::default()
            }),
            ..Default::default()
        });
        let name = spec.name.clone().unwrap_or_default();
        Ok(Some(HorizontalPodAutoscaler {
            metadata: ObjectMeta {
                labels: Some(labels(&name)),
                name: Some(format!("fn-{name}")),
                ..Default::default()
            },
            spec: Some(HorizontalPodAutoscalerSpec {
                behavior,
                max_replicas,
                metrics,
                min_replicas: scaling.min_replicas,
                scale_target_ref: CrossVersionObjectReference {
                    api_version: Some("apps/v1".to_string()),
                    kind: "Deployment".to_string(),
                    name: format!("fn-{name}"),
                },
            }),
            status: None,
        }))
    }

    pub(crate) fn environment(&self, spec: &FunctionSpec) -> Vec<EnvVar> {
        let mut env = Vec::new();
        let name = spec.name.clone().unwrap_or_default();
        env.push(env_var("FUNCTION_NAME", name));
        env.push(env_var("WARM", "true"));
        let timeout = spec
            .timeout_ms
            .map(|timeout| timeout.to_string())
            .unwrap_or_else(|| "null".to_string());
        env.push(env_var("TIMEOUT_MS", timeout.clone()));
        if spec.timeout_ms.is_some()
            && !spec
                .env
                .as_ref()
                .is_some_and(|env| env.contains_key(HANDLER_TIMEOUT_ENV))
        {
            env.push(env_var(HANDLER_TIMEOUT_ENV, timeout));
        }
        if let Some(mode) = spec.runtime_mode {
            env.push(env_var("EXECUTION_MODE", runtime_mode_name(mode)));
        }
        if let Some(command) = &spec.runtime_command
            && !java_is_blank(command)
        {
            env.push(env_var("WATCHDOG_CMD", command.clone()));
        }
        if let Some(callback) = &self.callback_url
            && !java_is_blank(callback)
        {
            env.push(env_var("CALLBACK_URL", callback.clone()));
        }
        if let Some(spec_env) = &spec.env {
            for (key, value) in spec_env {
                if !RESERVED_ENV.contains(&key.as_str()) {
                    env.push(env_var(key, value.clone()));
                }
            }
        }
        env
    }
}

pub(crate) fn is_headless(service: &Service) -> bool {
    service
        .spec
        .as_ref()
        .and_then(|spec| spec.cluster_ip.as_deref())
        == Some("None")
}

fn env_var(name: impl Into<String>, value: impl Into<String>) -> EnvVar {
    EnvVar {
        name: name.into(),
        value: Some(value.into()),
        value_from: None,
    }
}

fn runtime_mode_name(mode: nanofaas_protocol::RuntimeMode) -> &'static str {
    match mode {
        nanofaas_protocol::RuntimeMode::Http => "HTTP",
        nanofaas_protocol::RuntimeMode::Stdio => "STDIO",
        nanofaas_protocol::RuntimeMode::File => "FILE",
    }
}

fn labels(name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("app".to_string(), APP_LABEL.to_string()),
        (FUNCTION_LABEL.to_string(), name.to_string()),
    ])
}

fn function_selector(name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([(FUNCTION_LABEL.to_string(), name.to_string())])
}

fn annotations() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("prometheus.io/path".to_string(), "/metrics".to_string()),
        ("prometheus.io/port".to_string(), "8080".to_string()),
        ("prometheus.io/scrape".to_string(), "true".to_string()),
    ])
}

fn deployment_replicas(spec: &FunctionSpec) -> i32 {
    let mut replicas = spec
        .scaling_config
        .as_ref()
        .and_then(|scaling| scaling.min_replicas)
        .unwrap_or(1);
    if replicas == 0 && hpa_owns_scaling(spec.scaling_config.as_ref()) {
        replicas = 1;
    }
    replicas
}

pub(crate) fn hpa_owns_scaling(scaling: Option<&ScalingConfig>) -> bool {
    scaling.is_some_and(|scaling| scaling.strategy == Some(ScalingStrategy::Hpa))
}

fn scales_to_zero(scaling: &ScalingConfig) -> bool {
    hpa_owns_scaling(Some(scaling)) && scaling.min_replicas == Some(0)
}

fn image_pull_secrets(spec: &FunctionSpec) -> Option<Vec<LocalObjectReference>> {
    let mut references = Vec::new();
    for name in spec.image_pull_secrets.as_ref()? {
        let Some(name) = name else {
            continue;
        };
        if !java_is_blank(name) {
            references.push(LocalObjectReference {
                name: java_trim(name).to_string(),
            });
        }
    }
    (!references.is_empty()).then_some(references)
}

/// Java `String.trim` removes code points at or below U+0020, not Rust's
/// Unicode whitespace set.
fn java_trim(value: &str) -> &str {
    value.trim_matches(|character: char| character <= '\u{0020}')
}

fn resource_requirements(spec: &FunctionSpec) -> Result<ResourceRequirements, BuildError> {
    let mut requests = BTreeMap::new();
    let mut limits = BTreeMap::new();
    if let Some(resources) = &spec.resources {
        add_quantity(&mut requests, resources.requests.as_ref())?;
        add_quantity(&mut limits, resources.limits.as_ref())?;
    }
    Ok(ResourceRequirements {
        requests: (!requests.is_empty()).then_some(requests),
        limits: (!limits.is_empty()).then_some(limits),
        ..Default::default()
    })
}

fn add_quantity(
    map: &mut BTreeMap<String, Quantity>,
    quantity: Option<&ResourceQuantity>,
) -> Result<(), BuildError> {
    let Some(quantity) = quantity else {
        return Ok(());
    };
    if let Some(cpu) = &quantity.cpu {
        let cpu = cpu.to_string();
        map.insert("cpu".to_string(), Quantity(kubernetes_cpu(&cpu)?));
    }
    if let Some(memory) = quantity.memory_mib {
        map.insert("memory".to_string(), Quantity(format!("{memory}Mi")));
    }
    Ok(())
}

/// Java `BigDecimal.stripTrailingZeros` followed by either `toPlainString` for
/// integral scales or `movePointRight(3).toBigIntegerExact()` for millicores.
/// This operates on the exact decimal lexeme; it never goes through `f64`.
fn kubernetes_cpu(value: &str) -> Result<String, BuildError> {
    let (negative, unsigned) = match value.as_bytes().first() {
        Some(b'-') => (true, &value[1..]),
        Some(b'+') => (false, &value[1..]),
        _ => (false, value),
    };
    let (mantissa, exponent_text) = match unsigned.find(['e', 'E']) {
        Some(index) => (&unsigned[..index], &unsigned[index + 1..]),
        None => (unsigned, "0"),
    };
    let exponent_text = exponent_text.strip_prefix('+').unwrap_or(exponent_text);
    // Java `BigDecimal` parses the exponent as an `int` and rejects overflow.
    let exponent: i64 = exponent_text
        .parse::<i32>()
        .map(i64::from)
        .map_err(|_| BuildError::CpuQuantity)?;
    let (integer, fraction) = match mantissa.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (mantissa, ""),
    };
    if integer.is_empty() && fraction.is_empty() {
        return Err(BuildError::CpuQuantity);
    }
    if !integer.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(BuildError::CpuQuantity);
    }
    let mut digits = String::with_capacity(integer.len() + fraction.len());
    digits.push_str(integer);
    digits.push_str(fraction);
    let fraction_len = i64::try_from(fraction.len()).map_err(|_| BuildError::CpuQuantity)?;
    let mut exponent = exponent
        .checked_sub(fraction_len)
        .ok_or(BuildError::CpuQuantity)?;
    let leading_trimmed = digits.trim_start_matches('0');
    if leading_trimmed.is_empty() {
        return Ok("0".to_string());
    }
    let trimmed = leading_trimmed.trim_end_matches('0');
    let trailing_zeros = i64::try_from(leading_trimmed.len() - trimmed.len())
        .map_err(|_| BuildError::CpuQuantity)?;
    exponent = exponent
        .checked_add(trailing_zeros)
        .ok_or(BuildError::CpuQuantity)?;
    let sign = if negative { "-" } else { "" };
    if exponent >= 0 {
        // The API/catalog validator accepts at most nine integer digits. This
        // raw-domain guard rejects oversized expansion before allocating; it is
        // not a re-run of full spec validation.
        let digit_count = i64::try_from(trimmed.len())
            .map_err(|_| BuildError::CpuQuantity)?
            .checked_add(exponent)
            .ok_or(BuildError::CpuQuantity)?;
        if digit_count > CPU_MAX_INTEGRAL_DIGITS {
            return Err(BuildError::CpuQuantity);
        }
        let zeros = usize::try_from(exponent).map_err(|_| BuildError::CpuQuantity)?;
        let mut output = String::with_capacity(sign.len() + trimmed.len() + zeros);
        output.push_str(sign);
        output.push_str(trimmed);
        for _ in 0..zeros {
            output.push('0');
        }
        Ok(output)
    } else {
        let millis_exponent = exponent.checked_add(3).ok_or(BuildError::CpuQuantity)?;
        if millis_exponent < 0 {
            return Err(BuildError::CpuPrecision);
        }
        // Scale <= 3 plus at most nine integer digits bounds the exact
        // millicore expansion to twelve digits.
        let digit_count = i64::try_from(trimmed.len())
            .map_err(|_| BuildError::CpuQuantity)?
            .checked_add(millis_exponent)
            .ok_or(BuildError::CpuQuantity)?;
        if digit_count > CPU_MAX_MILLI_DIGITS {
            return Err(BuildError::CpuQuantity);
        }
        let zeros = usize::try_from(millis_exponent).map_err(|_| BuildError::CpuQuantity)?;
        let mut output = String::with_capacity(sign.len() + trimmed.len() + zeros + 1);
        output.push_str(sign);
        output.push_str(trimmed);
        for _ in 0..zeros {
            output.push('0');
        }
        output.push('m');
        Ok(output)
    }
}

fn metric_specs(scaling: &ScalingConfig, spec: &FunctionSpec) -> Vec<MetricSpec> {
    let Some(metrics) = &scaling.metrics else {
        return Vec::new();
    };
    let function_name = spec.name.as_deref().unwrap_or_default();
    metrics
        .iter()
        .filter_map(|metric| metric_spec(metric, function_name))
        .collect()
}

fn metric_spec(metric: &ScalingMetric, function_name: &str) -> Option<MetricSpec> {
    let target = parse_java_int(metric.target.as_deref());
    match metric.r#type.as_deref() {
        Some("cpu") => Some(resource_metric("cpu", target)),
        Some("memory") => Some(resource_metric("memory", target)),
        Some("queue_depth") => Some(external_metric(
            "nanofaas_queue_depth".to_string(),
            function_name,
            target,
        )),
        Some("in_flight") => Some(external_metric(
            "nanofaas_in_flight".to_string(),
            function_name,
            target,
        )),
        Some("rps") => Some(external_metric(
            "nanofaas_rps".to_string(),
            function_name,
            target,
        )),
        Some("prometheus") => Some(external_metric(
            format!("nanofaas_custom_{function_name}"),
            function_name,
            target,
        )),
        _ => None,
    }
}

fn resource_metric(name: &str, target: i32) -> MetricSpec {
    MetricSpec {
        type_: "Resource".to_string(),
        resource: Some(ResourceMetricSource {
            name: name.to_string(),
            target: MetricTarget {
                average_utilization: Some(target),
                type_: "Utilization".to_string(),
                ..Default::default()
            },
        }),
        ..Default::default()
    }
}

fn external_metric(name: String, function_name: &str, target: i32) -> MetricSpec {
    MetricSpec {
        type_: "External".to_string(),
        external: Some(ExternalMetricSource {
            metric: MetricIdentifier {
                name,
                selector: Some(LabelSelector {
                    match_labels: Some(function_selector(function_name)),
                    ..Default::default()
                }),
            },
            target: MetricTarget {
                type_: "Value".to_string(),
                value: Some(Quantity(target.to_string())),
                ..Default::default()
            },
        }),
        ..Default::default()
    }
}

/// BMP code points of decimal digit zero, from JDK 25
/// `Character.digit((char) c, 10)`. Each entry is a contiguous zero..zero+9
/// range; together they are all 370 BMP decimal digit characters.
const BMP_DECIMAL_ZEROES: [u32; 37] = [
    48, 1632, 1776, 1984, 2406, 2534, 2662, 2790, 2918, 3046, 3174, 3302, 3430, 3558, 3664, 3792,
    3872, 4160, 4240, 6112, 6160, 6470, 6608, 6784, 6800, 6992, 7088, 7232, 7248, 42528, 43216,
    43264, 43472, 43504, 43600, 44016, 65296,
];

/// Java `Character.digit(character, 10)` for BMP decimal digits. Java's
/// `Integer.parseInt` iterates UTF-16 chars, so supplementary code points
/// (surrogate pairs) are not digits and must be rejected.
fn java_decimal_digit(character: char) -> Option<u32> {
    if character.is_ascii_digit() {
        return Some(character as u32 - u32::from(b'0'));
    }
    let code = character as u32;
    if code > 0xFFFF {
        return None;
    }
    let index = BMP_DECIMAL_ZEROES.partition_point(|&zero| zero <= code);
    let zero = *BMP_DECIMAL_ZEROES.get(index.checked_sub(1)?)?;
    (code < zero + 10).then_some(code - zero)
}

/// Java `Integer.parseInt`: optional ASCII sign, Unicode BMP decimal digits,
/// no whitespace or hex, i32 overflow falls back to 50.
fn parse_java_int(value: Option<&str>) -> i32 {
    let Some(value) = value else {
        return 50;
    };
    let mut characters = value.chars().peekable();
    let negative = match characters.peek() {
        Some('+') => {
            characters.next();
            false
        }
        Some('-') => {
            characters.next();
            true
        }
        _ => false,
    };
    let mut magnitude: i64 = 0;
    let mut any_digit = false;
    for character in characters {
        let Some(digit) = java_decimal_digit(character) else {
            return 50;
        };
        any_digit = true;
        magnitude = match magnitude
            .checked_mul(10)
            .and_then(|value| value.checked_add(i64::from(digit)))
        {
            Some(value) => value,
            None => return 50,
        };
        if magnitude > i64::from(i32::MAX) + 1 {
            return 50;
        }
    }
    if !any_digit {
        return 50;
    }
    let signed = if negative { -magnitude } else { magnitude };
    if signed < i64::from(i32::MIN) || signed > i64::from(i32::MAX) {
        50
    } else {
        signed as i32
    }
}
