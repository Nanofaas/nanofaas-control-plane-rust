//! Typed Kubernetes resource construction for tests and the optional provider.
//!
//! This module is compiled for the private test suite and the optional
//! `k8s-deployment-provider` feature. It exposes no public capability.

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
use nanofaas_core_api::java_text::java_is_blank;
use nanofaas_execution_runtime::container_env::runtime_environment;
use nanofaas_execution_runtime::cpu_quantity::{CpuQuantityError, millicores};
use nanofaas_protocol::{
    FunctionSpec, ResourceQuantity, ScalingConfig, ScalingMetric, ScalingStrategy,
};
use std::collections::BTreeMap;

const APP_LABEL: &str = "nanofaas";
const FUNCTION_LABEL: &str = "function";
pub const FUNCTION_CONTAINER_NAME: &str = "function";
const SCALE_TO_ZERO_STABILIZATION_SECONDS: i32 = 30;

pub use super::api::BuildError;

pub struct KubernetesResourceBuilder {
    image_pull_policy: String,
    app_armor: bool,
}

impl KubernetesResourceBuilder {
    pub fn new(image_pull_policy: Option<&str>) -> Self {
        let image_pull_policy = match image_pull_policy {
            Some(value) if !java_is_blank(value) => value.to_string(),
            _ => "Always".to_string(),
        };
        Self {
            image_pull_policy,
            app_armor: false,
        }
    }

    pub fn with_app_armor(mut self, enabled: bool) -> Self {
        self.app_armor = enabled;
        self
    }

    fn security_context(&self) -> k8s_openapi::api::core::v1::PodSecurityContext {
        use k8s_openapi::api::core::v1::{AppArmorProfile, PodSecurityContext, SeccompProfile};
        PodSecurityContext {
            seccomp_profile: Some(SeccompProfile {
                type_: "RuntimeDefault".into(),
                ..Default::default()
            }),
            app_armor_profile: self.app_armor.then(|| AppArmorProfile {
                type_: "RuntimeDefault".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    pub fn validation_pod(&self, spec: &FunctionSpec) -> k8s_openapi::api::core::v1::Pod {
        k8s_openapi::api::core::v1::Pod {
            metadata: ObjectMeta {
                generate_name: Some("imgval-".to_string()),
                labels: Some(BTreeMap::from([
                    ("app".to_string(), APP_LABEL.to_string()),
                    (
                        "nanofaas.io/purpose".to_string(),
                        "image-validation".to_string(),
                    ),
                    (
                        "nanofaas.io/function".to_string(),
                        spec.name.clone().unwrap_or_default(),
                    ),
                ])),
                ..ObjectMeta::default()
            },
            spec: Some(PodSpec {
                security_context: Some(self.security_context()),
                containers: vec![Container {
                    name: "validate".to_string(),
                    image: spec.image.clone(),
                    image_pull_policy: Some(self.image_pull_policy.clone()),
                    ..Container::default()
                }],
                image_pull_secrets: image_pull_secrets(spec),
                restart_policy: Some("Never".to_string()),
                termination_grace_period_seconds: Some(0),
                ..PodSpec::default()
            }),
            ..Default::default()
        }
    }

    pub fn deployment(&self, spec: &FunctionSpec) -> Result<Deployment, BuildError> {
        let name = spec.name.as_deref().unwrap_or_default();
        let labels = labels(name);
        let replicas = deployment_replicas(spec);
        let template = PodTemplateSpec {
            metadata: Some(ObjectMeta {
                annotations: Some(annotations()),
                labels: Some(labels.clone()),
                ..Default::default()
            }),
            spec: Some(PodSpec {
                security_context: Some(self.security_context()),
                containers: vec![Container {
                    name: FUNCTION_CONTAINER_NAME.to_string(),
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
                name: Some(resource_name(name)),
                labels: Some(labels),
                ..Default::default()
            },
            spec: Some(DeploymentSpec {
                replicas: Some(replicas),
                selector: LabelSelector {
                    match_labels: Some(function_selector(name)),
                    ..Default::default()
                },
                template,
                ..Default::default()
            }),
            status: None,
        })
    }

    pub fn service(&self, spec: &FunctionSpec) -> Service {
        let name = spec.name.as_deref().unwrap_or_default();
        Service {
            metadata: ObjectMeta {
                annotations: Some(annotations()),
                labels: Some(labels(name)),
                name: Some(resource_name(name)),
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
                selector: Some(function_selector(name)),
                type_: Some("ClusterIP".to_string()),
                ..Default::default()
            }),
            status: None,
        }
    }

    pub fn hpa(&self, spec: &FunctionSpec) -> Result<Option<HorizontalPodAutoscaler>, BuildError> {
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
        let name = spec.name.as_deref().unwrap_or_default();
        let resource = resource_name(name);
        Ok(Some(HorizontalPodAutoscaler {
            metadata: ObjectMeta {
                labels: Some(labels(name)),
                name: Some(resource.clone()),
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
                    name: resource,
                },
            }),
            status: None,
        }))
    }

    pub fn environment(&self, spec: &FunctionSpec) -> Vec<EnvVar> {
        runtime_environment(spec)
            .into_iter()
            .map(|(name, value)| EnvVar {
                name,
                value: Some(value),
                value_from: None,
            })
            .collect()
    }
}

pub fn resource_name(function_name: &str) -> String {
    format!("fn-{function_name}")
}

pub fn is_headless(service: &Service) -> bool {
    service
        .spec
        .as_ref()
        .and_then(|spec| spec.cluster_ip.as_deref())
        == Some("None")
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

pub fn hpa_owns_scaling(scaling: Option<&ScalingConfig>) -> bool {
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
        map.insert("cpu".to_string(), Quantity(kubernetes_cpu(cpu)?));
    }
    if let Some(memory) = quantity.memory_mib {
        map.insert("memory".to_string(), Quantity(format!("{memory}Mi")));
    }
    Ok(())
}

fn kubernetes_cpu(value: &serde_json::Number) -> Result<String, BuildError> {
    let millicores = millicores(value).map_err(|error| match error {
        CpuQuantityError::Precision => BuildError::CpuPrecision,
        CpuQuantityError::Range => BuildError::CpuQuantity,
    })?;
    Ok(cpu_quantity(millicores))
}

pub(crate) fn cpu_quantity(millicores: i64) -> String {
    if millicores % 1000 == 0 {
        (millicores / 1000).to_string()
    } else {
        format!("{millicores}m")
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
    let target = metric
        .target
        .as_deref()
        .and_then(nanofaas_protocol::java_integer::parse_i32)
        .unwrap_or(50);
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
