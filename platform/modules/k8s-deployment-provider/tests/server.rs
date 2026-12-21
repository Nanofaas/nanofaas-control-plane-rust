#![cfg(feature = "server")]
//! Published Java resource-builder fixture comparison.
//!
//! The 59-row JSONL file is authoritative. Inputs are reconstructed from the
//! fixture itself; expected resources are never copied into this module. All
//! recorded inputs, including null imagePullSecret elements, are now
//! representable by the standard nullable-element binding. Deployment rows
//! predate callback removal and the default seccomp profile. Normalize these
//! two changes in the historical reference.

use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{Container, PodSpec, Service};
use nanofaas_k8s_deployment_provider::kubernetes_resources::{
    BuildError, KubernetesResourceBuilder, is_headless,
};
use nanofaas_protocol::{
    ExecutionMode, FunctionEnv, FunctionSpec, ResourceQuantity, ResourceSpec, RuntimeMode,
    ScalingConfig, ScalingMetric, ScalingStrategy,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[test]
fn management_backoff_starts_at_100_ms_and_caps_at_3200_ms() {
    use nanofaas_k8s_deployment_provider::kubernetes_retry::backoff;
    use std::time::Duration;

    for (index, millis) in [100, 200, 400, 800, 1600, 3200, 3200]
        .into_iter()
        .enumerate()
    {
        assert_eq!(backoff(index as u32), Duration::from_millis(millis));
    }
    assert_eq!(backoff(u32::MAX), Duration::from_millis(3200));
}

const FIXTURE: &str = include_str!("support/resources.jsonl");

#[derive(Debug, Deserialize)]
struct FixtureRow {
    id: String,
    scope: String,
    input: Value,
    output: Value,
    exception: Option<FixtureException>,
}

#[derive(Debug, Deserialize)]
struct FixtureException {
    #[serde(rename = "type")]
    type_name: String,
    #[allow(dead_code)]
    message: String,
}

#[derive(Debug, Deserialize)]
struct EnvEntry {
    key: String,
    value: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureProperties {
    image_pull_policy: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureSpec {
    name: Option<String>,
    image: Option<String>,
    command: Option<Vec<String>>,
    env_entries: Option<Vec<EnvEntry>>,
    resources: Option<FixtureResources>,
    timeout_ms: Option<i32>,
    concurrency: Option<i32>,
    queue_size: Option<i32>,
    max_retries: Option<i32>,
    execution_mode: Option<String>,
    runtime_mode: Option<String>,
    runtime_command: Option<String>,
    scaling: Option<FixtureScaling>,
    image_pull_secrets: Option<Vec<Option<String>>>,
    properties: FixtureProperties,
}

#[derive(Debug, Deserialize)]
struct FixtureResources {
    requests: Option<FixtureQuantity>,
    limits: Option<FixtureQuantity>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureQuantity {
    cpu: Option<String>,
    #[serde(rename = "memoryMiB")]
    memory_mib: Option<i32>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureScaling {
    strategy: Option<String>,
    min_replicas: Option<i32>,
    max_replicas: Option<i32>,
    metrics: Option<Vec<FixtureMetric>>,
}

#[derive(Debug, Deserialize)]
struct FixtureMetric {
    #[serde(rename = "type")]
    type_name: Option<String>,
    target: Option<String>,
    query: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BeforeAfterInput {
    before: FixtureSpec,
    after: FixtureSpec,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BindingInput {
    raw_json: String,
    raw_env_order: Vec<String>,
    bound_env_entries: Vec<EnvEntry>,
    #[allow(dead_code)]
    bound_env_class: Option<String>,
}

fn cpu_number(value: &str) -> serde_json::Number {
    serde_json::from_str(value).expect("fixture CPU is a JSON number")
}

fn quantity(value: &FixtureQuantity) -> ResourceQuantity {
    ResourceQuantity {
        cpu: value.cpu.as_deref().map(cpu_number),
        memory_mib: value.memory_mib,
    }
}

fn resources(value: Option<&FixtureResources>) -> Option<ResourceSpec> {
    value.map(|resources| ResourceSpec {
        requests: resources.requests.as_ref().map(quantity),
        limits: resources.limits.as_ref().map(quantity),
    })
}

fn strategy(value: Option<&str>) -> Option<ScalingStrategy> {
    match value {
        Some("HPA") => Some(ScalingStrategy::Hpa),
        Some("INTERNAL") => Some(ScalingStrategy::Internal),
        Some("NONE") => Some(ScalingStrategy::None),
        None => None,
        Some(other) => panic!("unexpected fixture scaling strategy {other}"),
    }
}

fn scaling(value: Option<&FixtureScaling>) -> Option<ScalingConfig> {
    value.map(|scaling| ScalingConfig {
        strategy: strategy(scaling.strategy.as_deref()),
        min_replicas: scaling.min_replicas,
        max_replicas: scaling.max_replicas,
        metrics: scaling.metrics.as_ref().map(|metrics| {
            metrics
                .iter()
                .map(|metric| ScalingMetric {
                    r#type: metric.type_name.clone(),
                    target: metric.target.clone(),
                    query: metric.query.clone(),
                })
                .collect()
        }),
        concurrency_control: None,
    })
}

fn execution_mode(value: Option<&str>) -> Option<ExecutionMode> {
    match value {
        Some("DEPLOYMENT") => Some(ExecutionMode::Deployment),
        Some("EXTERNAL") => Some(ExecutionMode::External),
        None => None,
        Some(other) => panic!("unexpected fixture execution mode {other}"),
    }
}

fn runtime_mode(value: Option<&str>) -> Option<RuntimeMode> {
    match value {
        Some("HTTP") => Some(RuntimeMode::Http),
        Some("STDIO") => Some(RuntimeMode::Stdio),
        Some("FILE") => Some(RuntimeMode::File),
        None => None,
        Some(other) => panic!("unexpected fixture runtime mode {other}"),
    }
}

fn to_spec(input: &FixtureSpec) -> FunctionSpec {
    let env = input.env_entries.as_ref().map(|entries| {
        let mut env = FunctionEnv::new();
        for entry in entries {
            env.insert(entry.key.clone(), entry.value.clone());
        }
        env
    });
    FunctionSpec {
        name: input.name.clone(),
        image: input.image.clone(),
        command: input.command.clone(),
        env,
        resources: resources(input.resources.as_ref()),
        timeout_ms: input.timeout_ms,
        concurrency: input.concurrency,
        queue_size: input.queue_size,
        max_retries: input.max_retries,
        endpoint_url: None,
        execution_mode: execution_mode(input.execution_mode.as_deref()),
        runtime_mode: runtime_mode(input.runtime_mode.as_deref()),
        runtime_command: input.runtime_command.clone(),
        scaling_config: scaling(input.scaling.as_ref()),
        image_pull_secrets: input.image_pull_secrets.clone(),
        offload: None,
    }
}

fn builder_for(input: &FixtureSpec) -> KubernetesResourceBuilder {
    KubernetesResourceBuilder::new(input.properties.image_pull_policy.as_deref())
}

fn minimal_spec() -> FunctionSpec {
    FunctionSpec {
        name: Some("echo".to_string()),
        image: Some("img".to_string()),
        command: None,
        env: None,
        resources: None,
        timeout_ms: Some(30_000),
        concurrency: Some(4),
        queue_size: Some(100),
        max_retries: Some(3),
        endpoint_url: None,
        execution_mode: Some(ExecutionMode::Deployment),
        runtime_mode: None,
        runtime_command: None,
        scaling_config: None,
        image_pull_secrets: None,
        offload: None,
    }
}

fn container(deployment: &Deployment) -> &Container {
    &deployment
        .spec
        .as_ref()
        .expect("deployment spec")
        .template
        .spec
        .as_ref()
        .expect("pod spec")
        .containers[0]
}

fn pod_spec(deployment: &Deployment) -> &PodSpec {
    deployment
        .spec
        .as_ref()
        .expect("deployment spec")
        .template
        .spec
        .as_ref()
        .expect("pod spec")
}

fn assert_serialized<T: serde::Serialize>(id: &str, label: &str, actual: &T, expected: &Value) {
    let actual = serde_json::to_value(actual).expect("serialize resource");
    let mut expected = expected.clone();
    if let Some(pod) = expected.pointer_mut("/spec/template/spec") {
        pod["securityContext"] = json!({"seccompProfile": {"type": "RuntimeDefault"}});
    }
    if let Some(env) = expected
        .pointer_mut("/spec/template/spec/containers/0/env")
        .and_then(Value::as_array_mut)
    {
        env.retain(|entry| entry["name"] != "CALLBACK_URL");
    }
    assert_eq!(actual, expected, "{id} {label}");
}

#[test]
fn matches_all_published_resource_builder_rows() {
    let rows: Vec<FixtureRow> = FIXTURE
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("fixture row"))
        .collect();
    assert_eq!(rows.len(), 59);

    let mut accounted = 0;
    let mut exceptions = 0;

    for row in &rows {
        accounted += 1;

        if row.id == "timeout-change-before-after" {
            let input: BeforeAfterInput =
                serde_json::from_value(row.input.clone()).expect("before/after input");
            for (key, spec_input) in [("before", &input.before), ("after", &input.after)] {
                let spec = to_spec(spec_input);
                let deployment = builder_for(spec_input)
                    .deployment(&spec)
                    .expect("deployment");
                assert_serialized(&row.id, key, &deployment, &row.output[key]);
            }
            continue;
        }

        if row.scope.starts_with("jackson-binding") {
            let input: BindingInput =
                serde_json::from_value(row.input.clone()).expect("binding input");
            let spec: FunctionSpec =
                serde_json::from_str(&input.raw_json).expect("raw FunctionSpec");
            let keys: Vec<String> = spec
                .env
                .as_ref()
                .expect("binding env")
                .keys()
                .cloned()
                .collect();
            assert_eq!(keys, input.raw_env_order, "{} raw env order", row.id);
            assert_eq!(
                keys,
                input
                    .bound_env_entries
                    .iter()
                    .map(|entry| entry.key.clone())
                    .collect::<Vec<_>>(),
                "{} bound env order",
                row.id
            );
            assert_eq!(
                keys,
                row.output["envEntries"]
                    .as_array()
                    .expect("output env entries")
                    .iter()
                    .map(|entry| entry["key"].as_str().expect("env key").to_string())
                    .collect::<Vec<_>>(),
                "{} output env order",
                row.id
            );
            let deployment = KubernetesResourceBuilder::new(None)
                .deployment(&spec)
                .expect("binding deployment");
            assert_serialized(
                &row.id,
                "deployment",
                &deployment,
                &row.output["deployment"],
            );
            continue;
        }

        if row.scope == "service+boolean" {
            let service: Service =
                serde_json::from_value(row.output["service"].clone()).expect("fixture service");
            let expected = row.output["headless"].as_bool().expect("headless bool");
            assert_eq!(is_headless(&service), expected, "{} headless", row.id);
            if row.id == "headless-built-service" {
                let input: FixtureSpec =
                    serde_json::from_value(row.input.clone()).expect("fixture spec");
                let spec = to_spec(&input);
                let built = builder_for(&input).service(&spec);
                assert_serialized(&row.id, "service", &built, &row.output["service"]);
            }
            continue;
        }

        let input: FixtureSpec = serde_json::from_value(row.input.clone()).expect("fixture spec");
        let spec = to_spec(&input);
        let builder = builder_for(&input);

        if let Some(exception) = &row.exception {
            let error = builder
                .deployment(&spec)
                .expect_err("expected typed CPU precision error");
            assert!(
                matches!(error, BuildError::CpuPrecision),
                "{} error {error:?}",
                row.id
            );
            assert_eq!(exception.type_name, "java.lang.ArithmeticException");
            exceptions += 1;
            continue;
        }

        match row.scope.as_str() {
            "deployment" | "raw-bypass-validation" => {
                let deployment = builder.deployment(&spec).expect("deployment");
                assert_serialized(&row.id, "deployment", &deployment, &row.output);
            }
            "service" => {
                let service = builder.service(&spec);
                assert_serialized(&row.id, "service", &service, &row.output);
            }
            "deployment+service" => {
                let deployment = builder.deployment(&spec).expect("deployment");
                let service = builder.service(&spec);
                assert_serialized(
                    &row.id,
                    "deployment",
                    &deployment,
                    &row.output["deployment"],
                );
                assert_serialized(&row.id, "service", &service, &row.output["service"]);
            }
            "deployment+hpa" | "deployment+hpa (raw-bypass-validation)" => {
                let deployment = builder.deployment(&spec).expect("deployment");
                assert_serialized(
                    &row.id,
                    "deployment",
                    &deployment,
                    &row.output["deployment"],
                );
                let hpa = builder.hpa(&spec).expect("hpa");
                if row.output["hpa"].is_null() {
                    assert!(hpa.is_none(), "{} expected null hpa", row.id);
                } else {
                    let hpa = hpa.expect("hpa object");
                    assert_serialized(&row.id, "hpa", &hpa, &row.output["hpa"]);
                }
            }
            other => panic!("unhandled fixture scope {other} for {}", row.id),
        }
    }

    assert_eq!(accounted, 59);
    assert_eq!(exceptions, 2);
}

#[test]
fn operator_profiles_apply_to_validation_and_deployment() {
    for enabled in [false, true] {
        let builder = KubernetesResourceBuilder::new(None).with_app_armor(enabled);
        let spec = minimal_spec();
        let validation = builder.validation_pod(&spec).spec.unwrap();
        let deployment = builder.deployment(&spec).unwrap();
        for pod in [&validation, pod_spec(&deployment)] {
            let security = pod.security_context.as_ref().unwrap();
            assert_eq!(
                security.seccomp_profile.as_ref().unwrap().type_,
                "RuntimeDefault"
            );
            assert_eq!(
                security
                    .app_armor_profile
                    .as_ref()
                    .map(|p| p.type_.as_str()),
                enabled.then_some("RuntimeDefault")
            );
        }
    }
}

#[test]
fn deployment_and_service_preserve_name_and_internal_floor() {
    let mut spec = minimal_spec();
    spec.name = Some("myFunc".to_string());
    spec.scaling_config = Some(ScalingConfig {
        strategy: Some(ScalingStrategy::Internal),
        min_replicas: Some(3),
        max_replicas: Some(10),
        metrics: None,
        concurrency_control: None,
    });
    let builder = KubernetesResourceBuilder::new(None);
    let deployment = builder.deployment(&spec).expect("deployment");
    assert_eq!(deployment.metadata.name.as_deref(), Some("fn-myFunc"));
    assert_eq!(deployment.spec.unwrap().replicas, Some(3));
    assert_eq!(
        builder.service(&spec).metadata.name.as_deref(),
        Some("fn-myFunc")
    );
}

#[test]
fn hpa_preserves_order_of_resource_and_external_metrics() {
    let mut spec = minimal_spec();
    spec.scaling_config = Some(ScalingConfig {
        strategy: Some(ScalingStrategy::Hpa),
        min_replicas: Some(1),
        max_replicas: Some(10),
        metrics: Some(vec![
            ScalingMetric {
                r#type: Some("cpu".to_string()),
                target: Some("80".to_string()),
                query: None,
            },
            ScalingMetric {
                r#type: Some("queue_depth".to_string()),
                target: Some("5".to_string()),
                query: None,
            },
        ]),
        concurrency_control: None,
    });
    let hpa = KubernetesResourceBuilder::new(None)
        .hpa(&spec)
        .expect("hpa")
        .expect("hpa present");
    let metrics = hpa.spec.unwrap().metrics.expect("hpa metrics");
    assert_eq!(metrics.len(), 2);
    assert_eq!(metrics[0].type_, "Resource");
    assert_eq!(metrics[1].type_, "External");
}

#[test]
fn image_pull_policy_defaults_follow_java_blank() {
    let spec = minimal_spec();
    for policy in [None, Some(""), Some("   "), Some("\u{001C}")] {
        let deployment = KubernetesResourceBuilder::new(policy)
            .deployment(&spec)
            .expect("deployment");
        assert_eq!(
            container(&deployment).image_pull_policy.as_deref(),
            Some("Always"),
            "policy {policy:?}"
        );
    }
    let deployment = KubernetesResourceBuilder::new(Some("IfNotPresent"))
        .deployment(&spec)
        .expect("deployment");
    assert_eq!(
        container(&deployment).image_pull_policy.as_deref(),
        Some("IfNotPresent")
    );
}

#[test]
fn image_pull_secret_trim_uses_java_trim_not_rust_trim() {
    let mut spec = minimal_spec();
    spec.image_pull_secrets = Some(vec![
        None,
        Some("\u{001C} secret \u{001C}".to_string()),
        Some("\u{00A0}secret\u{00A0}".to_string()),
        Some("\u{001C}".to_string()),
        Some("\u{00A0}".to_string()),
    ]);
    let deployment = KubernetesResourceBuilder::new(None)
        .deployment(&spec)
        .expect("deployment");
    let names: Vec<String> = pod_spec(&deployment)
        .image_pull_secrets
        .as_ref()
        .expect("imagePullSecrets")
        .iter()
        .map(|reference| reference.name.clone())
        .collect();
    assert_eq!(
        names,
        [
            "secret".to_string(),
            "\u{00A0}secret\u{00A0}".to_string(),
            "\u{00A0}".to_string()
        ]
    );
}

fn hpa_average(target: Option<&str>) -> i32 {
    let mut spec = minimal_spec();
    spec.scaling_config = Some(ScalingConfig {
        strategy: Some(ScalingStrategy::Hpa),
        min_replicas: Some(1),
        max_replicas: Some(5),
        metrics: Some(vec![ScalingMetric {
            r#type: Some("cpu".to_string()),
            target: target.map(str::to_string),
            query: None,
        }]),
        concurrency_control: None,
    });
    let hpa = KubernetesResourceBuilder::new(None)
        .hpa(&spec)
        .expect("hpa")
        .expect("hpa present");
    hpa.spec
        .as_ref()
        .expect("hpa spec")
        .metrics
        .as_ref()
        .expect("hpa metrics")[0]
        .resource
        .as_ref()
        .expect("resource metric")
        .target
        .average_utilization
        .expect("average utilization")
}

#[test]
fn hpa_target_parsing_matches_java_ascii_integer_semantics() {
    assert_eq!(hpa_average(Some("+80")), 80);
    assert_eq!(hpa_average(Some("-1")), -1);
    assert_eq!(hpa_average(Some(" 80 ")), 50);
    assert_eq!(hpa_average(Some("0x10")), 50);
    assert_eq!(hpa_average(Some("999999999999")), 50);
    assert_eq!(hpa_average(Some("2147483647")), i32::MAX);
    assert_eq!(hpa_average(Some("-2147483648")), i32::MIN);
    assert_eq!(hpa_average(Some("2147483648")), 50);
    assert_eq!(hpa_average(Some("+2147483648")), 50);
    assert_eq!(hpa_average(Some("")), 50);
    assert_eq!(hpa_average(None), 50);
}

#[test]
fn hpa_target_parsing_uses_jdk25_bmp_decimal_digits() {
    // Arabic-Indic, Extended Arabic-Indic and fullwidth decimal digits.
    assert_eq!(hpa_average(Some("\u{0667}\u{0662}")), 72);
    assert_eq!(hpa_average(Some("\u{06F7}\u{06F2}")), 72);
    assert_eq!(hpa_average(Some("\u{FF17}\u{FF12}")), 72);
    // Mixed ASCII and non-ASCII decimal digits.
    assert_eq!(hpa_average(Some("\u{0667}2")), 72);
    assert_eq!(hpa_average(Some("7\u{0662}")), 72);
    // Supplementary mathematical digits are surrogate pairs in Java, so
    // Integer.parseInt rejects them.
    assert_eq!(hpa_average(Some("\u{1D7DF}\u{1D7DA}")), 50);
    // Signed i32 boundaries and overflow with non-ASCII digits.
    assert_eq!(
        hpa_average(Some(
            "+\u{0662}\u{0661}\u{0664}\u{0667}\u{0664}\u{0668}\u{0663}\u{0666}\u{0664}\u{0667}"
        )),
        i32::MAX
    );
    assert_eq!(
        hpa_average(Some(
            "-\u{0662}\u{0661}\u{0664}\u{0667}\u{0664}\u{0668}\u{0663}\u{0666}\u{0664}\u{0668}"
        )),
        i32::MIN
    );
    assert_eq!(
        hpa_average(Some(
            "\u{0662}\u{0661}\u{0664}\u{0667}\u{0664}\u{0668}\u{0663}\u{0666}\u{0664}\u{0668}"
        )),
        50
    );
    // BMP characters that are not decimal digits.
    assert_eq!(hpa_average(Some("\u{0662}a")), 50);
    assert_eq!(hpa_average(Some("\u{00B2}")), 50);
}

#[test]
fn every_jdk25_bmp_decimal_digit_is_mapped() {
    // Exact zero code points from JDK 25 Character.digit(char, 10), recorded
    // in tools/java-oracles/k8s-metric-target-digits and the root probe JSON:
    // 37 contiguous ranges of ten decimal digits, 370 BMP characters total.
    const BMP_DECIMAL_ZEROES: [u32; 37] = [
        48, 1632, 1776, 1984, 2406, 2534, 2662, 2790, 2918, 3046, 3174, 3302, 3430, 3558, 3664,
        3792, 3872, 4160, 4240, 6112, 6160, 6470, 6608, 6784, 6800, 6992, 7088, 7232, 7248, 42528,
        43216, 43264, 43472, 43504, 43600, 44016, 65296,
    ];
    let mut mapped = 0;
    for zero in BMP_DECIMAL_ZEROES {
        for digit in 0..=9u32 {
            let character = char::from_u32(zero + digit).expect("BMP character");
            let target = character.to_string();
            assert_eq!(
                hpa_average(Some(&target)),
                digit as i32,
                "U+{zero:04X}+{digit}"
            );
            mapped += 1;
        }
    }
    assert_eq!(mapped, 370);
}

#[test]
fn cpu_quantities_are_exact_and_precision_errors_are_typed() {
    fn cpu(value: &str) -> Result<String, BuildError> {
        let mut spec = minimal_spec();
        spec.resources = Some(ResourceSpec {
            requests: Some(ResourceQuantity {
                cpu: Some(cpu_number(value)),
                memory_mib: None,
            }),
            limits: None,
        });
        let deployment = KubernetesResourceBuilder::new(None).deployment(&spec)?;
        Ok(container(&deployment)
            .resources
            .as_ref()
            .expect("resources")
            .requests
            .as_ref()
            .expect("requests")
            .get("cpu")
            .expect("cpu quantity")
            .0
            .clone())
    }

    assert_eq!(cpu("2.000").expect("exact"), "2");
    assert_eq!(cpu("0.5").expect("exact"), "500m");
    assert_eq!(cpu("1E+3").expect("exact"), "1000");
    assert_eq!(cpu("1000E-3").expect("exact"), "1");
    assert_eq!(cpu("12.5E-2").expect("exact"), "125m");
    assert_eq!(cpu("-0.1250").expect("exact"), "-125m");
    assert_eq!(cpu("0.000").expect("exact"), "0");
    assert_eq!(cpu("-1").expect("exact"), "-1");
    // The API/catalog CPU validator accepts at most 9 integer digits and a
    // scale of 3; the raw builder must not expand beyond that domain.
    assert_eq!(cpu("999999999").expect("max integral"), "999999999");
    assert_eq!(cpu("1E+8").expect("max exponent"), "100000000");
    assert_eq!(cpu("999999999.999").expect("max millis"), "999999999999m");
    assert!(matches!(cpu("1E+9"), Err(BuildError::CpuQuantity)));
    assert!(matches!(cpu("1E+1000000"), Err(BuildError::CpuQuantity)));
    assert!(matches!(cpu("1E+1000000000"), Err(BuildError::CpuQuantity)));
    assert!(matches!(cpu("1.2345"), Err(BuildError::CpuPrecision)));
    assert!(matches!(cpu("0.0005"), Err(BuildError::CpuPrecision)));
    // Java BigDecimal rejects int-range exponent overflow.
    assert!(matches!(cpu("1E+9999999999"), Err(BuildError::CpuQuantity)));
    assert!(matches!(cpu("1E-9999999999"), Err(BuildError::CpuQuantity)));
}

#[test]
fn empty_optional_arrays_are_omitted() {
    let mut spec = minimal_spec();
    spec.command = Some(Vec::new());
    spec.image_pull_secrets = Some(Vec::new());
    spec.scaling_config = Some(ScalingConfig {
        strategy: Some(ScalingStrategy::Hpa),
        min_replicas: Some(1),
        max_replicas: Some(5),
        metrics: Some(Vec::new()),
        concurrency_control: None,
    });
    let builder = KubernetesResourceBuilder::new(None);
    let deployment = builder.deployment(&spec).expect("deployment");
    assert!(container(&deployment).command.is_none());
    assert!(pod_spec(&deployment).image_pull_secrets.is_none());
    let hpa = builder.hpa(&spec).expect("hpa").expect("hpa present");
    assert!(hpa.spec.as_ref().expect("hpa spec").metrics.is_none());
}

#[test]
fn fixture_null_image_pull_secret_elements_are_preserved_and_filtered_only_by_the_builder() {
    let row: FixtureRow = FIXTURE
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("fixture row"))
        .find(|row: &FixtureRow| row.id == "imagepull-blank-trim-duplicates")
        .expect("null-element fixture row");
    assert_eq!(
        row.input["imagePullSecrets"],
        json!([null, "", "  secret  ", "secret", "secret2", "   "])
    );

    let input: FixtureSpec = serde_json::from_value(row.input.clone()).expect("fixture spec");
    let spec = to_spec(&input);
    assert_eq!(
        serde_json::to_value(&spec.image_pull_secrets).expect("stored secrets"),
        json!([null, "", "  secret  ", "secret", "secret2", "   "])
    );

    let deployment = builder_for(&input).deployment(&spec).expect("deployment");
    let names: Vec<String> = pod_spec(&deployment)
        .image_pull_secrets
        .as_ref()
        .expect("imagePullSecrets")
        .iter()
        .map(|reference| reference.name.clone())
        .collect();
    assert_eq!(names, ["secret", "secret", "secret2"]);
}
