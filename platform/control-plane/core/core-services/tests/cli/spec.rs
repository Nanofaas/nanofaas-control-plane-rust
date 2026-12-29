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
    let control = serde_json::from_value(json!({"mode":"BUDGETED","targetLatencyMs":120})).unwrap();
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
