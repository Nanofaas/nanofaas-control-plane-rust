use std::collections::BTreeMap;

use nanofaas_protocol::{
    ConcurrencyControlMode, ErrorInfo, ExecutionMode, ExecutionStatus, FunctionSpec,
    InvocationResponse, OutputValue, RuntimeMode, ScalingMetric, ScalingStrategy,
};
use serde_json::{json, to_value};

#[test]
fn invocation_and_execution_envelopes_keep_exact_keys_and_nullable_fields() {
    let output = OutputValue::Json(json!("body"));
    let headers = BTreeMap::from([("content-type".into(), "text/plain".into())]);
    let response = InvocationResponse {
        execution_id: "ex-3".into(),
        status: "success".into(),
        output: Some(output.clone()),
        error: None,
        status_code: Some(404),
        headers: Some(headers.clone()),
        encoding: Some("base64".into()),
    };
    assert_eq!(
        to_value(response).unwrap(),
        json!({
            "executionId": "ex-3", "status": "success", "output": "body", "error": null,
            "statusCode": 404, "headers": {"content-type": "text/plain"}, "encoding": "base64"
        })
    );

    let mut status = ExecutionStatus {
        execution_id: "ex-4".into(),
        status: "success".into(),
        started_at: Some("1970-01-01T00:00:00.100Z".into()),
        finished_at: Some("1970-01-01T00:00:00.200Z".into()),
        output: Some(output),
        error: None,
        cold_start: false,
        init_duration_ms: Some(50),
        status_code: Some(404),
        headers: Some(headers),
        encoding: Some("base64".into()),
    };
    assert_eq!(
        to_value(&status).unwrap(),
        json!({
            "executionId": "ex-4", "status": "success", "output": "body", "error": null,
            "startedAt": "1970-01-01T00:00:00.100Z", "finishedAt": "1970-01-01T00:00:00.200Z",
            "coldStart": false, "initDurationMs": 50,
            "statusCode": 404, "headers": {"content-type": "text/plain"}, "encoding": "base64"
        })
    );
    status.status = "error".into();
    status.output = None;
    status.error = Some(ErrorInfo {
        code: Some("TIMEOUT".into()),
        message: Some("timed out".into()),
    });
    status.status_code = None;
    status.headers = None;
    status.encoding = None;
    let legacy = to_value(status).unwrap();
    assert_eq!(
        legacy["error"],
        json!({"code": "TIMEOUT", "message": "timed out"})
    );
    for field in ["output", "statusCode", "headers", "encoding"] {
        assert_eq!(legacy.get(field), Some(&serde_json::Value::Null), "{field}");
    }
}

#[test]
fn deployment_record_keeps_resource_scaling_and_concurrency_fields() {
    let document = json!({
        "name": "echo", "image": "img:latest", "command": ["cmd"],
        "executionMode": "DEPLOYMENT", "runtimeMode": "HTTP",
        "resources": {
            "requests": {"cpu": 0.25, "memoryMiB": 256},
            "limits": {"cpu": 1, "memoryMiB": 512}
        },
        "scalingConfig": {
            "strategy": "INTERNAL", "minReplicas": 1, "maxReplicas": 10,
            "metrics": [{"type":"cpu", "target":"80", "query":null}],
            "concurrencyControl": {
                "mode": "STATIC_PER_POD", "targetInFlightPerPod": 2,
                "minTargetInFlightPerPod": 1, "maxTargetInFlightPerPod": 6,
                "upscaleCooldownMs": 30000, "downscaleCooldownMs": 60000,
                "highLoadThreshold": 0.8, "lowLoadThreshold": 0.2,
                "targetLatencyMs": null, "weight": null
            }
        }
    });
    let spec: FunctionSpec = serde_json::from_value(document.clone()).unwrap();
    assert_eq!(spec.execution_mode, Some(ExecutionMode::Deployment));
    assert_eq!(spec.runtime_mode, Some(RuntimeMode::Http));
    let metric = ScalingMetric {
        r#type: Some("cpu".into()),
        target: Some("80".into()),
        query: None,
    };
    assert_eq!(
        spec.scaling_config.as_ref().unwrap().metrics.as_deref(),
        Some(&[metric][..])
    );
    let round_trip = to_value(spec).unwrap();
    for (field, expected) in document.as_object().unwrap() {
        assert_eq!(&round_trip[field], expected, "{field}");
    }
}

#[test]
fn public_enum_names_match_java_on_the_json_wire() {
    assert_eq!(
        to_value([
            ExecutionMode::Local,
            ExecutionMode::External,
            ExecutionMode::Deployment
        ])
        .unwrap(),
        json!(["LOCAL", "EXTERNAL", "DEPLOYMENT"])
    );
    assert_eq!(
        to_value([RuntimeMode::Http, RuntimeMode::Stdio, RuntimeMode::File]).unwrap(),
        json!(["HTTP", "STDIO", "FILE"])
    );
    assert_eq!(
        to_value([
            ScalingStrategy::Hpa,
            ScalingStrategy::Internal,
            ScalingStrategy::None
        ])
        .unwrap(),
        json!(["HPA", "INTERNAL", "NONE"])
    );
    assert_eq!(
        to_value([
            ConcurrencyControlMode::Fixed,
            ConcurrencyControlMode::StaticPerPod,
            ConcurrencyControlMode::AdaptivePerPod,
            ConcurrencyControlMode::Budgeted,
            ConcurrencyControlMode::Sojourn,
        ])
        .unwrap(),
        json!([
            "FIXED",
            "STATIC_PER_POD",
            "ADAPTIVE_PER_POD",
            "BUDGETED",
            "SOJOURN"
        ])
    );
}
