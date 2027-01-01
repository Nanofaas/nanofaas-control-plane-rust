mod common;

use common::{
    FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, decode_base64, json_pointer,
    substitute, try_request, validate_header,
};
use nanofaas_control_plane::Config;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Case {
    id: String,
    stage: String,
    setup: Setup,
    request: FixtureRequest,
    expected: Expected,
    deviation: Option<Deviation>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Setup {
    functions: Vec<Value>,
    upstream: Option<Upstream>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct Upstream {
    status: u16,
    headers: Vec<(String, String)>,
    body_base64: String,
    delay_ms: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureRequest {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    json: Option<Value>,
    body_base64: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Expected {
    status: u16,
    required_headers: BTreeMap<String, Value>,
    forbidden_headers: Vec<String>,
    json_subset: Option<Value>,
    absent_json_pointers: Vec<String>,
    body_base64: Option<String>,
    dynamic_fields: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Deviation {
    expected_for_m1: Option<Expected>,
}

/// Cases whose M1 refusal must precede admission: the upstream is configured
/// but must never receive a request.
const MUST_NOT_DISPATCH: [&str; 5] = [
    "enqueue-without-async-queue",
    "register-omitted-execution-mode",
    "register-explicit-deployment-with-endpoint",
    "register-external-maxretries-omitted",
    "register-external-maxretries-positive",
];

#[tokio::test]
async fn m1_fixture_cases_pass() {
    let raw = include_str!("../../../../tests/contracts/core-external.json");
    let cases: Vec<Case> = serde_json::from_str(raw).expect("fixture corpus must be valid JSON");
    let selected: Vec<&Case> = cases.iter().filter(|case| case.stage == "M1").collect();

    assert_eq!(
        selected.len(),
        40,
        "selected M1 cases: {:?}",
        selected.iter().map(|case| &case.id).collect::<Vec<_>>()
    );
    for case in &selected {
        if case.deviation.is_some() {
            assert!(
                case.deviation
                    .as_ref()
                    .and_then(|deviation| deviation.expected_for_m1.as_ref())
                    .is_some(),
                "deviation on {} must carry expectedForM1",
                case.id
            );
        }
    }

    // Java #387 removed the endpoint fallback. All three fixtures register
    // "fn" and must refuse it before the endpoint receives any work.
    let mut deployment = selected
        .iter()
        .find(|case| case.id == "register-deployment-no-endpoint")
        .expect("missing provider oracle")
        .expected
        .clone();
    if cfg!(feature = "container-deployment-provider") {
        deployment.json_subset = Some(common::deployment_refusal("fn", "img:latest"));
    }
    // The pinned Java oracle predates removal of LOCAL from the public enum.
    let bad_request = selected
        .iter()
        .find(|case| case.id == "register-unknown-field")
        .expect("missing invalid registration oracle");
    for case in &selected {
        let expected = match case.id.as_str() {
            "register-explicit-local" => &bad_request.expected,
            "register-omitted-execution-mode"
            | "register-explicit-deployment-with-endpoint"
            | "register-deployment-no-endpoint" => &deployment,
            _ => &case.expected,
        };
        run_case(case, expected.clone()).await;
    }
}

async fn run_case(case: &Case, mut expected: Expected) {
    let upstream = match &case.setup.upstream {
        Some(upstream) => Some(
            FakeUpstream::start(FakeUpstreamConfig {
                status: upstream.status,
                headers: upstream.headers.clone(),
                body: decode_base64(&upstream.body_base64),
                delay_ms: upstream.delay_ms,
                ..FakeUpstreamConfig::default()
            })
            .await,
        ),
        None => None,
    };
    let upstream_url = upstream
        .as_ref()
        .map(|upstream| upstream.url())
        .unwrap_or_default();

    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;

    for function in &case.setup.functions {
        let mut function = function.clone();
        substitute(&mut function, &upstream_url);
        let body = serde_json::to_vec(&function).expect("setup function JSON");
        let response = try_request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &[("Content-Type".to_string(), "application/json".to_string())],
            &body,
        )
        .await
        .unwrap_or_else(|error| panic!("case {}: setup registration request: {error}", case.id));
        assert_eq!(
            response.status,
            201,
            "case {}: setup function registration failed: {}",
            case.id,
            response.text()
        );
    }

    let mut headers = case.request.headers.clone();
    for (_, value) in &mut headers {
        *value = value.replace("${UPSTREAM_URL}", &upstream_url);
    }
    let body = if let Some(json) = &case.request.json {
        let mut json = json.clone();
        substitute(&mut json, &upstream_url);
        serde_json::to_vec(&json).expect("request JSON")
    } else if let Some(encoded) = &case.request.body_base64 {
        decode_base64(encoded)
    } else {
        Vec::new()
    };

    let response = try_request(
        server.api_addr,
        &case.request.method,
        &case.request.path,
        &headers,
        &body,
    )
    .await
    .unwrap_or_else(|error| {
        panic!(
            "case {}: {} {}: {error}",
            case.id, case.request.method, case.request.path
        )
    });

    if let Some(subset) = &mut expected.json_subset {
        substitute(subset, &upstream_url);
        normalize_expected_headers_for_d10(subset);
    }
    assert_eq!(
        response.status,
        expected.status,
        "case {}: unexpected status, body={}",
        case.id,
        response.text()
    );

    assert_required_headers(case, &response, &expected.required_headers);
    for forbidden in &expected.forbidden_headers {
        assert!(
            response.header(forbidden).is_none(),
            "case {}: forbidden header {forbidden} was present",
            case.id
        );
    }

    if let Some(encoded) = &expected.body_base64 {
        let expected_body = decode_base64(encoded);
        assert_eq!(
            response.body, expected_body,
            "case {}: unexpected body bytes",
            case.id
        );
    } else if let Some(subset) = &expected.json_subset {
        let actual = response.json();
        assert_actual_headers_are_lowercase(&actual, &case.id);
        assert_json_subset(&actual, subset, &case.id);
        for pointer in &expected.absent_json_pointers {
            assert!(
                json_pointer(&actual, pointer).is_none(),
                "case {}: pointer {pointer} must be absent: {actual}",
                case.id
            );
        }
        for (pointer, validator) in &expected.dynamic_fields {
            let value = json_pointer(&actual, pointer)
                .unwrap_or_else(|| panic!("case {}: missing dynamic field {pointer}", case.id));
            let text = value.as_str().unwrap_or_else(|| {
                panic!("case {}: dynamic field {pointer} is not a string", case.id)
            });
            assert!(
                validate_header(text, validator),
                "case {}: dynamic field {pointer} failed validator {validator}: {text}",
                case.id
            );
        }
        assert_function_response_omissions(&actual, &case.id);
    }

    if MUST_NOT_DISPATCH.contains(&case.id.as_str())
        && let Some(upstream) = &upstream
    {
        assert_eq!(
            upstream.request_count(),
            0,
            "case {}: upstream must not receive a request",
            case.id
        );
    }

    server.shutdown().await;
    if let Some(upstream) = upstream {
        upstream.shutdown().await;
    }
}

/// D10: only the envelope's `headers` map keys are lowercased in the expected
/// JSON. Every other expected key remains case-sensitive.
fn normalize_expected_headers_for_d10(value: &mut Value) {
    match value {
        Value::Object(object) => {
            if let Some(Value::Object(headers)) = object.get_mut("headers") {
                let mut lowered = serde_json::Map::new();
                for (name, value) in headers.iter() {
                    lowered.insert(name.to_ascii_lowercase(), value.clone());
                }
                *headers = lowered;
            }
            for nested in object.values_mut() {
                normalize_expected_headers_for_d10(nested);
            }
        }
        Value::Array(items) => {
            for item in items {
                normalize_expected_headers_for_d10(item);
            }
        }
        _ => {}
    }
}

/// D10: the actual envelope `headers` map must expose lowercase keys. HTTP
/// header matching elsewhere stays case-insensitive; this is the JSON map.
fn assert_actual_headers_are_lowercase(value: &Value, case_id: &str) {
    match value {
        Value::Object(object) => {
            if let Some(Value::Object(headers)) = object.get("headers") {
                for name in headers.keys() {
                    assert_eq!(
                        name,
                        &name.to_ascii_lowercase(),
                        "case {case_id}: D10 requires lowercase header map keys: {value}"
                    );
                }
            }
            for nested in object.values() {
                assert_actual_headers_are_lowercase(nested, case_id);
            }
        }
        Value::Array(items) => {
            for item in items {
                assert_actual_headers_are_lowercase(item, case_id);
            }
        }
        _ => {}
    }
}

fn assert_required_headers(
    case: &Case,
    response: &HttpResponse,
    required: &BTreeMap<String, Value>,
) {
    for (name, expected) in required {
        let actual = response
            .header(name)
            .unwrap_or_else(|| panic!("case {}: missing required header {name}", case.id));
        match expected {
            Value::String(text) => {
                assert_eq!(actual, text, "case {}: header {name} mismatch", case.id)
            }
            Value::Object(object) => {
                let validator = object
                    .get("validator")
                    .and_then(Value::as_str)
                    .unwrap_or_else(|| panic!("case {}: header {name} has no validator", case.id));
                assert!(
                    validate_header(actual, validator),
                    "case {}: header {name} failed validator {validator}: {actual}",
                    case.id
                );
            }
            _ => panic!("case {}: unsupported required header expectation", case.id),
        }
    }
}

fn assert_json_subset(actual: &Value, expected: &Value, case_id: &str) {
    match expected {
        Value::Object(expected_object) => {
            let actual_object = actual
                .as_object()
                .unwrap_or_else(|| panic!("case {case_id}: expected JSON object, got {actual}"));
            for (key, expected_value) in expected_object {
                let actual_value = actual_object.get(key).unwrap_or_else(|| {
                    panic!("case {case_id}: missing JSON key {key} in {actual}")
                });
                assert_json_subset(actual_value, expected_value, case_id);
            }
        }
        Value::Array(expected_array) => {
            let actual_array = actual
                .as_array()
                .unwrap_or_else(|| panic!("case {case_id}: expected JSON array, got {actual}"));
            assert!(
                actual_array.len() >= expected_array.len(),
                "case {case_id}: expected at least {} array elements, got {}",
                expected_array.len(),
                actual_array.len()
            );
            for (index, expected_value) in expected_array.iter().enumerate() {
                assert_json_subset(&actual_array[index], expected_value, case_id);
            }
        }
        _ => assert_eq!(actual, expected, "case {case_id}: JSON value mismatch"),
    }
}

fn assert_function_response_omissions(value: &Value, case_id: &str) {
    match value {
        Value::Array(items) => {
            for item in items {
                assert_function_response_omissions(item, case_id);
            }
        }
        Value::Object(object) if object.contains_key("requestedExecutionMode") => {
            assert!(
                object.contains_key("effectiveExecutionMode"),
                "case {case_id}: missing effectiveExecutionMode"
            );
            assert!(
                !object.contains_key("executionMode"),
                "case {case_id}: FunctionResponse must not expose executionMode"
            );
            assert!(
                object.get("command").is_some_and(Value::is_array),
                "case {case_id}: resolved command must be present"
            );
            assert!(
                object.get("env").is_some_and(Value::is_object),
                "case {case_id}: resolved env must be present"
            );
            for field in [
                "resources",
                "runtimeMode",
                "runtimeCommand",
                "scalingConfig",
                "imagePullSecrets",
                "offload",
                "deploymentBackend",
                "degradationReason",
                "deploymentObjects",
            ] {
                assert!(
                    !object.contains_key(field),
                    "case {case_id}: null field {field} must be omitted: {value}"
                );
            }
        }
        _ => {}
    }
}
