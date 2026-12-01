mod common;

use common::{
    HttpResponse, TestServer, decode_base64, json_pointer, request, substitute, validate_header,
};
use nanofaas_control_plane::Config;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use tokio::net::TcpListener;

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

fn is_management_case(case: &Case) -> bool {
    let path = &case.request.path;
    let method = case.request.method.as_str();
    path.starts_with("/v1/functions")
        && !path.contains(":invoke")
        && !path.contains(":enqueue")
        && !path.contains("/replicas")
        && matches!(method, "GET" | "POST" | "DELETE")
}

#[tokio::test]
async fn management_fixture_cases_pass() {
    let raw = include_str!("../../../tests/contracts/core-external.json");
    let cases: Vec<Case> = serde_json::from_str(raw).expect("fixture corpus must be valid JSON");
    let selected: Vec<&Case> = cases
        .iter()
        .filter(|case| is_management_case(case))
        .collect();

    assert_eq!(
        selected.len(),
        15,
        "selected management cases: {:?}",
        selected.iter().map(|case| &case.id).collect::<Vec<_>>()
    );
    for case in &selected {
        assert_eq!(case.stage, "M1", "selected case {} stage", case.id);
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

    for case in selected {
        run_case(case).await;
    }
}

async fn run_case(case: &Case) {
    let upstream_listener = match &case.setup.upstream {
        Some(_) => Some(
            TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind fixture upstream listener"),
        ),
        None => None,
    };
    let upstream_url = upstream_listener
        .as_ref()
        .map(|listener| {
            let addr = listener.local_addr().expect("upstream address");
            format!("http://{addr}")
        })
        .unwrap_or_default();

    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;

    for function in &case.setup.functions {
        let mut function = function.clone();
        substitute(&mut function, &upstream_url);
        let body = serde_json::to_vec(&function).expect("setup function JSON");
        let response = request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &[("Content-Type".to_string(), "application/json".to_string())],
            &body,
        )
        .await;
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

    let response = request(
        server.api_addr,
        &case.request.method,
        &case.request.path,
        &headers,
        &body,
    )
    .await;

    let mut expected = case
        .deviation
        .as_ref()
        .and_then(|deviation| deviation.expected_for_m1.clone())
        .unwrap_or_else(|| case.expected.clone());
    if let Some(subset) = &mut expected.json_subset {
        substitute(subset, &upstream_url);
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

    server.shutdown().await;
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
