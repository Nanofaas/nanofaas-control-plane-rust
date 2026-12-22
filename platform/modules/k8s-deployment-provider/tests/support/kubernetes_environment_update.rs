//! Private Kubernetes environment-update tests against the original Java wire.
//!
//! Uses the shared loopback HTTP fixture: real kube Client over TCP, recorded
//! method/path/content-type/body, independently scripted GET/PATCH responses.

use std::net::SocketAddr;
use std::time::Duration;

use kube::{Client, Config};
use nanofaas_protocol::{ExecutionMode, FunctionEnv, FunctionSpec};
use serde_json::{Value, json};

use crate::kubernetes_http_fixture::{Fixture, RecordedRequest, Reply};
use crate::kubernetes_resource_manager::{KubernetesResourceManager, ResourceOperationError};
use crate::kubernetes_resources::KubernetesResourceBuilder;

const NAMESPACE: &str = "probe";
const FUNCTION: &str = "probe";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-probe";

fn spec(timeout_ms: i32, user_value: &str) -> FunctionSpec {
    let mut env = FunctionEnv::new();
    env.insert("CALLBACK_URL".to_owned(), "http://shadowed".to_owned());
    env.insert("USER".to_string(), user_value.to_string());
    FunctionSpec {
        name: Some(FUNCTION.to_string()),
        image: Some("img".to_string()),
        command: None,
        env: Some(env),
        resources: None,
        timeout_ms: Some(timeout_ms),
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

fn builder() -> KubernetesResourceBuilder {
    KubernetesResourceBuilder::new(None)
}

fn desired_env_json(spec: &FunctionSpec) -> Value {
    serde_json::to_value(builder().environment(spec)).expect("environment JSON")
}

fn oracle_desired_env() -> Value {
    json!([
        {"name": "FUNCTION_NAME", "value": "probe"},
        {"name": "WARM", "value": "true"},
        {"name": "TIMEOUT_MS", "value": "2000"},
        {"name": "NANOFAAS_HANDLER_TIMEOUT", "value": "2000"},
        {"name": "USER", "value": "new"}
    ])
}

fn old_env() -> Value {
    json!([
        {"name": "FUNCTION_NAME", "value": "probe"},
        {"name": "WARM", "value": "true"},
        {"name": "TIMEOUT_MS", "value": "1000"},
        {"name": "NANOFAAS_HANDLER_TIMEOUT", "value": "1000"},
        {"name": "CALLBACK_URL", "value": "http://callback"},
        {"name": "USER", "value": "old"}
    ])
}

fn deployment_state(
    resource_version: Option<&str>,
    replicas: i32,
    sidecar: &str,
    env: Option<Value>,
) -> Value {
    let mut metadata = json!({
        "annotations": {"external-owner": "retained"},
        "labels": {"app": "nanofaas", "function": "probe"},
        "name": "fn-probe",
    });
    if let Some(resource_version) = resource_version {
        metadata["resourceVersion"] = json!(resource_version);
    }

    let mut container = json!({
        "image": "img",
        "imagePullPolicy": "Always",
        "name": "function",
        "ports": [{"containerPort": 8080, "protocol": "TCP"}],
        "readinessProbe": {
            "httpGet": {"path": "/health", "port": 8080},
            "initialDelaySeconds": 2,
            "periodSeconds": 5
        },
        "resources": {}
    });
    if let Some(env) = env {
        container["env"] = env;
    }

    json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": metadata,
        "spec": {
            "replicas": replicas,
            "selector": {"matchLabels": {"function": "probe"}},
            "template": {
                "metadata": {
                    "annotations": {
                        "prometheus.io/path": "/metrics",
                        "prometheus.io/port": "8080",
                        "prometheus.io/scrape": "true"
                    },
                    "labels": {"app": "nanofaas", "function": "probe"}
                },
                "spec": {
                    "containers": [container, {"image": sidecar, "name": "sidecar"}],
                    "restartPolicy": "Always"
                }
            }
        }
    })
}

fn client(addr: SocketAddr) -> Client {
    let mut config = Config::new(format!("http://{addr}").parse().expect("fixture URL"));
    config.default_namespace = NAMESPACE.to_string();
    config.connect_timeout = Some(Duration::from_secs(2));
    config.write_timeout = Some(Duration::from_secs(2));
    config.read_timeout = Some(Duration::from_secs(2));
    config.default_retry = false;
    config.accept_invalid_certs = false;
    Client::try_from(config).expect("explicit test client")
}

fn manager(addr: SocketAddr) -> KubernetesResourceManager {
    KubernetesResourceManager::new(client(addr), NAMESPACE)
}

fn assert_requests(requests: &[RecordedRequest], expected: &[(&str, &str)]) {
    assert_eq!(requests.len(), expected.len(), "requests: {requests:#?}");
    for (request, (method, path)) in requests.iter().zip(expected) {
        assert_eq!(request.method, *method, "{request:#?}");
        assert_eq!(request.path(), *path, "{request:#?}");
    }
}

fn assert_patch(request: &RecordedRequest) -> Value {
    assert_eq!(request.method, "PATCH", "{request:#?}");
    assert_eq!(request.path(), DEPLOYMENT_PATH, "{request:#?}");
    assert_eq!(
        request.content_type.as_deref(),
        Some("application/json-patch+json"),
        "{request:#?}"
    );
    request.json()
}

/// Apply only the expected `add` operations and assert the path whitelist.
fn apply_expected_patch(object: &mut Value, patch: &Value) {
    let operations = patch.as_array().expect("JSON patch array");
    for operation in operations {
        assert_eq!(operation["op"], json!("add"), "{operation}");
        let path = operation["path"].as_str().expect("patch path");
        match path {
            "/metadata/resourceVersion" => {
                object["metadata"]["resourceVersion"] = operation["value"].clone();
            }
            "/spec/template/spec/containers/0/env" => {
                object["spec"]["template"]["spec"]["containers"][0]["env"] =
                    operation["value"].clone();
            }
            other => panic!("unexpected patch path {other}: {operation}"),
        }
    }
}

fn expect_api_error(error: &ResourceOperationError, code: u16, reason: &str) {
    match error {
        ResourceOperationError::Kubernetes(kube::Error::Api(status)) => {
            assert_eq!(status.code, code);
            assert_eq!(status.reason, reason);
        }
        other => panic!("expected an API error, got {other:?}"),
    }
}

fn expect_invalid_resource(error: &ResourceOperationError) {
    match error {
        ResourceOperationError::InvalidResource(message) => {
            assert!(
                !message.is_empty(),
                "InvalidResource message must not be blank"
            );
        }
        other => panic!("expected InvalidResource, got {other:?}"),
    }
}

#[tokio::test]
async fn missing_deployment_fails_without_writes() {
    let fixture = Fixture::start().await;
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));

    manager(fixture.addr)
        .update_pod_environment(&builder(), &spec(2000, "new"))
        .await
        .expect_err("missing managed Deployment must leave the update pending");

    assert_requests(&fixture.requests(), &[("GET", DEPLOYMENT_PATH)]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn unchanged_environment_makes_one_get_and_no_patch() {
    let fixture = Fixture::start().await;
    let spec = spec(2000, "new");
    let desired = desired_env_json(&spec);
    let deployment = deployment_state(Some("rv1"), 7, "sidecar:v1", Some(desired));

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment));

    manager(fixture.addr)
        .update_pod_environment(&builder(), &spec)
        .await
        .expect("unchanged environment is a no-op");

    assert_requests(&fixture.requests(), &[("GET", DEPLOYMENT_PATH)]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn changed_environment_patches_only_env_and_preserves_concurrent_changes() {
    let fixture = Fixture::start().await;
    let spec = spec(2000, "new");
    let desired = desired_env_json(&spec);
    // Builder reuse: ordered generated env plus the user entry, with both
    // timeout values derived from the spec.
    assert_eq!(desired, oracle_desired_env());

    let first = deployment_state(Some("rv1"), 7, "sidecar:v1", Some(old_env()));
    let second = deployment_state(Some("rv2"), 9, "sidecar:v2", Some(old_env()));
    let expected_final = deployment_state(Some("rv2"), 9, "sidecar:v2", Some(desired.clone()));

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, second.clone()));
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(200, expected_final.clone()),
    );

    manager(fixture.addr)
        .update_pod_environment(&builder(), &spec)
        .await
        .expect("changed environment is patched");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
        ],
    );
    let patch = assert_patch(&requests[2]);
    assert_eq!(
        patch,
        json!([
            {"op": "add", "path": "/metadata/resourceVersion", "value": "rv2"},
            {"op": "add", "path": "/spec/template/spec/containers/0/env", "value": desired}
        ])
    );

    let mut applied = second;
    apply_expected_patch(&mut applied, &patch);
    assert_eq!(applied, expected_final);
    assert_eq!(applied["spec"]["replicas"], json!(9));
    assert_eq!(
        applied["spec"]["template"]["spec"]["containers"][1]["image"],
        json!("sidecar:v2")
    );
    assert_eq!(
        applied["spec"]["template"]["spec"]["containers"][0]["image"],
        json!("img")
    );
    assert_eq!(
        applied["metadata"]["annotations"]["external-owner"],
        json!("retained")
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn missing_env_field_adds_the_full_desired_array() {
    let fixture = Fixture::start().await;
    let spec = spec(2000, "new");
    let desired = desired_env_json(&spec);

    let first = deployment_state(Some("rv1"), 7, "sidecar:v1", None);
    let second = deployment_state(Some("rv2"), 9, "sidecar:v2", None);
    let expected_final = deployment_state(Some("rv2"), 9, "sidecar:v2", Some(desired.clone()));

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, second.clone()));
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(200, expected_final.clone()),
    );

    manager(fixture.addr)
        .update_pod_environment(&builder(), &spec)
        .await
        .expect("absent env is added");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
        ],
    );
    let patch = assert_patch(&requests[2]);
    assert_eq!(
        patch,
        json!([
            {"op": "add", "path": "/metadata/resourceVersion", "value": "rv2"},
            {"op": "add", "path": "/spec/template/spec/containers/0/env", "value": desired}
        ])
    );
    let mut applied = second;
    apply_expected_patch(&mut applied, &patch);
    assert_eq!(applied, expected_final);
    fixture.shutdown().await;
}

#[tokio::test]
async fn environment_becoming_equal_before_second_read_sends_version_only() {
    let fixture = Fixture::start().await;
    let spec = spec(2000, "new");
    let desired = desired_env_json(&spec);

    let first = deployment_state(Some("rv1"), 7, "sidecar:v1", Some(old_env()));
    let second = deployment_state(Some("rv2"), 9, "sidecar:v2", Some(desired));
    let expected_final = second.clone();

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, second.clone()));
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(200, expected_final.clone()),
    );

    manager(fixture.addr)
        .update_pod_environment(&builder(), &spec)
        .await
        .expect("concurrent equality still sends the version-only patch");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
        ],
    );
    let patch = assert_patch(&requests[2]);
    assert_eq!(
        patch,
        json!([{"op": "add", "path": "/metadata/resourceVersion", "value": "rv2"}])
    );
    let mut applied = second;
    apply_expected_patch(&mut applied, &patch);
    assert_eq!(applied, expected_final);
    fixture.shutdown().await;
}

#[tokio::test]
async fn patch_500_and_409_propagate_without_retry() {
    let fixture = Fixture::start().await;
    let spec = spec(2000, "new");
    let first = deployment_state(Some("rv1"), 7, "sidecar:v1", Some(old_env()));
    let second = deployment_state(Some("rv2"), 9, "sidecar:v2", Some(old_env()));
    let manager = manager(fixture.addr);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first.clone()));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, second.clone()));
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Status(500));

    let error = manager
        .update_pod_environment(&builder(), &spec)
        .await
        .expect_err("PATCH 500 propagates");
    expect_api_error(&error, 500, "InternalError");
    assert_requests(
        &fixture.requests(),
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
        ],
    );

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, second));
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Status(409));

    let error = manager
        .update_pod_environment(&builder(), &spec)
        .await
        .expect_err("PATCH 409 propagates");
    expect_api_error(&error, 409, "Conflict");
    assert_requests(
        &fixture.requests(),
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
        ],
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn first_get_failure_propagates_without_further_requests() {
    let fixture = Fixture::start().await;
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(500));

    let error = manager(fixture.addr)
        .update_pod_environment(&builder(), &spec(2000, "new"))
        .await
        .expect_err("first GET failure propagates");
    expect_api_error(&error, 500, "InternalError");
    assert_requests(&fixture.requests(), &[("GET", DEPLOYMENT_PATH)]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn second_get_failure_propagates_without_patch() {
    let fixture = Fixture::start().await;
    let first = deployment_state(Some("rv1"), 7, "sidecar:v1", Some(old_env()));

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(500));

    let error = manager(fixture.addr)
        .update_pod_environment(&builder(), &spec(2000, "new"))
        .await
        .expect_err("second GET failure propagates");
    expect_api_error(&error, 500, "InternalError");
    assert_requests(
        &fixture.requests(),
        &[("GET", DEPLOYMENT_PATH), ("GET", DEPLOYMENT_PATH)],
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn vanished_second_read_is_an_error_without_patch() {
    let fixture = Fixture::start().await;
    let first = deployment_state(Some("rv1"), 7, "sidecar:v1", Some(old_env()));

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));

    let error = manager(fixture.addr)
        .update_pod_environment(&builder(), &spec(2000, "new"))
        .await
        .expect_err("disappearance between reads is explicit");
    expect_invalid_resource(&error);
    assert_requests(
        &fixture.requests(),
        &[("GET", DEPLOYMENT_PATH), ("GET", DEPLOYMENT_PATH)],
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn malformed_first_resource_is_a_typed_error_without_further_requests() {
    let fixture = Fixture::start().await;
    let manager = manager(fixture.addr);
    let malformed = [
        json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "fn-probe"}
        }),
        json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "fn-probe"},
            "spec": {
                "replicas": 1,
                "selector": {},
                "template": {"metadata": {}, "spec": null}
            }
        }),
        json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "fn-probe"},
            "spec": {
                "replicas": 1,
                "selector": {},
                "template": {"metadata": {}, "spec": {"containers": []}}
            }
        }),
    ];

    for deployment in malformed {
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment));
        let error = manager
            .update_pod_environment(&builder(), &spec(2000, "new"))
            .await
            .expect_err("malformed first read is a typed error");
        expect_invalid_resource(&error);
    }

    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert!(
        requests.iter().all(|request| request.method == "GET"),
        "{requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn malformed_second_resource_is_a_typed_error_without_patch() {
    let fixture = Fixture::start().await;
    let manager = manager(fixture.addr);
    let first = deployment_state(Some("rv1"), 7, "sidecar:v1", Some(old_env()));
    let malformed = [
        json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "fn-probe", "resourceVersion": "rv2"}
        }),
        json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "fn-probe", "resourceVersion": "rv2"},
            "spec": {
                "replicas": 9,
                "selector": {},
                "template": {"metadata": {}, "spec": {"containers": []}}
            }
        }),
    ];

    for deployment in malformed {
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first.clone()));
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment));
        let error = manager
            .update_pod_environment(&builder(), &spec(2000, "new"))
            .await
            .expect_err("malformed second read is a typed error");
        expect_invalid_resource(&error);
    }

    let requests = fixture.requests();
    assert_eq!(requests.len(), 4, "{requests:#?}");
    assert!(
        requests.iter().all(|request| request.method == "GET"),
        "{requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn missing_resource_version_omits_the_version_operation() {
    let fixture = Fixture::start().await;
    let spec = spec(2000, "new");
    let desired = desired_env_json(&spec);
    let manager = manager(fixture.addr);

    // Fresh env still differs: only the env operation is emitted.
    let first = deployment_state(None, 7, "sidecar:v1", Some(old_env()));
    let second = deployment_state(None, 9, "sidecar:v2", Some(old_env()));
    let expected_final = deployment_state(None, 9, "sidecar:v2", Some(desired.clone()));

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, second.clone()));
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(200, expected_final.clone()),
    );

    manager
        .update_pod_environment(&builder(), &spec)
        .await
        .expect("missing resourceVersion still patches env");

    let patch = assert_patch(&fixture.requests()[2]);
    assert_eq!(
        patch,
        json!([{
            "op": "add",
            "path": "/spec/template/spec/containers/0/env",
            "value": desired
        }])
    );
    assert!(
        patch
            .as_array()
            .expect("patch array")
            .iter()
            .all(|operation| operation["path"] != json!("/metadata/resourceVersion")),
        "{patch}"
    );
    let mut applied = second;
    apply_expected_patch(&mut applied, &patch);
    assert_eq!(applied, expected_final);

    // Fresh env equal and no resourceVersion: an empty patch is still sent.
    let first = deployment_state(None, 7, "sidecar:v1", Some(old_env()));
    let second = deployment_state(None, 9, "sidecar:v2", Some(desired_env_json(&spec)));

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, second.clone()));
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Json(200, second.clone()));

    manager
        .update_pod_environment(&builder(), &spec)
        .await
        .expect("empty patch is sent after the fresh read");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
        ],
    );
    let patch = assert_patch(&requests[5]);
    assert_eq!(patch, json!([]));
    let mut applied = second;
    apply_expected_patch(&mut applied, &patch);
    fixture.shutdown().await;
}

#[tokio::test]
async fn root_patch_success_with_non_deployment_body_is_an_error() {
    let fixture = Fixture::start().await;
    let spec = spec(2000, "new");
    let first = deployment_state(Some("rv1"), 7, "sidecar:v1", Some(old_env()));
    let second = deployment_state(Some("rv2"), 9, "sidecar:v2", Some(old_env()));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, first));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, second));
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Json(200, json!([])));
    let error = manager(fixture.addr)
        .update_pod_environment(&builder(), &spec)
        .await
        .expect_err("Java rejects a non-Deployment response even with HTTP200");
    assert!(
        matches!(
            error,
            ResourceOperationError::Kubernetes(kube::Error::SerdeError(_))
        ),
        "{error:?}"
    );
    assert_requests(
        &fixture.requests(),
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
        ],
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn changed_image_targets_named_container_at_fresh_index_and_can_be_retried() {
    let fixture = Fixture::start().await;
    let desired = spec(2000, "new");
    let mut before = deployment_state(Some("rv1"), 2, "sidecar", Some(desired_env_json(&desired)));
    before["spec"]["template"]["spec"]["containers"][0]["image"] = json!("old");
    let mut fresh = deployment_state(Some("rv2"), 3, "sidecar", Some(old_env()));
    let containers = fresh["spec"]["template"]["spec"]["containers"]
        .as_array_mut()
        .unwrap();
    containers[0]["image"] = json!("old");
    containers.swap(0, 1);
    let mut updated = fresh.clone();
    updated["spec"]["template"]["spec"]["containers"][1]["image"] = json!("img");
    updated["spec"]["template"]["spec"]["containers"][1]["env"] = desired_env_json(&desired);
    for response in [Reply::Status(409), Reply::Json(200, updated)] {
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, before.clone()));
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, fresh.clone()));
        fixture.push("PATCH", DEPLOYMENT_PATH, response);
    }
    let manager = manager(fixture.addr);
    manager
        .update_pod_environment(&builder(), &desired)
        .await
        .expect_err("conflict");
    manager
        .update_pod_environment(&builder(), &desired)
        .await
        .expect("retry");
    let requests = fixture.requests();
    assert_eq!(requests.len(), 6);
    for request in [&requests[2], &requests[5]] {
        assert_eq!(
            assert_patch(request),
            json!([
                {"op":"add","path":"/metadata/resourceVersion","value":"rv2"},
                {"op":"add","path":"/spec/template/spec/containers/1/image","value":"img"},
                {"op":"add","path":"/spec/template/spec/containers/1/env","value":desired_env_json(&desired)}
            ])
        );
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn missing_function_never_patches_a_sidecar() {
    let fixture = Fixture::start().await;
    let mut missing = deployment_state(Some("rv1"), 1, "sidecar", Some(old_env()));
    missing["spec"]["template"]["spec"]["containers"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, missing));
    let err = manager(fixture.addr)
        .update_pod_environment(&builder(), &spec(2000, "new"))
        .await
        .unwrap_err();
    expect_invalid_resource(&err);
    assert_eq!(fixture.requests().len(), 1);
    fixture.shutdown().await;
}
