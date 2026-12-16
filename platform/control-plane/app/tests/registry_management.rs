mod common;

use common::{HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};

fn experimental_config() -> Config {
    Config {
        experimental_in_memory: true,
        ..Config::default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

async fn post_function(server: &TestServer, body: &Value) -> HttpResponse {
    let body = serde_json::to_vec(body).expect("JSON body");
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &body,
    )
    .await
}

fn external_body(name: &str) -> Value {
    json!({
        "name": name,
        "image": "img:latest",
        "executionMode": "EXTERNAL",
        "endpointUrl": format!("http://127.0.0.1:1/{name}"),
        "maxRetries": 0
    })
}

#[tokio::test]
async fn register_defaults_omissions_and_delete() {
    let server = TestServer::start(experimental_config()).await;

    let response = post_function(&server, &external_body("echo")).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let function = response.json();
    assert_eq!(function["name"], "echo");
    assert_eq!(function["image"], "img:latest");
    assert_eq!(function["command"], json!([]));
    assert_eq!(function["env"], json!({}));
    assert_eq!(function["timeoutMs"], 30000);
    assert_eq!(function["concurrency"], 4);
    assert_eq!(function["queueSize"], 100);
    assert_eq!(function["maxRetries"], 0);
    assert_eq!(function["requestedExecutionMode"], "EXTERNAL");
    assert_eq!(function["effectiveExecutionMode"], "EXTERNAL");
    assert_eq!(function["endpointUrl"], "http://127.0.0.1:1/echo");
    assert!(function.get("executionMode").is_none());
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
            function.get(field).is_none(),
            "null field {field} must be omitted: {function}"
        );
    }

    let get = request(server.api_addr, "GET", "/v1/functions/echo", &[], &[]).await;
    assert_eq!(get.status, 200);
    assert_eq!(get.json(), function);

    let list = request(server.api_addr, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(list.status, 200);
    assert_eq!(list.json(), json!([function]));

    let stats = server.state.registry_stats();
    assert_eq!(stats.functions, 1);
    assert!(stats.bytes > 0);

    let delete = request(server.api_addr, "DELETE", "/v1/functions/echo", &[], &[]).await;
    assert_eq!(delete.status, 204);
    assert!(delete.body.is_empty());

    for method in ["GET", "DELETE"] {
        let missing = request(server.api_addr, method, "/v1/functions/echo", &[], &[]).await;
        assert_eq!(missing.status, 404, "{method}");
        assert_eq!(
            missing.json(),
            json!({"error":"FUNCTION_NOT_FOUND", "message":"Function not found"}),
            "{method}"
        );
    }

    let empty = request(server.api_addr, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(empty.status, 200);
    assert_eq!(empty.json(), json!([]));

    let stats = server.state.registry_stats();
    assert_eq!(stats.functions, 0);
    assert_eq!(stats.bytes, 0);

    server.shutdown().await;
}

#[tokio::test]
async fn nullable_image_pull_secrets_survive_registration_get_and_list() {
    let server = TestServer::start(experimental_config()).await;
    let expected = json!([null, "", "  secret  ", "secret", null]);

    let mut body = external_body("pull");
    body["imagePullSecrets"] = expected.clone();
    let response = post_function(&server, &body).await;
    assert_eq!(response.status, 201, "{}", response.text());
    assert_eq!(response.json()["imagePullSecrets"], expected);

    let get = request(server.api_addr, "GET", "/v1/functions/pull", &[], &[]).await;
    assert_eq!(get.status, 200);
    assert_eq!(get.json()["imagePullSecrets"], expected);

    let list = request(server.api_addr, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(list.json()[0]["imagePullSecrets"], expected);

    server.shutdown().await;
}

#[tokio::test]
async fn external_scaling_config_is_kept_as_supplied() {
    let server = TestServer::start(experimental_config()).await;

    let mut body = external_body("scaled");
    body["scalingConfig"] = json!({
        "strategy": "HPA",
        "minReplicas": 2,
        "maxReplicas": 20,
        "metrics": []
    });
    let response = post_function(&server, &body).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let function = response.json();
    assert_eq!(function["scalingConfig"]["strategy"], "HPA");
    assert_eq!(function["scalingConfig"]["minReplicas"], 2);
    assert_eq!(function["scalingConfig"]["maxReplicas"], 20);
    assert_eq!(function["scalingConfig"]["metrics"], json!([]));

    let response = post_function(&server, &external_body("unscaled")).await;
    assert_eq!(response.status, 201, "{}", response.text());
    assert!(
        response.json().get("scalingConfig").is_none(),
        "omitted EXTERNAL scalingConfig must stay null and be omitted"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn resources_are_echoed_with_source_numeric_shape() {
    let server = TestServer::start(experimental_config()).await;

    let mut body = external_body("resources");
    body["resources"] = json!({
        "requests": {"cpu": 1, "memoryMiB": 64},
        "limits": {"cpu": 2, "memoryMiB": 128}
    });
    let response = post_function(&server, &body).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let function = response.json();
    assert_eq!(function["resources"]["requests"]["cpu"], json!(1));
    assert_eq!(function["resources"]["limits"]["cpu"], json!(2));
    assert_eq!(function["resources"]["requests"]["memoryMiB"], 64);
    assert_eq!(function["resources"]["limits"]["memoryMiB"], 128);

    server.shutdown().await;
}

#[tokio::test]
async fn validation_rejects_malformed_inputs() {
    let server = TestServer::start(experimental_config()).await;

    let cases: Vec<(&str, Value, u16, &str)> = vec![
        (
            "null name",
            json!({"name": null, "image": "img", "executionMode": "EXTERNAL", "maxRetries": 0}),
            400,
            "VALIDATION_ERROR",
        ),
        (
            "null image",
            json!({"name": "fn", "image": null, "executionMode": "EXTERNAL", "maxRetries": 0}),
            400,
            "VALIDATION_ERROR",
        ),
        (
            "zero concurrency",
            json!({"name": "fn", "image": "img", "executionMode": "EXTERNAL", "maxRetries": 0, "concurrency": 0}),
            400,
            "VALIDATION_ERROR",
        ),
        (
            "negative maxRetries",
            json!({"name": "fn", "image": "img", "executionMode": "EXTERNAL", "maxRetries": -1}),
            400,
            "VALIDATION_ERROR",
        ),
        (
            "invalid execution mode",
            json!({"name": "fn", "image": "img", "executionMode": "SIDECAR", "maxRetries": 0}),
            400,
            "BAD_REQUEST",
        ),
        (
            "wrong timeout type",
            json!({"name": "fn", "image": "img", "executionMode": "EXTERNAL", "maxRetries": 0, "timeoutMs": "soon"}),
            400,
            "BAD_REQUEST",
        ),
        (
            "too many cpu fraction digits",
            json!({"name": "fn", "image": "img", "executionMode": "EXTERNAL", "maxRetries": 0, "resources": {"limits": {"cpu": 0.0001}}}),
            400,
            "VALIDATION_ERROR",
        ),
        (
            "legacy resource shape",
            json!({"name": "fn", "image": "img", "executionMode": "EXTERNAL", "maxRetries": 0, "resources": {"cpu": "250m", "memory": "256Mi"}}),
            400,
            "BAD_REQUEST",
        ),
        (
            "negative scaling min",
            json!({"name": "fn", "image": "img", "executionMode": "EXTERNAL", "maxRetries": 0, "scalingConfig": {"minReplicas": -1}}),
            400,
            "VALIDATION_ERROR",
        ),
        (
            "unknown top-level field",
            json!({"name": "fn", "image": "img", "executionMode": "EXTERNAL", "maxRetries": 0, "bogus": true}),
            400,
            "BAD_REQUEST",
        ),
        (
            "unknown nested field",
            json!({"name": "fn", "image": "img", "executionMode": "EXTERNAL", "maxRetries": 0, "scalingConfig": {"bogus": 1}}),
            400,
            "BAD_REQUEST",
        ),
    ];

    for (label, body, expected_status, expected_error) in cases {
        let response = post_function(&server, &body).await;
        assert_eq!(
            response.status,
            expected_status,
            "{label}: unexpected status, body={}",
            response.text()
        );
        assert_eq!(
            response.json()["error"],
            expected_error,
            "{label}: unexpected error body {}",
            response.text()
        );
    }

    let malformed = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        br#"{"name":"#,
    )
    .await;
    assert_eq!(malformed.status, 400);
    assert_eq!(malformed.json()["error"], "BAD_REQUEST");

    let empty = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &[],
    )
    .await;
    assert_eq!(empty.status, 400);
    assert_eq!(empty.json()["error"], "BAD_REQUEST");

    let stats = server.state.registry_stats();
    assert_eq!(stats.functions, 0);
    assert_eq!(stats.bytes, 0);

    server.shutdown().await;
}

#[tokio::test]
async fn invalid_resources_report_the_field_or_constraint() {
    let server = TestServer::start(experimental_config()).await;
    for (resources, detail) in [
        (json!({"limits":{"cpu":0}}), "resources.limits.cpu"),
        (
            json!({"requests":{"cpu":1,"memoryMiB":513},"limits":{"cpu":0.5,"memoryMiB":512}}),
            "request must not exceed limit",
        ),
    ] {
        let response = post_function(
            &server,
            &json!({"name":"myfunc","image":"myimage","resources":resources}),
        )
        .await;
        assert_eq!(response.status, 400, "{}", response.text());
        let error = response.json();
        assert_eq!(error["error"], "VALIDATION_ERROR");
        assert!(
            error["details"][0]
                .as_str()
                .is_some_and(|value| value.contains(detail)),
            "{error}"
        );
    }
    assert_eq!(server.state.registry_stats().functions, 0);
    server.shutdown().await;
}

#[tokio::test]
async fn experimental_refusals_precede_registration() {
    let server = TestServer::start(experimental_config()).await;

    // Omission selects DEPLOYMENT. An endpoint never authorizes a fallback.
    for body in [
        json!({"name":"fn","image":"img"}),
        json!({"name":"fn","image":"img","endpointUrl":"http://127.0.0.1:1/invoke"}),
        json!({"name":"fn","image":"img","executionMode":"DEPLOYMENT"}),
        json!({"name":"fn","image":"img","executionMode":"DEPLOYMENT","endpointUrl":"http://127.0.0.1:1/invoke"}),
    ] {
        let response = post_function(&server, &body).await;
        assert_eq!(response.status, 503, "{body}: {}", response.text());
        assert_eq!(
            response.json(),
            json!({
                "error": "SERVICE_UNAVAILABLE",
                "message": "No managed deployment provider available for function 'fn'"
            })
        );
    }
    assert_eq!(server.state.registry_stats().functions, 0);

    // M2 Task 5a implements ECHO identity dispatch: no endpoint is required
    // and registration succeeds.
    let local = post_function(
        &server,
        &json!({"name": "local", "image": "img", "executionMode": "ECHO", "maxRetries": 0}),
    )
    .await;
    assert_eq!(local.status, 201, "ECHO: {}", local.text());
    assert_eq!(local.json()["requestedExecutionMode"], "ECHO");
    assert_eq!(local.json()["effectiveExecutionMode"], "ECHO");

    // M2 Task 2b implements retry scheduling: the Java default 3 and an
    // explicit positive value register normally instead of being refused.
    for (label, body, expected) in [
        (
            "omitted retries",
            json!({"name": "retry-default", "image": "img", "executionMode": "EXTERNAL", "endpointUrl": "http://127.0.0.1:1/invoke"}),
            3,
        ),
        (
            "positive retries",
            json!({"name": "retry-positive", "image": "img", "executionMode": "EXTERNAL", "endpointUrl": "http://127.0.0.1:1/invoke", "maxRetries": 2}),
            2,
        ),
    ] {
        let response = post_function(&server, &body).await;
        assert_eq!(response.status, 201, "{label}: {}", response.text());
        assert_eq!(response.json()["maxRetries"], expected, "{label}");
    }

    let malformed_before_refusal = post_function(
        &server,
        &json!({"name": "", "image": "img", "executionMode": "DEPLOYMENT", "maxRetries": 0}),
    )
    .await;
    assert_eq!(malformed_before_refusal.status, 400);
    assert_eq!(malformed_before_refusal.json()["error"], "VALIDATION_ERROR");

    for (message, scaling) in [
        ("maxReplicas must be >= 1", json!({"maxReplicas": 0})),
        (
            "minReplicas must be <= maxReplicas",
            json!({"minReplicas": 6, "maxReplicas": 5}),
        ),
        (
            "Unsupported INTERNAL scaling metric: cpu",
            json!({"strategy": "INTERNAL", "metrics": [{"type": "cpu", "target": "80"}]}),
        ),
    ] {
        let response = post_function(
            &server,
            &json!({"name": "fn", "image": "img", "executionMode": "DEPLOYMENT", "maxRetries": 0, "scalingConfig": scaling}),
        )
        .await;
        assert_eq!(response.status, 400, "{message}: {}", response.text());
        assert_eq!(response.json()["error"], "BAD_REQUEST", "{message}");
        assert_eq!(response.json()["message"], message);
    }

    // The failed registrations did not reserve the name.
    let valid = post_function(&server, &external_body("fn")).await;
    assert_eq!(valid.status, 201, "{}", valid.text());
    assert_eq!(valid.json()["effectiveExecutionMode"], "EXTERNAL");
    let stats = server.state.registry_stats();
    assert_eq!(stats.functions, 4);
    assert!(stats.bytes > 0);

    server.shutdown().await;
}

#[tokio::test]
async fn duplicate_registration_is_atomic_under_concurrency() {
    let server = TestServer::start(experimental_config()).await;

    let mut tasks = Vec::new();
    for candidate in 0..16 {
        let addr = server.api_addr;
        let mut body = external_body("echo");
        body["image"] = json!(format!("img:{candidate}"));
        let body = serde_json::to_vec(&body).unwrap();
        tasks.push(tokio::spawn(async move {
            request(addr, "POST", "/v1/functions", &json_headers(), &body).await
        }));
    }

    let mut winner = None;
    let mut conflicts = 0;
    for task in tasks {
        let response = task.await.expect("registration task");
        match response.status {
            201 => assert!(winner.replace(response.json()).is_none()),
            409 => {
                assert_eq!(response.json()["error"], "FUNCTION_ALREADY_EXISTS");
                conflicts += 1;
            }
            status => panic!("unexpected concurrent registration status {status}"),
        }
    }
    let winner = winner.expect("one registration must succeed");
    assert_eq!(conflicts, 15);
    let get = request(server.api_addr, "GET", "/v1/functions/echo", &[], &[]).await;
    assert_eq!(get.status, 200);
    assert_eq!(get.json(), winner);

    let mut later = external_body("echo");
    later["image"] = json!("img:later");
    let conflict = post_function(&server, &later).await;
    assert_eq!(conflict.status, 409);
    let get = request(server.api_addr, "GET", "/v1/functions/echo", &[], &[]).await;
    assert_eq!(get.json(), winner);

    let stats = server.state.registry_stats();
    assert_eq!(stats.functions, 1);
    assert!(stats.bytes > 0);

    server.shutdown().await;
}

#[tokio::test]
async fn function_count_capacity_is_released_on_delete() {
    let server = TestServer::start(Config {
        max_functions: 1,
        ..experimental_config()
    })
    .await;

    let first = post_function(&server, &external_body("first")).await;
    assert_eq!(first.status, 201, "{}", first.text());

    let second = post_function(&server, &external_body("second")).await;
    assert_eq!(second.status, 503, "{}", second.text());
    assert_eq!(second.json()["error"], "SERVICE_UNAVAILABLE");

    let delete = request(server.api_addr, "DELETE", "/v1/functions/first", &[], &[]).await;
    assert_eq!(delete.status, 204);
    assert_eq!(server.state.registry_stats().functions, 0);

    let second = post_function(&server, &external_body("second")).await;
    assert_eq!(second.status, 201, "{}", second.text());

    server.shutdown().await;
}

#[tokio::test]
async fn registry_byte_capacity_is_rejected_and_released() {
    let body_a = external_body("alpha");
    let body_b = external_body("beta");

    let probe_a = TestServer::start(Config {
        max_functions: 10,
        max_registry_bytes: usize::MAX,
        ..experimental_config()
    })
    .await;
    let response = post_function(&probe_a, &body_a).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let bytes_a = probe_a.state.registry_stats().bytes;
    probe_a.shutdown().await;

    let probe_b = TestServer::start(Config {
        max_functions: 10,
        max_registry_bytes: usize::MAX,
        ..experimental_config()
    })
    .await;
    let response = post_function(&probe_b, &body_b).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let bytes_b = probe_b.state.registry_stats().bytes;
    probe_b.shutdown().await;

    assert!(bytes_a > 0 && bytes_b > 0);

    let server = TestServer::start(Config {
        max_functions: 10,
        max_registry_bytes: bytes_a + bytes_b - 1,
        ..experimental_config()
    })
    .await;

    let first = post_function(&server, &body_a).await;
    assert_eq!(first.status, 201, "{}", first.text());
    assert_eq!(server.state.registry_stats().bytes, bytes_a);

    let second = post_function(&server, &body_b).await;
    assert_eq!(second.status, 503, "{}", second.text());
    assert_eq!(second.json()["error"], "SERVICE_UNAVAILABLE");
    assert_eq!(server.state.registry_stats().bytes, bytes_a);

    let delete = request(server.api_addr, "DELETE", "/v1/functions/alpha", &[], &[]).await;
    assert_eq!(delete.status, 204);
    assert_eq!(server.state.registry_stats().bytes, 0);

    let second = post_function(&server, &body_b).await;
    assert_eq!(second.status, 201, "{}", second.text());
    assert_eq!(server.state.registry_stats().bytes, bytes_b);

    server.shutdown().await;
}

#[tokio::test]
async fn registration_body_limit_is_enforced() {
    let server = TestServer::start(Config {
        max_registration_body_bytes: 64,
        ..experimental_config()
    })
    .await;

    let body = serde_json::to_vec(&external_body("oversized")).expect("JSON body");
    assert!(body.len() > 64);
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &body,
    )
    .await;
    assert_eq!(response.status, 413, "{}", response.text());
    assert_eq!(server.state.registry_stats().functions, 0);
    assert_eq!(server.state.registry_stats().bytes, 0);

    server.shutdown().await;
}

#[tokio::test]
async fn health_is_management_only() {
    let server = TestServer::start(experimental_config()).await;

    for path in [
        "/actuator/health",
        "/actuator/health/liveness",
        "/actuator/health/readiness",
    ] {
        let response = request(server.management_addr, "GET", path, &[], &[]).await;
        assert_eq!(response.status, 200, "{path}: {}", response.text());
        assert_eq!(response.json(), json!({"status": "UP"}));
    }

    for (addr, path) in [
        (server.api_addr, "/actuator/health"),
        (server.api_addr, "/healthz"),
        (server.management_addr, "/v1/functions"),
        (server.api_addr, "/actuator/prometheus"),
    ] {
        let response = request(addr, "GET", path, &[], &[]).await;
        assert_eq!(response.status, 404, "{path} must not be served here");
    }

    server.shutdown().await;
}

#[tokio::test]
async fn review_cpu_precision_is_validated_before_rounding() {
    let server = TestServer::start(experimental_config()).await;
    for number in [
        "1.000000000000000000001",
        "0.1000",
        "999999999.999999999999",
    ] {
        let body = format!(
            r#"{{"name":"precision","image":"img","executionMode":"EXTERNAL","maxRetries":0,"resources":{{"limits":{{"cpu":{number}}}}}}}"#
        );
        let response = request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &json_headers(),
            body.as_bytes(),
        )
        .await;
        assert_eq!(response.status, 400, "CPU {number}: {}", response.text());
        assert_eq!(response.json()["error"], "VALIDATION_ERROR");
    }
    let response = post_function(&server, &json!({"name":"valid-cpu","image":"img","executionMode":"EXTERNAL","maxRetries":0,"resources":{"limits":{"cpu":0.125,"memoryMiB":512}}})).await;
    assert_eq!(response.status, 201, "{}", response.text());
    assert_eq!(response.json()["resources"]["limits"]["memoryMiB"], 512);
    assert_eq!(response.json()["resources"]["limits"]["cpu"], 0.125);
    server.shutdown().await;
}

#[tokio::test]
async fn review_attempt_budget_is_validated_before_capability_refusal() {
    // Keep each timeout within the HTTP limit while both attempt budgets
    // equal the lifetime. Equality must fail even with zero retries.
    let server = TestServer::start(Config {
        max_lifetime: std::time::Duration::from_secs(300),
        ..experimental_config()
    })
    .await;
    for (timeout_ms, retries) in [(300_000, 0), (75_000, 3)] {
        let response = post_function(&server, &json!({"name":"lifetime","image":"img","executionMode":"EXTERNAL","maxRetries":retries,"timeoutMs":timeout_ms})).await;
        assert_eq!(response.status, 400, "{}", response.text());
        assert_eq!(response.json()["error"], "BAD_REQUEST");
        assert!(
            response.json()["message"]
                .as_str()
                .unwrap()
                .contains("must be shorter")
        );
    }
    assert_eq!(server.state.registry_stats().functions, 0);
    server.shutdown().await;
}
