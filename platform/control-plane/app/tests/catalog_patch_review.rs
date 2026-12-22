//! Independent public HTTP checks for the Java PATCH contract (M2 Task 4b).
mod common;

use common::{HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};

async fn send(server: &TestServer, method: &str, path: &str, body: Value) -> HttpResponse {
    request(
        server.api_addr,
        method,
        path,
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&body).unwrap(),
    )
    .await
}

#[tokio::test]
async fn http_timeout_limit_is_inclusive_and_rejected_updates_do_not_mutate() {
    let server = registered().await;
    let path = "/v1/functions/patch-review";
    let at_limit = send(&server, "PATCH", path, json!({"timeoutMs":300000})).await;
    assert_eq!(at_limit.status, 200);
    for patch in [json!({"concurrency":2}), json!({"timeoutMs":null})] {
        let unchanged = send(&server, "PATCH", path, patch).await;
        assert_eq!(unchanged.status, 200);
        assert_eq!(unchanged.json()["timeoutMs"], 300000);
    }
    for response in [
        send(&server, "PATCH", path, json!({"timeoutMs":300001})).await,
        send(
            &server,
            "POST",
            "/v1/functions",
            json!({
                "name":"oversized", "image":"unused", "executionMode":"EXTERNAL",
                "endpointUrl":"http://127.0.0.1:1/", "timeoutMs":300001
            }),
        )
        .await,
    ] {
        assert_eq!(response.status, 400, "{}", response.text());
        assert_eq!(response.json()["error"], "VALIDATION_ERROR");
        assert_eq!(
            response.json()["details"],
            json!(["timeoutMs: must be less than or equal to 300000"])
        );
    }
    let stored = request(server.api_addr, "GET", path, &[], &[]).await;
    assert_eq!(stored.json()["timeoutMs"], 300000);
    server.shutdown().await;
}

async fn registered() -> TestServer {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    let response = send(
        &server,
        "POST",
        "/v1/functions",
        json!({
            "name":"patch-review", "image":"unused", "executionMode":"EXTERNAL",
            "endpointUrl":"http://127.0.0.1:1/", "maxRetries":0, "timeoutMs":1234,
            "concurrency":3, "queueSize":7,
            "scalingConfig":{"strategy":"HPA","minReplicas":2,"maxReplicas":9,"metrics":[],
                "concurrencyControl":{"mode":"BUDGETED","weight":0.75}}
        }),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
    let created = response.json();
    assert_eq!(
        created["scalingConfig"]["concurrencyControl"]["weight"],
        0.75
    );
    server
}

#[tokio::test]
async fn patch_null_preserves_values_and_control_replaces_whole_block() {
    let server = registered().await;
    let response = send(
        &server,
        "PATCH",
        "/v1/functions/patch-review",
        json!({
            "concurrency":5,"timeoutMs":null,"maxRetries":null,
            "concurrencyControl":{"mode":"STATIC_PER_POD","targetInFlightPerPod":6}
        }),
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.text());
    let body = response.json();
    assert_eq!(body["concurrency"], 5);
    assert_eq!(body["timeoutMs"], 1234);
    assert_eq!(body["maxRetries"], 0);
    assert_eq!(body["queueSize"], 7);
    assert_eq!(body["scalingConfig"]["strategy"], "HPA");
    assert_eq!(body["scalingConfig"]["minReplicas"], 2);
    assert_eq!(body["scalingConfig"]["maxReplicas"], 9);
    assert_eq!(body["scalingConfig"]["metrics"], json!([]));
    assert_eq!(
        body["scalingConfig"]["concurrencyControl"]["targetInFlightPerPod"],
        6
    );
    assert!(body["scalingConfig"]["concurrencyControl"]["weight"].is_null());
    let unchanged = send(
        &server,
        "PATCH",
        "/v1/functions/patch-review",
        json!({"concurrencyControl":null}),
    )
    .await;
    assert_eq!(unchanged.status, 200);
    assert_eq!(unchanged.json(), body);

    let fixed = send(
        &server,
        "PATCH",
        "/v1/functions/patch-review",
        json!({"concurrencyControl":{"targetInFlightPerPod":6}}),
    )
    .await;
    assert_eq!(fixed.status, 200, "{}", fixed.text());
    let resolved = fixed.json();
    let control = &resolved["scalingConfig"]["concurrencyControl"];
    assert_eq!(control["mode"], "FIXED");
    assert!(control["targetInFlightPerPod"].is_null());
    server.shutdown().await;
}

#[tokio::test]
async fn patch_rejects_immutable_and_invalid_fields_without_partial_mutation() {
    let server = registered().await;
    let original = request(
        server.api_addr,
        "GET",
        "/v1/functions/patch-review",
        &[],
        &[],
    )
    .await;
    assert_eq!(original.header("X-Nanofaas-Update-Pending"), Some("false"));
    let original = original.json();
    for invalid in [
        json!({"env":{},"concurrency":8}),
        json!({"concurrency":8,"queueSize":9}),
        json!({"image":"replacement"}),
        json!({"concurrency":0}),
        json!({"maxRetries":-1}),
        json!({"timeoutMs":0}),
    ] {
        let response = send(
            &server,
            "PATCH",
            "/v1/functions/patch-review",
            invalid.clone(),
        )
        .await;
        assert_eq!(response.status, 400, "patch {invalid}: {}", response.text());
        let current = request(
            server.api_addr,
            "GET",
            "/v1/functions/patch-review",
            &[],
            &[],
        )
        .await;
        assert_eq!(
            current.json(),
            original,
            "rejected patch mutated the function"
        );
    }
    let missing = send(
        &server,
        "PATCH",
        "/v1/functions/missing",
        json!({"concurrency":2}),
    )
    .await;
    assert_eq!(missing.status, 404);
    assert_eq!(missing.json()["error"], "FUNCTION_NOT_FOUND");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capacity_patch_counts_existing_physical_work_in_the_same_incarnation() {
    use common::{FakeUpstream, FakeUpstreamConfig};
    use tokio::sync::watch;
    use tokio::time::Duration;

    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"ok":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    let response = send(&server,"POST","/v1/functions",json!({
        "name":"held", "image":"unused", "executionMode":"EXTERNAL", "endpointUrl":upstream.url(),
        "concurrency":1,"maxRetries":0,"timeoutMs":10000
    })).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/held:invoke",
            &[("Content-Type".into(), "application/json".into())],
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    let updated = send(
        &server,
        "PATCH",
        "/v1/functions/held",
        json!({"concurrency":2}),
    )
    .await;
    assert_eq!(updated.status, 200, "{}", updated.text());
    let second = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/held:invoke",
            &[("Content-Type".into(), "application/json".into())],
            br#"{"input":2}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(2, Duration::from_secs(2)).await);
    let excess = send(
        &server,
        "POST",
        "/v1/functions/held:invoke",
        json!({"input":3}),
    )
    .await;
    assert_eq!(
        excess.status,
        429,
        "a PATCH must not reset occupied capacity: {}",
        excess.text()
    );
    assert_eq!(upstream.request_count(), 2);
    release.send(true).unwrap();
    assert_eq!(first.await.unwrap().status, 200);
    assert_eq!(second.await.unwrap().status, 200);
    server.shutdown().await;
    upstream.shutdown().await;
}
