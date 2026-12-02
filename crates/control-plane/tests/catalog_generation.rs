//! Generation isolation across delete/recreate and capacity PATCH (M2 Task 4b).
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::watch;

fn experimental() -> Config {
    Config {
        experimental_in_memory: true,
        ..common::direct_default()
    }
}

fn headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn body(name: &str, endpoint: &str) -> Value {
    json!({
        "name": name,
        "image": "unused",
        "executionMode": "EXTERNAL",
        "endpointUrl": endpoint,
        "concurrency": 1,
        "maxRetries": 0,
        "timeoutMs": 10_000
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_during_held_invocation_does_not_debit_the_recreated_generation() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(experimental()).await;
    let registered = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers(),
        &serde_json::to_vec(&body("held", &upstream.url())).unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/held:invoke",
            &[("Content-Type".to_string(), "application/json".to_string())],
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);

    let deleted = request(server.api_addr, "DELETE", "/v1/functions/held", &[], &[]).await;
    assert_eq!(deleted.status, 204, "{}", deleted.text());

    let recreated = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers(),
        &serde_json::to_vec(&body("held", &upstream.url())).unwrap(),
    )
    .await;
    assert_eq!(recreated.status, 201, "{}", recreated.text());

    let addr = server.api_addr;
    let second = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/held:invoke",
            &[("Content-Type".to_string(), "application/json".to_string())],
            br#"{"input":2}"#,
        )
        .await
    });
    assert!(
        upstream.wait_for_requests(2, Duration::from_secs(2)).await,
        "the recreated generation must admit its own first physical attempt"
    );

    // The old incarnation's held transport must not consume the new
    // incarnation's capacity: the new generation already has one attempt.
    let excess = request(
        server.api_addr,
        "POST",
        "/v1/functions/held:invoke",
        &headers(),
        br#"{"input":3}"#,
    )
    .await;
    assert_eq!(
        excess.status,
        429,
        "old physical work must not debit the recreated generation: {}",
        excess.text()
    );

    release.send(true).unwrap();
    assert_eq!(first.await.unwrap().status, 200);
    assert_eq!(second.await.unwrap().status, 200);

    let after = request(
        server.api_addr,
        "POST",
        "/v1/functions/held:invoke",
        &headers(),
        br#"{"input":4}"#,
    )
    .await;
    assert_eq!(after.status, 200, "{}", after.text());

    server.shutdown().await;
    upstream.shutdown().await;
}
