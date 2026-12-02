//! Independent HTTP regressions for async queue ownership and settlement.
#![cfg(feature = "async-queue")]
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::json;
use std::time::Duration;
use tokio::sync::watch;

#[tokio::test]
async fn terminal_callback_reclaims_pending_slot_before_old_transport_drains() {
    terminal_reclaims_pending_slot(false).await;
}

#[tokio::test]
async fn retry_enqueue_refusal_reclaims_pending_slot_before_old_transport_drains() {
    terminal_reclaims_pending_slot(true).await;
}

async fn terminal_reclaims_pending_slot(retry_refused: bool) {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#""late transport answer""#.to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        retry_initial_backoff: Duration::from_secs(10),
        retry_max_backoff: Duration::from_secs(10),
        ..Config::default()
    })
    .await;
    let headers = vec![("Content-Type".into(), "application/json".into())];
    let registration = serde_json::to_vec(&json!({
        "name": "one-slot", "image": "unused", "executionMode": "EXTERNAL",
        "endpointUrl": upstream.url(), "concurrency": 1,
        "queueSize": 1, "maxRetries": 4, "timeoutMs": 30000
    }))
    .unwrap();
    assert_eq!(
        request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &headers,
            &registration
        )
        .await
        .status,
        201
    );
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/one-slot:enqueue",
        &headers,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(first.status, 202, "{}", first.text());
    let id = first.json()["executionId"].as_str().unwrap().to_string();
    assert!(upstream.wait_for_requests(1, Duration::from_secs(5)).await);
    let callback = format!("/v1/internal/executions/{id}:complete");
    let failed = request(
        server.api_addr,
        "POST",
        &callback,
        &headers,
        br#"{"success":false,"error":{"code":"RETRY_ME","message":"retry"},"statusCode":503}"#,
    )
    .await;
    assert_eq!(failed.status, 204);
    let status_path = format!("/v1/executions/{id}");
    let pending = request(server.api_addr, "GET", &status_path, &[], &[]).await;
    assert_eq!(pending.json()["status"], "queued");
    let terminal_body: &[u8] = if retry_refused {
        br#"{"success":false,"error":{"code":"LAST_FAILURE","message":"retry publication refused"},"statusCode":503}"#
    } else {
        br#"{"success":true,"output":"selected callback answer"}"#
    };
    let completed = request(server.api_addr, "POST", &callback, &headers, terminal_body).await;
    assert_eq!(completed.status, 204);
    assert_eq!(upstream.request_count(), 1);
    let next = request(
        server.api_addr,
        "POST",
        "/v1/functions/one-slot:enqueue",
        &headers,
        br#"{"input":2}"#,
    )
    .await;
    // Capture the admission result before releasing the held first transport.
    let accepted = next.status;
    release.send(true).unwrap();
    let terminal = request(server.api_addr, "GET", &status_path, &[], &[]).await;
    if retry_refused {
        assert_eq!(terminal.json()["error"]["code"], "LAST_FAILURE");
        assert_eq!(terminal.json()["statusCode"], 503);
    } else {
        assert_eq!(terminal.json()["output"], "selected callback answer");
    }
    server.shutdown().await;
    upstream.shutdown().await;
    assert_eq!(
        accepted, 202,
        "terminal callback left its retry in the one-slot queue"
    );
}
