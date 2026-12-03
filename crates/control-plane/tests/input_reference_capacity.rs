//! Per-execution canonical-input reader accounting (M2 Task 5b3c2).
//!
//! The cap counts the canonical base owner plus every physical attempt that may
//! still read one execution's retained input. These are real-TCP regressions
//! against the Axum listener; upstream gates make the overlap deterministic.
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::{Config, InvocationSnapshot};
#[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
use serde_json::Value;
use serde_json::json;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::time::sleep;

const WAIT: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(2);

fn headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn json_upstream(release: watch::Receiver<bool>) -> FakeUpstreamConfig {
    FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        release: Some(release),
        ..FakeUpstreamConfig::default()
    }
}

async fn register(
    server: &TestServer,
    name: &str,
    mode: &str,
    endpoint: Option<&str>,
    concurrency: i32,
    max_retries: i32,
) {
    register_with_timeout(server, name, mode, endpoint, concurrency, max_retries, 5000).await;
}

#[allow(clippy::too_many_arguments)]
async fn register_with_timeout(
    server: &TestServer,
    name: &str,
    mode: &str,
    endpoint: Option<&str>,
    concurrency: i32,
    max_retries: i32,
    timeout_ms: i32,
) {
    let mut spec = json!({
        "name": name,
        "image": "unused",
        "executionMode": mode,
        "concurrency": concurrency,
        "timeoutMs": timeout_ms,
        "maxRetries": max_retries
    });
    if let Some(endpoint) = endpoint {
        spec["endpointUrl"] = json!(endpoint);
    }
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers(),
        &serde_json::to_vec(&spec).expect("registration body"),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
}

async fn invoke(addr: SocketAddr, name: &str, payload: &[u8]) -> common::HttpResponse {
    let mut request_headers = headers();
    request_headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
    request(
        addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &request_headers,
        payload,
    )
    .await
}

#[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
async fn callback(server: &TestServer, id: &str, attempt: i32, body: &[u8]) {
    let mut callback_headers = headers();
    callback_headers.push(("X-Dispatch-Attempt".to_string(), attempt.to_string()));
    let response = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &callback_headers,
        body,
    )
    .await;
    assert_eq!(response.status, 204, "{}", response.text());
}

async fn wait_for(
    state: &nanofaas_control_plane::AppState,
    label: &str,
    predicate: impl Fn(&InvocationSnapshot) -> bool,
) -> InvocationSnapshot {
    let deadline = Instant::now() + WAIT;
    loop {
        let snapshot = state.invocation_snapshot();
        if predicate(&snapshot) {
            return snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {label}: {snapshot:?}"
        );
        sleep(POLL).await;
    }
}

fn assert_drained(snapshot: &InvocationSnapshot) {
    assert_eq!(snapshot.live, 0, "{snapshot:?}");
    assert_eq!(snapshot.executions_global, 0, "{snapshot:?}");
    assert!(snapshot.executions_by_name.is_empty(), "{snapshot:?}");
    assert_eq!(snapshot.input_bytes_global, 0, "{snapshot:?}");
    assert!(snapshot.input_bytes_by_name.is_empty(), "{snapshot:?}");
    assert!(
        snapshot.concurrency_by_generation.is_empty(),
        "{snapshot:?}"
    );
    assert_eq!(snapshot.input_references, 0, "{snapshot:?}");
}

/// Two executions with cap 2 each hold a base owner and one physical reader.
/// If the cap were global, the second physical reader would be refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_execution_cap_does_not_consume_another_execution() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(json_upstream(gate)).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_input_references: 2,
        ..common::direct_default()
    })
    .await;
    register(
        &server,
        "isolated-readers",
        "EXTERNAL",
        Some(&upstream.url()),
        2,
        0,
    )
    .await;

    let first_addr = server.api_addr;
    let first = tokio::spawn(async move {
        invoke(first_addr, "isolated-readers", br#"{"input":"first"}"#).await
    });
    let second_addr = server.api_addr;
    let second = tokio::spawn(async move {
        invoke(second_addr, "isolated-readers", br#"{"input":"second"}"#).await
    });

    assert!(
        upstream.wait_for_requests(2, Duration::from_secs(3)).await,
        "each execution must acquire its own base+physical references"
    );
    let held = wait_for(&server.state, "both reader pairs held", |snapshot| {
        snapshot.input_references == 4
            && snapshot.executions_global == 2
            && snapshot.input_bytes_global > 0
            && snapshot.concurrency_by_generation.values().sum::<usize>() == 2
    })
    .await;
    assert_eq!(held.input_references, 4, "{held:?}");

    release.send(true).unwrap();
    let first = first.await.expect("first caller task");
    let second = second.await.expect("second caller task");
    assert_eq!(first.status, 200, "{}", first.text());
    assert_eq!(second.status, 200, "{}", second.text());
    assert_eq!(first.json()["status"], "success");
    assert_eq!(second.json()["status"], "success");

    let drained = wait_for(&server.state, "all owners drained", |snapshot| {
        snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.input_references == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await;
    assert_drained(&drained);
    assert_eq!(upstream.request_count(), 2);

    server.shutdown().await;
    upstream.shutdown().await;
}

/// A retryable callback concludes the logical execution while the first
/// transport still holds its physical reader. The retry cannot open a second
/// reader at cap 2, so it completes warm INPUT_CAPACITY_EXHAUSTED. Duplicate and
/// stale callbacks cannot release that physical guard; shutdown releases it.
/// A direct-profile retry that cannot retain its physical reader completes
/// warm with `INPUT_CAPACITY_EXHAUSTED`. With the async feature the engine
/// owns retry publication and a DIRECT profile refuses it before that reader
/// is retained, exactly as Java's `EngineInvocationEnqueuer` does; the reader
/// refusal therefore remains a no-feature core regression.
#[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_releases_the_held_reader_after_a_retry_reader_refusal() {
    // The gate stays closed: shutdown, not the upstream response, must release
    // the still-held physical reader.
    let (_release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(json_upstream(gate)).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_input_references: 2,
        retry_initial_backoff: Duration::from_millis(1),
        retry_max_backoff: Duration::from_millis(1),
        ..common::direct_default()
    })
    .await;
    register(
        &server,
        "overlap-readers",
        "EXTERNAL",
        Some(&upstream.url()),
        2,
        1,
    )
    .await;

    let addr = server.api_addr;
    let caller =
        tokio::spawn(async move { invoke(addr, "overlap-readers", br#"{"input":5}"#).await });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("execution id")
        .to_string();

    callback(
        &server,
        &id,
        1,
        br#"{"success":false,"error":{"code":"RETRY","message":"retry"},"statusCode":503}"#,
    )
    .await;

    let answer = tokio::time::timeout(Duration::from_secs(3), caller)
        .await
        .expect("the retry reader refusal must not wait for the prior transport")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    let terminal = answer.json();
    assert_eq!(terminal["status"], "error");
    assert_eq!(terminal["error"]["code"], "INPUT_CAPACITY_EXHAUSTED");
    assert_eq!(
        terminal["error"]["message"],
        "canonical input reader limit reached"
    );
    assert_eq!(terminal["statusCode"], Value::Null);
    assert_eq!(
        upstream.request_count(),
        1,
        "the refused retry must not reach the upstream"
    );

    // The logical base owner settled, but the first transport's physical
    // reader is still held. Duplicate/stale callbacks must not release it.
    let held = wait_for(&server.state, "one physical reader held", |snapshot| {
        snapshot.input_references == 1
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global > 0
            && snapshot.concurrency_by_generation.values().sum::<usize>() == 1
    })
    .await;
    assert_eq!(held.input_references, 1, "{held:?}");
    callback(&server, &id, 1, br#"{"success":true,"output":"duplicate"}"#).await;
    callback(&server, &id, 2, br#"{"success":true,"output":"stale"}"#).await;
    assert_eq!(
        server.state.invocation_snapshot().input_references,
        1,
        "duplicate/stale callbacks must not double-release a physical guard"
    );

    let state = server.state.clone();
    tokio::time::timeout(Duration::from_secs(3), server.shutdown())
        .await
        .expect("shutdown stranded the held physical reader");
    let drained = wait_for(&state, "shutdown released every guard", |snapshot| {
        snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.input_references == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await;
    assert_drained(&drained);
    upstream.shutdown().await;
}

/// Timeout and dispatch failure both drop the physical request, so the reader
/// guard is released even though no logical success was selected.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_and_dispatch_failure_release_the_reader_guard() {
    let delayed = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"late":true}"#.to_vec(),
        delay_ms: 500,
        ..FakeUpstreamConfig::default()
    })
    .await;
    let closed = FakeUpstream::start(FakeUpstreamConfig {
        close_without_response: true,
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_input_references: 2,
        ..common::direct_default()
    })
    .await;
    register_with_timeout(
        &server,
        "reader-timeout",
        "EXTERNAL",
        Some(&delayed.url()),
        1,
        0,
        50,
    )
    .await;
    register(
        &server,
        "reader-dispatch-failure",
        "EXTERNAL",
        Some(&closed.url()),
        1,
        0,
    )
    .await;

    // Function timeout 50 ms, caller budget 5 s.
    let timed_out = request(
        server.api_addr,
        "POST",
        "/v1/functions/reader-timeout:invoke",
        &{
            let mut h = headers();
            h.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
            h
        },
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(timed_out.status, 504, "{}", timed_out.text());
    assert_eq!(timed_out.json()["error"]["code"], "EXTERNAL_TIMEOUT");

    let failed = invoke(
        server.api_addr,
        "reader-dispatch-failure",
        br#"{"input":2}"#,
    )
    .await;
    assert_eq!(failed.status, 502, "{}", failed.text());
    assert_eq!(failed.json()["error"]["code"], "EXTERNAL_ERROR");

    let drained = wait_for(
        &server.state,
        "timeout/failure readers drained",
        |snapshot| {
            snapshot.live == 0
                && snapshot.executions_global == 0
                && snapshot.input_bytes_global == 0
                && snapshot.input_references == 0
                && snapshot.concurrency_by_generation.is_empty()
        },
    )
    .await;
    assert_drained(&drained);

    server.shutdown().await;
    delayed.shutdown().await;
    closed.shutdown().await;
}

/// The canonical base owner plus one physical reader fits a cap of two for
/// both dispatch modes; the cap limits readers, not a no-op setting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cap_two_admits_ordinary_local_and_external_invocations() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"value":17}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_input_references: 2,
        ..common::direct_default()
    })
    .await;
    register(&server, "reader-local", "LOCAL", None, 1, 0).await;
    register(
        &server,
        "reader-external",
        "EXTERNAL",
        Some(&upstream.url()),
        1,
        0,
    )
    .await;

    let local = invoke(server.api_addr, "reader-local", br#"{"input":17}"#).await;
    assert_eq!(local.status, 200, "{}", local.text());
    assert_eq!(local.json()["status"], "success");
    assert_eq!(local.json()["output"], 17);

    let external = invoke(server.api_addr, "reader-external", br#"{"input":17}"#).await;
    assert_eq!(external.status, 200, "{}", external.text());
    assert_eq!(external.json()["status"], "success");
    assert_eq!(external.json()["output"], json!({"value":17}));
    assert_eq!(upstream.request_count(), 1);

    let drained = wait_for(&server.state, "ordinary owners drained", |snapshot| {
        snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.input_references == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await;
    assert_drained(&drained);

    server.shutdown().await;
    upstream.shutdown().await;
}
