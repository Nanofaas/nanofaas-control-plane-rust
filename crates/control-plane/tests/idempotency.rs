//! Task 3b HTTP integration for idempotency-key ownership.
//!
//! These tests exercise the real API listener and a local fake upstream. They
//! are deliberately red before the integration exists: keyed invocations are
//! currently refused with 501.
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};
use std::net::SocketAddr;
use tokio::sync::watch;
use tokio::time::{Duration, sleep};

fn json_headers(key: Option<&str>) -> Vec<(String, String)> {
    let mut headers = vec![("Content-Type".into(), "application/json".into())];
    if let Some(key) = key {
        headers.push(("Idempotency-Key".into(), key.into()));
    }
    headers
}

async fn register(
    server: &TestServer,
    upstream: &FakeUpstream,
    name: &str,
    timeout_ms: u64,
    max_retries: i64,
) {
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(None),
        &serde_json::to_vec(&json!({
            "name": name,
            "image": "unused",
            "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(),
            "maxRetries": max_retries,
            "concurrency": 8,
            "timeoutMs": timeout_ms
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
}

async fn invoke_at(
    addr: SocketAddr,
    name: &str,
    key: Option<&str>,
    input: &str,
    timeout_ms: Option<u64>,
) -> HttpResponse {
    let mut headers = json_headers(key);
    if let Some(timeout_ms) = timeout_ms {
        headers.push(("X-Timeout-Ms".into(), timeout_ms.to_string()));
    }
    request(
        addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        input.as_bytes(),
    )
    .await
}

async fn invoke(
    server: &TestServer,
    name: &str,
    key: Option<&str>,
    input: &str,
    timeout_ms: Option<u64>,
) -> HttpResponse {
    invoke_at(server.api_addr, name, key, input, timeout_ms).await
}

async fn wait_for_snapshot(
    server: &TestServer,
    predicate: impl Fn(&nanofaas_control_plane::InvocationSnapshot) -> bool,
    limit: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if predicate(&server.state.invocation_snapshot()) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        sleep(Duration::from_millis(2)).await;
    }
}

fn json_upstream() -> FakeUpstreamConfig {
    FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"message":"ok"}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    }
}

#[tokio::test]
async fn exact_key_capacity_serves_replays_at_saturation() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 1,
        ingress_body_bytes: 256,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;

    let first = invoke(&server, "fn", Some("k1"), r#"{"input":1}"#, None).await;
    assert_eq!(first.status, 200, "{}", first.text());
    let first_id = first.json()["executionId"].as_str().unwrap().to_owned();
    assert_eq!(upstream.request_count(), 1);

    let refused = invoke(&server, "fn", Some("k2"), r#"{"input":2}"#, None).await;
    assert_eq!(refused.status, 429, "{}", refused.text());
    assert!(
        refused.body.is_empty(),
        "the key budget refusal has no body"
    );
    assert_eq!(upstream.request_count(), 1);

    let oversized = format!(r#"{{"input":"{}"}}"#, "x".repeat(256));
    let refused = invoke(&server, "fn", Some("k1"), &oversized, None).await;
    assert_eq!(refused.status, 413, "{}", refused.text());
    assert!(refused.body.is_empty());
    assert_eq!(upstream.request_count(), 1);

    let replay = invoke(&server, "fn", Some("k1"), r#"{"input":999}"#, None).await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.json()["executionId"], first_id);
    assert_eq!(replay.json(), first.json());
    assert_eq!(upstream.request_count(), 1);
    assert_eq!(server.state.invocation_snapshot().idempotency_keys_held, 1);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_distinct_keys_stop_at_the_exact_cap() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 1,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;
    let address = server.api_addr;

    let mut callers = tokio::task::JoinSet::new();
    for index in 0..8 {
        callers.spawn(async move {
            invoke_at(
                address,
                "fn",
                Some(&format!("key-{index}")),
                r#"{"input":1}"#,
                None,
            )
            .await
        });
    }

    let mut accepted = 0;
    let mut refused = 0;
    while let Some(result) = callers.join_next().await {
        let response = result.unwrap();
        match response.status {
            200 => accepted += 1,
            429 => refused += 1,
            other => panic!("unexpected status {other}: {}", response.text()),
        }
    }
    assert_eq!(accepted, 1, "only one distinct key fits the exact cap");
    assert_eq!(refused, 7);
    assert_eq!(upstream.request_count(), 1);
    assert_eq!(server.state.invocation_snapshot().idempotency_keys_held, 1);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn rejected_input_abandons_the_claim_for_the_same_key() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 1,
        retained_input_max_bytes: 128,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;

    let big = json!({"input": "x".repeat(1024)});
    let rejected = invoke(&server, "fn", Some("k"), &big.to_string(), None).await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(upstream.request_count(), 0);
    assert_eq!(
        server.state.invocation_snapshot().idempotency_keys_held,
        0,
        "a failed fresh admission must abandon its claim"
    );

    let accepted = invoke(&server, "fn", Some("k"), r#"{"input":1}"#, None).await;
    assert_eq!(accepted.status, 200, "{}", accepted.text());
    assert_eq!(upstream.request_count(), 1);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiter_quota_failure_abandons_the_claim() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..json_upstream()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 2,
        waiters_global: 1,
        waiters_per_function: 1,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;
    let address = server.api_addr;

    let first = tokio::spawn(async move {
        invoke_at(address, "fn", Some("shared"), r#"{"input":0}"#, Some(5000)).await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    assert!(
        wait_for_snapshot(
            &server,
            |snapshot| snapshot.waiters_global == 1,
            Duration::from_secs(2)
        )
        .await
    );

    let before = server.state.invocation_snapshot();
    assert_eq!(before.executions_global, 1);
    assert_eq!(before.idempotency_keys_held, 1);
    assert!(before.input_bytes_global > 0);
    for key in ["shared", "k"] {
        let refused = invoke(&server, "fn", Some(key), r#"{"input":1}"#, None).await;
        assert_eq!(refused.status, 429, "{}", refused.text());
        assert_eq!(refused.header("Retry-After"), Some("1"));
        let error = refused.json();
        assert_eq!(error["resource"], "waiter");
        assert_eq!(error["error"], "INVOCATION_QUOTA_EXCEEDED");
        assert_eq!(error["message"], "Invocation waiter quota exhausted");
        assert_eq!(server.state.invocation_snapshot(), before, "key {key}");
        assert_eq!(upstream.request_count(), 1);
    }

    release.send(true).unwrap();
    let first = first.await.unwrap();
    assert_eq!(first.status, 200);
    let replay = invoke(&server, "fn", Some("shared"), r#"{"input":2}"#, None).await;
    assert_eq!(replay.status, 200);
    assert_eq!(
        replay.header("X-Execution-Id"),
        first.header("X-Execution-Id")
    );
    assert_eq!(replay.json(), first.json());
    assert_eq!(upstream.request_count(), 1);
    let accepted = invoke(&server, "fn", Some("k"), r#"{"input":1}"#, None).await;
    assert_eq!(accepted.status, 200, "{}", accepted.text());
    assert_eq!(upstream.request_count(), 2);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_binding_outlives_the_terminal_ttl_and_replays_share_it() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..json_upstream()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 1,
        ttl: Duration::from_millis(50),
        sync_outcome_ttl: Duration::from_millis(50),
        max_lifetime: Duration::from_millis(20_000),
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;
    let address = server.api_addr;

    let first = tokio::spawn(async move {
        invoke_at(address, "fn", Some("k"), r#"{"input":1}"#, Some(5000)).await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    let replay = tokio::spawn(async move {
        invoke_at(address, "fn", Some("k"), r#"{"input":2}"#, Some(5000)).await
    });
    assert!(
        wait_for_snapshot(
            &server,
            |snapshot| snapshot.waiters_global == 2,
            Duration::from_secs(2)
        )
        .await
    );
    release.send(true).unwrap();

    let first = first.await.unwrap();
    let replay = replay.await.unwrap();
    assert_eq!(first.status, 200, "{}", first.text());
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.json()["executionId"], first.json()["executionId"]);
    assert_eq!(replay.json()["output"], first.json()["output"]);
    assert_eq!(upstream.request_count(), 1);

    // The live binding lasted longer than the terminal ttl; after completion the
    // terminal ttl starts, and a later replay starts a fresh execution.
    sleep(Duration::from_millis(150)).await;
    let fresh = invoke(&server, "fn", Some("k"), r#"{"input":3}"#, None).await;
    assert_eq!(fresh.status, 200, "{}", fresh.text());
    assert_ne!(fresh.json()["executionId"], first.json()["executionId"]);
    assert_eq!(upstream.request_count(), 2);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn caller_timeout_only_drops_its_waiter_and_the_keyed_replay_survives() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..json_upstream()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;

    let first = invoke(&server, "fn", Some("k"), r#"{"input":1}"#, Some(50)).await;
    assert_eq!(first.status, 408, "{}", first.text());
    let id = first.json()["executionId"].as_str().unwrap().to_owned();
    assert_eq!(upstream.request_count(), 1);
    assert_eq!(server.state.invocation_snapshot().executions_global, 1);
    assert_eq!(server.state.invocation_snapshot().waiters_global, 0);

    let address = server.api_addr;
    let second =
        tokio::spawn(
            async move { invoke_at(address, "fn", Some("k"), r#"{"input":2}"#, None).await },
        );
    assert!(
        wait_for_snapshot(
            &server,
            |snapshot| snapshot.waiters_global == 1,
            Duration::from_secs(2)
        )
        .await
    );
    release.send(true).unwrap();
    let second = second.await.unwrap();
    assert_eq!(second.status, 200, "{}", second.text());
    assert_eq!(second.json()["executionId"], id);
    assert_eq!(upstream.request_count(), 1);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn backend_error_reaches_the_long_waiter_and_replay_after_a_short_timeout() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        status: 503,
        headers: vec![("Retry-After".into(), "2".into())],
        body: b"backend unavailable".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;
    let key = Some("shared-failure");
    let addr = server.api_addr;
    let owner =
        tokio::spawn(
            async move { invoke_at(addr, "fn", key, r#"{"input":"long"}"#, Some(5000)).await },
        );
    let bound = Duration::from_secs(2);
    assert!(upstream.wait_for_requests(1, bound).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();

    let short = invoke(&server, "fn", key, r#"{"input":"short"}"#, Some(50)).await;
    assert_eq!(short.status, 408, "{}", short.text());
    assert_eq!(short.header("x-execution-id"), Some(id.as_str()));
    assert_eq!(short.json()["executionId"], id);
    assert_eq!(short.json()["status"], "timeout");
    assert!(short.json().get("waiterTimedOut").is_none());
    assert!(short.header("x-nanofaas-function-status").is_none());
    assert!(!owner.is_finished());
    assert_eq!(server.state.invocation_snapshot().waiters_global, 1);
    assert_eq!(upstream.request_count(), 1);

    release.send(true).unwrap();
    let result = tokio::time::timeout(bound, owner).await.unwrap().unwrap();
    assert_eq!(result.status, 503, "{}", result.text());
    assert_eq!(result.json()["executionId"], id);
    assert_eq!(result.json()["status"], "error");
    assert_eq!(result.json()["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(result.header("Retry-After"), Some("2"));
    let replay = invoke(&server, "fn", key, r#"{"input":"replay"}"#, None).await;
    assert_eq!(replay.status, result.status);
    assert_eq!(replay.header("Retry-After"), result.header("Retry-After"));
    assert_eq!(replay.json(), result.json());
    assert_eq!(upstream.request_count(), 1);
    assert!(
        wait_for_snapshot(
            &server,
            |snapshot| {
                snapshot.live == 0 && snapshot.waiters_global == 0 && snapshot.input_references == 0
            },
            bound
        )
        .await
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keyed_callback_retains_full_answer_and_archives_zero_status_as_null() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..json_upstream()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;
    let address = server.api_addr;

    let first = tokio::spawn(async move {
        invoke_at(
            address,
            "fn",
            Some("callback-key"),
            r#"{"input":1}"#,
            Some(5000),
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &[("Content-Type".into(), "application/json".into())],
        br#"{"success":true,"output":{"number":9007199254740993},"statusCode":0,"headers":{"X-Result":"same"},"encoding":"custom"}"#,
    )
    .await;
    assert_eq!(callback.status, 204);

    let first = first.await.unwrap();
    assert_eq!(first.status, 200, "{}", first.text());
    assert_eq!(first.json()["statusCode"], 0);
    assert_eq!(first.json()["headers"]["x-result"], "same");
    assert_eq!(first.json()["encoding"], "custom");

    let replay = invoke(&server, "fn", Some("callback-key"), r#"{"input":2}"#, None).await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.json()["statusCode"], Value::Null);
    assert_eq!(replay.json()["output"], first.json()["output"]);
    assert_eq!(replay.json()["headers"], first.json()["headers"]);
    assert_eq!(replay.json()["encoding"], "custom");
    assert_eq!(upstream.request_count(), 1);

    let status = request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(status.status, 200);
    assert_eq!(status.json()["statusCode"], Value::Null);
    assert_eq!(status.json()["output"], first.json()["output"]);

    release.send(true).unwrap();
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn keyed_retry_replay_does_not_dispatch_a_third_attempt() {
    let compact_ttl = Duration::from_millis(10);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        body: b"busy".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        retry_initial_backoff: Duration::from_millis(1),
        retry_max_backoff: Duration::from_millis(1),
        sync_outcome_ttl: compact_ttl,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 100, 1).await;

    let first = invoke(&server, "fn", Some("k"), r#"{"input":1}"#, None).await;
    assert_eq!(first.status, 503, "{}", first.text());
    assert_eq!(first.json()["status"], "error");
    let id = first.json()["executionId"].as_str().unwrap().to_owned();
    assert_eq!(
        upstream.request_count(),
        2,
        "initial attempt plus one retry"
    );

    tokio::time::sleep(compact_ttl * 2).await;
    let replay = invoke(&server, "fn", Some("k"), r#"{"input":2}"#, None).await;
    assert_eq!(replay.status, 503, "{}", replay.text());
    assert_eq!(replay.json()["executionId"], id);
    assert_eq!(replay.json()["error"], first.json()["error"]);
    assert_eq!(upstream.request_count(), 2, "a replay must not redispatch");

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn deletion_and_recreation_do_not_clear_a_retained_key_binding() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_lifetime: Duration::from_millis(20_000),
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;

    let first = invoke(&server, "fn", Some("k"), r#"{"input":1}"#, None).await;
    assert_eq!(first.status, 200, "{}", first.text());
    let id = first.json()["executionId"].as_str().unwrap().to_owned();

    let removed = request(server.api_addr, "DELETE", "/v1/functions/fn", &[], &[]).await;
    assert_eq!(removed.status, 204);
    register(&server, &upstream, "fn", 5000, 0).await;

    let replay = invoke(&server, "fn", Some("k"), r#"{"input":2}"#, None).await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.json()["executionId"], id);
    assert_eq!(upstream.request_count(), 1);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn background_expiry_returns_the_slot_without_requests_or_scrapes() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 1,
        ttl: Duration::from_millis(100),
        sync_outcome_ttl: Duration::from_millis(100),
        max_lifetime: Duration::from_millis(20_000),
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;

    let first = invoke(&server, "fn", Some("k1"), r#"{"input":1}"#, None).await;
    assert_eq!(first.status, 200, "{}", first.text());
    assert!(
        wait_for_snapshot(
            &server,
            |snapshot| snapshot.idempotency_keys_held == 0,
            Duration::from_secs(2)
        )
        .await,
        "background maintenance must release the untouched expired key slot"
    );
    assert_eq!(server.state.invocation_snapshot().outcomes, 0);

    // Expiration allows the same key to own a genuinely new execution.
    let fresh = invoke(&server, "fn", Some("k1"), r#"{"input":3}"#, None).await;
    assert_eq!(fresh.status, 200, "{}", fresh.text());
    assert_ne!(fresh.json()["executionId"], first.json()["executionId"]);
    assert_eq!(upstream.request_count(), 2);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn blank_header_is_unkeyed_and_preserved_nonblank_keys_are_keyed() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 1,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;

    for blank in ["", "   "] {
        let response = invoke(&server, "fn", Some(blank), r#"{"input":1}"#, None).await;
        assert_eq!(response.status, 200, "{blank:?}: {}", response.text());
        assert_eq!(
            server.state.invocation_snapshot().idempotency_keys_held,
            0,
            "a blank header follows the unkeyed path"
        );
    }
    assert_eq!(upstream.request_count(), 2);

    let keyed = invoke(&server, "fn", Some("k"), r#"{"input":2}"#, None).await;
    assert_eq!(keyed.status, 200, "{}", keyed.text());
    assert_eq!(server.state.invocation_snapshot().idempotency_keys_held, 1);
    assert_eq!(upstream.request_count(), 3);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn shutdown_releases_keys_waiters_and_outcomes() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "fn", 5000, 0).await;

    let response = invoke(&server, "fn", Some("k"), r#"{"input":1}"#, None).await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(server.state.invocation_snapshot().idempotency_keys_held, 1);

    let state = server.state.clone();
    server.shutdown().await;
    let snapshot = state.invocation_snapshot();
    assert_eq!(snapshot.idempotency_keys_held, 0);
    assert_eq!(snapshot.waiters_global, 0);
    assert_eq!(snapshot.executions_global, 0);
    assert_eq!(snapshot.outcomes, 0);
    upstream.shutdown().await;
}
