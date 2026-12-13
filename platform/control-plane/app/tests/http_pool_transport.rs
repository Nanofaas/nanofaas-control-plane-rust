//! Test-only RED suite for the production outbound pool adapter (Slice 3a).
//!
//! These tests exercise the real Axum/AppState/TestServer dispatch surface and
//! real local sockets. They intentionally fail while production still uses the
//! Reqwest transport: no bounded physical pool, pending queue or owned
//! maintenance/shutdown integration exists yet.

mod common;

#[path = "support/http_pool_fixture.rs"]
mod http_pool_fixture;

use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request};
use http_pool_fixture::{Fixture, Mode};
use nanofaas_control_plane::{AppState, Config};
use serde_json::json;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn base_config() -> Config {
    Config {
        experimental_in_memory: true,
        ..Config::default()
    }
}

fn pool_config(max_connections: usize, pending_max: usize, pending_timeout_ms: u64) -> Config {
    Config {
        experimental_in_memory: true,
        http_pool_max_connections: max_connections,
        http_pool_pending_acquire_max_count: pending_max,
        http_pool_pending_acquire_timeout_ms: pending_timeout_ms,
        ..Config::default()
    }
}

async fn post_function(server: &TestServer, body: &serde_json::Value) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(body).expect("registration JSON"),
    )
    .await
}

async fn register_external(
    server: &TestServer,
    name: &str,
    endpoint: &str,
    timeout_ms: i32,
    concurrency: i32,
    queue_size: i32,
) -> HttpResponse {
    post_function(
        server,
        &json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "EXTERNAL",
            "endpointUrl": endpoint,
            "timeoutMs": timeout_ms,
            "concurrency": concurrency,
            "queueSize": queue_size,
            "maxRetries": 0
        }),
    )
    .await
}

async fn invoke(server: &TestServer, name: &str, body: &[u8]) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &json_headers(),
        body,
    )
    .await
}

fn spawn_invoke(
    addr: SocketAddr,
    name: String,
    body: Vec<u8>,
) -> JoinHandle<std::io::Result<HttpResponse>> {
    tokio::spawn(async move {
        // Observe the dispatch deadline independently of the caller's wait.
        let mut headers = json_headers();
        headers.push(("X-Timeout-Ms".into(), "15000".into()));
        common::try_request(
            addr,
            "POST",
            &format!("/v1/functions/{name}:invoke"),
            &headers,
            &body,
        )
        .await
    })
}

async fn wait_fixture_path(fixture: &Fixture, path: &str, limit: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if fixture.paths().iter().any(|seen| seen == path) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_fixture_eofs(fixture: &Fixture, count: usize, limit: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if fixture.eofs() >= count {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_state_drained(state: &AppState, limit: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let snapshot = state.invocation_snapshot();
        if snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.waiters_global == 0
            && snapshot.retry_waiting == 0
            && snapshot.concurrency_by_generation.is_empty()
            && snapshot.input_references == 0
        {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[test]
fn programmatic_pool_config_defaults_and_positive_validation() {
    let config = Config::default();
    assert_eq!(config.http_pool_max_connections, 500);
    assert_eq!(config.http_pool_pending_acquire_max_count, 1_000);
    assert_eq!(config.http_pool_pending_acquire_timeout_ms, 45_000);
    assert_eq!(config.http_pool_connect_timeout_ms, 5_000);
    assert_eq!(config.http_pool_max_life_time_ms, 0);
    assert_eq!(config.http_pool_eviction_interval_ms, 5_000);
    assert_eq!(config.http_pool_inactive_scan_interval_ms, 5_000);
    assert_eq!(config.http_pool_inactivity_ms, 30_000);

    for invalid in [
        Config {
            http_pool_max_connections: 0,
            ..Config::default()
        },
        Config {
            http_pool_pending_acquire_max_count: 0,
            ..Config::default()
        },
        Config {
            http_pool_pending_acquire_timeout_ms: 0,
            ..Config::default()
        },
        Config {
            http_pool_connect_timeout_ms: 0,
            ..Config::default()
        },
        Config {
            http_pool_eviction_interval_ms: 0,
            ..Config::default()
        },
        Config {
            http_pool_inactive_scan_interval_ms: 0,
            ..Config::default()
        },
        Config {
            http_pool_inactivity_ms: 0,
            ..Config::default()
        },
    ] {
        assert!(
            invalid.validate().is_err(),
            "zero programmatic pool limits must be rejected"
        );
    }

    // Zero lifetime is the canonical "disabled" value, not an invalid timer.
    assert!(
        Config {
            http_pool_max_life_time_ms: 0,
            ..Config::default()
        }
        .validate()
        .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pool_pending_limit_refuses_third_without_another_upstream_request() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(pool_config(1, 1, 5_000)).await;
    let registration = register_external(&server, "pool_one", &upstream.url(), 3_000, 4, 4).await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    let addr = server.api_addr;
    let first = spawn_invoke(
        addr,
        "pool_one".to_string(),
        br#"{"input":{"n":1}}"#.to_vec(),
    );
    assert!(
        upstream.wait_for_requests(1, Duration::from_secs(2)).await,
        "first invocation must reach the held upstream"
    );
    let second = spawn_invoke(
        addr,
        "pool_one".to_string(),
        br#"{"input":{"n":2}}"#.to_vec(),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let after_second = upstream.request_count();

    let mut third = spawn_invoke(
        addr,
        "pool_one".to_string(),
        br#"{"input":{"n":3}}"#.to_vec(),
    );
    let third_outcome = tokio::time::timeout(Duration::from_millis(500), &mut third).await;
    let refused_before_function_deadline = third_outcome.is_ok();
    let after_third = upstream.request_count();
    release_tx.send(true).expect("release held upstream");

    let third_response = match third_outcome {
        Ok(result) => result,
        Err(_) => third.await,
    }
    .expect("third invocation task must not panic")
    .expect("third invocation request must complete");
    let first_response = first
        .await
        .expect("first invocation task")
        .expect("first invocation request");
    let second_response = second
        .await
        .expect("second invocation task")
        .expect("second invocation request");

    server.shutdown().await;
    upstream.shutdown().await;
    assert!(
        refused_before_function_deadline,
        "pool saturation must refuse before the function deadline"
    );
    assert_eq!(
        after_second, 1,
        "second invocation must wait for the cap-one slot instead of sending a request"
    );
    assert_eq!(
        after_third, 1,
        "third invocation must be refused before another outbound request"
    );
    assert_eq!(
        third_response.status,
        503,
        "third invocation must be the warm pool refusal, not a function timeout: {}",
        third_response.text()
    );
    let body = third_response.json();
    assert_eq!(body["error"]["code"], "RUNTIME_HANDLER_SATURATED");
    assert_eq!(
        body["error"]["message"],
        "Dispatch connection pool is saturated: Pending acquire queue has reached its maximum size of 1"
    );
    assert_eq!(first_response.status, 200, "{}", first_response.text());
    assert_eq!(second_response.status, 200, "{}", second_response.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_acquire_timeout_uses_function_timeout_and_keeps_active_request() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(pool_config(1, 1, 100)).await;
    let slow = register_external(&server, "pool_slow", &upstream.url(), 5_000, 2, 2).await;
    let pending = register_external(&server, "pool_pending", &upstream.url(), 3_000, 2, 2).await;
    assert_eq!(slow.status, 201, "{}", slow.text());
    assert_eq!(pending.status, 201, "{}", pending.text());

    let addr = server.api_addr;
    let first = spawn_invoke(
        addr,
        "pool_slow".to_string(),
        br#"{"input":{"n":1}}"#.to_vec(),
    );
    assert!(
        upstream.wait_for_requests(1, Duration::from_secs(2)).await,
        "active invocation must reach the held upstream"
    );

    let mut second = spawn_invoke(
        addr,
        "pool_pending".to_string(),
        br#"{"input":{"n":2}}"#.to_vec(),
    );
    let second_outcome = tokio::time::timeout(Duration::from_millis(750), &mut second).await;
    let returned_before_function_deadline = second_outcome.is_ok();
    let after_second = upstream.request_count();
    let first_still_active = !first.is_finished();
    release_tx.send(true).expect("release held upstream");

    let second_response = match second_outcome {
        Ok(result) => result,
        Err(_) => second.await,
    }
    .expect("pending invocation task must not panic")
    .expect("pending invocation request must complete");
    let first_response = first
        .await
        .expect("active invocation task")
        .expect("active invocation request");

    server.shutdown().await;
    upstream.shutdown().await;
    assert!(
        returned_before_function_deadline,
        "the configured pool deadline must expire before the 3000ms function deadline"
    );
    assert_eq!(
        after_second, 1,
        "pending acquisition timeout must not send a second upstream request"
    );
    assert_eq!(second_response.status, 504, "{}", second_response.text());
    let body = second_response.json();
    assert_eq!(body["error"]["code"], "EXTERNAL_TIMEOUT");
    assert_eq!(
        body["error"]["message"], "External request timed out after 3000ms",
        "the pending timeout must not replace the configured function timeout text"
    );
    assert!(
        first_still_active,
        "the active invocation must remain held after the pending caller expires"
    );
    assert_eq!(first_response.status, 200, "{}", first_response.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn function_timeout_removes_pending_without_late_post() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(pool_config(1, 1, 1_000)).await;
    let slow = register_external(&server, "pool_slow_2", &upstream.url(), 3_000, 2, 2).await;
    let short = register_external(&server, "pool_short", &upstream.url(), 100, 2, 2).await;
    assert_eq!(slow.status, 201, "{}", slow.text());
    assert_eq!(short.status, 201, "{}", short.text());

    let addr = server.api_addr;
    let first = spawn_invoke(
        addr,
        "pool_slow_2".to_string(),
        br#"{"input":{"n":1}}"#.to_vec(),
    );
    assert!(
        upstream.wait_for_requests(1, Duration::from_secs(2)).await,
        "active invocation must reach the held upstream"
    );

    let second = spawn_invoke(
        addr,
        "pool_short".to_string(),
        br#"{"input":{"n":2}}"#.to_vec(),
    );
    let second_outcome = tokio::time::timeout(Duration::from_secs(2), second).await;
    let after_short = upstream.request_count();
    release_tx.send(true).expect("release held upstream");

    let short_response = second_outcome
        .expect("short invocation must return inside the bounded test deadline")
        .expect("short invocation task must not panic")
        .expect("short invocation request must complete");
    let first_response = first
        .await
        .expect("active invocation task")
        .expect("active invocation request");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let after_release = upstream.request_count();

    assert_eq!(
        after_short, 1,
        "function timeout must remove the pending acquisition before it sends a POST"
    );
    assert_eq!(short_response.status, 504, "{}", short_response.text());
    let body = short_response.json();
    assert_eq!(body["error"]["code"], "EXTERNAL_TIMEOUT");
    assert_eq!(
        body["error"]["message"],
        "External request timed out after 100ms"
    );
    assert_eq!(
        after_release, 1,
        "releasing the active socket must not trigger a late POST from the expired pending caller"
    );
    assert_eq!(first_response.status, 200, "{}", first_response.text());

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_closes_idle_and_held_transports_while_state_clone_lives() {
    let idle_fixture = Fixture::start(Mode::Normal).await;
    let held_fixture = Fixture::start(Mode::HoldNoResponse).await;
    let server = TestServer::start(Config {
        shutdown_drain_ms: 500,
        ..pool_config(1, 1, 5_000)
    })
    .await;
    let idle = register_external(
        &server,
        "shutdown_idle",
        &idle_fixture.url("/idle"),
        2_000,
        2,
        2,
    )
    .await;
    let held = register_external(
        &server,
        "shutdown_held",
        &held_fixture.url("/held"),
        5_000,
        2,
        4,
    )
    .await;
    assert_eq!(idle.status, 201, "{}", idle.text());
    assert_eq!(held.status, 201, "{}", held.text());

    let idle_response = invoke(&server, "shutdown_idle", br#"{"input":{"n":1}}"#).await;
    assert_eq!(idle_response.status, 200, "{}", idle_response.text());
    assert_eq!(idle_fixture.accepts(), 1);

    let addr = server.api_addr;
    let mut first_held = spawn_invoke(
        addr,
        "shutdown_held".to_string(),
        br#"{"input":{"n":2}}"#.to_vec(),
    );
    assert!(
        wait_fixture_path(&held_fixture, "/held", Duration::from_secs(2)).await,
        "held invocation must reach its upstream"
    );
    let mut second_held = spawn_invoke(
        addr,
        "shutdown_held".to_string(),
        br#"{"input":{"n":3}}"#.to_vec(),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let accepts_after_second = held_fixture.accepts();

    let state = server.state.clone();
    server.shutdown().await;
    let at_return = state.invocation_snapshot();
    let drained_at_return = at_return.live == 0
        && at_return.executions_global == 0
        && at_return.input_bytes_global == 0
        && at_return.waiters_global == 0
        && at_return.retry_waiting == 0
        && at_return.concurrency_by_generation.is_empty()
        && at_return.input_references == 0;

    let idle_eof = wait_fixture_eofs(&idle_fixture, 1, Duration::from_secs(1)).await;
    let held_eof = wait_fixture_eofs(&held_fixture, 1, Duration::from_secs(1)).await;
    let drained = wait_state_drained(&state, Duration::from_secs(1)).await;

    let _ = tokio::time::timeout(Duration::from_secs(1), &mut first_held).await;
    if !first_held.is_finished() {
        first_held.abort();
    }
    let _ = tokio::time::timeout(Duration::from_secs(1), &mut second_held).await;
    if !second_held.is_finished() {
        second_held.abort();
    }

    let held_eofs = held_fixture.eofs();
    idle_fixture.shutdown().await;
    held_fixture.shutdown().await;
    assert!(
        drained_at_return,
        "shutdown returned before ownership drained: {at_return:?}"
    );
    assert_eq!(
        accepts_after_second, 1,
        "queued acquisition must not open a second outbound socket"
    );
    assert!(
        idle_eof,
        "idle transport must close after shutdown while the AppState clone remains alive"
    );
    assert!(
        held_eof,
        "held transport must close after shutdown while the AppState clone remains alive"
    );
    assert_eq!(
        held_eofs, 1,
        "only the one held outbound connection should have existed"
    );
    assert!(
        drained,
        "shutdown must drain invocation and input ownership while the state clone lives"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn url_path_query_host_and_embedded_basic_credentials_are_preserved() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(base_config()).await;
    let endpoint = format!("http://user:pass@{}/prefix/path?x=1", upstream.addr);
    let registration = register_external(&server, "credentials", &endpoint, 2_000, 2, 2).await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    let response = invoke(&server, "credentials", br#"{"input":{"n":1}}"#).await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert!(
        upstream.wait_for_requests(1, Duration::from_secs(2)).await,
        "credentialed invocation must reach the fixture"
    );
    let captured = &upstream.requests()[0];
    assert_eq!(captured.path, "/prefix/path?x=1");
    assert_eq!(
        captured.header("host"),
        Some(upstream.addr.to_string().as_str()),
        "the Host header must carry the fixture authority without userinfo"
    );
    assert_eq!(
        captured.header("authorization"),
        Some("Basic dXNlcjpwYXNz"),
        "URL-embedded userinfo must remain Basic auth on the wire"
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequential_production_requests_reuse_one_keepalive_socket() {
    let fixture = Fixture::start(Mode::Normal).await;
    let server = TestServer::start(base_config()).await;
    let registration = register_external(
        &server,
        "keepalive",
        &fixture.url("/keepalive"),
        2_000,
        2,
        2,
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    for n in [1, 2] {
        let body = format!(r#"{{"input":{{"n":{n}}}}}"#);
        let response = invoke(&server, "keepalive", body.as_bytes()).await;
        assert_eq!(response.status, 200, "{}", response.text());
    }
    assert_eq!(
        fixture.accepts(),
        1,
        "sequential production requests must reuse the keep-alive socket"
    );
    assert_eq!(
        fixture.connection_paths(),
        vec![vec!["/keepalive", "/keepalive"]]
    );

    server.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn early_response_keeps_answer_and_releases_production_upload_ownership() {
    let fixture = Fixture::start(Mode::EarlyResponseNoDrain).await;
    let server = TestServer::start(Config {
        ingress_body_bytes: 12 * 1024 * 1024,
        retained_input_max_bytes: 12 * 1024 * 1024,
        ..pool_config(1, 1, 1000)
    })
    .await;
    let registered = register_external(&server, "early", &fixture.url("/early"), 5000, 1, 10).await;
    assert_eq!(registered.status, 201, "{}", registered.text());
    let body = serde_json::to_vec(&json!({"input": "x".repeat(8 * 1024 * 1024)})).unwrap();
    for _ in 0..2 {
        let response = invoke(&server, "early", &body).await;
        assert_eq!(response.status, 200, "{}", response.text());
        assert_eq!(response.json()["output"], "b2s=");
        assert_eq!(response.json()["encoding"], "base64");
        assert!(wait_state_drained(&server.state, Duration::from_secs(2)).await);
    }
    assert_eq!(
        fixture.accepts(),
        2,
        "an unfinished upload must not be reused"
    );
    server.shutdown().await;
    fixture.shutdown().await;
}
