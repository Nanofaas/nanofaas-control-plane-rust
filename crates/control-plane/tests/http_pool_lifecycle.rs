//! Production regressions for outbound pool Slice 3b lifecycle and metrics.
//!
//! These tests exercise the real Axum/AppState management and dispatch surfaces
//! with real loopback sockets. Their reviewed pre-implementation failures are
//! recorded in docs/testing/http-pool-lifecycle-red.md.
//! No production testing interface is introduced: lifecycle behavior is
//! observed through socket reuse/EOF and metrics through the existing
//! management route.

mod common;

#[path = "support/http_pool_fixture.rs"]
mod http_pool_fixture;

use common::{HttpResponse, TestServer, request};
use http_pool_fixture::{Fixture, Mode};
use nanofaas_control_plane::Config;
use nanofaas_control_plane::config::MetricsProfile;
use serde_json::json;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

const POOL_GAUGES: [&str; 5] = [
    "nanofaas_http_pool_destinations",
    "nanofaas_http_pool_connections",
    "nanofaas_http_pool_active_connections",
    "nanofaas_http_pool_idle_connections",
    "nanofaas_http_pool_pending_acquisitions",
];

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn pool_config(profile: MetricsProfile, max_connections: usize, pending_max: usize) -> Config {
    Config {
        experimental_in_memory: true,
        metrics_profile: profile,
        http_pool_max_connections: max_connections,
        http_pool_pending_acquire_max_count: pending_max,
        http_pool_pending_acquire_timeout_ms: 5_000,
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
            "queueSize": 4,
            "maxRetries": 0
        }),
    )
    .await
}

async fn register_local(server: &TestServer, name: &str, endpoint: Option<&str>) -> HttpResponse {
    let mut body = json!({
        "name": name,
        "image": "img:latest",
        "executionMode": "LOCAL",
        "timeoutMs": 3_000,
        "concurrency": 4,
        "queueSize": 4,
        "maxRetries": 0
    });
    if let Some(endpoint) = endpoint {
        body["endpointUrl"] = json!(endpoint);
    }
    post_function(server, &body).await
}

async fn patch_function(server: &TestServer, name: &str, body: &serde_json::Value) -> HttpResponse {
    request(
        server.api_addr,
        "PATCH",
        &format!("/v1/functions/{name}"),
        &json_headers(),
        &serde_json::to_vec(body).expect("patch JSON"),
    )
    .await
}

async fn delete_function(server: &TestServer, name: &str) -> HttpResponse {
    request(
        server.api_addr,
        "DELETE",
        &format!("/v1/functions/{name}"),
        &[],
        &[],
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
        let mut headers = json_headers();
        // The caller wait is independent of the function deadline. A longer
        // explicit budget lets held requests be observed without a waiter race.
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

async fn wait_accepts(fixture: &Fixture, count: usize, limit: Duration) -> bool {
    wait_for(limit, || fixture.accepts() >= count).await
}

async fn wait_paths(fixture: &Fixture, count: usize, limit: Duration) -> bool {
    wait_for(limit, || fixture.paths().len() >= count).await
}

async fn wait_eofs(fixture: &Fixture, count: usize, limit: Duration) -> bool {
    wait_for(limit, || fixture.eofs() >= count).await
}

async fn wait_for(limit: Duration, mut predicate: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        sleep(Duration::from_millis(2)).await;
    }
}

fn metric(body: &str, name: &str) -> f64 {
    body.lines()
        .find_map(|line| {
            let mut parts = line.split_whitespace();
            let key = parts.next()?;
            (key == name).then(|| parts.next()?.parse::<f64>().ok())?
        })
        .unwrap_or_else(|| panic!("missing metric {name}: {body}"))
}

async fn pool_gauges(server: &TestServer) -> [f64; 5] {
    let response = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.text());
    let body = response.text();
    POOL_GAUGES.map(|name| metric(body, name))
}

async fn assert_pool_gauges(server: &TestServer, expected: [f64; 5]) {
    assert_eq!(pool_gauges(server).await, expected);
}

async fn wait_pool_gauges(server: &TestServer, expected: [f64; 5], limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if pool_gauges(server).await == expected {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        sleep(Duration::from_millis(2)).await;
    }
}

/// Releases a held fixture even when an assertion panics, so a failed RED test
/// cannot strand the upstream task until the runtime is dropped.
struct ReleaseWatch(Option<watch::Sender<bool>>);

impl ReleaseWatch {
    fn new(sender: watch::Sender<bool>) -> Self {
        Self(Some(sender))
    }
}

impl Drop for ReleaseWatch {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(true);
        }
    }
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-pool-lifecycle-{label}-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("create test directory");
        Self { path }
    }

    fn catalog(&self) -> PathBuf {
        self.path.join("functions.json")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn restored_catalog(upstream: &str) -> String {
    format!(
        r#"{{"schemaVersion":1,"functions":[
          {{"spec":{{"name":"restored_available","image":"unused","command":[],"env":{{}},
            "resources":null,"timeoutMs":3000,"concurrency":4,"queueSize":4,
            "maxRetries":0,"endpointUrl":"{upstream}/available","executionMode":"EXTERNAL",
            "runtimeMode":null,"runtimeCommand":null,"scalingConfig":null,
            "imagePullSecrets":null,"offload":null}}}},
          {{"spec":{{"name":"restored_unavailable","image":"unused","command":[],"env":{{}},
            "resources":null,"timeoutMs":3000,"concurrency":4,"queueSize":4,
            "maxRetries":0,"endpointUrl":"{upstream}/unavailable","executionMode":"DEPLOYMENT",
            "runtimeMode":null,"runtimeCommand":null,"scalingConfig":null,
            "imagePullSecrets":null,"offload":null}},
           "deploymentMetadata":{{"requestedExecutionMode":"DEPLOYMENT",
            "effectiveExecutionMode":"DEPLOYMENT","deploymentBackend":"k8s",
            "degradationReason":null,"effectiveEndpointUrl":"{upstream}/unavailable",
            "deploymentObjects":{{}},"desiredReplicas":1}}}}
        ]}}"#
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_address_survives_one_delete_and_last_delete_closes_idle_socket() {
    let fixture = Fixture::start(Mode::Normal).await;
    let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;

    let alpha = register_external(&server, "shared_alpha", &fixture.url("/alpha"), 3_000, 2).await;
    let beta = register_external(&server, "shared_beta", &fixture.url("/beta"), 3_000, 2).await;
    assert_eq!(alpha.status, 201, "{}", alpha.text());
    assert_eq!(beta.status, 201, "{}", beta.text());

    assert_eq!(
        invoke(&server, "shared_alpha", br#"{"input":1}"#)
            .await
            .status,
        200
    );
    assert!(
        wait_accepts(&fixture, 1, Duration::from_secs(2)).await,
        "first invocation must open one upstream socket"
    );
    assert_eq!(
        invoke(&server, "shared_beta", br#"{"input":2}"#)
            .await
            .status,
        200
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "two functions at the same host/port must share the destination pool"
    );
    assert_eq!(
        fixture.connection_paths()[0],
        vec!["/alpha".to_string(), "/beta".to_string()],
        "both requests must use the same accepted socket"
    );

    assert_eq!(
        delete_function(&server, "shared_alpha").await.status,
        204,
        "deleting one function must succeed"
    );
    assert_eq!(
        invoke(&server, "shared_beta", br#"{"input":3}"#)
            .await
            .status,
        200
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "deleting one reference must retain the shared idle connection"
    );
    assert_eq!(
        fixture.connection_paths()[0].len(),
        3,
        "the remaining function must reuse the retained socket"
    );

    assert_eq!(
        delete_function(&server, "shared_beta").await.status,
        204,
        "deleting the last function must succeed"
    );
    assert!(
        wait_eofs(&fixture, 1, Duration::from_secs(2)).await,
        "deleting the last reference must close the idle upstream socket while the fixture is alive"
    );

    let gamma = register_external(&server, "shared_gamma", &fixture.url("/gamma"), 3_000, 2).await;
    assert_eq!(gamma.status, 201, "{}", gamma.text());
    assert_eq!(
        invoke(&server, "shared_gamma", br#"{"input":4}"#)
            .await
            .status,
        200
    );
    assert!(
        wait_accepts(&fixture, 2, Duration::from_secs(2)).await,
        "a replacement at the retired address must open a fresh socket"
    );

    server.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn supported_and_noop_patches_keep_reference_and_last_delete_retires() {
    let fixture = Fixture::start(Mode::Normal).await;
    let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;

    let registration =
        register_external(&server, "patched_pool", &fixture.url("/patched"), 3_000, 2).await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    assert_eq!(
        invoke(&server, "patched_pool", br#"{"input":1}"#)
            .await
            .status,
        200
    );
    assert!(
        wait_accepts(&fixture, 1, Duration::from_secs(2)).await,
        "the first invocation must warm one socket"
    );

    let supported = patch_function(&server, "patched_pool", &json!({"timeoutMs": 2_500})).await;
    assert_eq!(supported.status, 200, "{}", supported.text());
    assert_eq!(
        invoke(&server, "patched_pool", br#"{"input":2}"#)
            .await
            .status,
        200
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "a supported-field PATCH must not retire the address pool"
    );
    assert_eq!(
        fixture.connection_paths()[0].len(),
        2,
        "the post-PATCH invocation must reuse the retained socket"
    );

    let noop = patch_function(&server, "patched_pool", &json!({"timeoutMs": 2_500})).await;
    assert_eq!(noop.status, 200, "{}", noop.text());
    assert_eq!(
        invoke(&server, "patched_pool", br#"{"input":3}"#)
            .await
            .status,
        200
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "a no-op PATCH must neither retire nor add another address reference"
    );
    assert_eq!(
        fixture.connection_paths()[0].len(),
        3,
        "the no-op PATCH invocation must reuse the same socket"
    );

    assert_eq!(delete_function(&server, "patched_pool").await.status, 204);
    assert!(
        wait_eofs(&fixture, 1, Duration::from_secs(2)).await,
        "the last DELETE must retire the destination after the supported/no-op PATCHes"
    );

    server.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_https_endpoint_retains_http_address_reference() {
    let fixture = Fixture::start(Mode::Normal).await;
    let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;
    let address = fixture.addr;

    let external = register_external(
        &server,
        "http_external",
        &format!("http://{address}/http"),
        3_000,
        2,
    )
    .await;
    let local = register_local(
        &server,
        "local_https",
        Some(&format!("https://{address}/identity")),
    )
    .await;
    assert_eq!(external.status, 201, "{}", external.text());
    assert_eq!(local.status, 201, "{}", local.text());

    assert_eq!(
        invoke(&server, "http_external", br#"{"input":1}"#)
            .await
            .status,
        200
    );
    assert!(
        wait_accepts(&fixture, 1, Duration::from_secs(2)).await,
        "the EXTERNAL function must warm one HTTP socket"
    );

    let identity = invoke(&server, "local_https", br#"{"input":2}"#).await;
    assert_eq!(identity.status, 200, "{}", identity.text());
    assert_eq!(
        fixture.accepts(),
        1,
        "LOCAL identity dispatch must not create an outbound connection"
    );

    assert_eq!(delete_function(&server, "http_external").await.status, 204);
    let replacement = register_external(
        &server,
        "http_replacement",
        &format!("http://{address}/replacement"),
        3_000,
        2,
    )
    .await;
    assert_eq!(replacement.status, 201, "{}", replacement.text());
    assert_eq!(
        invoke(&server, "http_replacement", br#"{"input":3}"#)
            .await
            .status,
        200
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "the LOCAL HTTPS endpoint must retain the address reference and the HTTP pool"
    );
    assert_eq!(
        fixture.connection_paths()[0].len(),
        2,
        "the replacement EXTERNAL function must reuse the retained HTTP socket"
    );

    assert_eq!(
        delete_function(&server, "http_replacement").await.status,
        204
    );
    assert_eq!(delete_function(&server, "local_https").await.status, 204);
    assert!(
        wait_eofs(&fixture, 1, Duration::from_secs(2)).await,
        "deleting LOCAL last must retire every protocol pool at the shared host/port"
    );

    server.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retirement_fails_old_pending_and_keeps_borrowed_request_alive() {
    let (release_tx, release_rx) = watch::channel(false);
    let _release = ReleaseWatch::new(release_tx.clone());
    let fixture = Fixture::start(Mode::Hold(release_rx)).await;
    let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;

    let held = register_external(&server, "held_request", &fixture.url("/held"), 10_000, 2).await;
    let pending = register_external(
        &server,
        "pending_request",
        &fixture.url("/pending"),
        10_000,
        2,
    )
    .await;
    assert_eq!(held.status, 201, "{}", held.text());
    assert_eq!(pending.status, 201, "{}", pending.text());

    let addr = server.api_addr;
    let held_task = spawn_invoke(
        addr,
        "held_request".to_string(),
        br#"{"input":{"held":true}}"#.to_vec(),
    );
    assert!(
        wait_paths(&fixture, 1, Duration::from_secs(2)).await,
        "the held request must reach the upstream"
    );
    let mut pending_task = spawn_invoke(
        addr,
        "pending_request".to_string(),
        br#"{"input":{"pending":true}}"#.to_vec(),
    );
    assert!(
        wait_pool_gauges(&server, [1.0, 1.0, 1.0, 0.0, 1.0], Duration::from_secs(2)).await,
        "confirm the actual pending acquisition before deleting its references"
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "the cap-one destination must keep the second request pending"
    );
    assert_eq!(
        fixture.paths().len(),
        1,
        "the pending request must not reach the upstream"
    );

    assert_eq!(delete_function(&server, "held_request").await.status, 204);
    assert!(
        !pending_task.is_finished(),
        "deleting one of two references must not retire the shared destination"
    );
    assert_eq!(
        delete_function(&server, "pending_request").await.status,
        204
    );

    let pending_outcome = tokio::time::timeout(Duration::from_millis(750), &mut pending_task).await;
    if pending_outcome.is_err() {
        pending_task.abort();
        let _ = pending_task.await;
    }
    assert!(
        pending_outcome.is_ok(),
        "retiring the destination must fail the old pending caller promptly"
    );
    let pending_response = pending_outcome
        .expect("bounded wait")
        .expect("pending task must not panic")
        .expect("pending request must complete");
    assert_eq!(
        pending_response.status,
        502,
        "a retired destination is a non-timeout platform failure: {}",
        pending_response.text()
    );
    assert_eq!(
        pending_response.json()["error"]["code"],
        "EXTERNAL_ERROR",
        "the pending caller must receive the platform failure, not a saturation or timeout code"
    );
    assert_eq!(
        fixture.paths().len(),
        1,
        "the retired pending caller must not send a late upstream request"
    );

    let fresh =
        register_external(&server, "fresh_request", &fixture.url("/fresh"), 10_000, 2).await;
    assert_eq!(fresh.status, 201, "{}", fresh.text());
    let fresh_task = spawn_invoke(
        addr,
        "fresh_request".to_string(),
        br#"{"input":{"fresh":true}}"#.to_vec(),
    );
    assert!(
        wait_accepts(&fixture, 2, Duration::from_secs(2)).await,
        "a replacement destination must open its own connection while the retired borrowed lease is held"
    );

    release_tx.send(true).expect("release held upstream");
    let held_response = held_task
        .await
        .expect("held task must not panic")
        .expect("held request must complete");
    let fresh_response = fresh_task
        .await
        .expect("fresh task must not panic")
        .expect("fresh request must complete");
    assert_eq!(
        held_response.status,
        200,
        "the borrowed request must be allowed to finish after retirement: {}",
        held_response.text()
    );
    assert_eq!(fresh_response.status, 200, "{}", fresh_response.text());
    assert!(
        wait_eofs(&fixture, 1, Duration::from_secs(2)).await,
        "the retired borrowed socket must close after its request releases"
    );

    server.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restored_available_reference_retires_but_unavailable_does_not_reserve() {
    let fixture = Fixture::start(Mode::Normal).await;
    let dir = TempDir::new("restored");
    std::fs::write(dir.catalog(), restored_catalog(&fixture.url("")))
        .expect("write restored catalog");

    let server = TestServer::start(Config {
        experimental_in_memory: false,
        catalog_path: dir.catalog(),
        http_pool_max_connections: 1,
        http_pool_pending_acquire_max_count: 2,
        http_pool_pending_acquire_timeout_ms: 5_000,
        ..Config::default()
    })
    .await;

    assert_eq!(
        fixture.accepts(),
        0,
        "restored address references must not create destination connections"
    );

    let available_invoke = invoke(&server, "restored_available", br#"{"input":1}"#).await;
    assert_eq!(available_invoke.status, 200, "{}", available_invoke.text());
    assert!(
        wait_accepts(&fixture, 1, Duration::from_secs(2)).await,
        "the available restored spec must be dispatchable and warm one socket"
    );

    let probe =
        register_external(&server, "restored_probe", &fixture.url("/probe"), 3_000, 2).await;
    assert_eq!(probe.status, 201, "{}", probe.text());
    assert_eq!(
        invoke(&server, "restored_probe", br#"{"input":2}"#)
            .await
            .status,
        200
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "the restored and newly registered functions must share one destination"
    );

    assert_eq!(delete_function(&server, "restored_probe").await.status, 204);
    assert_eq!(
        invoke(&server, "restored_available", br#"{"input":3}"#)
            .await
            .status,
        200
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "deleting a later function must retain the address because the restored available spec owns a reference"
    );
    assert_eq!(
        fixture.connection_paths()[0].len(),
        3,
        "the restored function must reuse the socket retained after the probe delete"
    );

    assert_eq!(
        delete_function(&server, "restored_available").await.status,
        204,
        "the available restored function must be deletable"
    );
    assert!(
        wait_eofs(&fixture, 1, Duration::from_secs(2)).await,
        "the unavailable restored record must not reserve the shared address reference"
    );

    server.shutdown().await;
    fixture.shutdown().await;
}

async fn run_gauge_scenario(profile: MetricsProfile) {
    let (release_tx, release_rx) = watch::channel(false);
    let _release = ReleaseWatch::new(release_tx.clone());
    let fixture = Fixture::start(Mode::Hold(release_rx)).await;
    let server = TestServer::start(pool_config(profile, 1, 2)).await;

    assert_pool_gauges(&server, [0.0, 0.0, 0.0, 0.0, 0.0]).await;

    let registration =
        register_external(&server, "gauge_request", &fixture.url("/gauge"), 10_000, 2).await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    let addr = server.api_addr;
    let first = spawn_invoke(
        addr,
        "gauge_request".to_string(),
        br#"{"input":1}"#.to_vec(),
    );
    assert!(
        wait_paths(&fixture, 1, Duration::from_secs(2)).await,
        "the held gauge request must reach the upstream"
    );
    assert!(
        wait_pool_gauges(&server, [1.0, 1.0, 1.0, 0.0, 0.0], Duration::from_secs(2)).await,
        "held state must expose one destination, one allocated and active connection, no idle or pending"
    );

    let second = spawn_invoke(
        addr,
        "gauge_request".to_string(),
        br#"{"input":2}"#.to_vec(),
    );
    assert!(
        wait_pool_gauges(&server, [1.0, 1.0, 1.0, 0.0, 1.0], Duration::from_secs(2)).await,
        "pending state must expose one pending acquisition without a second allocated connection"
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "the pending request must not open another upstream connection"
    );

    release_tx.send(true).expect("release held upstream");
    assert_eq!(
        first
            .await
            .expect("first task")
            .expect("first response")
            .status,
        200
    );
    assert_eq!(
        second
            .await
            .expect("second task")
            .expect("second response")
            .status,
        200
    );
    assert!(
        wait_pool_gauges(&server, [1.0, 1.0, 0.0, 1.0, 0.0], Duration::from_secs(2)).await,
        "idle state must expose one idle connection with no active or pending request"
    );

    assert_eq!(delete_function(&server, "gauge_request").await.status, 204);
    assert!(
        wait_pool_gauges(&server, [0.0, 0.0, 0.0, 0.0, 0.0], Duration::from_secs(2)).await,
        "retiring the last reference must remove the destination from every aggregate gauge"
    );

    release_tx.send(false).expect("reset hold");
    let replacement = register_external(
        &server,
        "gauge_borrowed",
        &fixture.url("/borrowed"),
        10_000,
        2,
    )
    .await;
    assert_eq!(replacement.status, 201, "{}", replacement.text());
    let borrowed = spawn_invoke(
        addr,
        "gauge_borrowed".to_string(),
        br#"{"input":3}"#.to_vec(),
    );
    assert!(
        wait_pool_gauges(&server, [1.0, 1.0, 1.0, 0.0, 0.0], Duration::from_secs(2)).await,
        "the replacement request must be held before retirement"
    );
    assert!(
        wait_paths(&fixture, 3, Duration::from_secs(2)).await,
        "the borrowed request must reach the fixture before retirement"
    );
    assert_eq!(delete_function(&server, "gauge_borrowed").await.status, 204);
    assert!(
        wait_pool_gauges(&server, [0.0, 0.0, 0.0, 0.0, 0.0], Duration::from_secs(2)).await,
        "retired map entries must disappear from the gauges while the old borrowed lease is still held"
    );
    assert_eq!(
        fixture.paths().len(),
        3,
        "the retired borrowed request must still be held by the upstream"
    );

    release_tx.send(true).expect("release borrowed upstream");
    assert_eq!(
        borrowed
            .await
            .expect("borrowed task")
            .expect("borrowed response")
            .status,
        200,
        "the retired borrowed request must finish after release"
    );

    server.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeout_retires_connections_stalled_before_headers_or_during_body() {
    const FUNCTION_TIMEOUT_MS: i32 = 500;
    const TEST_LIMIT: Duration = Duration::from_secs(3);

    for status in [None, Some(200), Some(500)] {
        let (stalled, mut observation) = watch::channel(false);
        let fixture = Fixture::start(Mode::StallResponse { status, stalled }).await;
        let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;
        let registered = register_external(
            &server,
            "slow",
            &fixture.url("/invoke"),
            FUNCTION_TIMEOUT_MS,
            1,
        )
        .await;
        assert_eq!(registered.status, 201, "{}", registered.text());

        let call = spawn_invoke(server.api_addr, "slow".into(), br#"{"input":1}"#.to_vec());
        tokio::time::timeout(TEST_LIMIT, observation.wait_for(|stalled| *stalled))
            .await
            .expect("backend must reach the configured stall")
            .expect("backend fixture must still be running");
        let answer = tokio::time::timeout(TEST_LIMIT, call)
            .await
            .expect("the function timeout must end the invocation")
            .unwrap()
            .unwrap();
        assert_eq!(answer.status, 504, "upstream {status:?}: {}", answer.text());
        let reply = answer.json();
        assert_eq!(reply["statusCode"], 504, "upstream {status:?}");
        assert_eq!(
            reply["error"]["code"], "EXTERNAL_TIMEOUT",
            "upstream {status:?}"
        );
        assert_eq!(
            reply["error"]["message"],
            format!("External request timed out after {FUNCTION_TIMEOUT_MS}ms"),
            "upstream {status:?}"
        );

        assert!(
            wait_for(TEST_LIMIT, || fixture.peer_disconnects() == 1).await,
            "upstream {status:?}"
        );
        assert_eq!(fixture.paths(), ["/invoke"], "upstream {status:?}");
        assert!(wait_pool_gauges(&server, [1.0, 0.0, 0.0, 0.0, 0.0], TEST_LIMIT).await);
        assert!(
            server
                .state
                .invocation_snapshot()
                .concurrency_by_generation
                .is_empty()
        );

        server.shutdown().await;
        fixture.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_chunked_error_returns_its_socket_to_the_pending_dispatch() {
    let (release, gate) = watch::channel(false);
    let _release = ReleaseWatch::new(release.clone());
    let fixture = Fixture::start(Mode::ChunkedError(gate)).await;
    let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;
    for (name, path) in [("failure", "/error"), ("success", "/after-error")] {
        let response = register_external(&server, name, &fixture.url(path), 10_000, 1).await;
        assert_eq!(response.status, 201, "{}", response.text());
    }

    let failed = spawn_invoke(
        server.api_addr,
        "failure".into(),
        br#"{"input":1}"#.to_vec(),
    );
    assert!(wait_paths(&fixture, 1, Duration::from_secs(2)).await);
    let pending = spawn_invoke(
        server.api_addr,
        "success".into(),
        br#"{"input":2}"#.to_vec(),
    );
    assert!(wait_pool_gauges(&server, [1.0, 1.0, 1.0, 0.0, 1.0], Duration::from_secs(2)).await);
    assert_eq!(fixture.paths(), ["/error"]);
    assert!(!failed.is_finished());
    assert!(!pending.is_finished());

    release.send(true).unwrap();
    let failed = failed.await.unwrap().unwrap();
    assert_eq!(failed.status, 502, "{}", failed.text());
    assert_eq!(failed.json()["error"]["code"], "EXTERNAL_ERROR");
    let succeeded = pending.await.unwrap().unwrap();
    assert_eq!(succeeded.status, 200, "{}", succeeded.text());
    assert_eq!(succeeded.json()["output"], "b2s=");
    assert_eq!(succeeded.json()["encoding"], "base64");
    assert_eq!(fixture.connection_paths(), [vec!["/error", "/after-error"]]);
    assert!(wait_pool_gauges(&server, [1.0, 1.0, 0.0, 1.0, 0.0], Duration::from_secs(2)).await);
    assert_eq!(fixture.eofs(), 0);

    server.shutdown().await;
    assert!(wait_eofs(&fixture, 1, Duration::from_secs(2)).await);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pool_aggregate_gauges_cover_lifecycle_in_both_profiles() {
    for profile in [MetricsProfile::Basic, MetricsProfile::Soak] {
        run_gauge_scenario(profile).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connecting_reservation_counts_as_allocated_not_acquired() {
    // TLS is binary: an HTTP read_line fixture can reject ClientHello and close
    // before the metric observation. Hold a real raw TCP connection instead.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (hello_tx, hello_rx) = oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = [0; 4096];
        let received = socket.read(&mut bytes).await.unwrap();
        assert!(received > 0);
        assert_eq!(bytes[0], 22, "TLS handshake record");
        hello_tx.send(()).unwrap();
        while socket.read(&mut bytes).await.unwrap() != 0 {}
    });
    let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;
    let registration = register_external(
        &server,
        "connecting_request",
        &format!("https://{address}/connect"),
        5_000,
        2,
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());
    let task = spawn_invoke(
        server.api_addr,
        "connecting_request".to_string(),
        br#"{"input":1}"#.to_vec(),
    );
    tokio::time::timeout(Duration::from_secs(2), hello_rx)
        .await
        .unwrap()
        .unwrap();
    assert!(
        wait_pool_gauges(
            &server,
            [1.0, 1.0, 0.0, 0.0, 0.0],
            Duration::from_millis(500)
        )
        .await,
        "TLS handshake owns an allocated connection, but none is acquired or idle"
    );
    task.abort();
    let _ = task.await;
    server.shutdown().await;
    tokio::time::timeout(Duration::from_secs(2), peer)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn approved_url_normalization_shares_textual_ip_reference() {
    let fixture = Fixture::start(Mode::Normal).await;
    let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;
    let alias = format!("http://127.000.000.001:{}/local", fixture.addr.port());
    assert_eq!(
        register_external(&server, "external", &fixture.url("/first"), 3000, 2)
            .await
            .status,
        201
    );
    assert_eq!(
        register_local(&server, "local_alias", Some(&alias))
            .await
            .status,
        201
    );
    assert_eq!(
        invoke(&server, "external", br#"{"input":1}"#).await.status,
        200
    );
    assert_eq!(delete_function(&server, "external").await.status, 204);
    assert_eq!(
        register_external(&server, "replacement", &fixture.url("/next"), 3000, 2)
            .await
            .status,
        201
    );
    assert_eq!(
        invoke(&server, "replacement", br#"{"input":2}"#)
            .await
            .status,
        200
    );
    assert_eq!(
        fixture.accepts(),
        1,
        "D14 normalized LOCAL reference must retain the actual HTTP destination"
    );
    assert_eq!(delete_function(&server, "replacement").await.status, 204);
    assert_eq!(delete_function(&server, "local_alias").await.status, 204);
    let closed = wait_eofs(&fixture, 1, Duration::from_secs(2)).await;
    server.shutdown().await;
    fixture.shutdown().await;
    assert!(
        closed,
        "last normalized reference must retire the idle socket"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn approved_non_http_endpoint_keeps_local_behavior_without_pool_reference() {
    let fixture = Fixture::start(Mode::Normal).await;
    let server = TestServer::start(pool_config(MetricsProfile::Basic, 1, 2)).await;
    let other_protocol = format!("ftp://{}/local", fixture.addr);
    assert_eq!(
        register_external(&server, "external", &fixture.url("/first"), 3000, 2)
            .await
            .status,
        201
    );
    assert_eq!(
        register_local(&server, "local_ftp", Some(&other_protocol))
            .await
            .status,
        201
    );
    assert_eq!(
        invoke(&server, "external", br#"{"input":1}"#).await.status,
        200
    );
    assert_eq!(delete_function(&server, "external").await.status, 204);
    let closed = wait_eofs(&fixture, 1, Duration::from_secs(2)).await;
    let local = invoke(&server, "local_ftp", br#"{"input":"identity"}"#).await;
    assert_eq!(local.status, 200, "{}", local.text());
    assert_eq!(local.json()["output"], "identity");
    assert_eq!(
        fixture.paths().len(),
        1,
        "LOCAL must not contact the endpoint"
    );
    server.shutdown().await;
    fixture.shutdown().await;
    assert!(
        closed,
        "D14 non-HTTP endpoint must not retain an HTTP pool reference"
    );
}
