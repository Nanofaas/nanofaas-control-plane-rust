//! Missing-core regression: generic path counters must be exported by the
//! no-module core, with direct/replay hooks and physical ownership. Workload,
//! engine and sync-module families stay queue-feature-scoped, matching the
//! original strategy-conditional workload binder wiring.

#![cfg(not(any(feature = "async-queue", feature = "sync-queue")))]

mod common;

use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, direct_default, request};
use nanofaas_control_plane::Config;
use nanofaas_control_plane::config::MetricsProfile;
use serde_json::json;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::sync::watch;

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn samples(body: &str) -> BTreeMap<String, f64> {
    body.lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let mut parts = line.split_whitespace();
            let key = parts.next().expect("sample key").to_string();
            let value = parts.next().expect("sample value").parse().unwrap();
            (key, value)
        })
        .collect()
}

fn sample_key(name: &str, labels: &[(&str, &str)]) -> String {
    let mut labels = labels.to_vec();
    labels.sort_by(|left, right| left.0.cmp(right.0));
    format!(
        "{name}{{{}}}",
        labels
            .iter()
            .map(|(key, value)| format!("{key}=\"{value}\""))
            .collect::<Vec<_>>()
            .join(",")
    )
}

fn value(samples: &BTreeMap<String, f64>, name: &str, function: &str) -> f64 {
    *samples
        .get(&sample_key(name, &[("function", function)]))
        .unwrap_or_else(|| panic!("missing {}", sample_key(name, &[("function", function)])))
}

fn path_value(samples: &BTreeMap<String, f64>, name: &str, function: &str, path: &str) -> f64 {
    *samples
        .get(&sample_key(name, &[("function", function), ("path", path)]))
        .unwrap_or_else(|| {
            panic!(
                "missing {}",
                sample_key(name, &[("function", function), ("path", path)])
            )
        })
}

fn has_sample(samples: &BTreeMap<String, f64>, name: &str, function: &str) -> bool {
    samples.contains_key(&sample_key(name, &[("function", function)]))
}

async fn metrics(server: &TestServer) -> BTreeMap<String, f64> {
    let response = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(response.status, 200);
    samples(response.text())
}

async fn register_local(
    server: &TestServer,
    name: &str,
    concurrency: i32,
    queue_size: i32,
) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "LOCAL",
            "concurrency": concurrency,
            "queueSize": queue_size,
            "maxRetries": 0
        }))
        .unwrap(),
    )
    .await
}

async fn register_external(
    server: &TestServer,
    name: &str,
    upstream: &FakeUpstream,
    concurrency: i32,
    queue_size: i32,
) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(),
            "concurrency": concurrency,
            "queueSize": queue_size,
            "maxRetries": 0,
            "timeoutMs": 30000
        }))
        .unwrap(),
    )
    .await
}

async fn register_external_retry(
    server: &TestServer,
    name: &str,
    upstream: &FakeUpstream,
    max_retries: i32,
) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(),
            "concurrency": 2,
            "queueSize": 8,
            "maxRetries": max_retries,
            "timeoutMs": 30000
        }))
        .unwrap(),
    )
    .await
}

async fn invoke(
    server: &TestServer,
    name: &str,
    key: Option<&str>,
    timeout_ms: Option<u64>,
) -> HttpResponse {
    let mut headers = json_headers();
    if let Some(key) = key {
        headers.push(("Idempotency-Key".to_string(), key.to_string()));
    }
    if let Some(timeout) = timeout_ms {
        headers.push(("X-Timeout-Ms".to_string(), timeout.to_string()));
    }
    request(
        server.api_addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        br#"{"input":1}"#,
    )
    .await
}

async fn wait_drained(server: &TestServer) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = server.state.invocation_snapshot();
        if snapshot.live == 0
            && snapshot.input_bytes_global == 0
            && snapshot.concurrency_by_generation.is_empty()
        {
            return;
        }
        assert!(Instant::now() < deadline, "execution did not drain");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn assert_path_families(samples: &BTreeMap<String, f64>, function: &str) {
    for name in [
        "function_admitted_total",
        "function_refused_total",
        "function_replayed_total",
    ] {
        for path in ["sync", "async"] {
            path_value(samples, name, function, path);
        }
    }
}

/// Core has no `WorkloadMetricsBinder`, engine or sync module. Only the generic
/// path counters are in scope.
fn assert_no_core_workload_or_engine_families(samples: &BTreeMap<String, f64>, function: &str) {
    for name in [
        "function_queue_depth",
        "function_inFlight",
        "function_effective_concurrency",
        "function_dispatchable_backlog",
    ] {
        assert!(
            !has_sample(samples, name, function),
            "{name} must not be exported without the queue workload binder"
        );
    }
    for prefix in ["scheduler_", "sync_queue_"] {
        assert!(
            !samples.keys().any(|key| key.starts_with(prefix)),
            "{prefix} families must not be exported in core"
        );
    }
}

/// The core must export the six generic path cells even though the async route
/// is unavailable. A direct sync invocation counts admitted; the async 501 is
/// not an admission. Workload/engine/sync families must be absent.
#[tokio::test]
async fn core_exports_path_counters_without_workload_families() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..direct_default()
    })
    .await;
    assert_eq!(register_local(&server, "core", 2, 8).await.status, 201);

    let zero = metrics(&server).await;
    assert_path_families(&zero, "core");
    assert_no_core_workload_or_engine_families(&zero, "core");

    let response = invoke(&server, "core", None, None).await;
    assert_eq!(response.status, 200, "{}", response.text());
    wait_drained(&server).await;
    let counted = metrics(&server).await;
    assert_path_families(&counted, "core");
    assert_eq!(
        path_value(&counted, "function_admitted_total", "core", "sync"),
        1.0
    );
    assert_eq!(
        path_value(&counted, "function_admitted_total", "core", "async"),
        0.0
    );
    for name in ["function_refused_total", "function_replayed_total"] {
        for path in ["sync", "async"] {
            assert_eq!(path_value(&counted, name, "core", path), 0.0);
        }
    }
    assert_no_core_workload_or_engine_families(&counted, "core");

    // Core `:enqueue` remains the Java 501 and must not move any path cell.
    let enqueue = request(
        server.api_addr,
        "POST",
        "/v1/functions/core:enqueue",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(enqueue.status, 501);
    let after_enqueue = metrics(&server).await;
    assert_eq!(
        path_value(&after_enqueue, "function_admitted_total", "core", "async"),
        0.0
    );
    assert_eq!(
        path_value(&after_enqueue, "function_refused_total", "core", "async"),
        0.0
    );
    assert_eq!(
        path_value(&after_enqueue, "function_replayed_total", "core", "async"),
        0.0
    );

    server.shutdown().await;
}

/// A keyed replay is one `replayed` observation per request and never a second
/// admission. Live/Settled/Gone replays all follow the same rule.
#[tokio::test]
async fn core_replay_counts_once_per_request_without_admission() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..direct_default()
    })
    .await;
    assert_eq!(register_local(&server, "replay", 2, 8).await.status, 201);

    let first = invoke(&server, "replay", Some("k1"), None).await;
    assert_eq!(first.status, 200, "{}", first.text());
    let second = invoke(&server, "replay", Some("k1"), None).await;
    assert_eq!(second.status, 200, "{}", second.text());
    let third = invoke(&server, "replay", Some("k1"), None).await;
    assert_eq!(third.status, 200, "{}", third.text());
    wait_drained(&server).await;

    let counted = metrics(&server).await;
    assert_eq!(
        path_value(&counted, "function_admitted_total", "replay", "sync"),
        1.0,
        "only the first keyed request is admitted"
    );
    assert_eq!(
        path_value(&counted, "function_replayed_total", "replay", "sync"),
        2.0,
        "each replay request is counted once"
    );
    assert_eq!(
        path_value(&counted, "function_refused_total", "replay", "sync"),
        0.0
    );
    assert_eq!(
        path_value(&counted, "function_admitted_total", "replay", "async"),
        0.0
    );

    server.shutdown().await;
}

/// Physical capacity ownership remains held after a logical callback settlement
/// until the transport drains. Core exposes no `function_inFlight` gauge.
#[tokio::test]
async fn core_physical_ownership_survives_callback_until_drain() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"late".to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..direct_default()
    })
    .await;
    assert_eq!(
        register_external(&server, "drain", &upstream, 1, 8)
            .await
            .status,
        201
    );

    let address = server.api_addr;
    let caller = tokio::spawn(async move { invoke_at(address, "drain").await });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let held = metrics(&server).await;
    assert_eq!(
        path_value(&held, "function_admitted_total", "drain", "sync"),
        1.0
    );
    assert_no_core_workload_or_engine_families(&held, "drain");
    assert!(
        !server
            .state
            .invocation_snapshot()
            .concurrency_by_generation
            .is_empty(),
        "the physical attempt holds a capacity lease"
    );

    let id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("execution id")
        .to_string();
    let mut callback_headers = json_headers();
    callback_headers.push(("X-Dispatch-Attempt".to_string(), "1".to_string()));
    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &callback_headers,
        br#"{"success":true,"output":"callback"}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());
    let after_callback = metrics(&server).await;
    assert!(
        !server
            .state
            .invocation_snapshot()
            .concurrency_by_generation
            .is_empty(),
        "logical completion does not release the physical attempt"
    );
    assert_no_core_workload_or_engine_families(&after_callback, "drain");

    let _ = release.send(true);
    let _ = caller.await;
    wait_drained(&server).await;
    let drained = metrics(&server).await;
    assert!(
        server
            .state
            .invocation_snapshot()
            .concurrency_by_generation
            .is_empty(),
        "the physical attempt released its capacity after drain"
    );
    assert_no_core_workload_or_engine_families(&drained, "drain");

    server.shutdown().await;
    upstream.shutdown().await;
}

async fn invoke_at(address: std::net::SocketAddr, name: &str) -> HttpResponse {
    let mut headers = json_headers();
    headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
    request(
        address,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        br#"{"input":1}"#,
    )
    .await
}

/// Execution-quota rejection happens before direct admission: it is not a
/// generic `refused` observation.
#[tokio::test]
async fn core_quota_refusal_is_not_generic_refused() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"1".to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        executions_global: 1,
        executions_per_function: 1,
        ..direct_default()
    })
    .await;
    assert_eq!(
        register_external(&server, "quota", &upstream, 1, 8)
            .await
            .status,
        201
    );

    let address = server.api_addr;
    let held = tokio::spawn(async move { invoke_at(address, "quota").await });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let refused = invoke(&server, "quota", None, Some(500)).await;
    assert_eq!(refused.status, 429, "{}", refused.text());
    assert_eq!(refused.json()["error"], "INVOCATION_QUOTA_EXCEEDED");

    let counted = metrics(&server).await;
    assert_eq!(
        path_value(&counted, "function_admitted_total", "quota", "sync"),
        1.0,
        "the quota rejection is not an admission"
    );
    assert_eq!(
        path_value(&counted, "function_refused_total", "quota", "sync"),
        0.0,
        "quota rejection is not a generic queue refusal"
    );

    let _ = release.send(true);
    let _ = held.await;
    wait_drained(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A retry is an internal republish, not a second user admission. The core
/// retry path must not move `function_admitted_total`.
#[tokio::test]
async fn core_retry_does_not_count_a_second_admission() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"failure".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        retry_initial_backoff: Duration::from_millis(10),
        retry_max_backoff: Duration::from_millis(10),
        ..direct_default()
    })
    .await;
    assert_eq!(
        register_external_retry(&server, "retry-admit", &upstream, 1)
            .await
            .status,
        201
    );

    let response = invoke(&server, "retry-admit", None, Some(2_000)).await;
    assert_ne!(response.status, 200, "the fake upstream always fails");
    wait_drained(&server).await;
    let counted = metrics(&server).await;
    assert_eq!(
        path_value(&counted, "function_admitted_total", "retry-admit", "sync"),
        1.0,
        "the retry must not add a second admission"
    );
    assert_eq!(
        path_value(&counted, "function_refused_total", "retry-admit", "sync"),
        0.0
    );
    assert_eq!(
        path_value(&counted, "function_replayed_total", "retry-admit", "sync"),
        0.0
    );
    assert_eq!(
        value(&counted, "function_retry_total", "retry-admit"),
        1.0,
        "the retry itself was prepared"
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

/// Removal hides every path/gauge series immediately; re-registration starts at
/// zero. No engine reservations retain a removed core function.
#[tokio::test]
async fn core_removal_hides_and_reregistration_rezeros() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..direct_default()
    })
    .await;
    assert_eq!(register_local(&server, "life", 1, 8).await.status, 201);
    assert_eq!(invoke(&server, "life", None, None).await.status, 200);
    wait_drained(&server).await;
    let counted = metrics(&server).await;
    assert_eq!(
        path_value(&counted, "function_admitted_total", "life", "sync"),
        1.0
    );

    let removed = request(server.api_addr, "DELETE", "/v1/functions/life", &[], &[]).await;
    assert!(
        removed.status == 204 || removed.status == 200,
        "{}",
        removed.text()
    );
    let absent = metrics(&server).await;
    for name in [
        "function_admitted_total",
        "function_refused_total",
        "function_replayed_total",
    ] {
        assert!(
            !has_sample(&absent, name, "life"),
            "{name} must disappear with the function"
        );
    }
    assert_no_core_workload_or_engine_families(&absent, "life");

    assert_eq!(register_local(&server, "life", 1, 8).await.status, 201);
    let rezeroed = metrics(&server).await;
    assert_path_families(&rezeroed, "life");
    assert_no_core_workload_or_engine_families(&rezeroed, "life");

    server.shutdown().await;
}

/// Both core profiles expose only the generic path counters. Neither profile
/// gains workload/effective/scheduler/sync families without the queue modules.
#[tokio::test]
async fn core_profiles_emit_only_generic_path_counters() {
    for profile in [
        MetricsProfile::Basic,
        MetricsProfile::Advanced,
        MetricsProfile::Soak,
    ] {
        let server = TestServer::start(Config {
            experimental_in_memory: true,
            metrics_profile: profile,
            ..direct_default()
        })
        .await;
        let name = match profile {
            MetricsProfile::Basic => "basic",
            MetricsProfile::Advanced => "advanced",
            MetricsProfile::Soak => "soak",
        };
        assert_eq!(register_local(&server, name, 3, 8).await.status, 201);
        let counters = metrics(&server).await;
        assert_path_families(&counters, name);
        assert_no_core_workload_or_engine_families(&counters, name);
        for path in ["sync", "async"] {
            assert_eq!(
                path_value(&counters, "function_admitted_total", name, path),
                0.0
            );
        }
        server.shutdown().await;
    }
}
