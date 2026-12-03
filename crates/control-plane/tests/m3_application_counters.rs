//! Targeted application scalar counter regressions. These exercise the real
//! HTTP/process path, not the component exporter probe: eager zero series,
//! caller timeout, removal/re-registration, fresh enqueue/rejection, retry
//! preparation/publication and dispatch.
//!
//! Core no-feature tests cover dispatch/timeout/retry storage and export.
//! Queue-feature tests cover publication and retry counters as well.

mod common;

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
use common::retry_default;
use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, direct_default, request};
use nanofaas_control_plane::Config;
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

async fn register_external(
    server: &TestServer,
    name: &str,
    upstream: &FakeUpstream,
    concurrency: i32,
    queue_size: i32,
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
            "concurrency": concurrency,
            "queueSize": queue_size,
            "maxRetries": max_retries
        }))
        .unwrap(),
    )
    .await
}

async fn invoke(server: &TestServer, name: &str, timeout_ms: Option<u64>) -> HttpResponse {
    let mut headers = json_headers();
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

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
async fn enqueue(server: &TestServer, name: &str) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        &format!("/v1/functions/{name}:enqueue"),
        &json_headers(),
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

fn assert_application_zero(metrics: &BTreeMap<String, f64>, function: &str) {
    for name in [
        "function_enqueue_total",
        "function_queue_rejected_total",
        "function_dispatch_total",
        "function_retry_total",
        "function_timeout_total",
    ] {
        assert_eq!(
            value(metrics, name, function),
            0.0,
            "{name} must start at zero"
        );
    }
}

fn assert_application_absent(metrics: &BTreeMap<String, f64>, function: &str) {
    for name in [
        "function_enqueue_total",
        "function_queue_rejected_total",
        "function_dispatch_total",
        "function_retry_total",
        "function_timeout_total",
    ] {
        assert!(
            !metrics.contains_key(&sample_key(name, &[("function", function)])),
            "{name} must disappear with the function"
        );
    }
}

#[tokio::test]
async fn application_zero_timeout_remove_and_reregister() {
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
        ..direct_default()
    })
    .await;
    let registered = register_external(&server, "app", &upstream, 2, 8, 0).await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let zero = metrics(&server).await;
    assert_application_zero(&zero, "app");

    // A caller timeout is independent of the still-running execution.
    let response = invoke(&server, "app", Some(20)).await;
    assert_eq!(response.status, 408, "{}", response.text());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let current = metrics(&server).await;
        if value(&current, "function_dispatch_total", "app") == 1.0
            && value(&current, "function_timeout_total", "app") == 1.0
        {
            assert_eq!(value(&current, "function_enqueue_total", "app"), 0.0);
            assert_eq!(value(&current, "function_queue_rejected_total", "app"), 0.0);
            assert_eq!(value(&current, "function_retry_total", "app"), 0.0);
            break;
        }
        assert!(Instant::now() < deadline, "dispatch/timeout did not settle");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let _ = release.send(true);
    wait_drained(&server).await;
    let settled = metrics(&server).await;
    assert_eq!(value(&settled, "function_dispatch_total", "app"), 1.0);
    assert_eq!(value(&settled, "function_timeout_total", "app"), 1.0);
    assert_eq!(
        value(&settled, "function_enqueue_total", "app"),
        0.0,
        "a later success does not add dispatch/enqueue"
    );

    let removed = request(server.api_addr, "DELETE", "/v1/functions/app", &[], &[]).await;
    assert!(
        removed.status == 204 || removed.status == 200,
        "{}",
        removed.text()
    );
    let after_remove = metrics(&server).await;
    assert_application_absent(&after_remove, "app");

    let registered = register_external(&server, "app", &upstream, 2, 8, 0).await;
    assert_eq!(registered.status, 201, "{}", registered.text());
    let rezeroed = metrics(&server).await;
    assert_application_zero(&rezeroed, "app");

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn application_counters_are_profile_neutral_and_escape_labels() {
    use nanofaas_control_plane::config::MetricsProfile;

    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Soak,
        ..direct_default()
    })
    .await;
    let escaped = "quote\" slash\\ line\nΩ";
    let registered = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&json!({
            "name": escaped,
            "image": "img:latest",
            "executionMode": "LOCAL",
            "concurrency": 1,
            "queueSize": 8,
            "maxRetries": 0
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let response = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    let text = response.text();
    let label = r#"function="quote\" slash\\ line\nΩ""#;
    for name in [
        "function_enqueue_total",
        "function_queue_rejected_total",
        "function_dispatch_total",
        "function_retry_total",
        "function_timeout_total",
    ] {
        assert!(
            text.contains(&format!("{name}{{{label}}} 0")),
            "SOAK keeps {name} and escapes the label"
        );
    }

    let removed = request(
        server.api_addr,
        "DELETE",
        &format!("/v1/functions/{}", percent_encode_name(escaped)),
        &[],
        &[],
    )
    .await;
    assert!(
        removed.status == 204 || removed.status == 200,
        "{}",
        removed.text()
    );
    let after_remove = metrics(&server).await;
    assert_application_absent(&after_remove, escaped);

    server.shutdown().await;
}

fn percent_encode_name(name: &str) -> String {
    // The route percent-decodes the path segment; only characters that would
    // split the URL are encoded here. The registered name is compared after
    // decoding, so quotes/backslash/newline need escaping.
    name.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (byte as char).to_string()
            }
            other => format!("%{other:02X}"),
        })
        .collect()
}

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn queue_enqueue_retry_and_rejection_are_distinct() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        body: b"failure".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..retry_default()
    })
    .await;

    let registered = register_external(&server, "retry", &upstream, 2, 8, 1).await;
    assert_eq!(registered.status, 201, "{}", registered.text());
    let response = invoke(&server, "retry", Some(2_000)).await;
    assert_ne!(response.status, 200, "the fake upstream always fails");
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    assert_eq!(
        value(&counters, "function_enqueue_total", "retry"),
        2.0,
        "fresh ticket plus one retry publication"
    );
    assert_eq!(
        value(&counters, "function_dispatch_total", "retry"),
        2.0,
        "the first attempt and its retry dispatched"
    );
    assert_eq!(value(&counters, "function_retry_total", "retry"), 1.0);
    assert_eq!(
        value(&counters, "function_queue_rejected_total", "retry"),
        0.0
    );
    assert_eq!(value(&counters, "function_timeout_total", "retry"), 0.0);

    // Fresh publication refusal: one ticket fills the per-function cap, and
    // the advisory early-full path counts queue_rejected without dispatch.
    let (release, gate) = watch::channel(false);
    let full_upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"1".to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let registered = register_external(&server, "full", &full_upstream, 1, 1, 0).await;
    assert_eq!(registered.status, 201, "{}", registered.text());
    // Hold the single concurrency slot with a real in-flight attempt, then fill
    // the one waiting-ticket slot with an async publication.
    let address = server.api_addr;
    let held = tokio::spawn(async move {
        let mut headers = json_headers();
        headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
        request(
            address,
            "POST",
            "/v1/functions/full:invoke",
            &headers,
            br#"{"input":"held"}"#,
        )
        .await
    });
    assert!(
        full_upstream
            .wait_for_requests(1, Duration::from_secs(3))
            .await
    );
    let accepted = enqueue(&server, "full").await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    let refused = invoke(&server, "full", None).await;
    assert_eq!(refused.status, 429, "{}", refused.text());
    let full = metrics(&server).await;
    assert_eq!(
        value(&full, "function_enqueue_total", "full"),
        2.0,
        "the held sync admission plus the pending async ticket"
    );
    assert_eq!(value(&full, "function_queue_rejected_total", "full"), 1.0);
    assert_eq!(value(&full, "function_dispatch_total", "full"), 1.0);
    assert_eq!(value(&full, "function_retry_total", "full"), 0.0);

    let _ = release.send(true);
    let _ = held.await;
    wait_drained(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
    full_upstream.shutdown().await;
}
