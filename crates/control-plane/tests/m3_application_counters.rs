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
        "function_success_total",
        "function_error_total",
        "function_cold_start_total",
        "function_warm_start_total",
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
        "function_success_total",
        "function_error_total",
        "function_cold_start_total",
        "function_warm_start_total",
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
    assert_eq!(
        value(&settled, "function_success_total", "app"),
        1.0,
        "the real outcome still completes after the caller timed out"
    );
    assert_eq!(value(&settled, "function_warm_start_total", "app"), 1.0);
    assert_eq!(value(&settled, "function_error_total", "app"), 0.0);
    assert_eq!(value(&settled, "function_cold_start_total", "app"), 0.0);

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
        "function_success_total",
        "function_error_total",
        "function_cold_start_total",
        "function_warm_start_total",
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

fn retry_capable_config() -> Config {
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    {
        retry_default()
    }
    #[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
    {
        direct_default()
    }
}

async fn register_local(
    server: &TestServer,
    name: &str,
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
            "executionMode": "LOCAL",
            "concurrency": concurrency,
            "queueSize": queue_size,
            "maxRetries": max_retries
        }))
        .unwrap(),
    )
    .await
}

fn cold_headers() -> Vec<(String, String)> {
    vec![
        ("Content-Type".to_string(), "application/json".to_string()),
        ("X-Cold-Start".to_string(), "true".to_string()),
        ("X-Init-Duration-Ms".to_string(), "42".to_string()),
    ]
}

/// Normal active outcomes: a LOCAL success is warm, an EXTERNAL success with
/// cold headers is cold, and an EXTERNAL error is warm. One active conclusion
/// per invocation, never a passive terminal settlement.
#[tokio::test]
async fn active_success_and_error_record_cold_warm_once() {
    let cold_upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: cold_headers(),
        body: b"1".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let error_upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"failure".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..direct_default()
    })
    .await;

    assert_eq!(
        register_local(&server, "warm-local", 2, 8, 0).await.status,
        201
    );
    let response = invoke(&server, "warm-local", None).await;
    assert_eq!(response.status, 200, "{}", response.text());
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    assert_eq!(
        value(&counters, "function_success_total", "warm-local"),
        1.0
    );
    assert_eq!(
        value(&counters, "function_warm_start_total", "warm-local"),
        1.0
    );
    assert_eq!(value(&counters, "function_error_total", "warm-local"), 0.0);
    assert_eq!(
        value(&counters, "function_cold_start_total", "warm-local"),
        0.0
    );

    assert_eq!(
        register_external(&server, "cold-ok", &cold_upstream, 2, 8, 0)
            .await
            .status,
        201
    );
    let response = invoke(&server, "cold-ok", None).await;
    assert_eq!(response.status, 200, "{}", response.text());
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    assert_eq!(value(&counters, "function_success_total", "cold-ok"), 1.0);
    assert_eq!(
        value(&counters, "function_cold_start_total", "cold-ok"),
        1.0
    );
    assert_eq!(
        value(&counters, "function_warm_start_total", "cold-ok"),
        0.0
    );
    assert_eq!(value(&counters, "function_error_total", "cold-ok"), 0.0);

    assert_eq!(
        register_external(&server, "warm-err", &error_upstream, 2, 8, 0)
            .await
            .status,
        201
    );
    let response = invoke(&server, "warm-err", None).await;
    assert_ne!(response.status, 200, "the fake upstream always fails");
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    assert_eq!(value(&counters, "function_error_total", "warm-err"), 1.0);
    assert_eq!(
        value(&counters, "function_warm_start_total", "warm-err"),
        1.0
    );
    assert_eq!(value(&counters, "function_success_total", "warm-err"), 0.0);
    assert_eq!(
        value(&counters, "function_cold_start_total", "warm-err"),
        0.0
    );

    server.shutdown().await;
    cold_upstream.shutdown().await;
    error_upstream.shutdown().await;
}

/// Max-retries exhaustion is a normal final completion: the last attempt's cold
/// result is preserved and the error is counted once, not once per attempt.
#[tokio::test]
async fn retry_exhaustion_preserves_final_cold_error_once() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: cold_headers(),
        body: b"{}".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        retry_initial_backoff: Duration::from_millis(10),
        retry_max_backoff: Duration::from_millis(10),
        ..retry_capable_config()
    })
    .await;
    assert_eq!(
        register_external(&server, "retry-cold", &upstream, 2, 8, 1)
            .await
            .status,
        201
    );

    let response = invoke(&server, "retry-cold", Some(2_000)).await;
    assert_ne!(response.status, 200, "the fake upstream always fails");
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    assert_eq!(value(&counters, "function_error_total", "retry-cold"), 1.0);
    assert_eq!(
        value(&counters, "function_cold_start_total", "retry-cold"),
        1.0,
        "the final attempt's cold metadata is preserved"
    );
    assert_eq!(
        value(&counters, "function_warm_start_total", "retry-cold"),
        0.0
    );
    assert_eq!(
        value(&counters, "function_success_total", "retry-cold"),
        0.0
    );
    assert_eq!(value(&counters, "function_retry_total", "retry-cold"), 1.0);
    assert_eq!(
        value(&counters, "function_dispatch_total", "retry-cold"),
        2.0
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

/// A sync-gateway retry publication refusal is the source retry-exhaustion
/// conclusion: the preceding error is counted, but the never-dispatched attempt
/// contributes no cold/warm counter.
#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn retry_publication_refusal_is_error_without_start() {
    use nanofaas_control_plane::config::{AdmissionProfile, SyncQueueConfig};

    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"failure".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: nanofaas_control_plane::config::MetricsProfile::Advanced,
        admission_profile: AdmissionProfile::SyncQueue,
        async_enabled: false,
        sync_queue: SyncQueueConfig {
            admission_enabled: false,
            max_queue_wait_nanos: 100_000_000,
            ..SyncQueueConfig::default()
        },
        retry_initial_backoff: Duration::from_millis(500),
        retry_max_backoff: Duration::from_millis(500),
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "retry-refused", &upstream, 2, 8, 1)
            .await
            .status,
        201
    );

    let response = invoke(&server, "retry-refused", Some(2_000)).await;
    assert_ne!(response.status, 200, "the preceding attempt failed");
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    assert_eq!(
        value(&counters, "function_error_total", "retry-refused"),
        1.0
    );
    assert_eq!(
        value(&counters, "function_cold_start_total", "retry-refused"),
        0.0,
        "the refused publication never dispatched"
    );
    assert_eq!(
        value(&counters, "function_warm_start_total", "retry-refused"),
        0.0,
        "the refused publication never dispatched"
    );
    assert_eq!(
        value(&counters, "function_success_total", "retry-refused"),
        0.0
    );
    assert_eq!(
        value(&counters, "function_retry_total", "retry-refused"),
        1.0
    );
    assert_eq!(
        value(&counters, "function_queue_rejected_total", "retry-refused"),
        1.0
    );

    assert_eq!(upstream.request_count(), 1);
    for (name, expected) in [
        ("function_e2e_latency_ms_seconds_count", 1.0),
        ("function_latency_ms_seconds_count", 0.0),
        ("function_queue_wait_ms_seconds_count", 0.0),
    ] {
        assert_eq!(value(&counters, name, "retry-refused"), expected, "{name}");
    }

    server.shutdown().await;
    upstream.shutdown().await;
}

/// Queue expiry is a store-owned passive termination: it archives the timeout
/// but does not acquire an active success/error/cold/warm observation.
#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn queue_expiry_is_passive_and_records_no_outcome() {
    use nanofaas_control_plane::config::{AdmissionProfile, SyncQueueConfig};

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
        admission_profile: AdmissionProfile::SyncQueue,
        async_enabled: false,
        sync_queue: SyncQueueConfig {
            admission_enabled: false,
            max_depth: 16,
            max_queue_wait_nanos: 100_000_000,
            ..SyncQueueConfig::default()
        },
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "expire-passive", &upstream, 1, 8, 0)
            .await
            .status,
        201
    );

    let address = server.api_addr;
    let held = tokio::spawn(async move {
        let mut headers = json_headers();
        headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
        request(
            address,
            "POST",
            "/v1/functions/expire-passive:invoke",
            &headers,
            br#"{"input":"held"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);

    // The second caller waits behind the held concurrency slot and its queue
    // ticket expires; the passive terminal must not add an outcome counter.
    let expired = invoke(&server, "expire-passive", Some(5_000)).await;
    assert_ne!(expired.status, 200, "{}", expired.text());
    let before_release = metrics(&server).await;
    assert_eq!(
        value(&before_release, "function_success_total", "expire-passive"),
        0.0
    );
    assert_eq!(
        value(&before_release, "function_error_total", "expire-passive"),
        0.0
    );
    assert_eq!(
        value(
            &before_release,
            "function_cold_start_total",
            "expire-passive"
        ),
        0.0
    );
    assert_eq!(
        value(
            &before_release,
            "function_warm_start_total",
            "expire-passive"
        ),
        0.0
    );

    let _ = release.send(true);
    let _ = held.await;
    wait_drained(&server).await;
    let after = metrics(&server).await;
    assert_eq!(
        value(&after, "function_success_total", "expire-passive"),
        1.0,
        "only the dispatched attempt concluded actively"
    );
    assert_eq!(
        value(&after, "function_warm_start_total", "expire-passive"),
        1.0
    );
    assert_eq!(value(&after, "function_error_total", "expire-passive"), 0.0);

    server.shutdown().await;
    upstream.shutdown().await;
}

/// A callback that wins while the attempt is still queued is an active warm
/// conclusion; the suppressed dispatch never increments dispatch or cold/warm.
/// Duplicate and stale callbacks add nothing.
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn callback_before_dispatch_is_warm_and_late_answers_are_ignored() {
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
        ..retry_default()
    })
    .await;
    assert_eq!(
        register_external(&server, "callback-queued", &upstream, 1, 8, 0)
            .await
            .status,
        201
    );

    let first = enqueue(&server, "callback-queued").await;
    assert_eq!(first.status, 202, "{}", first.text());
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let second = enqueue(&server, "callback-queued").await;
    assert_eq!(second.status, 202, "{}", second.text());
    let second_id = second.json()["executionId"]
        .as_str()
        .expect("executionId")
        .to_string();

    let mut callback_headers = json_headers();
    callback_headers.push(("X-Dispatch-Attempt".to_string(), "1".to_string()));
    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{second_id}:complete"),
        &callback_headers,
        br#"{"success":true,"output":"callback"}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());

    let queued = metrics(&server).await;
    assert_eq!(
        value(&queued, "function_success_total", "callback-queued"),
        1.0
    );
    assert_eq!(
        value(&queued, "function_warm_start_total", "callback-queued"),
        1.0
    );
    assert_eq!(
        value(&queued, "function_error_total", "callback-queued"),
        0.0
    );
    assert_eq!(
        value(&queued, "function_cold_start_total", "callback-queued"),
        0.0
    );
    assert_eq!(
        value(&queued, "function_dispatch_total", "callback-queued"),
        1.0,
        "the callback-suppressed queued attempt never dispatched"
    );

    // Duplicate and stale callbacks are ignored by the completed/attempt guard.
    let duplicate = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{second_id}:complete"),
        &callback_headers,
        br#"{"success":true,"output":"callback"}"#,
    )
    .await;
    assert_eq!(duplicate.status, 204);
    let stale_headers = {
        let mut headers = json_headers();
        headers.push(("X-Dispatch-Attempt".to_string(), "2".to_string()));
        headers
    };
    let stale = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{second_id}:complete"),
        &stale_headers,
        br#"{"success":false,"error":{"code":"STALE"}}"#,
    )
    .await;
    assert_eq!(stale.status, 204);
    let still_once = metrics(&server).await;
    assert_eq!(
        value(&still_once, "function_success_total", "callback-queued"),
        1.0
    );

    let _ = release.send(true);
    wait_drained(&server).await;
    let settled = metrics(&server).await;
    assert_eq!(
        value(&settled, "function_success_total", "callback-queued"),
        2.0,
        "the held transport concluded after its release"
    );
    assert_eq!(
        value(&settled, "function_warm_start_total", "callback-queued"),
        2.0
    );
    assert_eq!(
        value(&settled, "function_dispatch_total", "callback-queued"),
        1.0
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

/// A callback that wins before the physical transport drains counts once; the
/// later transport answer must not add a second outcome.
#[tokio::test]
async fn callback_before_physical_drain_counts_once() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"late-failure".to_vec(),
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
        register_external(&server, "callback-drain", &upstream, 2, 8, 0)
            .await
            .status,
        201
    );

    let address = server.api_addr;
    let caller = tokio::spawn(async move {
        let mut headers = json_headers();
        headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
        request(
            address,
            "POST",
            "/v1/functions/callback-drain:invoke",
            &headers,
            br#"{"input":"held"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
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
    let answer = caller.await.expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());

    // The transport is still held; the callback already selected the outcome.
    let _ = release.send(true);
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    assert_eq!(
        value(&counters, "function_success_total", "callback-drain"),
        1.0
    );
    assert_eq!(
        value(&counters, "function_warm_start_total", "callback-drain"),
        1.0
    );
    assert_eq!(
        value(&counters, "function_error_total", "callback-drain"),
        0.0,
        "the late transport failure is ignored"
    );
    assert_eq!(
        value(&counters, "function_cold_start_total", "callback-drain"),
        0.0
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

/// A physical-input refusal before transport submission is the source
/// `failInputPreparation` warm completion: error + warm, no dispatch counter.
#[cfg(feature = "async-queue")]
#[tokio::test]
async fn warm_physical_input_refusal_counts_error_and_warm() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_input_references: 2,
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_local(&server, "cap-warm", 2, 8, 1).await.status,
        201
    );
    let accepted = enqueue(&server, "cap-warm").await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    let id = accepted.json()["executionId"]
        .as_str()
        .expect("executionId")
        .to_string();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = request(
            server.api_addr,
            "GET",
            &format!("/v1/executions/{id}"),
            &[],
            &[],
        )
        .await;
        if status.status == 200 {
            let body = status.json();
            if body["status"] == "error" {
                assert_eq!(body["error"]["code"], "INPUT_CAPACITY_EXHAUSTED");
                break;
            }
        }
        assert!(Instant::now() < deadline, "execution did not settle");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    assert_eq!(value(&counters, "function_error_total", "cap-warm"), 1.0);
    assert_eq!(
        value(&counters, "function_warm_start_total", "cap-warm"),
        1.0,
        "physical-input refusal is warm even without dispatch"
    );
    assert_eq!(
        value(&counters, "function_cold_start_total", "cap-warm"),
        0.0
    );
    assert_eq!(value(&counters, "function_success_total", "cap-warm"), 0.0);
    assert_eq!(
        value(&counters, "function_dispatch_total", "cap-warm"),
        0.0,
        "no physical attempt was submitted"
    );

    server.shutdown().await;
}

/// A late completion admitted under the old generation must not increment the
/// replacement's outcome series after DELETE and re-registration.
#[tokio::test]
async fn re_registration_fences_a_late_completion() {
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
    assert_eq!(
        register_external(&server, "fence", &upstream, 2, 8, 0)
            .await
            .status,
        201
    );

    let address = server.api_addr;
    let caller = tokio::spawn(async move {
        let mut headers = json_headers();
        headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
        request(
            address,
            "POST",
            "/v1/functions/fence:invoke",
            &headers,
            br#"{"input":"held"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);

    let removed = request(server.api_addr, "DELETE", "/v1/functions/fence", &[], &[]).await;
    assert!(
        removed.status == 204 || removed.status == 200,
        "{}",
        removed.text()
    );
    assert_eq!(
        register_external(&server, "fence", &upstream, 2, 8, 0)
            .await
            .status,
        201
    );

    release.send(true).unwrap();
    let retired = caller.await.unwrap();
    assert_eq!(retired.status, 200, "{}", retired.text());
    assert_eq!(retired.json()["status"], "success");
    assert_eq!(retired.json()["output"], 1);
    wait_drained(&server).await;
    let counters = metrics(&server).await;
    for name in [
        "function_success_total",
        "function_error_total",
        "function_cold_start_total",
        "function_warm_start_total",
    ] {
        assert_eq!(
            value(&counters, name, "fence"),
            0.0,
            "{name} must not attribute the old generation's late completion"
        );
    }

    let replacement = invoke(&server, "fence", Some(5000)).await;
    assert_eq!(replacement.status, 200, "{}", replacement.text());
    assert_eq!(replacement.json()["status"], "success");
    wait_drained(&server).await;
    assert_eq!(upstream.request_count(), 2);
    let counters = metrics(&server).await;
    assert_eq!(value(&counters, "function_success_total", "fence"), 1.0);
    assert_eq!(value(&counters, "function_warm_start_total", "fence"), 1.0);
    assert_eq!(value(&counters, "function_error_total", "fence"), 0.0);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[cfg(feature = "offload")]
#[tokio::test]
async fn re_registration_fences_a_late_offload_failure() {
    let retired = re_registration_fences_a_late_offload(503, b"saturated").await;
    assert_eq!(retired.status, 503, "{}", retired.text());
    assert_eq!(retired.json()["error"]["code"], "OFFLOAD_FAILED");
}

#[cfg(feature = "offload")]
#[tokio::test]
async fn re_registration_fences_a_late_offload_success() {
    let retired = re_registration_fences_a_late_offload(
        200,
        br#"{"executionId":"retired-peer","status":"success","output":"old result"}"#,
    )
    .await;
    assert_eq!(retired.status, 200, "{}", retired.text());
    assert_eq!(retired.json()["output"], "old result");
}

#[cfg(feature = "offload")]
async fn re_registration_fences_a_late_offload(peer_status: u16, peer_body: &[u8]) -> HttpResponse {
    let (release, gate) = watch::channel(false);
    let peer = FakeUpstream::start(FakeUpstreamConfig {
        status: peer_status,
        body: peer_body.to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..direct_default()
    })
    .await;
    let address = server.api_addr;
    let register = |policy| {
        let payload = json!({
            "name": "fence", "image": "unused", "executionMode": "LOCAL",
            "timeoutMs": 5000, "maxRetries": 0, "offload": policy
        });
        async move {
            request(
                address,
                "POST",
                "/v1/functions",
                &json_headers(),
                &serde_json::to_vec(&payload).unwrap(),
            )
            .await
        }
    };
    assert_eq!(
        register(json!({"enabled": true, "mode": "ALWAYS", "targetUrl": peer.url()}))
            .await
            .status,
        201,
    );
    let old = tokio::spawn(async move {
        request(
            address,
            "POST",
            "/v1/functions/fence:invoke",
            &json_headers(),
            br#"{"input":"old"}"#,
        )
        .await
    });
    assert!(peer.wait_for_requests(1, Duration::from_secs(3)).await);
    let attempts = sample_key(
        "nanofaas_offload_total",
        &[("function", "fence"), ("trigger", "eager")],
    );
    let failures = sample_key("nanofaas_offload_failure_total", &[("function", "fence")]);
    let old_counters = metrics(&server).await;
    assert_eq!(old_counters.get(&attempts), Some(&1.0));
    assert!(!old_counters.contains_key(&failures));
    let removed = request(server.api_addr, "DELETE", "/v1/functions/fence", &[], &[]).await;
    assert_eq!(removed.status, 204, "{}", removed.text());
    assert_eq!(register(serde_json::Value::Null).await.status, 201);

    assert!(
        !old.is_finished(),
        "retirement must leave the peer exchange open"
    );
    release.send(true).unwrap();
    let retired = old.await.unwrap();
    wait_drained(&server).await;
    let replacement = metrics(&server).await;
    assert!(!replacement.contains_key(&attempts));
    assert!(!replacement.contains_key(&failures));
    assert_eq!(value(&replacement, "function_error_total", "fence"), 0.0);
    assert_eq!(value(&replacement, "function_success_total", "fence"), 0.0);

    let response = invoke(&server, "fence", Some(5000)).await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(response.json()["output"], 1);
    wait_drained(&server).await;
    let replacement = metrics(&server).await;
    assert_eq!(value(&replacement, "function_success_total", "fence"), 1.0);
    assert_eq!(value(&replacement, "function_error_total", "fence"), 0.0);
    assert_eq!(peer.request_count(), 1);

    server.shutdown().await;
    peer.shutdown().await;
    retired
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
