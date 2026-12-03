//! Real local HTTP coverage for the original function timer families, the
//! profile filter and terminal/attempt event placement. Component-level
//! primitive oracle checks live in `src/timer.rs`.

mod common;

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
use common::retry_default;
use common::{FakeUpstream, FakeUpstreamConfig, TestServer, direct_default, request};
use nanofaas_control_plane::Config;
use nanofaas_control_plane::config::MetricsProfile;
use serde_json::json;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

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
    if labels.is_empty() {
        return name.to_string();
    }
    format!(
        "{name}{{{}}}",
        labels
            .iter()
            .map(|(key, value)| format!("{key}=\"{value}\""))
            .collect::<Vec<_>>()
            .join(",")
    )
}

fn value(samples: &BTreeMap<String, f64>, name: &str, labels: &[(&str, &str)]) -> f64 {
    *samples
        .get(&sample_key(name, labels))
        .unwrap_or_else(|| panic!("missing {}", sample_key(name, labels)))
}

async fn metrics_text(server: &TestServer) -> String {
    let response = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(response.status, 200);
    response.text().to_string()
}

async fn register_local(
    server: &TestServer,
    name: &str,
    concurrency: i32,
    queue_size: i32,
    max_retries: i32,
) -> common::HttpResponse {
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

async fn register_external(
    server: &TestServer,
    name: &str,
    upstream: &FakeUpstream,
    concurrency: i32,
    queue_size: i32,
    max_retries: i32,
) -> common::HttpResponse {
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

async fn invoke(server: &TestServer, name: &str, timeout_ms: Option<u64>) -> common::HttpResponse {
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
async fn enqueue(server: &TestServer, name: &str) -> common::HttpResponse {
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

fn count_of_bucket_lines(text: &str, family: &str) -> usize {
    text.lines()
        .filter(|line| line.starts_with(&format!("{family}_bucket{{")))
        .count()
}

#[tokio::test]
async fn basic_profile_exports_latency_and_e2e_summaries_only() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Basic,
        ..direct_default()
    })
    .await;
    assert_eq!(
        register_local(&server, "basic-timer", 2, 8, 0).await.status,
        201
    );
    let response = invoke(&server, "basic-timer", None).await;
    assert_eq!(response.status, 200, "{}", response.text());
    wait_drained(&server).await;

    let text = metrics_text(&server).await;
    let metrics = samples(&text);
    assert_eq!(
        value(
            &metrics,
            "nanofaas_metrics_profile",
            &[("profile", "basic")]
        ),
        1.0
    );
    let labels = [("function", "basic-timer")];
    assert_eq!(
        value(&metrics, "function_latency_ms_seconds_count", &labels),
        1.0
    );
    assert!(value(&metrics, "function_latency_ms_seconds_sum", &labels) >= 0.0);
    assert!(value(&metrics, "function_latency_ms_seconds_max", &labels) >= 0.0);
    assert_eq!(
        value(&metrics, "function_e2e_latency_ms_seconds_count", &labels),
        1.0
    );
    assert!(
        value(&metrics, "function_e2e_latency_ms_seconds_sum", &labels) >= 0.0,
        "whole-millisecond truncation may make a LOCAL e2e sample zero"
    );

    for denied in [
        "function_init_duration_ms_seconds",
        "function_queue_wait_ms_seconds",
        "function_completion_latency_ms_seconds",
    ] {
        assert!(!text.contains(denied), "BASIC must not export {denied}");
    }
    assert!(
        !text.contains("function_latency_ms_seconds_bucket"),
        "BASIC keeps summaries, not histograms"
    );
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    assert_eq!(
        value(&metrics, "scheduler_switch_duration_seconds_count", &[]),
        0.0,
        "queue builds register the switch timer eagerly"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn advanced_and_soak_export_histograms_completion_series_and_profile_gauge() {
    for profile in [MetricsProfile::Advanced, MetricsProfile::Soak] {
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            headers: vec![
                ("Content-Type".to_string(), "application/json".to_string()),
                ("X-Cold-Start".to_string(), "true".to_string()),
                ("X-Init-Duration-Ms".to_string(), "42".to_string()),
            ],
            body: b"1".to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        let server = TestServer::start(Config {
            experimental_in_memory: true,
            metrics_profile: profile,
            ..direct_default()
        })
        .await;
        let name = match profile {
            MetricsProfile::Advanced => "advanced-timer",
            MetricsProfile::Soak => "soak-timer",
            MetricsProfile::Basic => unreachable!(),
        };
        assert_eq!(
            register_external(&server, name, &upstream, 2, 8, 0)
                .await
                .status,
            201
        );
        let response = invoke(&server, name, None).await;
        assert_eq!(response.status, 200, "{}", response.text());
        wait_drained(&server).await;

        let text = metrics_text(&server).await;
        let metrics = samples(&text);
        let profile_label = match profile {
            MetricsProfile::Advanced => "advanced",
            MetricsProfile::Soak => "soak",
            MetricsProfile::Basic => unreachable!(),
        };
        assert_eq!(
            value(
                &metrics,
                "nanofaas_metrics_profile",
                &[("profile", profile_label)]
            ),
            1.0
        );
        let labels = [("function", name)];
        assert_eq!(
            value(&metrics, "function_latency_ms_seconds_count", &labels),
            1.0
        );
        assert_eq!(
            value(&metrics, "function_e2e_latency_ms_seconds_count", &labels),
            1.0
        );
        assert_eq!(
            value(&metrics, "function_init_duration_ms_seconds_count", &labels),
            1.0
        );
        assert!(
            (value(&metrics, "function_init_duration_ms_seconds_sum", &labels) - 0.042).abs()
                < 1e-9
        );
        assert_eq!(
            value(&metrics, "function_queue_wait_ms_seconds_count", &labels),
            1.0,
            "a real direct attempt has a measurable enqueue-to-start interval"
        );

        assert_eq!(
            text.matches("# TYPE function_completion_latency_ms_seconds histogram")
                .count(),
            1,
            "completion metadata is emitted once per family, not per tag set"
        );
        assert_eq!(
            text.matches("# TYPE function_latency_ms_seconds histogram")
                .count(),
            1
        );
        for family in [
            "function_latency_ms_seconds",
            "function_e2e_latency_ms_seconds",
            "function_init_duration_ms_seconds",
            "function_queue_wait_ms_seconds",
        ] {
            assert_eq!(
                count_of_bucket_lines(&text, family),
                69,
                "{family} has 68 finite bounds plus +Inf"
            );
            assert!(
                text.contains(&format!(
                    "{family}_bucket{{function=\"{name}\",le=\"0.001\"}}"
                )),
                "{family} keeps the source-derived minimum label"
            );
            assert!(
                text.contains(&format!(
                    "{family}_bucket{{function=\"{name}\",le=\"30.0\"}}"
                )),
                "{family} keeps the source-derived maximum label"
            );
        }

        let completion = |outcome: &'static str, path: &'static str| {
            [("function", name), ("path", path), ("outcome", outcome)]
        };
        assert_eq!(
            value(
                &metrics,
                "function_completion_latency_ms_seconds_count",
                &completion("success", "sync")
            ),
            1.0
        );
        for (outcome, path) in [
            ("error", "sync"),
            ("timeout", "sync"),
            ("success", "async"),
            ("error", "async"),
            ("timeout", "async"),
        ] {
            assert_eq!(
                value(
                    &metrics,
                    "function_completion_latency_ms_seconds_count",
                    &completion(outcome, path)
                ),
                0.0,
                "{outcome}/{path} starts at zero"
            );
        }
        assert!(
            (value(
                &metrics,
                "function_completion_latency_ms_seconds_sum",
                &completion("success", "sync")
            ) - value(&metrics, "function_e2e_latency_ms_seconds_sum", &labels))
            .abs()
                < 1e-9,
            "the completion sample is the terminal e2e sample"
        );
        if profile == MetricsProfile::Soak {
            assert!(text.contains("invocation_execution_reservations"));
        } else {
            assert!(
                !text.contains("invocation_execution_reservations"),
                "the soak-only gauges stay SOAK-only"
            );
        }

        server.shutdown().await;
        upstream.shutdown().await;
    }
}

#[tokio::test]
async fn timer_family_metadata_is_emitted_once_for_multiple_functions() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
        ..direct_default()
    })
    .await;
    for name in ["meta-one", "meta-two"] {
        assert_eq!(register_local(&server, name, 2, 8, 0).await.status, 201);
        let response = invoke(&server, name, None).await;
        assert_eq!(response.status, 200, "{}", response.text());
    }
    wait_drained(&server).await;
    let text = metrics_text(&server).await;

    for family in [
        "function_latency_ms_seconds",
        "function_e2e_latency_ms_seconds",
        "function_init_duration_ms_seconds",
        "function_queue_wait_ms_seconds",
        "function_completion_latency_ms_seconds",
    ] {
        assert_eq!(
            text.matches(&format!("# TYPE {family} histogram")).count(),
            1,
            "{family} metadata must appear once globally"
        );
        assert_eq!(
            text.matches(&format!("# TYPE {family}_max gauge")).count(),
            1,
            "{family}_max metadata must appear once globally"
        );
    }
    assert_eq!(
        text.matches("# TYPE nanofaas_metrics_profile gauge")
            .count(),
        1
    );
    for name in ["meta-one", "meta-two"] {
        assert_eq!(
            value(
                &samples(&text),
                "function_latency_ms_seconds_count",
                &[("function", name)]
            ),
            1.0
        );
    }

    server.shutdown().await;
}

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn callback_before_dispatch_records_terminal_timer_without_attempt_timers() {
    let (release, gate) = tokio::sync::watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"1".to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
        ..retry_default()
    })
    .await;
    assert_eq!(
        register_external(&server, "callback-timer", &upstream, 1, 8, 0)
            .await
            .status,
        201
    );

    let first = enqueue(&server, "callback-timer").await;
    assert_eq!(first.status, 202, "{}", first.text());
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let second = enqueue(&server, "callback-timer").await;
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

    let before = samples(&metrics_text(&server).await);
    let labels = [("function", "callback-timer")];
    assert_eq!(
        value(&before, "function_e2e_latency_ms_seconds_count", &labels),
        1.0,
        "the callback settles one terminal"
    );
    assert_eq!(
        value(&before, "function_latency_ms_seconds_count", &labels),
        0.0,
        "callback-before-dispatch is NOT_MEASURABLE"
    );
    assert_eq!(
        value(&before, "function_queue_wait_ms_seconds_count", &labels),
        0.0
    );
    let completion = [
        ("function", "callback-timer"),
        ("path", "async"),
        ("outcome", "success"),
    ];
    assert_eq!(
        value(
            &before,
            "function_completion_latency_ms_seconds_count",
            &completion
        ),
        1.0
    );

    let _ = release.send(true);
    wait_drained(&server).await;
    let after = samples(&metrics_text(&server).await);
    assert_eq!(
        value(&after, "function_latency_ms_seconds_count", &labels),
        1.0,
        "only the real physical attempt sampled latency"
    );
    assert_eq!(
        value(&after, "function_e2e_latency_ms_seconds_count", &labels),
        2.0
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn retry_records_only_the_final_attempt_latency() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"failure".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
        retry_initial_backoff: Duration::from_millis(10),
        retry_max_backoff: Duration::from_millis(10),
        ..retry_capable_config()
    })
    .await;
    assert_eq!(
        register_external(&server, "retry-timer", &upstream, 2, 8, 1)
            .await
            .status,
        201
    );
    let response = invoke(&server, "retry-timer", Some(2_000)).await;
    assert_ne!(response.status, 200);
    wait_drained(&server).await;

    let metrics = samples(&metrics_text(&server).await);
    let labels = [("function", "retry-timer")];
    assert_eq!(
        value(&metrics, "function_latency_ms_seconds_count", &labels),
        1.0,
        "only the final observed attempt contributes latency"
    );
    assert_eq!(
        value(&metrics, "function_queue_wait_ms_seconds_count", &labels),
        1.0,
        "only the final attempt contributes queue wait"
    );
    assert_eq!(
        value(&metrics, "function_e2e_latency_ms_seconds_count", &labels),
        1.0
    );
    let completion = [
        ("function", "retry-timer"),
        ("path", "sync"),
        ("outcome", "error"),
    ];
    assert_eq!(
        value(
            &metrics,
            "function_completion_latency_ms_seconds_count",
            &completion
        ),
        1.0
    );
    assert_eq!(value(&metrics, "function_dispatch_total", &labels), 2.0);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn queue_expiry_records_terminal_timers_without_active_attempt_timers() {
    use nanofaas_control_plane::config::{AdmissionProfile, SyncQueueConfig};

    let (release, gate) = tokio::sync::watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: b"1".to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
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
        register_external(&server, "expire-timer", &upstream, 1, 8, 0)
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
            "/v1/functions/expire-timer:invoke",
            &headers,
            br#"{"input":"held"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let expired = invoke(&server, "expire-timer", Some(5_000)).await;
    assert_ne!(expired.status, 200);

    let metrics = samples(&metrics_text(&server).await);
    let labels = [("function", "expire-timer")];
    assert_eq!(
        value(&metrics, "function_latency_ms_seconds_count", &labels),
        0.0,
        "the queued attempt never started"
    );
    assert_eq!(
        value(&metrics, "function_queue_wait_ms_seconds_count", &labels),
        0.0
    );
    assert_eq!(
        value(&metrics, "function_e2e_latency_ms_seconds_count", &labels),
        1.0,
        "the passive queue terminal still records e2e"
    );
    let completion = [
        ("function", "expire-timer"),
        ("path", "sync"),
        ("outcome", "timeout"),
    ];
    assert_eq!(
        value(
            &metrics,
            "function_completion_latency_ms_seconds_count",
            &completion
        ),
        1.0,
        "QUEUE_TIMEOUT classifies as timeout"
    );

    let _ = release.send(true);
    let _ = held.await;
    wait_drained(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}
