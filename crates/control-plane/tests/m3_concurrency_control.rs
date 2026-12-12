//! Real local coverage for the optional concurrency-control module. Component
//! formula oracles live in `src/modules/concurrency_control/concurrency_control.rs`; these tests use the
//! actual registry, capacity authority, timers and queue engine.
#![cfg(feature = "concurrency-control")]

mod common;

#[cfg(feature = "async-queue")]
use common::retry_default;
use common::{FakeUpstream, FakeUpstreamConfig, TestServer, direct_default, request};
use nanofaas_control_plane::Config;
use nanofaas_control_plane::config::{AdmissionProfile, MetricsProfile};
use serde_json::{Value, json};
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
    format!(
        "{name}{{{}}}",
        labels
            .iter()
            .map(|(key, value)| format!("{key}=\"{value}\""))
            .collect::<Vec<_>>()
            .join(",")
    )
}

fn metric(samples: &BTreeMap<String, f64>, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    samples.get(&sample_key(name, labels)).copied()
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

async fn wait_for_metrics(
    server: &TestServer,
    mut predicate: impl FnMut(&BTreeMap<String, f64>) -> bool,
    label: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let metrics = samples(&metrics_text(server).await);
        if predicate(&metrics) {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {label}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn register_control(
    server: &TestServer,
    name: &str,
    execution_mode: &str,
    endpoint_url: Option<&str>,
    concurrency: i32,
    queue_size: i32,
    control: Value,
) -> common::HttpResponse {
    let mut body = json!({
        "name": name,
        "image": "img:latest",
        "executionMode": execution_mode,
        "concurrency": concurrency,
        "queueSize": queue_size,
        "maxRetries": 0,
        "scalingConfig": {
            "concurrencyControl": control
        }
    });
    if let Some(endpoint_url) = endpoint_url {
        body["endpointUrl"] = json!(endpoint_url);
    }
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&body).unwrap(),
    )
    .await
}

fn fixed_control() -> Value {
    json!({"mode": "FIXED"})
}

fn static_control() -> Value {
    json!({"mode": "STATIC_PER_POD", "targetInFlightPerPod": 3})
}

fn adaptive_control() -> Value {
    json!({
        "mode": "ADAPTIVE_PER_POD",
        "targetInFlightPerPod": 2,
        "minTargetInFlightPerPod": 1,
        "maxTargetInFlightPerPod": 8,
        "upscaleCooldownMs": 0,
        "downscaleCooldownMs": 0,
        "highLoadThreshold": 0.5,
        "lowLoadThreshold": 0.15
    })
}

fn budgeted_control() -> Value {
    json!({
        "mode": "BUDGETED",
        "minTargetInFlightPerPod": 1,
        "targetLatencyMs": 100,
        "weight": 1.0
    })
}

fn sojourn_control() -> Value {
    json!({
        "mode": "SOJOURN",
        "minTargetInFlightPerPod": 1,
        "targetLatencyMs": 50
    })
}

#[tokio::test]
async fn advanced_metrics_cover_all_five_modes_and_are_lazy() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
        concurrency_control_poll_interval_ms: 250,
        ..direct_default()
    })
    .await;

    for (name, control) in [
        ("fixed", fixed_control()),
        ("implicit-fixed", json!({})),
        ("static", static_control()),
        ("adaptive", adaptive_control()),
        ("budgeted", budgeted_control()),
        ("sojourn", sojourn_control()),
    ] {
        assert_eq!(
            register_control(&server, name, "LOCAL", None, 8, 100, control)
                .await
                .status,
            201
        );
    }

    let before = samples(&metrics_text(&server).await);
    assert!(
        metric(
            &before,
            "function_target_inflight_per_pod",
            &[("function", "fixed")]
        )
        .is_none(),
        "the first decision must wait for one full poll interval"
    );

    wait_for_metrics(
        &server,
        |metrics| {
            [
                "fixed",
                "implicit-fixed",
                "static",
                "adaptive",
                "budgeted",
                "sojourn",
            ]
            .iter()
            .all(|name| {
                metric(
                    metrics,
                    "function_target_inflight_per_pod",
                    &[("function", name)],
                )
                .is_some()
            })
        },
        "all controller decisions, including the omitted mode",
    )
    .await;

    let metrics = samples(&metrics_text(&server).await);
    let expected = [
        ("fixed", "FIXED", 0.0),
        ("implicit-fixed", "FIXED", 0.0),
        ("static", "STATIC_PER_POD", 3.0),
        ("adaptive", "ADAPTIVE_PER_POD", 2.0),
        ("budgeted", "BUDGETED", 1.0),
        ("sojourn", "SOJOURN", 1.0),
    ];
    for (name, mode, target) in expected {
        assert_eq!(
            metric(
                &metrics,
                "function_target_inflight_per_pod",
                &[("function", name)]
            ),
            Some(target),
            "{name}"
        );
        for label in [
            "FIXED",
            "STATIC_PER_POD",
            "ADAPTIVE_PER_POD",
            "BUDGETED",
            "SOJOURN",
        ] {
            assert_eq!(
                metric(
                    &metrics,
                    "function_concurrency_controller_mode",
                    &[("function", name), ("mode", label)]
                ),
                Some(if label == mode { 1.0 } else { 0.0 }),
                "{name}/{label}"
            );
        }
    }
    assert_eq!(
        metric(
            &metrics,
            "function_effective_concurrency",
            &[("function", "implicit-fixed")],
        ),
        Some(8.0)
    );

    server.shutdown().await;
}

#[tokio::test]
async fn basic_profile_never_exports_controller_decision_gauges() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Basic,
        concurrency_control_poll_interval_ms: 10,
        ..direct_default()
    })
    .await;
    assert_eq!(
        register_control(
            &server,
            "basic-controller",
            "LOCAL",
            None,
            8,
            100,
            adaptive_control()
        )
        .await
        .status,
        201
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    let text = metrics_text(&server).await;
    assert!(!text.contains("function_target_inflight_per_pod"));
    assert!(!text.contains("function_concurrency_controller_mode"));
    server.shutdown().await;
}

#[tokio::test]
async fn raising_the_configured_ceiling_dispatches_already_queued_work() {
    let profiles = [
        #[cfg(feature = "async-queue")]
        AdmissionProfile::FunctionQueue,
        #[cfg(feature = "sync-queue")]
        AdmissionProfile::SyncQueue,
    ];
    for profile in profiles {
        let (release, gate) = tokio::sync::watch::channel(false);
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            release: Some(gate),
            body: b"1".to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        let server = TestServer::start(Config {
            experimental_in_memory: true,
            metrics_profile: MetricsProfile::Advanced,
            concurrency_control_poll_interval_ms: 10,
            admission_profile: profile,
            #[cfg(feature = "sync-queue")]
            sync_queue: nanofaas_control_plane::config::SyncQueueConfig {
                admission_enabled: false,
                max_queue_wait_nanos: 4_000_000_000,
                ..Default::default()
            },
            ..Config::default()
        })
        .await;
        assert_eq!(
            register_control(
                &server,
                "capped",
                "EXTERNAL",
                Some(&upstream.url()),
                2,
                8,
                json!({"mode": "STATIC_PER_POD", "targetInFlightPerPod": 4}),
            )
            .await
            .status,
            201
        );
        let decision_is = |metrics: &BTreeMap<String, f64>, effective| {
            metric(
                metrics,
                "function_effective_concurrency",
                &[("function", "capped")],
            ) == Some(effective)
                && metric(
                    metrics,
                    "function_concurrency_controller_mode",
                    &[("function", "capped"), ("mode", "STATIC_PER_POD")],
                ) == Some(1.0)
        };
        wait_for_metrics(
            &server,
            |metrics| decision_is(metrics, 2.0),
            "initial decision",
        )
        .await;

        let addr = server.api_addr;
        let invoke = move || {
            tokio::spawn(async move {
                request(
                    addr,
                    "POST",
                    "/v1/functions/capped:invoke",
                    &[
                        ("Content-Type".into(), "application/json".into()),
                        ("X-Timeout-Ms".into(), "5000".into()),
                    ],
                    br#"{"input":1}"#,
                )
                .await
            })
        };
        let wait_for_pending = || async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while server.state.queue_snapshot().pending != 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("one invocation must remain pending at the current ceiling");
        };
        let mut callers = vec![invoke(), invoke()];
        assert!(upstream.wait_for_requests(2, Duration::from_secs(2)).await);
        callers.push(invoke());
        wait_for_pending().await;
        assert_eq!(upstream.request_count(), 2);

        let patched = request(
            addr,
            "PATCH",
            "/v1/functions/capped",
            &json_headers(),
            br#"{"concurrency":8}"#,
        )
        .await;
        assert_eq!(patched.status, 200, "{}", patched.text());
        wait_for_metrics(
            &server,
            |metrics| decision_is(metrics, 4.0),
            "raised decision ceiling",
        )
        .await;
        assert!(upstream.wait_for_requests(3, Duration::from_secs(2)).await);
        callers.push(invoke());
        assert!(upstream.wait_for_requests(4, Duration::from_secs(2)).await);
        callers.push(invoke());
        wait_for_pending().await;
        assert_eq!(upstream.request_count(), 4);
        let owners = server.state.invocation_snapshot();
        assert_eq!(owners.concurrency_by_generation.values().sum::<usize>(), 4);
        assert!(callers.iter().all(|caller| !caller.is_finished()));
        release.send(true).unwrap();
        for caller in callers {
            let response = caller.await.unwrap();
            assert_eq!(response.status, 200, "{}", response.text());
        }
        assert_eq!(upstream.request_count(), 5);

        let removed = request(addr, "DELETE", "/v1/functions/capped", &[], &[]).await;
        assert_eq!(removed.status, 204, "{}", removed.text());
        let metrics = samples(&metrics_text(&server).await);
        assert!(
            metric(
                &metrics,
                "function_target_inflight_per_pod",
                &[("function", "capped")]
            )
            .is_none()
        );
        assert!(!metrics.keys().any(|key| {
            key.starts_with("function_concurrency_controller_mode{function=\"capped\",")
        }));
        server.shutdown().await;
        upstream.shutdown().await;
    }
}

#[tokio::test]
async fn real_timer_growth_reaches_adaptive_target_three() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        body: b"1".to_vec(),
        delay_ms: 20,
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
        concurrency_control_poll_interval_ms: 10,
        ..direct_default()
    })
    .await;
    assert_eq!(
        register_control(
            &server,
            "adaptive-real",
            "EXTERNAL",
            Some(&upstream.url()),
            8,
            100,
            adaptive_control()
        )
        .await
        .status,
        201
    );

    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/adaptive-real:invoke",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.text());

    wait_for_metrics(
        &server,
        |metrics| {
            metric(
                metrics,
                "function_target_inflight_per_pod",
                &[("function", "adaptive-real")],
            ) == Some(3.0)
                && metric(
                    metrics,
                    "function_effective_concurrency",
                    &[("function", "adaptive-real")],
                ) == Some(3.0)
        },
        "real adaptive timer growth",
    )
    .await;
    let metrics = samples(&metrics_text(&server).await);
    assert_eq!(
        metric(
            &metrics,
            "function_latency_ms_seconds_count",
            &[("function", "adaptive-real")]
        ),
        Some(1.0)
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

#[cfg(feature = "async-queue")]
#[tokio::test]
async fn real_queue_pressure_raises_sojourn_limit_without_completions() {
    let (release, release_rx) = tokio::sync::watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        body: b"1".to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
        concurrency_control_poll_interval_ms: 10,
        ..retry_default()
    })
    .await;
    assert_eq!(
        register_control(
            &server,
            "sojourn-pressure",
            "EXTERNAL",
            Some(&upstream.url()),
            8,
            4,
            sojourn_control()
        )
        .await
        .status,
        201
    );

    // Let the first SOJOURN decision establish the floor before any work is
    // admitted. Without this ordering, the configured ceiling lets all four
    // calls dispatch and no queue pressure exists.
    wait_for_metrics(
        &server,
        |metrics| {
            metric(
                metrics,
                "function_target_inflight_per_pod",
                &[("function", "sojourn-pressure")],
            ) == Some(1.0)
        },
        "first SOJOURN floor",
    )
    .await;

    for _ in 0..4 {
        let response = request(
            server.api_addr,
            "POST",
            "/v1/functions/sojourn-pressure:enqueue",
            &json_headers(),
            br#"{"input":1}"#,
        )
        .await;
        assert!(
            response.status == 202 || response.status == 200,
            "{}",
            response.text()
        );
    }

    // One transport is held by the fake upstream release gate; the remaining
    // engine reservations are the real queue pressure. The limit must rise
    // without any completion sample.
    wait_for_metrics(
        &server,
        |metrics| {
            metric(
                metrics,
                "function_target_inflight_per_pod",
                &[("function", "sojourn-pressure")],
            ) == Some(2.0)
        },
        "SOJOURN queue pressure limit",
    )
    .await;
    let metrics = samples(&metrics_text(&server).await);
    assert_eq!(
        metric(
            &metrics,
            "function_effective_concurrency",
            &[("function", "sojourn-pressure")],
        ),
        Some(2.0)
    );
    assert_eq!(
        metric(
            &metrics,
            "function_latency_ms_seconds_count",
            &[("function", "sojourn-pressure")],
        ),
        Some(0.0),
        "pressure must be observed without a completion"
    );

    let _ = release.send(true);
    server.shutdown().await;
    upstream.shutdown().await;
}
