use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use nanofaas_control_plane::config::{AdmissionProfile, MetricsProfile};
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

fn value(samples: &BTreeMap<String, f64>, name: &str, labels: &[(&str, &str)]) -> f64 {
    *samples
        .get(&sample_key(name, labels))
        .unwrap_or_else(|| panic!("missing {}", sample_key(name, labels)))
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

async fn register(server: &TestServer, body: serde_json::Value) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&body).unwrap(),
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
    register(
        server,
        json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(),
            "concurrency": concurrency,
            "queueSize": queue_size,
            "maxRetries": 0
        }),
    )
    .await
}

async fn register_local(
    server: &TestServer,
    name: &str,
    concurrency: i32,
    queue_size: i32,
) -> HttpResponse {
    register(
        server,
        json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "ECHO",
            "concurrency": concurrency,
            "queueSize": queue_size,
            "maxRetries": 0
        }),
    )
    .await
}

async fn enqueue(server: &TestServer, name: &str, key: Option<&str>, body: &[u8]) -> HttpResponse {
    let mut headers = json_headers();
    if let Some(key) = key {
        headers.push(("Idempotency-Key".to_string(), key.to_string()));
    }
    request(
        server.api_addr,
        "POST",
        &format!("/v1/functions/{name}:enqueue"),
        &headers,
        body,
    )
    .await
}

async fn invoke(
    server: &TestServer,
    name: &str,
    key: Option<&str>,
    timeout_ms: Option<u64>,
    body: &[u8],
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
        body,
    )
    .await
}

async fn callback(server: &TestServer, id: &str, attempt: i32, body: &[u8]) {
    let mut headers = json_headers();
    headers.push(("X-Dispatch-Attempt".to_string(), attempt.to_string()));
    let response = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &headers,
        body,
    )
    .await;
    assert_eq!(response.status, 204, "{}", response.text());
}

async fn wait_until(limit: Duration, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    loop {
        if predicate() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "condition did not settle in time"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_drained(server: &TestServer) {
    wait_until(Duration::from_secs(5), || {
        let snapshot = server.state.invocation_snapshot();
        let queue = server.state.queue_snapshot();
        snapshot.live == 0
            && snapshot.input_bytes_global == 0
            && snapshot.concurrency_by_generation.is_empty()
            && queue.pending == 0
            && queue.claimed == 0
            && queue.submitting == 0
    })
    .await;
}

fn assert_counters_zero(metrics: &BTreeMap<String, f64>, function: &str) {
    for name in [
        "function_admitted_total",
        "function_refused_total",
        "function_replayed_total",
    ] {
        for path in ["sync", "async"] {
            assert_eq!(
                value(metrics, name, &[("function", function), ("path", path)]),
                0.0,
                "{name}{{path={path}}} must start at zero"
            );
        }
    }
}

async fn assert_gauges(profile: MetricsProfile) {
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
        metrics_profile: profile,
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 1, 2)
            .await
            .status,
        201
    );

    let initial = metrics(&server).await;
    assert_eq!(
        value(&initial, "function_queue_depth", &[("function", "work")]),
        0.0
    );
    assert_eq!(
        value(&initial, "function_inFlight", &[("function", "work")]),
        0.0
    );
    assert_eq!(
        value(
            &initial,
            "function_dispatchable_backlog",
            &[("function", "work")]
        ),
        0.0
    );
    if profile == MetricsProfile::Soak {
        assert_eq!(
            value(
                &initial,
                "function_effective_concurrency",
                &[("function", "work")]
            ),
            1.0
        );
    } else {
        assert!(
            !initial
                .keys()
                .any(|key| key.starts_with("function_effective_concurrency{"))
        );
    }
    for total in ["pending", "claimed", "submitting", "delayed"] {
        assert_eq!(
            initial.contains_key(&format!("scheduler_{total}")),
            profile != MetricsProfile::Basic,
            "{profile:?}: scheduler_{total}"
        );
    }
    assert_eq!(
        value(
            &initial,
            "scheduler_active",
            &[("strategy", "per-function")]
        ),
        1.0
    );
    assert_counters_zero(&initial, "work");

    assert_eq!(
        enqueue(&server, "work", None, br#"{"input":"first"}"#)
            .await
            .status,
        202
    );
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    assert_eq!(
        enqueue(&server, "work", None, br#"{"input":"waiting"}"#)
            .await
            .status,
        202
    );
    let held = metrics(&server).await;
    assert_eq!(
        value(&held, "function_queue_depth", &[("function", "work")]),
        1.0
    );
    assert_eq!(
        value(&held, "function_inFlight", &[("function", "work")]),
        1.0
    );
    assert_eq!(
        value(
            &held,
            "function_dispatchable_backlog",
            &[("function", "work")]
        ),
        0.0
    );
    assert_eq!(
        value(
            &held,
            "function_admitted_total",
            &[("function", "work"), ("path", "async")]
        ),
        2.0
    );

    let patch = request(
        server.api_addr,
        "PATCH",
        "/v1/functions/work",
        &json_headers(),
        br#"{"concurrency":2}"#,
    )
    .await;
    assert_eq!(patch.status, 200, "{}", patch.text());
    assert!(upstream.wait_for_requests(2, Duration::from_secs(3)).await);
    let active = metrics(&server).await;
    assert_eq!(
        value(&active, "function_queue_depth", &[("function", "work")]),
        0.0
    );
    assert_eq!(
        value(&active, "function_inFlight", &[("function", "work")]),
        2.0
    );
    if profile == MetricsProfile::Soak {
        assert_eq!(
            value(
                &active,
                "function_effective_concurrency",
                &[("function", "work")]
            ),
            2.0
        );
    }

    let deleted = request(server.api_addr, "DELETE", "/v1/functions/work", &[], &[]).await;
    assert_eq!(deleted.status, 204, "{}", deleted.text());
    let after_delete = metrics(&server).await;
    assert!(
        !after_delete
            .keys()
            .any(|key| key.contains("function=\"work\"")),
        "physical HTTP ownership alone must not preserve a deleted function's gauge"
    );

    assert_eq!(
        register_external(&server, "work", &upstream, 3, 2)
            .await
            .status,
        201
    );
    let replacement = metrics(&server).await;
    assert_eq!(
        value(
            &replacement,
            "function_queue_depth",
            &[("function", "work")]
        ),
        0.0
    );
    assert_eq!(
        value(&replacement, "function_inFlight", &[("function", "work")]),
        0.0
    );
    assert_counters_zero(&replacement, "work");
    if profile == MetricsProfile::Soak {
        assert_eq!(
            value(
                &replacement,
                "function_effective_concurrency",
                &[("function", "work")]
            ),
            3.0
        );
    }

    let _ = release.send(true);
    wait_drained(&server).await;
    let after = metrics(&server).await;
    assert_eq!(
        value(&after, "function_queue_depth", &[("function", "work")]),
        0.0
    );
    assert_eq!(
        value(&after, "function_inFlight", &[("function", "work")]),
        0.0
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn basic_queue_gauges_and_counters_are_exported_without_effective_concurrency() {
    assert_gauges(MetricsProfile::Basic).await;
}

#[tokio::test]
async fn soak_queue_gauges_include_effective_concurrency() {
    assert_gauges(MetricsProfile::Soak).await;
}

#[tokio::test]
async fn async_path_counters_count_fresh_live_settled_and_full_refusals() {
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
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 1, 1)
            .await
            .status,
        201
    );
    assert_counters_zero(&metrics(&server).await, "work");

    let first = enqueue(&server, "work", Some("replay"), br#"{"input":"first"}"#).await;
    assert_eq!(first.status, 202, "{}", first.text());
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = first.json()["executionId"].as_str().unwrap().to_string();

    let live = enqueue(&server, "work", Some("replay"), br#"{"input":"different"}"#).await;
    assert_eq!(live.status, 202, "{}", live.text());
    assert_eq!(live.json()["executionId"], id);

    assert_eq!(
        enqueue(&server, "work", None, br#"{"input":"pending"}"#)
            .await
            .status,
        202
    );
    let full = enqueue(&server, "work", None, br#"{"input":"full"}"#).await;
    assert_eq!(full.status, 429, "{}", full.text());

    let held = metrics(&server).await;
    assert_eq!(
        value(
            &held,
            "function_admitted_total",
            &[("function", "work"), ("path", "async")]
        ),
        2.0
    );
    assert_eq!(
        value(
            &held,
            "function_refused_total",
            &[("function", "work"), ("path", "async")]
        ),
        1.0
    );
    assert_eq!(
        value(
            &held,
            "function_replayed_total",
            &[("function", "work"), ("path", "async")]
        ),
        1.0
    );

    callback(&server, &id, 1, br#"{"success":true,"output":"chosen"}"#).await;
    let settled = enqueue(&server, "work", Some("replay"), br#"{"input":"again"}"#).await;
    assert_eq!(settled.status, 202, "{}", settled.text());
    assert_eq!(settled.json()["executionId"], id);
    assert_eq!(
        value(
            &metrics(&server).await,
            "function_replayed_total",
            &[("function", "work"), ("path", "async")]
        ),
        2.0
    );
    assert_eq!(
        value(
            &metrics(&server).await,
            "function_admitted_total",
            &[("function", "work"), ("path", "sync")]
        ),
        0.0
    );

    let _ = release.send(true);
    wait_drained(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn gone_replay_is_counted_as_an_async_replay_without_a_new_admission() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        outcome_bytes: 1,
        ..Config::default()
    })
    .await;
    assert_eq!(register_local(&server, "gone", 1, 1).await.status, 201);
    let first = enqueue(&server, "gone", Some("k1"), br#"{"input":7}"#).await;
    assert_eq!(first.status, 202, "{}", first.text());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let replay = enqueue(&server, "gone", Some("k1"), br#"{"input":999}"#).await;
        if replay.status == 410 {
            break;
        }
        assert_eq!(replay.status, 202, "{}", replay.text());
        assert!(
            Instant::now() < deadline,
            "the keyed execution never became gone"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let observed = metrics(&server).await;
    assert_eq!(
        value(
            &observed,
            "function_admitted_total",
            &[("function", "gone"), ("path", "async")]
        ),
        1.0
    );
    assert_eq!(
        value(
            &observed,
            "function_refused_total",
            &[("function", "gone"), ("path", "async")]
        ),
        0.0
    );
    assert!(
        value(
            &observed,
            "function_replayed_total",
            &[("function", "gone"), ("path", "async")]
        ) >= 1.0
    );
    wait_drained(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn sync_path_counts_admission_replay_quota_refusal_and_early_full() {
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
        waiters_per_function: 1,
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "syncwork", &upstream, 1, 1)
            .await
            .status,
        201
    );
    let address = server.api_addr;
    let first = tokio::spawn(async move {
        request(
            address,
            "POST",
            "/v1/functions/syncwork:invoke",
            &{
                let mut headers = json_headers();
                headers.push(("Idempotency-Key".to_string(), "w".to_string()));
                headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
                headers
            },
            br#"{"input":"held"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_string();

    // Live replay: counted before the waiter reservation, which is refused by
    // waiters_per_function=1 while the first caller is waiting.
    let replay = request(
        server.api_addr,
        "POST",
        "/v1/functions/syncwork:invoke",
        &{
            let mut headers = json_headers();
            headers.push(("Idempotency-Key".to_string(), "w".to_string()));
            headers
        },
        br#"{"input":"replay"}"#,
    )
    .await;
    assert_eq!(replay.status, 429, "{}", replay.text());
    let replay_metrics = metrics(&server).await;
    assert_eq!(
        value(
            &replay_metrics,
            "function_replayed_total",
            &[("function", "syncwork"), ("path", "sync")]
        ),
        1.0
    );
    assert_eq!(
        value(
            &replay_metrics,
            "function_admitted_total",
            &[("function", "syncwork"), ("path", "sync")]
        ),
        1.0
    );

    assert_eq!(
        enqueue(&server, "syncwork", None, br#"{"input":"pending"}"#)
            .await
            .status,
        202
    );
    let early_full = invoke(&server, "syncwork", None, None, br#"{"input":"full"}"#).await;
    assert_eq!(early_full.status, 429, "{}", early_full.text());
    let full_metrics = metrics(&server).await;
    assert_eq!(
        value(
            &full_metrics,
            "function_refused_total",
            &[("function", "syncwork"), ("path", "sync")]
        ),
        1.0
    );

    callback(&server, &id, 1, br#"{"success":true,"output":"done"}"#).await;
    let answer = tokio::time::timeout(Duration::from_secs(3), first)
        .await
        .expect("the first sync caller must wake")
        .unwrap();
    assert_eq!(answer.status, 200, "{}", answer.text());

    let _ = release.send(true);
    wait_drained(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn direct_profile_refuses_fresh_async_and_counts_direct_sync_admission_before_capacity() {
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
        admission_profile: AdmissionProfile::Direct,
        async_enabled: true,
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "direct", &upstream, 1, 1)
            .await
            .status,
        201
    );

    let refused = enqueue(&server, "direct", None, br#"{"input":1}"#).await;
    assert_eq!(refused.status, 429, "{}", refused.text());
    let observed = metrics(&server).await;
    assert_eq!(
        value(
            &observed,
            "function_refused_total",
            &[("function", "direct"), ("path", "async")]
        ),
        1.0
    );
    assert_eq!(
        value(
            &observed,
            "function_admitted_total",
            &[("function", "direct"), ("path", "async")]
        ),
        0.0
    );

    let address = server.api_addr;
    let first = tokio::spawn(async move {
        request(
            address,
            "POST",
            "/v1/functions/direct:invoke",
            &json_headers(),
            br#"{"input":"held"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_string();
    let second = invoke(&server, "direct", None, None, br#"{"input":"second"}"#).await;
    assert_eq!(second.status, 429, "{}", second.text());
    let admitted = metrics(&server).await;
    assert_eq!(
        value(
            &admitted,
            "function_admitted_total",
            &[("function", "direct"), ("path", "sync")]
        ),
        2.0
    );
    assert_eq!(
        value(
            &admitted,
            "function_refused_total",
            &[("function", "direct"), ("path", "sync")]
        ),
        0.0
    );

    callback(&server, &id, 1, br#"{"success":true,"output":"done"}"#).await;
    let answer = tokio::time::timeout(Duration::from_secs(3), first)
        .await
        .expect("the first direct caller must wake")
        .unwrap();
    assert_eq!(answer.status, 200, "{}", answer.text());
    let _ = release.send(true);
    wait_drained(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn caller_timeout_counts_sync_admission_without_refusal() {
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
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "timeout", &upstream, 1, 1)
            .await
            .status,
        201
    );
    let answer = invoke(&server, "timeout", None, Some(50), br#"{"input":1}"#).await;
    assert_eq!(answer.status, 408, "{}", answer.text());
    let observed = metrics(&server).await;
    assert_eq!(
        value(
            &observed,
            "function_admitted_total",
            &[("function", "timeout"), ("path", "sync")]
        ),
        1.0
    );
    assert_eq!(
        value(
            &observed,
            "function_refused_total",
            &[("function", "timeout"), ("path", "sync")]
        ),
        0.0
    );
    let _ = release.send(true);
    wait_drained(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn non_admission_failures_do_not_increment_refused_or_replayed() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    assert_eq!(register_local(&server, "quiet", 1, 1).await.status, 201);
    let bad = enqueue(&server, "quiet", None, br#"{}"#).await;
    assert_eq!(bad.status, 400, "{}", bad.text());
    let malformed = enqueue(&server, "quiet", None, br#"{"input":"#).await;
    assert_eq!(malformed.status, 400, "{}", malformed.text());
    let observed = metrics(&server).await;
    assert_counters_zero(&observed, "quiet");
    wait_drained(&server).await;
    server.shutdown().await;

    let disabled = TestServer::start(Config {
        experimental_in_memory: true,
        async_enabled: false,
        ..Config::default()
    })
    .await;
    assert_eq!(
        register_local(&disabled, "disabled", 1, 1).await.status,
        201
    );
    let unavailable = enqueue(&disabled, "disabled", None, br#"{"input":1}"#).await;
    assert_eq!(unavailable.status, 501, "{}", unavailable.text());
    assert_counters_zero(&metrics(&disabled).await, "disabled");
    disabled.shutdown().await;

    let capped = TestServer::start(Config {
        experimental_in_memory: true,
        max_input_references: 1,
        ..Config::default()
    })
    .await;
    assert_eq!(register_local(&capped, "cap1", 1, 1).await.status, 201);
    let initial_refusal = enqueue(&capped, "cap1", None, br#"{"input":1}"#).await;
    assert_eq!(initial_refusal.status, 500, "{}", initial_refusal.text());
    assert_counters_zero(&metrics(&capped).await, "cap1");
    capped.shutdown().await;

    let budget = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 1,
        ..Config::default()
    })
    .await;
    assert_eq!(register_local(&budget, "budget", 1, 1).await.status, 201);
    assert_eq!(
        enqueue(&budget, "budget", Some("k1"), br#"{"input":1}"#)
            .await
            .status,
        202
    );
    let exhausted = enqueue(&budget, "budget", Some("k2"), br#"{"input":2}"#).await;
    assert_eq!(exhausted.status, 429, "{}", exhausted.text());
    let budget_metrics = metrics(&budget).await;
    assert_eq!(
        value(
            &budget_metrics,
            "function_admitted_total",
            &[("function", "budget"), ("path", "async")]
        ),
        1.0
    );
    assert_eq!(
        value(
            &budget_metrics,
            "function_refused_total",
            &[("function", "budget"), ("path", "async")]
        ),
        0.0
    );
    assert_eq!(
        value(
            &budget_metrics,
            "function_replayed_total",
            &[("function", "budget"), ("path", "async")]
        ),
        0.0
    );
    wait_drained(&budget).await;
    budget.shutdown().await;
}

#[tokio::test]
async fn escaped_function_labels_are_exported_with_backslash_quote_newline_and_unicode() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let name = "quote\" slash\\ line\nΩ";
    assert_eq!(register_local(&server, name, 1, 1).await.status, 201);
    let body = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await
    .text()
    .to_string();
    assert!(
        body.contains(r#"function_queue_depth{function="quote\" slash\\ line\nΩ"} 0"#),
        "escaped gauge missing:\n{body}"
    );
    assert!(
        body.contains(
            r#"function_admitted_total{function="quote\" slash\\ line\nΩ",path="async"} 0"#
        ),
        "escaped counter missing:\n{body}"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn concurrent_scrape_admission_and_delete_leave_no_historical_series() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    assert_eq!(register_local(&server, "churn", 1, 64).await.status, 201);
    let address = server.api_addr;
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..6 {
        tasks.spawn(async move {
            for _ in 0..20 {
                let response = request(
                    address,
                    "POST",
                    "/v1/functions/churn:enqueue",
                    &json_headers(),
                    br#"{"input":1}"#,
                )
                .await;
                assert!(matches!(response.status, 202 | 404 | 429));
            }
        });
    }
    let management = server.management_addr;
    let scraper = tokio::spawn(async move {
        for _ in 0..50 {
            let response = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
            assert_eq!(response.status, 200);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    let deleted = request(server.api_addr, "DELETE", "/v1/functions/churn", &[], &[]).await;
    assert_eq!(deleted.status, 204, "{}", deleted.text());
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(result) = tasks.join_next().await {
            result.expect("admission task must finish without panicking");
        }
    })
    .await
    .expect("admission tasks must finish");
    tokio::time::timeout(Duration::from_secs(5), scraper)
        .await
        .expect("scraper must finish")
        .unwrap();
    wait_drained(&server).await;
    let final_metrics = metrics(&server).await;
    assert!(
        !final_metrics
            .keys()
            .any(|key| key.contains("function=\"churn\"")),
        "historical series remained: {final_metrics:?}"
    );
    assert!(
        final_metrics.len() < 100,
        "bounded final series count: {}",
        final_metrics.len()
    );
    server.shutdown().await;
}
