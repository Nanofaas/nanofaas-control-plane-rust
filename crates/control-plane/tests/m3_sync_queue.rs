//! Real HTTP integration for the usable sync-queue module.
//!
//! These tests exercise the production Axum router, the shared engine, the
//! sync gateway admission/deadline path, the direct-origin queued retry and the
//! six sync metric scrapes. They run with `--features sync-queue` (alone and
//! together with `async-queue`).

#![cfg(feature = "sync-queue")]

mod common;

use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use nanofaas_control_plane::config::{AdmissionProfile, SyncQueueConfig};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::sync::watch;

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn sync_config(sync: SyncQueueConfig) -> Config {
    Config {
        experimental_in_memory: true,
        #[cfg(feature = "container-deployment-provider")]
        container_local: common::container_version_probe_config(),
        // Detailed sync series are intentionally filtered from BASIC by Java.
        metrics_profile: nanofaas_control_plane::config::MetricsProfile::Soak,
        admission_profile: AdmissionProfile::SyncQueue,
        async_enabled: false,
        sync_queue: sync,
        ..Config::default()
    }
}

async fn post_function(server: &TestServer, body: &Value) -> HttpResponse {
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
    upstream: &FakeUpstream,
    max_retries: i32,
    queue_size: i32,
    concurrency: i32,
) -> HttpResponse {
    post_function(
        server,
        &json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "EXTERNAL",
            "endpointUrl": format!("{}/invoke", upstream.url()),
            "maxRetries": max_retries,
            "queueSize": queue_size,
            "concurrency": concurrency,
            "timeoutMs": 30000
        }),
    )
    .await
}

async fn invoke_at(
    addr: std::net::SocketAddr,
    name: &str,
    key: &str,
    timeout_ms: u64,
) -> HttpResponse {
    let mut headers = json_headers();
    headers.push(("Idempotency-Key".to_string(), key.to_string()));
    headers.push(("X-Timeout-Ms".to_string(), timeout_ms.to_string()));
    request(
        addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        format!(r#"{{"input":"{key}"}}"#).as_bytes(),
    )
    .await
}

async fn invoke(server: &TestServer, name: &str, key: &str, timeout_ms: u64) -> HttpResponse {
    invoke_at(server.api_addr, name, key, timeout_ms).await
}

fn execution_id(response: &HttpResponse) -> String {
    response.json()["executionId"]
        .as_str()
        .expect("executionId must be a string")
        .to_string()
}

async fn get_status(server: &TestServer, execution_id: &str) -> HttpResponse {
    request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{execution_id}"),
        &[],
        &[],
    )
    .await
}

async fn wait_terminal(server: &TestServer, execution_id: &str) -> HttpResponse {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let response = get_status(server, execution_id).await;
        if response.status == 200 {
            let status = response.json()["status"].clone();
            if status == "success" || status == "error" || status == "timeout" {
                return response;
            }
        }
        assert!(
            Instant::now() < deadline,
            "execution {execution_id} did not settle: {}",
            response.text()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_quiescent(server: &TestServer) {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let snapshot = server.state.invocation_snapshot();
        let queue = server.state.queue_snapshot();
        if snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_references == 0
            && queue.pending == 0
            && queue.claimed == 0
            && queue.submitting == 0
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "resource ownership did not drain: {snapshot:?} {queue:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn scrape(server: &TestServer) -> String {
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

fn metric(text: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    let mut expected = format!("{name}{{");
    for (index, (key, value)) in labels.iter().enumerate() {
        if index > 0 {
            expected.push(',');
        }
        expected.push_str(&format!("{key}=\"{value}\""));
    }
    expected.push('}');
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix(&expected) {
            return rest.trim().parse::<f64>().ok();
        }
    }
    None
}

fn assert_refusal(answer: &HttpResponse, reason: &str, retry: &str) {
    assert_eq!(answer.status, 429, "{}", answer.text());
    assert!(answer.body.is_empty(), "refusal must be empty");
    assert_eq!(answer.header("retry-after"), Some(retry));
    assert_eq!(answer.header("x-queue-reject-reason"), Some(reason));
    assert!(
        answer.header("x-execution-id").is_none(),
        "refusals carry no execution id"
    );
}

#[test]
fn feature_defaults_choose_the_registered_strategy_set() {
    let config = Config::default();
    #[cfg(feature = "async-queue")]
    {
        assert_eq!(config.admission_profile, AdmissionProfile::FunctionQueue);
        assert_eq!(config.initial_strategy, "per-function");
        assert!(config.async_enabled);
    }
    #[cfg(not(feature = "async-queue"))]
    {
        assert_eq!(config.admission_profile, AdmissionProfile::SyncQueue);
        assert_eq!(config.initial_strategy, "shared-queue");
        assert!(!config.async_enabled);
    }
    assert_eq!(config.sync_queue, SyncQueueConfig::default());
}

#[tokio::test]
async fn sync_openapi_overlay_is_composed_into_the_served_document() {
    let server = TestServer::start(sync_config(SyncQueueConfig::default())).await;
    let response = request(server.api_addr, "GET", "/openapi.yaml", &[], &[]).await;
    assert_eq!(response.status, 200);
    let document = response.text();
    assert!(document.contains("invokeFunctionSync"));
    assert!(
        document.contains("X-Queue-Reject-Reason"),
        "the sync overlay adds the 429 reason header"
    );
    assert!(document.contains("Retry-After"));
    server.shutdown().await;
}

#[tokio::test]
async fn default_sync_route_dispatches_through_the_shared_engine() {
    // Explicit SYNC_QUEUE keeps this test meaningful in both-module builds too.
    let server = TestServer::start(sync_config(SyncQueueConfig::default())).await;
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 4, 1)
            .await
            .status,
        201
    );
    let answer = invoke(&server, "work", "default", 5000).await;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["status"], "success");
    assert_eq!(answer.json()["output"], "ok");
    assert_eq!(upstream.request_count(), 1);
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[cfg(feature = "runtime-config")]
#[tokio::test]
async fn enabling_sync_queue_at_runtime_routes_fresh_calls_through_the_engine() {
    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        ..sync_config(SyncQueueConfig {
            enabled: false,
            ..SyncQueueConfig::default()
        })
    })
    .await;
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: json_headers(),
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 4, 1)
            .await
            .status,
        201
    );
    assert_eq!(invoke(&server, "work", "direct", 5000).await.status, 200);
    wait_quiescent(&server).await;
    assert_eq!(
        metric(
            &scrape(&server).await,
            "sync_queue_admitted_total",
            &[("function", "work")]
        )
        .unwrap_or(0.0),
        0.0
    );

    let activation = request(
        server.api_addr,
        "PATCH",
        "/v1/admin/runtime-config/sync-queue",
        &json_headers(),
        br#"{"expectedRevision":0,"values":{"enabled":true}}"#,
    )
    .await;
    assert_eq!(activation.status, 200, "{}", activation.text());
    assert_eq!(activation.json()["revision"], 1);
    assert_eq!(invoke(&server, "work", "queued", 5000).await.status, 200);
    wait_quiescent(&server).await;
    assert_eq!(
        metric(
            &scrape(&server).await,
            "sync_queue_admitted_total",
            &[("function", "work")]
        ),
        Some(1.0)
    );
    assert_eq!(upstream.request_count(), 2);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[cfg(feature = "runtime-config")]
#[tokio::test]
async fn disabling_sync_queue_at_runtime_drains_admissions_and_retries() {
    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        retry_initial_backoff: Duration::from_millis(10),
        retry_max_backoff: Duration::from_millis(10),
        ..sync_config(SyncQueueConfig {
            admission_enabled: false,
            ..SyncQueueConfig::default()
        })
    })
    .await;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 1, 16, 1)
            .await
            .status,
        201
    );
    let api = server.api_addr;
    let first = tokio::spawn(async move { invoke_at(api, "work", "first", 5000).await });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let queued = tokio::spawn(async move { invoke_at(api, "work", "queued", 5000).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.state.queue_snapshot().pending != 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("second invocation must be admitted before disabling the queue");

    let settings = "/v1/admin/runtime-config/sync-queue";
    let disabled = request(
        api,
        "PATCH",
        settings,
        &json_headers(),
        br#"{"expectedRevision":0,"values":{"enabled":false}}"#,
    )
    .await;
    assert_eq!(disabled.status, 200, "{}", disabled.text());
    assert_eq!(disabled.json()["revision"], 1);
    let mut headers = json_headers();
    headers.push(("X-Dispatch-Attempt".into(), "1".into()));
    let callback = request(
        api,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &headers,
        br#"{"success":false,"error":{"code":"FIRST","message":"retry"},"statusCode":503}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());

    release.send(true).unwrap();
    for (response, label) in [(first, "retried"), (queued, "queued")] {
        let response = tokio::time::timeout(Duration::from_secs(5), response)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status, 200, "{label}: {}", response.text());
        assert_eq!(response.json()["status"], "success");
    }
    assert_eq!(upstream.request_count(), 3);
    assert_eq!(
        upstream
            .requests()
            .iter()
            .filter(|request| request.header("x-execution-id") == Some(id.as_str()))
            .count(),
        2
    );
    wait_quiescent(&server).await;

    let admitted = |metrics: &str| {
        metric(
            metrics,
            "sync_queue_admitted_total",
            &[("function", "work")],
        )
        .unwrap()
    };
    let before_reactivation = admitted(&scrape(&server).await);
    let enabled = request(
        api,
        "PATCH",
        settings,
        &json_headers(),
        br#"{"expectedRevision":1,"values":{"enabled":true}}"#,
    )
    .await;
    assert_eq!(enabled.status, 200, "{}", enabled.text());
    assert_eq!(enabled.json()["revision"], 2);
    assert_eq!(
        invoke(&server, "work", "after-reactivation", 5000)
            .await
            .status,
        200
    );
    assert_eq!(upstream.request_count(), 4);
    wait_quiescent(&server).await;
    assert_eq!(admitted(&scrape(&server).await), before_reactivation + 1.0);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn explicit_async_under_sync_profile_enqueues_through_the_gateway() {
    let server = TestServer::start(Config {
        async_enabled: true,
        ..sync_config(SyncQueueConfig::default())
    })
    .await;
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""async""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 4, 1)
            .await
            .status,
        201
    );
    let accepted = request(
        server.api_addr,
        "POST",
        "/v1/functions/work:enqueue",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    let id = execution_id(&accepted);
    let terminal = wait_terminal(&server, &id).await;
    assert_eq!(terminal.json()["status"], "success");
    assert_eq!(terminal.json()["output"], "async");
    wait_quiescent(&server).await;

    let text = scrape(&server).await;
    assert_eq!(
        metric(&text, "sync_queue_admitted_total", &[("function", "work")]),
        Some(1.0)
    );
    assert_eq!(
        metric(
            &text,
            "function_admitted_total",
            &[("function", "work"), ("path", "async")]
        ),
        Some(1.0)
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn sync_and_async_requests_share_one_backlog_for_each_registered_policy() {
    let bound = Duration::from_secs(3);
    for policy in [
        #[cfg(feature = "async-queue")]
        "per-function",
        "shared-queue",
    ] {
        let server = TestServer::start(Config {
            async_enabled: true,
            initial_strategy: policy.into(),
            ..sync_config(SyncQueueConfig {
                admission_enabled: false,
                max_queue_wait_nanos: 8_000_000_000,
                ..SyncQueueConfig::default()
            })
        })
        .await;
        let (release, gate) = watch::channel(false);
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: br#""delivered""#.to_vec(),
            release: Some(gate),
            ..FakeUpstreamConfig::default()
        })
        .await;
        assert_eq!(
            register_external(&server, "work", &upstream, 0, 4, 1)
                .await
                .status,
            201
        );
        let addr = server.api_addr;
        let blocker = tokio::spawn(async move { invoke_at(addr, "work", "held", 8000).await });
        assert!(upstream.wait_for_requests(1, bound).await, "{policy}");
        let sync = tokio::spawn(async move { invoke_at(addr, "work", "sync", 8000).await });
        tokio::time::timeout(bound, async {
            while server.state.queue_snapshot().pending != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("sync request waits for the held lease");

        let accepted = request(
            addr,
            "POST",
            "/v1/functions/work:enqueue",
            &json_headers(),
            br#"{"input":"async"}"#,
        )
        .await;
        assert_eq!(accepted.status, 202, "{policy}: {}", accepted.text());
        let async_id = execution_id(&accepted);
        assert_eq!(server.state.queue_snapshot().pending, 2, "{policy}");
        assert_eq!(
            get_status(&server, &async_id).await.json()["status"],
            "queued"
        );
        assert_eq!(upstream.request_count(), 1, "{policy}");

        release.send(true).unwrap();
        let held = tokio::time::timeout(bound, blocker).await.unwrap().unwrap();
        let sync = tokio::time::timeout(bound, sync).await.unwrap().unwrap();
        assert_eq!(held.status, 200);
        assert_eq!(sync.status, 200, "{policy}: {}", sync.text());
        assert_eq!(sync.json()["output"], "delivered");
        let archive = wait_terminal(&server, &async_id).await;
        assert_eq!(archive.json()["status"], "success");
        assert_eq!(archive.json()["output"], "delivered");
        wait_quiescent(&server).await;

        let mut expected = [
            (execution_id(&held), "held".to_owned()),
            (execution_id(&sync), "sync".to_owned()),
            (async_id, "async".to_owned()),
        ];
        expected.sort();
        let mut delivered: Vec<_> = upstream
            .requests()
            .iter()
            .map(|request| {
                let input: Value = serde_json::from_slice(&request.body).unwrap();
                (
                    request.header("x-execution-id").unwrap().to_owned(),
                    input["input"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        delivered.sort();
        assert_eq!(delivered, expected, "{policy}");
        assert_eq!(server.state.queue_snapshot(), Default::default());
        server.shutdown().await;
        upstream.shutdown().await;
    }
}

#[tokio::test]
async fn async_gateway_refusal_is_generic_429_without_sync_headers() {
    let server = TestServer::start(Config {
        async_enabled: true,
        ..sync_config(SyncQueueConfig {
            max_estimated_wait_nanos: 0,
            ..SyncQueueConfig::default()
        })
    })
    .await;
    let upstream = FakeUpstream::start(FakeUpstreamConfig::default()).await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 4, 1)
            .await
            .status,
        201
    );
    let refused = request(
        server.api_addr,
        "POST",
        "/v1/functions/work:enqueue",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(refused.status, 429);
    assert!(refused.body.is_empty());
    assert!(refused.header("retry-after").is_none());
    assert!(refused.header("x-queue-reject-reason").is_none());
    assert_eq!(upstream.request_count(), 0);
    wait_quiescent(&server).await;

    let text = scrape(&server).await;
    assert_eq!(
        metric(
            &text,
            "sync_queue_rejected_by_reason_total",
            &[("function", "work"), ("reason", "est_wait")]
        ),
        Some(1.0)
    );
    assert_eq!(
        metric(
            &text,
            "function_refused_total",
            &[("function", "work"), ("path", "async")]
        ),
        Some(1.0)
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn depth_refusal_uses_live_headers_and_reuses_the_refused_key() {
    let server = TestServer::start(sync_config(SyncQueueConfig {
        admission_enabled: false,
        max_depth: 1,
        max_queue_wait_nanos: 4_000_000_000,
        ..SyncQueueConfig::default()
    }))
    .await;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 16, 1)
            .await
            .status,
        201
    );

    let first = invoke(&server, "work", "first", 20).await;
    assert_eq!(first.status, 408, "{}", first.text());
    let first_id = execution_id(&first);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);

    let second = invoke(&server, "work", "second", 20).await;
    assert_eq!(second.status, 408, "{}", second.text());
    let second_id = execution_id(&second);

    let queue_before_refusal = server.state.queue_snapshot();
    assert_eq!(queue_before_refusal.pending, 1);
    let owners_before_refusal = server.state.invocation_snapshot();
    assert_refusal(&invoke(&server, "work", "third", 2000).await, "depth", "2");
    assert_eq!(server.state.queue_snapshot(), queue_before_refusal);
    assert_eq!(server.state.invocation_snapshot(), owners_before_refusal);
    assert_eq!(upstream.request_count(), 1);

    let _ = release.send(true);
    assert_eq!(
        wait_terminal(&server, &first_id).await.json()["status"],
        "success"
    );
    assert_eq!(
        wait_terminal(&server, &second_id).await.json()["status"],
        "success"
    );
    wait_quiescent(&server).await;

    // The refused keyed claim was abandoned, so the key is reusable.
    let third = invoke(&server, "work", "third", 2000).await;
    assert_eq!(third.status, 200, "{}", third.text());
    wait_quiescent(&server).await;
    assert_eq!(upstream.request_count(), 3);

    let text = scrape(&server).await;
    assert_eq!(
        metric(
            &text,
            "sync_queue_rejected_by_reason_total",
            &[("function", "work"), ("reason", "depth")]
        ),
        Some(1.0)
    );
    assert_eq!(
        metric(&text, "sync_queue_admitted_total", &[("function", "work")]),
        Some(3.0)
    );
    assert_eq!(
        metric(
            &text,
            "function_admitted_total",
            &[("function", "work"), ("path", "sync")]
        ),
        Some(3.0)
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn estimated_wait_refusal_uses_the_shared_estimator() {
    let server = TestServer::start(sync_config(SyncQueueConfig {
        max_queue_wait_nanos: 4_000_000_000,
        ..SyncQueueConfig::default()
    }))
    .await;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 16, 1)
            .await
            .status,
        201
    );
    let first = invoke(&server, "work", "first", 20).await;
    assert_eq!(first.status, 408);
    let first_id = execution_id(&first);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let second = invoke(&server, "work", "second", 20).await;
    assert_eq!(second.status, 408);
    let second_id = execution_id(&second);

    assert_refusal(
        &invoke(&server, "work", "third", 2000).await,
        "est_wait",
        "2",
    );

    let _ = release.send(true);
    assert_eq!(
        wait_terminal(&server, &first_id).await.json()["status"],
        "success"
    );
    assert_eq!(
        wait_terminal(&server, &second_id).await.json()["status"],
        "success"
    );
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn queue_expiry_is_live_429_archived_200_and_get_retains_the_error() {
    let server = TestServer::start(Config {
        async_enabled: true,
        ..sync_config(SyncQueueConfig {
            admission_enabled: false,
            max_queue_wait_nanos: 800_000_000,
            retry_after_seconds: 7,
            ..SyncQueueConfig::default()
        })
    })
    .await;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 16, 1)
            .await
            .status,
        201
    );
    let first = invoke(&server, "work", "first", 20).await;
    assert_eq!(first.status, 408);
    let first_id = execution_id(&first);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let second = invoke(&server, "work", "second", 20).await;
    assert_eq!(second.status, 408);
    let second_id = execution_id(&second);

    // Both live observers join before the same execution-level deadline.
    let addr = server.api_addr;
    let waiters = [
        tokio::spawn(invoke_at(addr, "work", "second", 2000)),
        tokio::spawn(invoke_at(addr, "work", "second", 2000)),
    ];
    tokio::time::timeout(Duration::from_millis(500), async {
        while server.state.invocation_snapshot().waiters_global != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both live observers must join before queue expiry");
    for waiter in waiters {
        let response = waiter.await.unwrap();
        assert_refusal(&response, "timeout", "7");
    }

    let canonical = get_status(&server, &second_id).await;
    assert_eq!(canonical.status, 200);
    assert_eq!(canonical.json()["status"], "timeout");
    assert_eq!(canonical.json()["error"]["code"], "QUEUE_TIMEOUT");
    let mut callback_headers = json_headers();
    callback_headers.push(("X-Dispatch-Attempt".into(), "1".into()));
    let callback = request(
        addr,
        "POST",
        &format!("/v1/internal/executions/{second_id}:complete"),
        &callback_headers,
        br#"{"success":true,"output":"late"}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());
    assert_eq!(
        get_status(&server, &second_id).await.json(),
        canonical.json()
    );

    // Archived keyed replay is a 200 timeout envelope with null payloads.
    let replay = invoke(&server, "work", "second", 2000).await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert!(replay.header("x-nanofaas-function-status").is_none());
    assert_eq!(replay.json()["status"], "timeout");
    for field in ["error", "output", "headers"] {
        assert_eq!(replay.json()[field], Value::Null, "{field}");
    }

    let mut headers = json_headers();
    headers.push(("Idempotency-Key".into(), "second".into()));
    let async_replay = request(
        server.api_addr,
        "POST",
        "/v1/functions/work:enqueue",
        &headers,
        br#"{"input":"different"}"#,
    )
    .await;
    assert_eq!(async_replay.status, 202, "{}", async_replay.text());
    assert!(async_replay.header("x-execution-id").is_none());
    let async_body = async_replay.json();
    assert_eq!(async_body["executionId"], second_id);
    assert_eq!(async_body["status"], "timeout");
    for field in ["error", "output", "statusCode", "headers", "encoding"] {
        assert_eq!(async_body.get(field), Some(&Value::Null), "{field}");
    }

    assert_eq!(upstream.request_count(), 1);
    let _ = release.send(true);
    assert_eq!(
        wait_terminal(&server, &first_id).await.json()["status"],
        "success"
    );
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn delayed_retry_reaching_its_queue_deadline_preserves_the_previous_answer() {
    let server = TestServer::start(Config {
        retry_initial_backoff: Duration::from_millis(10),
        retry_max_backoff: Duration::from_millis(10),
        ..sync_config(SyncQueueConfig {
            // Local backoff fits. The upstream hint exceeds the queue wait.
            max_queue_wait_nanos: 100_000_000,
            ..SyncQueueConfig::default()
        })
    })
    .await;
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 429,
        headers: vec![
            ("Content-Type".to_string(), "application/json".to_string()),
            ("Retry-After".to_string(), "1".to_string()),
            ("X-Cold-Start".to_string(), "true".to_string()),
            ("X-Init-Duration-Ms".to_string(), "42".to_string()),
        ],
        body: b"{}".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 1, 16, 1)
            .await
            .status,
        201
    );
    let answer = invoke(&server, "work", "deadline", 5000).await;
    assert_eq!(answer.status, 429, "{}", answer.text());
    assert_eq!(answer.header("retry-after"), Some("1"));
    assert_eq!(answer.json()["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(
        upstream.request_count(),
        1,
        "the refused retry must not dispatch"
    );
    wait_quiescent(&server).await;

    let id = execution_id(&answer);
    let canonical = get_status(&server, &id).await;
    assert_eq!(canonical.json()["status"], "error");
    assert_eq!(canonical.json()["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(canonical.json()["headers"]["retry-after"], "1");
    assert_eq!(canonical.json()["coldStart"], false);
    assert_eq!(canonical.json()["initDurationMs"], Value::Null);

    let text = scrape(&server).await;
    assert_eq!(
        metric(
            &text,
            "sync_queue_rejected_by_reason_total",
            &[("function", "work"), ("reason", "timeout")]
        ),
        Some(1.0)
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn deleting_a_function_settles_its_pending_sync_ticket() {
    let server = TestServer::start(sync_config(SyncQueueConfig {
        admission_enabled: false,
        max_queue_wait_nanos: 4_000_000_000,
        ..SyncQueueConfig::default()
    }))
    .await;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 16, 1)
            .await
            .status,
        201
    );
    let first = invoke(&server, "work", "first", 20).await;
    assert_eq!(first.status, 408);
    let first_id = execution_id(&first);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let second = invoke(&server, "work", "second", 20).await;
    assert_eq!(second.status, 408);
    let second_id = execution_id(&second);

    let deleted = request(server.api_addr, "DELETE", "/v1/functions/work", &[], &[]).await;
    assert_eq!(deleted.status, 204, "{}", deleted.text());

    let settled = wait_terminal(&server, &second_id).await;
    assert_eq!(settled.json()["status"], "error");
    assert_eq!(settled.json()["error"]["code"], "FUNCTION_REMOVED");
    assert_eq!(server.state.queue_snapshot().pending, 0);

    let missing = invoke(&server, "work", "during-removal", 1000).await;
    assert_eq!(missing.status, 404, "{}", missing.text());
    assert!(missing.header("x-execution-id").is_none());
    assert_eq!(upstream.request_count(), 1);
    assert_eq!(server.state.queue_snapshot().pending, 0);

    let _ = release.send(true);
    assert_eq!(
        wait_terminal(&server, &first_id).await.json()["status"],
        "success"
    );
    wait_quiescent(&server).await;

    let replacement = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#""replacement""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &replacement, 0, 16, 1)
            .await
            .status,
        201
    );
    let accepted = invoke(&server, "work", "after-registration", 1000).await;
    assert_eq!(accepted.status, 200, "{}", accepted.text());
    assert_eq!(accepted.json()["output"], "replacement");
    let new_id = execution_id(&accepted);
    assert_ne!(new_id, first_id);
    assert_ne!(new_id, second_id);
    assert_eq!(
        replacement.requests()[0].header("x-execution-id"),
        Some(new_id.as_str())
    );
    assert_eq!(get_status(&server, &second_id).await.json(), settled.json());
    assert_eq!(upstream.request_count(), 1);
    assert_eq!(replacement.request_count(), 1);
    assert_eq!(
        metric(
            &scrape(&server).await,
            "sync_queue_admitted_total",
            &[("function", "work")]
        ),
        Some(1.0)
    );
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
    replacement.shutdown().await;
}

#[tokio::test]
async fn disabled_fresh_sync_keeps_a_direct_first_attempt_and_queues_its_retry() {
    let server = TestServer::start(Config {
        retry_initial_backoff: Duration::from_millis(10),
        retry_max_backoff: Duration::from_millis(10),
        ..sync_config(SyncQueueConfig {
            enabled: false,
            ..SyncQueueConfig::default()
        })
    })
    .await;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 1, 16, 1)
            .await
            .status,
        201
    );

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke_at(addr, "work", "disabled", 5000).await });
    assert!(
        upstream.wait_for_requests(1, Duration::from_secs(3)).await,
        "the disabled fresh sync admission must dispatch directly"
    );
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    // A callback fails the held direct attempt and prepares its retry. The
    // retry publishes through the gateway even though sync-queue.enabled=false;
    // it waits for the first physical attempt to release capacity.
    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{execution_id}:complete"),
        &{
            let mut headers = json_headers();
            headers.push(("X-Dispatch-Attempt".to_string(), "1".to_string()));
            headers
        },
        br#"{"success":false,"error":{"code":"FIRST","message":"retry"},"statusCode":503}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());
    assert_eq!(server.state.queue_snapshot().pending, 1);

    let _ = release.send(true);
    let answer = tokio::time::timeout(Duration::from_secs(5), caller)
        .await
        .expect("the queued retry must settle the caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["status"], "success");
    assert_eq!(upstream.request_count(), 2);
    wait_quiescent(&server).await;

    let text = scrape(&server).await;
    assert_eq!(
        metric(&text, "sync_queue_admitted_total", &[("function", "work")]),
        Some(1.0),
        "the gateway counts the queued retry admission"
    );
    assert_eq!(
        metric(
            &text,
            "function_admitted_total",
            &[("function", "work"), ("path", "sync")]
        ),
        Some(1.0),
        "the fresh HTTP admission is the direct placement"
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn sync_metric_lifecycle_removes_and_rezeros_per_function_series() {
    let server = TestServer::start(sync_config(SyncQueueConfig::default())).await;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""ok""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(
        register_external(&server, "work", &upstream, 0, 4, 1)
            .await
            .status,
        201
    );

    let text = scrape(&server).await;
    assert_eq!(
        metric(&text, "sync_queue_depth", &[("function", "")]),
        Some(0.0)
    );
    assert_eq!(
        metric(&text, "sync_queue_capacity", &[("function", "")]),
        Some(200.0)
    );
    assert_eq!(
        metric(&text, "sync_queue_depth", &[("function", "work")]),
        Some(0.0)
    );
    assert_eq!(
        metric(&text, "sync_queue_capacity", &[("function", "work")]),
        Some(4.0)
    );
    assert_eq!(
        metric(&text, "sync_queue_admitted_total", &[("function", "work")]),
        Some(0.0)
    );

    let first = invoke(&server, "work", "metric", 20).await;
    assert_eq!(first.status, 408);
    let first_id = execution_id(&first);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let pending = scrape(&server).await;
    assert_eq!(
        metric(&pending, "sync_queue_depth", &[("function", "")]),
        Some(0.0),
        "the dispatched ticket's reservation is released at submit"
    );

    let _ = release.send(true);
    assert_eq!(
        wait_terminal(&server, &first_id).await.json()["status"],
        "success"
    );
    wait_quiescent(&server).await;
    let admitted = scrape(&server).await;
    assert_eq!(
        metric(
            &admitted,
            "sync_queue_admitted_total",
            &[("function", "work")]
        ),
        Some(1.0)
    );

    let deleted = request(server.api_addr, "DELETE", "/v1/functions/work", &[], &[]).await;
    assert_eq!(deleted.status, 204);
    let removed = scrape(&server).await;
    assert_eq!(
        metric(&removed, "sync_queue_depth", &[("function", "work")]),
        None,
        "removal drops the series immediately"
    );
    assert_eq!(
        metric(&removed, "sync_queue_capacity", &[("function", "work")]),
        None
    );
    assert_eq!(
        metric(&removed, "sync_queue_depth", &[("function", "")]),
        Some(0.0)
    );

    assert_eq!(
        register_external(&server, "work", &upstream, 0, 8, 1)
            .await
            .status,
        201
    );
    let rezeroed = scrape(&server).await;
    assert_eq!(
        metric(
            &rezeroed,
            "sync_queue_admitted_total",
            &[("function", "work")]
        ),
        Some(0.0),
        "re-registration zeroes the per-function counters"
    );
    assert_eq!(
        metric(&rezeroed, "sync_queue_capacity", &[("function", "work")]),
        Some(8.0)
    );
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn sync_metric_profiles_keep_globals_and_filter_named_series() {
    use nanofaas_control_plane::config::MetricsProfile;
    for profile in [
        MetricsProfile::Basic,
        MetricsProfile::Advanced,
        MetricsProfile::Soak,
    ] {
        let server = TestServer::start(Config {
            metrics_profile: profile,
            ..sync_config(SyncQueueConfig::default())
        })
        .await;
        let registered = post_function(
            &server,
            &json!({"name":"profile-work", "image":"img", "executionMode":"EXTERNAL",
                    "endpointUrl":"http://127.0.0.1:1/invoke", "queueSize":4}),
        )
        .await;
        assert_eq!(registered.status, 201);
        let text = scrape(&server).await;
        server.shutdown().await;
        assert_eq!(
            metric(&text, "sync_queue_depth", &[("function", "")]),
            Some(0.0)
        );
        assert_eq!(
            metric(&text, "sync_queue_capacity", &[("function", "")]),
            Some(200.0)
        );
        let named: Vec<_> = text
            .lines()
            .filter(|line| {
                line.starts_with("sync_queue_") && line.contains("function=\"profile-work\"")
            })
            .collect();
        match profile {
            MetricsProfile::Basic => assert!(
                named.is_empty(),
                "BASIC must hide named sync series: {named:?}"
            ),
            MetricsProfile::Advanced | MetricsProfile::Soak => assert_eq!(
                named.len(),
                7,
                "ADVANCED/SOAK export depth/capacity/admitted/rejected/three reasons: {named:?}"
            ),
        }
    }
}
