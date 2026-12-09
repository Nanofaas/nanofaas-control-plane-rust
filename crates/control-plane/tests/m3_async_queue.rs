//! Real HTTP integration for the first usable async-queue module.
//!
//! These tests run only with `--features async-queue`. They exercise the
//! actual Axum router, the production admission/ownership/store path and the
//! one engine worker; no mocked dispatch or private coordinator fixture is
//! used for the route-level claims.

#![cfg(feature = "async-queue")]

mod common;

#[allow(dead_code)]
#[path = "support/kubernetes_http_fixture.rs"]
mod scripted_http;

use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::sync::watch;

fn in_memory_config() -> Config {
    Config {
        experimental_in_memory: true,
        #[cfg(feature = "container-deployment-provider")]
        container_local: common::container_version_probe_config(),
        ..Config::default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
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

async fn register_local(server: &TestServer, name: &str, max_retries: i32) -> HttpResponse {
    post_function(
        server,
        &json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "LOCAL",
            "maxRetries": max_retries
        }),
    )
    .await
}

async fn register_external(
    server: &TestServer,
    name: &str,
    upstream: &FakeUpstream,
    max_retries: i32,
) -> HttpResponse {
    post_function(
        server,
        &json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "EXTERNAL",
            "endpointUrl": format!("{}/invoke", upstream.url()),
            "maxRetries": max_retries
        }),
    )
    .await
}

async fn enqueue(
    server: &TestServer,
    name: &str,
    key: Option<&str>,
    headers: &[(String, String)],
    body: &[u8],
) -> HttpResponse {
    let mut all = json_headers();
    all.extend_from_slice(headers);
    if let Some(key) = key {
        all.push(("Idempotency-Key".to_string(), key.to_string()));
    }
    request(
        server.api_addr,
        "POST",
        &format!("/v1/functions/{name}:enqueue"),
        &all,
        body,
    )
    .await
}

#[tokio::test]
async fn enqueue_preserves_the_raw_input_and_metadata_through_dispatch() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"accepted":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(in_memory_config()).await;
    let registration = register_external(&server, "raw", &upstream, 0).await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    let input = r#"{"records": [{"id": 1, "score": 2.50}], "note": "città"}"#;
    let body = format!(r#"{{"input": {input}, "metadata": {{"k":"v"}}}}"#);
    let headers = [
        ("Authorization".into(), "Bearer example".into()),
        ("Connection".into(), "keep-alive".into()),
        ("X-Trace-Id".into(), "trace-enqueue".into()),
    ];
    for (index, key) in [None, Some("raw-json")].into_iter().enumerate() {
        let accepted = enqueue(&server, "raw", key, &headers, body.as_bytes()).await;
        assert_eq!(accepted.status, 202, "{}", accepted.text());
        assert_eq!(accepted.json()["status"], "queued");
        let completed = wait_terminal(&server, &execution_id(&accepted)).await;
        assert_eq!(
            completed.json()["status"],
            "success",
            "{}",
            completed.text()
        );
        let requests = upstream.requests();
        assert_eq!(requests.len(), index + 1);
        let forwarded = std::str::from_utf8(&requests[index].body).unwrap();
        assert!(
            forwarded.contains(&format!(r#""input":{input}"#)),
            "{forwarded}"
        );
        let envelope: Value = serde_json::from_str(forwarded).unwrap();
        assert_eq!(envelope["metadata"], json!({"k":"v"}));
        assert_eq!(envelope["headers"]["authorization"], "Bearer example");
        for excluded in ["connection", "x-trace-id", "idempotency-key"] {
            assert!(envelope["headers"].get(excluded).is_none(), "{envelope}");
        }
        assert_eq!(requests[index].header("x-trace-id"), Some("trace-enqueue"));
        assert_eq!(requests[index].header("idempotency-key"), key);
    }

    server.shutdown().await;
    upstream.shutdown().await;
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

fn execution_id(response: &HttpResponse) -> String {
    response.json()["executionId"]
        .as_str()
        .expect("executionId must be a string")
        .to_string()
}

async fn wait_terminal(server: &TestServer, execution_id: &str) -> HttpResponse {
    let deadline = Instant::now() + Duration::from_secs(5);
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
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = server.state.invocation_snapshot();
        if snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.input_references == 0
            && snapshot.waiters_global == 0
            && server.state.queue_snapshot().pending == 0
            && server.state.queue_snapshot().claimed == 0
            && server.state.queue_snapshot().submitting == 0
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "resource ownership did not drain: {snapshot:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn async_enqueue_accepts_202_and_full_unkeyed_archive_survives_sync_ttl() {
    let server = TestServer::start(Config {
        ttl: Duration::from_millis(300),
        sync_outcome_ttl: Duration::from_millis(40),
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&server, "async", 0).await.status, 201);

    let accepted = enqueue(
        &server,
        "async",
        None,
        &[],
        br#"{"input":{"a":1,"b":[true,null]}}"#,
    )
    .await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    assert!(
        accepted.header("x-execution-id").is_none(),
        "async admission must not invent X-Execution-Id"
    );
    let body = accepted.json();
    assert_eq!(body["status"], "queued");
    let id = execution_id(&accepted);
    assert_eq!(server.state.invocation_snapshot().waiters_global, 0);

    let terminal = wait_terminal(&server, &id).await;
    assert_eq!(terminal.json()["status"], "success");
    assert_eq!(
        terminal.json()["output"],
        json!({"a": 1, "b": [true, null]}),
        "unkeyed async outcomes retain the full output"
    );

    // The keyless async outcome is readable for the long ttl, not the short
    // keyless sync ttl.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let still_readable = get_status(&server, &id).await;
    assert_eq!(
        still_readable.status,
        200,
        "async archive must outlive syncOutcomeTtl: {}",
        still_readable.text()
    );
    assert_eq!(
        still_readable.json()["output"],
        json!({"a": 1, "b": [true, null]})
    );

    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        get_status(&server, &id).await.status,
        404,
        "the readable outcome expires at ttl"
    );
    wait_quiescent(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn feature_default_profile_routes_sync_invoke_through_the_engine() {
    let config = in_memory_config();
    assert_eq!(
        config.admission_profile,
        nanofaas_control_plane::config::AdmissionProfile::FunctionQueue
    );
    assert!(config.async_enabled);
    let server = TestServer::start(config).await;
    assert_eq!(register_local(&server, "sync", 0).await.status, 201);

    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/sync:invoke",
        &json_headers(),
        br#"{"input":42}"#,
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(response.json()["status"], "success");
    assert_eq!(response.json()["output"], 42);
    wait_quiescent(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn async_disabled_answers_501_before_admission() {
    let server = TestServer::start(Config {
        async_enabled: false,
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&server, "off", 0).await.status, 201);
    let before = server.state.invocation_snapshot();
    let queue_before = server.state.queue_snapshot();
    let response = enqueue(&server, "off", Some("disabled"), &[], br#"{"input":1}"#).await;
    assert_eq!(response.status, 501);
    assert!(response.body.is_empty());
    assert!(response.header("x-execution-id").is_none());
    assert_eq!(server.state.invocation_snapshot(), before);
    assert_eq!(server.state.queue_snapshot(), queue_before);
    server.shutdown().await;
}

#[tokio::test]
async fn enqueue_ignores_x_timeout_ms_but_invoke_still_binds_it() {
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(register_local(&server, "timeout", 0).await.status, 201);
    let headers = vec![("X-Timeout-Ms".to_string(), "not-a-number".to_string())];
    let accepted = enqueue(&server, "timeout", None, &headers, br#"{"input":1}"#).await;
    assert_eq!(
        accepted.status,
        202,
        "invokeAsync binds no typed timeout header: {}",
        accepted.text()
    );
    let id = execution_id(&accepted);
    assert_eq!(
        wait_terminal(&server, &id).await.json()["status"],
        "success"
    );
    wait_quiescent(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn keyed_async_replays_202_and_gone_410_after_outcome_eviction() {
    let server = TestServer::start(Config {
        outcome_bytes: 1,
        max_keys: 1,
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&server, "keyed", 0).await.status, 201);

    let first = enqueue(&server, "keyed", Some("k1"), &[], br#"{"input":7}"#).await;
    assert_eq!(first.status, 202, "{}", first.text());
    let id = execution_id(&first);
    assert_eq!(first.json()["status"], "queued");
    assert!(first.header("x-execution-id").is_none());

    let refused = enqueue(&server, "keyed", Some("k2"), &[], br#"{"input":8}"#).await;
    assert_eq!(refused.status, 429, "{}", refused.text());
    assert!(refused.body.is_empty());
    assert!(refused.header("x-execution-id").is_none());

    // The outcome alone exceeds the byte budget, so it is declined while the
    // key tombstone remains. Poll the replay until the execution is gone.
    let deadline = Instant::now() + Duration::from_secs(5);
    let replay = loop {
        let replay = enqueue(&server, "keyed", Some("k1"), &[], br#"{"input":999}"#).await;
        if replay.status == 410 {
            break replay;
        }
        assert_eq!(
            replay.status,
            202,
            "a live or settled keyed replay must be 202: {}",
            replay.text()
        );
        assert!(
            Instant::now() < deadline,
            "the keyed execution never became gone"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(replay.header("x-execution-id"), Some(id.as_str()));
    assert!(replay.body.is_empty());
    assert_eq!(get_status(&server, &id).await.status, 404);
    wait_quiescent(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn keyed_async_live_replay_is_202_without_duplicate_dispatch_and_settled_replays_202() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""done""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(
        register_external(&server, "replay", &upstream, 0)
            .await
            .status,
        201
    );

    let first = enqueue(&server, "replay", Some("same"), &[], br#"{"input":1}"#).await;
    assert_eq!(first.status, 202, "{}", first.text());
    let id = execution_id(&first);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);

    assert_eq!(
        upstream.requests()[0].header("idempotency-key"),
        Some("same")
    );

    let live = enqueue(&server, "replay", Some("same"), &[], br#"{"input":2}"#).await;
    assert_eq!(live.status, 202, "{}", live.text());
    assert_eq!(execution_id(&live), id);
    assert_eq!(live.json()["status"], "queued");
    assert_eq!(
        upstream.request_count(),
        1,
        "a keyed live replay must not dispatch a duplicate"
    );

    let _ = release_tx.send(true);
    let terminal = wait_terminal(&server, &id).await;
    assert_eq!(terminal.json()["status"], "success");
    assert_eq!(terminal.json()["output"], "done");

    let settled = enqueue(&server, "replay", Some("same"), &[], br#"{"input":3}"#).await;
    assert_eq!(settled.status, 202, "{}", settled.text());
    assert_eq!(execution_id(&settled), id);
    assert_eq!(settled.json()["status"], "success");
    assert_eq!(settled.json()["output"], "done");
    assert!(settled.header("x-execution-id").is_none());
    assert_eq!(upstream.request_count(), 1);
    let metrics = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(metrics.status, 200);
    assert!(
        metrics
            .text()
            .lines()
            .any(|line| { line == r#"function_admitted_total{function="replay",path="async"} 1"# })
    );
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn keyed_async_replays_the_archived_error_without_dispatching_again() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        headers: vec![("Content-Type".into(), "text/plain".into())],
        body: b"backend failure".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(
        register_external(&server, "replay-error", &upstream, 0)
            .await
            .status,
        201
    );
    let first = enqueue(&server, "replay-error", Some("k"), &[], br#"{"input":1}"#).await;
    assert_eq!(first.status, 202);
    let id = execution_id(&first);
    let terminal = wait_terminal(&server, &id).await.json();
    assert_eq!(terminal["status"], "error");
    assert_eq!(terminal["error"]["code"], "EXTERNAL_ERROR");

    let replay = enqueue(&server, "replay-error", Some("k"), &[], br#"{"input":2}"#).await;
    assert_eq!(replay.status, 202);
    assert_eq!(execution_id(&replay), id);
    assert_eq!(replay.json()["status"], "error");
    assert_eq!(replay.json()["error"], terminal["error"]);
    assert_eq!(upstream.request_count(), 1);
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn async_quota_refusal_uses_the_core_quota_body() {
    for (resource, config) in [
        (
            "execution",
            Config {
                executions_global: 2,
                executions_per_function: 2,
                ..in_memory_config()
            },
        ),
        (
            "input",
            Config {
                input_bytes_global: 512,
                input_bytes_per_function: 512,
                retained_input_max_bytes: 512,
                ..in_memory_config()
            },
        ),
    ] {
        assert_async_quota_refusal(config, resource).await;
    }
}

async fn assert_async_quota_refusal(config: Config, resource: &str) {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""ok""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(config).await;
    let registered = post_function(
        &server,
        &json!({
            "name": "quota", "image": "img:latest", "executionMode": "EXTERNAL",
            "endpointUrl": format!("{}/invoke", upstream.url()), "concurrency": 1,
            "queueSize": 5, "maxRetries": 0
        }),
    )
    .await;
    assert_eq!(registered.status, 201);
    let mut tickets = Vec::new();
    let is_execution_quota = resource == "execution";
    let expected_executions = if is_execution_quota { 2 } else { 1 };
    for _ in 0..expected_executions {
        let accepted = enqueue(&server, "quota", None, &[], br#"{"input":"x"}"#).await;
        assert_eq!(accepted.status, 202, "{}", accepted.text());
        tickets.push(execution_id(&accepted));
    }
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let before = server.state.invocation_snapshot();
    assert_eq!(before.executions_global, expected_executions);
    assert_eq!(before.waiters_global, 0);
    let input = if is_execution_quota {
        "ok".to_owned()
    } else {
        "x".repeat(400)
    };
    let body = serde_json::to_vec(&json!({"input": input})).unwrap();
    let operations: &[_] = if is_execution_quota {
        &["invoke", "enqueue"]
    } else {
        &["enqueue"]
    };
    for operation in operations {
        let refused = request(
            server.api_addr,
            "POST",
            &format!("/v1/functions/quota:{operation}"),
            &json_headers(),
            &body,
        )
        .await;
        assert_eq!(refused.status, 429, "{}", refused.text());
        let body = refused.json();
        assert_eq!(body["error"], "INVOCATION_QUOTA_EXCEEDED");
        assert_eq!(body["resource"], resource);
        assert_eq!(
            body["message"],
            format!("Invocation {resource} quota exhausted")
        );
        assert_eq!(refused.header("retry-after"), Some("1"));
        assert_eq!(server.state.invocation_snapshot(), before);
    }
    assert_eq!(upstream.request_count(), 1);

    let _ = release_tx.send(true);
    for id in &tickets {
        wait_terminal(&server, id).await;
    }
    wait_quiescent(&server).await;
    assert_eq!(upstream.request_count(), expected_executions);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn default_async_input_quota_bounds_keyed_http_batches_and_drains() {
    use axum::{Json, Router, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::{net::TcpListener, sync::Notify};

    let mut deep = json!("leaf");
    for _ in 0..20 {
        deep = json!([deep]);
    }
    for (name, input) in [
        ("flat", json!(["alpha", 7, true])),
        ("deep", deep),
        ("wide", json!((0..4_096).collect::<Vec<_>>())),
        ("large", json!("x".repeat(512 * 1_024))),
    ] {
        let (release, gate) = watch::channel(false);
        let dispatches = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/invoke", listener.local_addr().unwrap());
        let upstream = Router::new().route(
            "/invoke",
            post({
                let dispatches = Arc::clone(&dispatches);
                let started = Arc::clone(&started);
                move |Json(body): Json<Value>| {
                    let mut gate = gate.clone();
                    let dispatches = Arc::clone(&dispatches);
                    let started = Arc::clone(&started);
                    async move {
                        if dispatches.fetch_add(1, Ordering::Relaxed) == 0 {
                            started.notify_one();
                        }
                        gate.wait_for(|open| *open).await.unwrap();
                        Json(body["input"].clone())
                    }
                }
            }),
        );
        let upstream = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        let server = TestServer::start(Config {
            rate_max_per_second: 100_000,
            ..in_memory_config()
        })
        .await;
        let registered = post_function(
            &server,
            &json!({
                "name": name, "image": "unused", "executionMode": "EXTERNAL",
                "endpointUrl": endpoint, "concurrency": 1, "queueSize": 512,
                "timeoutMs": 30000, "maxRetries": 0
            }),
        )
        .await;
        assert_eq!(registered.status, 201);

        let body = serde_json::to_vec(&json!({"input": input})).unwrap();
        let mut tickets = Vec::new();
        for index in 0..100 {
            let key = format!("key-{index}");
            let response = enqueue(&server, name, Some(&key), &[], &body).await;
            match response.status {
                202 => tickets.push(execution_id(&response)),
                429 if name == "large" => {
                    let error = response.json();
                    assert_eq!(error["error"], "INVOCATION_QUOTA_EXCEEDED");
                    assert_eq!(error["resource"], "input");
                    assert_eq!(response.header("Retry-After"), Some("1"));
                }
                _ => panic!("unexpected admission for {name}: {response:?}"),
            }
        }
        let admitted = tickets.len();
        if name == "large" {
            // A 512 KiB string plus its accounting overhead cannot fill the
            // 32 MiB per-function allocation with 64 whole requests.
            assert_eq!(admitted, 63);
        } else {
            assert_eq!(admitted, 100, "{name}");
        }
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .expect("one dispatch starts before the gate opens");
        assert_eq!(dispatches.load(Ordering::Relaxed), 1);
        let held = server.state.invocation_snapshot();
        assert_eq!(held.executions_global, admitted);
        assert_eq!(held.waiters_global, 0);
        assert_eq!(held.idempotency_keys_held, admitted);
        assert!(held.input_bytes_global <= Config::default().input_bytes_per_function);

        release.send(true).unwrap();
        wait_quiescent(&server).await;
        assert_eq!(dispatches.load(Ordering::Relaxed), admitted);
        let latest = wait_terminal(&server, tickets.last().unwrap()).await.json();
        assert_eq!(latest["status"], "success");
        assert_eq!(latest["output"], input);
        let replay = enqueue(&server, name, Some("key-0"), &[], &body).await;
        if replay.status == 202 {
            assert_eq!(execution_id(&replay), tickets[0]);
            assert_eq!(replay.json()["status"], "success");
        } else {
            assert_eq!(name, "large", "unexpected replay for {name}");
            assert_eq!(replay.status, 410, "{replay:?}");
        }
        wait_quiescent(&server).await;
        assert_eq!(dispatches.load(Ordering::Relaxed), admitted);
        println!(
            "P07-HTTP-T2 shape={name} admitted={admitted} refused={} replay={} drain=0",
            100 - admitted,
            replay.status
        );
        server.shutdown().await;
        upstream.abort();
    }
}

#[tokio::test]
async fn direct_profile_refuses_fresh_async_but_replays_settled_202() {
    let server = TestServer::start(Config {
        admission_profile: nanofaas_control_plane::config::AdmissionProfile::Direct,
        async_enabled: true,
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&server, "direct", 0).await.status, 201);

    let fresh = enqueue(&server, "direct", None, &[], br#"{"input":1}"#).await;
    assert_eq!(fresh.status, 429, "{}", fresh.text());
    assert!(fresh.body.is_empty());
    assert_eq!(server.state.invocation_snapshot().executions_global, 0);

    // A keyed synchronous execution settles under the DIRECT profile; the async
    // replay of that key is still served as 202.
    let headers = vec![("Idempotency-Key".to_string(), "direct-key".to_string())];
    let sync = request(
        server.api_addr,
        "POST",
        "/v1/functions/direct:invoke",
        &{
            let mut all = json_headers();
            all.extend_from_slice(&headers);
            all
        },
        br#"{"input":5}"#,
    )
    .await;
    assert_eq!(sync.status, 200, "{}", sync.text());
    let id = execution_id(&sync);
    let replay = enqueue(
        &server,
        "direct",
        Some("direct-key"),
        &[],
        br#"{"input":6}"#,
    )
    .await;
    assert_eq!(replay.status, 202, "{}", replay.text());
    assert_eq!(execution_id(&replay), id);
    assert_eq!(replay.json()["status"], "success");
    assert_eq!(replay.json()["output"], 5);
    assert!(replay.header("x-execution-id").is_none());
    wait_quiescent(&server).await;
    server.shutdown().await;
}

fn refusal_profile_config(profile: nanofaas_control_plane::config::AdmissionProfile) -> Config {
    Config {
        admission_profile: profile,
        async_enabled: false,
        ..in_memory_config()
    }
}

/// Java's `EngineInvocationEnqueuer` refuses retry publication for DIRECT and
/// for SYNC_QUEUE without its gateway, while the initial synchronous
/// invocation still falls back to direct dispatch. A retryable transport
/// failure must therefore produce one physical call and the preceding terminal
/// answer, with no cold metadata, instead of a second attempt.
async fn assert_profile_refuses_transport_retry(
    profile: nanofaas_control_plane::config::AdmissionProfile,
    name: &str,
) {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![
            ("Content-Type".to_string(), "application/json".to_string()),
            ("X-Cold-Start".to_string(), "true".to_string()),
            ("X-Init-Duration-Ms".to_string(), "42".to_string()),
        ],
        body: b"{}".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(refusal_profile_config(profile)).await;
    assert_eq!(
        register_external(&server, name, &upstream, 2).await.status,
        201
    );

    let mut headers = json_headers();
    headers.push(("Idempotency-Key".to_string(), format!("{name}-key")));
    headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
    let answer = request(
        server.api_addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(answer.status, 503, "{}", answer.text());
    assert_eq!(answer.json()["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(answer.json()["statusCode"], 503);
    assert_eq!(
        upstream.request_count(),
        1,
        "a refused retry must not make a second physical call"
    );
    let id = execution_id(&answer);

    wait_quiescent(&server).await;
    assert_eq!(
        server.state.invocation_snapshot().retry_waiting,
        0,
        "a refused retry must not leave a reservation"
    );
    let archived = get_status(&server, &id).await;
    assert_eq!(archived.json()["status"], "error", "{}", archived.text());
    assert_eq!(archived.json()["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(archived.json()["coldStart"], false, "{}", archived.text());
    assert_eq!(archived.json()["initDurationMs"], Value::Null);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn direct_profile_refuses_retry_after_a_transport_failure() {
    assert_profile_refuses_transport_retry(
        nanofaas_control_plane::config::AdmissionProfile::Direct,
        "direct-retry-refusal",
    )
    .await;
}

#[cfg(not(feature = "sync-queue"))]
#[tokio::test]
async fn sync_queue_without_gateway_refuses_retry_after_a_transport_failure() {
    assert_profile_refuses_transport_retry(
        nanofaas_control_plane::config::AdmissionProfile::SyncQueue,
        "sync-queue-retry-refusal",
    )
    .await;
}

/// A callback that prepares a retry on a held direct transport is refused at
/// publication: the caller receives the callback's preceding answer, the
/// physical attempt remains owned until it drains, and the late HTTP answer
/// cannot replace the settled outcome.
async fn assert_profile_refuses_callback_prepared_retry(
    profile: nanofaas_control_plane::config::AdmissionProfile,
    name: &str,
) {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""late-http""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(refusal_profile_config(profile)).await;
    assert_eq!(
        register_external(&server, name, &upstream, 2).await.status,
        201
    );

    let addr = server.api_addr;
    let path = format!("/v1/functions/{name}:invoke");
    let mut invoke_headers = json_headers();
    invoke_headers.push(("X-Timeout-Ms".to_string(), "5000".to_string()));
    let caller = tokio::spawn(async move {
        request(addr, "POST", &path, &invoke_headers, br#"{"input":"held"}"#).await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &{
            let mut all = json_headers();
            all.push(("X-Dispatch-Attempt".to_string(), "1".to_string()));
            all
        },
        br#"{"success":false,"error":{"code":"CALLBACK_FAILED","message":"keep me"},"statusCode":503}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());

    let answer = tokio::time::timeout(Duration::from_secs(3), caller)
        .await
        .expect("the refused retry must notify the caller immediately")
        .expect("caller task");
    assert_eq!(answer.status, 503, "{}", answer.text());
    assert_eq!(
        answer.json()["error"],
        json!({"code": "CALLBACK_FAILED", "message": "keep me"})
    );
    assert_eq!(upstream.request_count(), 1);

    // The logical outcome settled, but the held transport still owns one
    // physical reader and its input bytes.
    let held = server.state.invocation_snapshot();
    assert_eq!(held.executions_global, 0);
    assert!(held.input_bytes_global > 0);
    assert_eq!(held.concurrency_by_generation.values().sum::<usize>(), 1);
    let before = get_status(&server, &id).await;
    assert_eq!(before.json()["status"], "error");
    assert_eq!(before.json()["error"]["code"], "CALLBACK_FAILED");

    let _ = release.send(true);
    wait_quiescent(&server).await;
    assert_eq!(
        server.state.invocation_snapshot().retry_waiting,
        0,
        "a refused callback retry must not leave a reservation"
    );
    let after = get_status(&server, &id).await;
    assert_eq!(
        after.json(),
        before.json(),
        "late HTTP replaced the refused retry outcome"
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn direct_profile_refuses_a_callback_prepared_retry_until_physical_drain() {
    assert_profile_refuses_callback_prepared_retry(
        nanofaas_control_plane::config::AdmissionProfile::Direct,
        "direct-callback-refusal",
    )
    .await;
}

#[cfg(not(feature = "sync-queue"))]
#[tokio::test]
async fn sync_queue_without_gateway_refuses_a_callback_prepared_retry() {
    assert_profile_refuses_callback_prepared_retry(
        nanofaas_control_plane::config::AdmissionProfile::SyncQueue,
        "sync-queue-callback-refusal",
    )
    .await;
}

#[tokio::test]
async fn queued_initial_cap_one_returns_generic_500_and_rolls_back() {
    let server = TestServer::start(Config {
        max_input_references: 1,
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&server, "cap1", 0).await.status, 201);

    let response = enqueue(&server, "cap1", None, &[], br#"{"input":1}"#).await;
    assert_eq!(response.status, 500, "{}", response.text());
    let body = response.json();
    assert_eq!(body["error"], "INTERNAL_ERROR");
    assert_eq!(body["message"], "An unexpected error occurred");
    let snapshot = server.state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 0);
    assert_eq!(snapshot.input_references, 0);
    assert_eq!(server.state.queue_snapshot().pending, 0);

    // The synchronous FUNCTION_QUEUE door performs the same initial retain.
    let sync = request(
        server.api_addr,
        "POST",
        "/v1/functions/cap1:invoke",
        &json_headers(),
        br#"{"input":2}"#,
    )
    .await;
    assert_eq!(sync.status, 500, "{}", sync.text());
    assert_eq!(sync.json()["error"], "INTERNAL_ERROR");
    wait_quiescent(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn cap_two_dispatch_physical_refusal_is_warm_and_exhausts_retry() {
    let server = TestServer::start(Config {
        max_input_references: 2,
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&server, "cap2", 1).await.status, 201);
    let accepted = enqueue(&server, "cap2", None, &[], br#"{"input":1}"#).await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    let id = execution_id(&accepted);
    let terminal = wait_terminal(&server, &id).await;
    assert_eq!(terminal.json()["status"], "error");
    assert_eq!(
        terminal.json()["error"]["code"],
        "INPUT_CAPACITY_EXHAUSTED",
        "{}",
        terminal.text()
    );
    assert_eq!(
        terminal.json()["error"]["message"],
        "canonical input reader limit reached"
    );
    wait_quiescent(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn cap_three_callback_retry_is_published_after_its_backoff_and_succeeds() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""ok""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        max_input_references: 3,
        retry_initial_backoff: Duration::from_millis(200),
        retry_max_backoff: Duration::from_millis(200),
        ..in_memory_config()
    })
    .await;
    assert_eq!(
        register_external(&server, "retry", &upstream, 1)
            .await
            .status,
        201
    );

    let accepted = enqueue(&server, "retry", None, &[], br#"{"input":1}"#).await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    let id = execution_id(&accepted);
    assert!(
        upstream.wait_for_requests(1, Duration::from_secs(3)).await,
        "the first physical attempt must reach the upstream"
    );
    // The first transport holds its physical reader while the callback prepares
    // the next attempt (base + physical + queued = 3).
    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &{
            let mut all = json_headers();
            all.push(("X-Dispatch-Attempt".to_string(), "1".to_string()));
            all
        },
        br#"{"success":false,"error":{"code":"RETRYABLE","message":"first"}}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());

    // The retry is delayed by its not-before instant.
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        upstream.request_count(),
        1,
        "a retry must not dispatch before its backoff"
    );

    let _ = release_tx.send(true);
    assert!(
        upstream.wait_for_requests(2, Duration::from_secs(3)).await,
        "the retry must dispatch after the backoff"
    );
    let terminal = wait_terminal(&server, &id).await;
    assert_eq!(terminal.json()["status"], "success", "{}", terminal.text());
    assert_eq!(terminal.json()["output"], "ok");
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn cap_three_retry_dispatch_while_old_physical_is_held_is_warm_refusal() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""late""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        max_input_references: 3,
        retry_initial_backoff: Duration::from_millis(20),
        retry_max_backoff: Duration::from_millis(20),
        ..in_memory_config()
    })
    .await;
    assert_eq!(
        register_external(&server, "strand", &upstream, 1)
            .await
            .status,
        201
    );
    let accepted = enqueue(&server, "strand", None, &[], br#"{"input":1}"#).await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    let id = execution_id(&accepted);
    assert!(
        upstream.wait_for_requests(1, Duration::from_secs(3)).await,
        "the physical attempt must be held"
    );

    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &{
            let mut all = json_headers();
            all.push(("X-Dispatch-Attempt".to_string(), "1".to_string()));
            all
        },
        br#"{"success":false,"error":{"code":"PRECEDING","message":"old failure"}}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());

    // cap3: the retry's queued reader fits (base + old physical + queued = 3),
    // but its physical reader would be the fourth and is refused warm while the
    // old transport still holds its reader.
    let terminal = wait_terminal(&server, &id).await;
    assert_eq!(terminal.json()["status"], "error");
    assert_eq!(
        terminal.json()["error"]["code"],
        "INPUT_CAPACITY_EXHAUSTED",
        "{}",
        terminal.text()
    );
    assert_eq!(
        upstream.request_count(),
        1,
        "the refused retry must not dispatch a second request"
    );

    let _ = release_tx.send(true);
    wait_quiescent(&server).await;
    // The late transport answer cannot replace the selected outcome.
    let after = get_status(&server, &id).await;
    assert_eq!(after.status, 200);
    assert_eq!(after.json()["error"]["code"], "INPUT_CAPACITY_EXHAUSTED");
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn cap_four_retry_dispatch_overlaps_the_old_physical_reader() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""ok""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        max_input_references: 4,
        retry_initial_backoff: Duration::from_millis(20),
        retry_max_backoff: Duration::from_millis(20),
        ..in_memory_config()
    })
    .await;
    assert_eq!(
        register_external(&server, "peak", &upstream, 1)
            .await
            .status,
        201
    );
    let accepted = enqueue(&server, "peak", None, &[], br#"{"input":1}"#).await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    let id = execution_id(&accepted);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let canonical_bytes = server.state.invocation_snapshot().input_bytes_global;
    assert!(canonical_bytes > 0);

    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &{
            let mut all = json_headers();
            all.push(("X-Dispatch-Attempt".to_string(), "1".to_string()));
            all
        },
        br#"{"success":false,"error":{"code":"RETRYABLE","message":"first"}}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());

    // cap4: base + old physical + retry queued + retry physical = 4.
    assert!(
        upstream.wait_for_requests(2, Duration::from_secs(3)).await,
        "the retry must dispatch while the old physical reader is held"
    );
    assert_eq!(
        server.state.invocation_snapshot().input_bytes_global,
        canonical_bytes,
        "overlapping readers share one canonical-input reservation"
    );
    let _ = release_tx.send(true);
    let terminal = wait_terminal(&server, &id).await;
    assert_eq!(terminal.json()["status"], "success", "{}", terminal.text());
    assert_eq!(terminal.json()["output"], "ok");
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn queued_sync_waiter_timeout_does_not_cancel_the_shared_execution() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""eventual""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(
        register_external(&server, "slow", &upstream, 0)
            .await
            .status,
        201
    );

    let invoke = request(
        server.api_addr,
        "POST",
        "/v1/functions/slow:invoke",
        &{
            let mut all = json_headers();
            all.push(("X-Timeout-Ms".to_string(), "50".to_string()));
            all.push(("Idempotency-Key".to_string(), "waiter-key".to_string()));
            all
        },
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(invoke.status, 408, "{}", invoke.text());
    let id = execution_id(&invoke);

    let _ = release_tx.send(true);
    let terminal = wait_terminal(&server, &id).await;
    assert_eq!(terminal.json()["status"], "success", "{}", terminal.text());
    assert_eq!(terminal.json()["output"], "eventual", "{}", terminal.text());
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn queue_size_one_refuses_a_second_pending_async_admission() {
    use scripted_http::{Fixture, Gate, Reply};
    use std::sync::Arc;

    let upstream = Fixture::start().await;
    let held = Arc::new(Gate::new(2));
    upstream.push("POST", "/invoke", Reply::Json(200, json!("ok")));
    upstream.push(
        "POST",
        "/invoke",
        Reply::Gate {
            gate: Arc::clone(&held),
            response: Box::new(Reply::Json(200, json!("ok"))),
        },
    );
    upstream.push("POST", "/invoke", Reply::Json(200, json!("ok")));
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(
        post_function(
            &server,
            &json!({
                "name": "qsize",
                "image": "img:latest",
                "executionMode": "EXTERNAL",
                "endpointUrl": format!("http://{}/invoke", upstream.addr),
                "concurrency": 1,
                "queueSize": 1,
                "maxRetries": 0
            })
        )
        .await
        .status,
        201
    );

    let mut keyed_headers = json_headers();
    keyed_headers.push(("Idempotency-Key".into(), "completed".into()));
    let seed = request(
        server.api_addr,
        "POST",
        "/v1/functions/qsize:invoke",
        &keyed_headers,
        br#"{"input":0}"#,
    )
    .await;
    assert_eq!(seed.status, 200);
    let seed_id = execution_id(&seed);
    assert_eq!(seed.json()["status"], "success");
    wait_quiescent(&server).await;

    let first = enqueue(&server, "qsize", None, &[], br#"{"input":1}"#).await;
    assert_eq!(first.status, 202, "{}", first.text());
    tokio::time::timeout(Duration::from_secs(3), async {
        while upstream.requests().len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the next request must reach the held backend");

    let second = enqueue(&server, "qsize", None, &[], br#"{"input":2}"#).await;
    assert_eq!(second.status, 202, "{}", second.text());
    // The second ticket is pending because the only concurrency slot is held.
    let deadline = Instant::now() + Duration::from_secs(3);
    while server.state.queue_snapshot().pending == 0 {
        assert!(Instant::now() < deadline, "the second ticket never queued");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let id = execution_id(&second);
    let queued = get_status(&server, &id).await;
    assert_eq!(queued.status, 200, "{}", queued.text());
    assert_eq!(queued.json()["executionId"], id);
    assert_eq!(queued.json()["status"], "queued");
    let third = enqueue(&server, "qsize", None, &[], br#"{"input":3}"#).await;
    assert_eq!(third.status, 429, "{}", third.text());
    assert!(third.body.is_empty());

    let before = server.state.invocation_snapshot();
    assert_eq!(before.executions_global, 2);
    for key in [None, Some(""), Some("   "), Some("\t")] {
        let mut headers = json_headers();
        if let Some(key) = key {
            headers.push(("Idempotency-Key".into(), key.into()));
        }
        let refused = request(
            server.api_addr,
            "POST",
            "/v1/functions/qsize:invoke",
            &headers,
            br#"{"input":3}"#,
        )
        .await;
        assert_eq!(refused.status, 429, "key={key:?}: {}", refused.text());
        assert!(refused.body.is_empty());
        assert!(refused.header("x-execution-id").is_none());
        assert_eq!(server.state.invocation_snapshot(), before);
    }

    let replay = request(
        server.api_addr,
        "POST",
        "/v1/functions/qsize:invoke",
        &keyed_headers,
        br#"{"input":4}"#,
    )
    .await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(execution_id(&replay), seed_id);
    assert_eq!(replay.json()["output"], "ok");
    assert_eq!(server.state.invocation_snapshot().executions_global, 2);
    assert_eq!(server.state.queue_snapshot().pending, 1);
    assert_eq!(upstream.requests().len(), 2);
    let scrape = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(scrape.status, 200);
    let metrics = scrape.text();
    for sample in [
        r#"function_admitted_total{function="qsize",path="sync"} 1"#,
        r#"function_admitted_total{function="qsize",path="async"} 2"#,
        r#"function_refused_total{function="qsize",path="sync"} 4"#,
        r#"function_refused_total{function="qsize",path="async"} 1"#,
        r#"function_replayed_total{function="qsize",path="sync"} 1"#,
        r#"function_enqueue_total{function="qsize"} 3"#,
    ] {
        assert!(
            metrics.lines().any(|line| line == sample),
            "missing {sample}"
        );
    }

    tokio::time::timeout(Duration::from_secs(3), held.arrive_and_wait())
        .await
        .unwrap();
    wait_terminal(&server, &execution_id(&first)).await;
    wait_terminal(&server, &execution_id(&second)).await;
    wait_quiescent(&server).await;
    assert_eq!(upstream.requests().len(), 3);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn deleting_a_function_settles_its_pending_async_ticket_as_function_removed() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""ok""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(
        post_function(
            &server,
            &json!({
                "name": "removed",
                "image": "img:latest",
                "executionMode": "EXTERNAL",
                "endpointUrl": format!("{}/invoke", upstream.url()),
                "concurrency": 1,
                "maxRetries": 0
            })
        )
        .await
        .status,
        201
    );
    let first = enqueue(&server, "removed", None, &[], br#"{"input":1}"#).await;
    assert_eq!(first.status, 202, "{}", first.text());
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let second = enqueue(&server, "removed", None, &[], br#"{"input":2}"#).await;
    assert_eq!(second.status, 202, "{}", second.text());

    let deleted = request(server.api_addr, "DELETE", "/v1/functions/removed", &[], &[]).await;
    assert_eq!(deleted.status, 204, "{}", deleted.text());
    let second_terminal = wait_terminal(&server, &execution_id(&second)).await;
    assert_eq!(second_terminal.json()["status"], "error");
    assert_eq!(
        second_terminal.json()["error"]["code"],
        "FUNCTION_REMOVED",
        "{}",
        second_terminal.text()
    );

    let _ = release_tx.send(true);
    wait_terminal(&server, &execution_id(&first)).await;
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn sync_queued_callback_notifies_the_waiting_caller() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""late""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(
        register_external(&server, "callback", &upstream, 0)
            .await
            .status,
        201
    );
    let caller = {
        let addr = server.api_addr;
        tokio::spawn(async move {
            request(
                addr,
                "POST",
                "/v1/functions/callback:invoke",
                &json_headers(),
                br#"{"input":1}"#,
            )
            .await
        })
    };
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream carries the execution id")
        .to_string();
    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &json_headers(),
        br#"{"success":true,"output":"callback"}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());
    let answer = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .expect("the callback must notify the waiting caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["status"], "success");
    assert_eq!(answer.json()["output"], "callback");
    let _ = release_tx.send(true);
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn shutdown_drains_a_queued_transport_and_releases_every_owner() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""late""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(
        register_external(&server, "shutdown", &upstream, 0)
            .await
            .status,
        201
    );
    let accepted = enqueue(&server, "shutdown", None, &[], br#"{"input":1}"#).await;
    assert_eq!(accepted.status, 202, "{}", accepted.text());
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);

    let state = server.state.clone();
    server.shutdown().await;
    let snapshot = state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 0);
    assert_eq!(snapshot.input_references, 0);
    assert_eq!(snapshot.live, 0);
    assert_eq!(state.queue_snapshot().pending, 0);
    assert_eq!(state.queue_snapshot().claimed, 0);
    assert_eq!(state.queue_snapshot().submitting, 0);
    drop(release_tx);
    upstream.shutdown().await;
}

#[tokio::test]
async fn served_openapi_contains_the_async_overlay() {
    let server = TestServer::start(in_memory_config()).await;
    let response = request(server.api_addr, "GET", "/openapi.yaml", &[], &[]).await;
    assert_eq!(response.status, 200);
    let document: Value = serde_json::from_slice(&response.body).expect("served OpenAPI JSON");
    let operation = &document["paths"]["/v1/functions/{name}:enqueue"]["post"];
    assert_eq!(
        operation["responses"]["202"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/EnqueueResponse"
    );
    assert!(
        operation["responses"].get("501").is_none(),
        "the async feature must remove the core 501"
    );
    assert!(operation["responses"].get("429").is_some());
    assert!(operation["responses"].get("500").is_some());
    assert!(document["components"]["schemas"]["EnqueueResponse"].is_object());
    server.shutdown().await;
}

#[tokio::test]
async fn queued_execution_expires_and_releases_every_owner() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#""late""#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        max_lifetime: Duration::from_millis(400),
        ..in_memory_config()
    })
    .await;
    assert_eq!(
        post_function(
            &server,
            &json!({
                "name": "expire",
                "image": "img:latest",
                "executionMode": "EXTERNAL",
                "endpointUrl": format!("{}/invoke", upstream.url()),
                "concurrency": 1,
                "timeoutMs": 300,
                "maxRetries": 0
            })
        )
        .await
        .status,
        201
    );
    let first = enqueue(&server, "expire", None, &[], br#"{"input":1}"#).await;
    assert_eq!(first.status, 202, "{}", first.text());
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    // The second ticket waits for the only concurrency slot, then dispatches
    // after the first attempt times out. Its own transport deadline is later
    // than the execution lifetime, so maintenance owns the conclusion.
    let second = enqueue(&server, "expire", None, &[], br#"{"input":2}"#).await;
    assert_eq!(second.status, 202, "{}", second.text());
    let id = execution_id(&second);
    assert!(
        upstream.wait_for_requests(2, Duration::from_secs(3)).await,
        "the second ticket must dispatch after the first attempt times out"
    );

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let status = get_status(&server, &id).await;
        if status.status == 200 && status.json()["status"] == "error" {
            assert_eq!(status.json()["error"]["code"], "EXECUTION_EXPIRED");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "execution did not expire: {}",
            status.text()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let _ = release_tx.send(true);
    wait_terminal(&server, &execution_id(&first)).await;
    wait_quiescent(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}
