//! Independent M2 review, derived from AttemptCoordinatorTest's physical-drain
//! ownership contract and ExecutionRecord's compact keyless SYNC outcome.
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::json;
use tokio::sync::watch;
use tokio::time::{Duration, sleep, timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_notifies_waiter_without_releasing_held_transport_capacity() {
    callback_race(false, 418).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_still_owns_transport_after_callback_selected_terminal_outcome() {
    callback_race(true, 418).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_callback_status_is_preserved_in_json_but_never_used_as_http_status() {
    for status in [-1, 0, 999, 65536] {
        callback_race(false, status).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_error_preserves_nullable_fields_instead_of_inventing_empty_strings() {
    // ErrorInfo is an unconstrained Java record of nullable Strings. The
    // InvocationResult default applies only when the error object itself is null.
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    let headers = vec![("Content-Type".into(), "application/json".into())];
    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers,
        &serde_json::to_vec(&json!({
            "name": "review", "image": "unused", "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(), "maxRetries": 0, "timeoutMs": 30000
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registration.status, 201);
    let addr = server.api_addr;
    let caller_headers = headers.clone();
    let caller = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/review:invoke",
            &caller_headers,
            br#"{"input":"original"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let callback = request(
        addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &headers,
        br#"{"success":false,"error":{}}"#,
    )
    .await;
    assert_eq!(callback.status, 204);
    let answer = timeout(Duration::from_secs(2), caller)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer.status, 200);
    assert_eq!(answer.json()["status"], "error");
    assert_eq!(answer.json()["error"], json!({"code":null,"message":null}));
    let stored = request(addr, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    assert_eq!(stored.json()["error"], answer.json()["error"]);
    release.send(true).unwrap();
    server.shutdown().await;
    upstream.shutdown().await;
}

async fn callback_race(shutdown_before_drain: bool, selected_status: i32) {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#""late-http""#.to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    let headers = vec![("Content-Type".into(), "application/json".into())];
    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers,
        &serde_json::to_vec(&json!({
            "name": "review", "image": "unused", "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(), "maxRetries": 0,
            "concurrency": 1, "timeoutMs": 30000
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());
    let addr = server.api_addr;
    let caller_headers = headers.clone();
    let caller = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/review:invoke",
            &caller_headers,
            br#"{"input":"original"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let callback = request(
        addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &headers,
        &serde_json::to_vec(&json!({
            "success": true, "output": "callback", "statusCode": selected_status,
            "headers": {"X-Review": "kept", "Content-Type": "text/plain",
                        "X-NanoFaaS-Terminal-Execution-Id": "linked-execution"}
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());
    let answer = timeout(Duration::from_secs(2), caller)
        .await
        .unwrap()
        .unwrap();
    let valid_status = (200..=599).contains(&selected_status);
    assert_eq!(
        answer.status,
        if valid_status {
            selected_status as u16
        } else {
            200
        }
    );
    assert_eq!(answer.json()["statusCode"], selected_status);
    assert_eq!(answer.json()["output"], "callback");
    // Callback result maps pass through InvocationResponseMapper; unlike raw
    // upstream response headers they are not filtered by ALLOWED_RESPONSE_HEADERS.
    assert_eq!(answer.header("x-review"), Some("kept"));
    assert_eq!(
        answer.header("x-nanofaas-function-status"),
        valid_status.then_some("true")
    );
    assert_eq!(answer.json()["headers"]["x-review"], "kept");
    assert_eq!(answer.json()["headers"]["content-type"], "text/plain");
    assert!(
        answer
            .header("content-type")
            .unwrap()
            .starts_with("application/json")
    );
    assert_eq!(
        server
            .state
            .invocation_snapshot()
            .concurrency_by_generation
            .values()
            .sum::<usize>(),
        1
    );
    // InvocationQuotaLifecycleIntegrationTest explicitly frees the logical
    // execution reservation at settlement, retaining input until physical drain.
    let settled = server.state.invocation_snapshot();
    assert_eq!(
        settled.executions_global, 0,
        "logical quota held after callback settlement"
    );
    assert!(
        settled.input_bytes_global > 0,
        "physical input released before drain"
    );
    let saturated = request(
        addr,
        "POST",
        "/v1/functions/review:invoke",
        &headers,
        br#"{"input":"second"}"#,
    )
    .await;
    assert_eq!(saturated.status, 429);
    assert_eq!(upstream.request_count(), 1);
    let before = request(addr, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    assert_eq!(before.status, 200);
    assert_eq!(before.json()["status"], "success");
    assert_eq!(before.json().get("output"), Some(&serde_json::Value::Null));
    // ExecutionRecord.toOutcome drops the body but preserves the status and
    // the one terminal-execution header, even for a keyless SYNC invocation.
    assert_eq!(
        before.json()["statusCode"],
        if selected_status == 0 {
            // Java Outcome.NO_STATUS is zero, unlike the caller's original result.
            serde_json::Value::Null
        } else {
            json!(selected_status)
        }
    );
    assert_eq!(
        before.json()["headers"],
        json!({
            "x-nanofaas-terminal-execution-id": "linked-execution"
        })
    );
    if shutdown_before_drain {
        let state = server.state.clone();
        timeout(Duration::from_secs(3), server.shutdown())
            .await
            .expect("shutdown lost the logically completed transport");
        timeout(Duration::from_secs(3), async {
            while {
                let snapshot = state.invocation_snapshot();
                snapshot.input_bytes_global != 0 || !snapshot.concurrency_by_generation.is_empty()
            } {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("shutdown left execution ownership alive");
        let snapshot = state.invocation_snapshot();
        assert!(snapshot.concurrency_by_generation.is_empty());
        assert_eq!(snapshot.input_bytes_global, 0);
        upstream.shutdown().await;
        return;
    }
    release.send(true).unwrap();
    timeout(Duration::from_secs(3), async {
        while !server
            .state
            .invocation_snapshot()
            .concurrency_by_generation
            .is_empty()
        {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    let after = request(addr, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    assert_eq!(
        after.json(),
        before.json(),
        "late HTTP completion overwrote the selected outcome"
    );
    server.shutdown().await;
    upstream.shutdown().await;
}
