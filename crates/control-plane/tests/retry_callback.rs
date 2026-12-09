//! M2 Task 2a: single-attempt completion and callback ownership.
//!
//! The oracles are the pinned Java sources: `InvocationController.completeExecution`
//! (`X-Dispatch-Attempt` parsing and 204 responses), `AttemptCompletion.completeUnderLock`
//! (positive-attempt fencing, terminal idempotence), `ExecutionLifecycle.settle`
//! (logical completion) and `AttemptCoordinator`'s physical-drain ownership.
//! A callback selects the logical outcome and wakes the caller, but the physical
//! transport keeps its execution/input/concurrency ownership until it drains.
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request};
use nanofaas_control_plane::{Config, InvocationSnapshot};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(2);

fn experimental() -> Config {
    Config {
        experimental_in_memory: true,
        ..common::direct_default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

async fn register(server: &TestServer, name: &str, endpoint: &str, extra: Value) -> HttpResponse {
    let mut spec = json!({
        "name": name,
        "image": "example:latest",
        "executionMode": "EXTERNAL",
        "endpointUrl": endpoint,
        "maxRetries": 0
    });
    if let Value::Object(extra) = extra {
        for (key, value) in extra {
            spec[key] = value;
        }
    }
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&spec).expect("registration body"),
    )
    .await
}

async fn register_ok(server: &TestServer, name: &str, endpoint: &str, extra: Value) {
    let response = register(server, name, endpoint, extra).await;
    assert_eq!(response.status, 201, "{}", response.text());
}

async fn invoke(
    addr: SocketAddr,
    name: &str,
    input: &[u8],
    extra: &[(String, String)],
) -> HttpResponse {
    let mut headers = json_headers();
    headers.extend_from_slice(extra);
    request(
        addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        input,
    )
    .await
}

async fn invoke_json(
    addr: SocketAddr,
    name: &str,
    input: Value,
    extra: &[(String, String)],
) -> HttpResponse {
    let body = serde_json::to_vec(&json!({ "input": input })).expect("invocation body");
    invoke(addr, name, &body, extra).await
}

async fn callback(
    addr: SocketAddr,
    execution_id: &str,
    attempt: Option<&str>,
    body: &[u8],
) -> HttpResponse {
    let mut headers = json_headers();
    if let Some(attempt) = attempt {
        headers.push(("X-Dispatch-Attempt".to_string(), attempt.to_string()));
    }
    request(
        addr,
        "POST",
        &format!("/v1/internal/executions/{execution_id}:complete"),
        &headers,
        body,
    )
    .await
}

async fn callback_json(
    addr: SocketAddr,
    execution_id: &str,
    attempt: Option<&str>,
    body: Value,
) -> HttpResponse {
    callback(
        addr,
        execution_id,
        attempt,
        &serde_json::to_vec(&body).expect("callback body"),
    )
    .await
}

async fn get_status(addr: SocketAddr, execution_id: &str) -> HttpResponse {
    request(
        addr,
        "GET",
        &format!("/v1/executions/{execution_id}"),
        &[],
        &[],
    )
    .await
}

async fn wait_snapshot(
    server: &TestServer,
    limit: Duration,
    predicate: impl Fn(&InvocationSnapshot) -> bool,
) -> InvocationSnapshot {
    let deadline = Instant::now() + limit;
    loop {
        let snapshot = server.state.invocation_snapshot();
        if predicate(&snapshot) {
            return snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "snapshot condition not met within {limit:?}: {snapshot:?}"
        );
        sleep(POLL).await;
    }
}

async fn wait_owners_zero(server: &TestServer) -> InvocationSnapshot {
    wait_snapshot(server, WAIT, |snapshot| {
        snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.waiters_global == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await
}

fn concurrency_in_flight(snapshot: &InvocationSnapshot) -> usize {
    snapshot.concurrency_by_generation.values().sum()
}

async fn wait_concurrency_zero(server: &TestServer) {
    wait_snapshot(server, WAIT, |snapshot| {
        snapshot.concurrency_by_generation.is_empty()
    })
    .await;
}

fn gated_upstream(release: watch::Receiver<bool>, body: &'static [u8]) -> FakeUpstreamConfig {
    FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: body.to_vec(),
        release: Some(release),
        ..FakeUpstreamConfig::default()
    }
}

fn execution_id_from(response: &HttpResponse) -> String {
    response
        .header("x-execution-id")
        .expect("execution id header")
        .to_string()
}

/// A callback completes the shared execution and wakes the caller while the
/// gated upstream transport still owns its concurrency slot. The slot returns
/// only when the transport drains, and the late HTTP answer cannot replace the
/// callback-selected outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_completes_held_caller_and_keeps_capacity_until_drain() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late-http""#)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fn",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke_json(addr, "fn", json!("original"), &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    let callback_response = callback_json(
        addr,
        &execution_id,
        Some("1"),
        json!({"success": true, "output": "callback"}),
    )
    .await;
    assert_eq!(
        callback_response.status,
        204,
        "{}",
        callback_response.text()
    );

    let answer = timeout(Duration::from_secs(2), caller)
        .await
        .expect("the callback must wake the held caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["status"], "success");
    assert_eq!(answer.json()["output"], "callback");
    assert_eq!(answer.header("x-execution-id"), Some(execution_id.as_str()));
    assert!(answer.header("x-nanofaas-function-status").is_none());
    assert!(answer.header("x-nanofaas-encoding").is_none());

    let snapshot = server.state.invocation_snapshot();
    assert_eq!(
        concurrency_in_flight(&snapshot),
        1,
        "physical capacity must stay reserved until the transport drains: {snapshot:?}"
    );
    assert_eq!(snapshot.live, 0, "the logical execution is settled");
    assert_eq!(snapshot.outcomes, 1);
    // InvocationQuotaLifecycleIntegrationTest frees the logical execution
    // reservation at settlement while the physical input stays charged.
    assert_eq!(
        snapshot.executions_global, 0,
        "logical execution quota held after callback settlement: {snapshot:?}"
    );
    assert!(
        snapshot.input_bytes_global > 0,
        "physical input released before the transport drained: {snapshot:?}"
    );
    assert_eq!(upstream.request_count(), 1);

    let saturated = invoke_json(addr, "fn", json!("second"), &[]).await;
    assert_eq!(saturated.status, 429, "{}", saturated.text());
    assert_eq!(upstream.request_count(), 1);

    let before = get_status(addr, &execution_id).await;
    assert_eq!(before.status, 200, "{}", before.text());
    assert_eq!(before.json()["status"], "success");
    assert_eq!(before.json()["output"], Value::Null);

    release.send(true).expect("release upstream gate");
    wait_concurrency_zero(&server).await;
    let after = get_status(addr, &execution_id).await;
    assert_eq!(
        after.json(),
        before.json(),
        "the late HTTP answer overwrote the selected outcome"
    );

    // The slot is really free again: a third invocation reaches the now-open upstream.
    let third = invoke_json(addr, "fn", json!("third"), &[]).await;
    assert_eq!(third.status, 200, "{}", third.text());
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// An ordinary HTTP-first completion is immediately visible as terminal and a
/// later callback (valid or unspecified attempt) cannot replace it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_first_completion_is_not_replaced_by_callback() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"ok":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fast",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let response = invoke_json(server.api_addr, "fast", json!("p"), &[]).await;
    assert_eq!(response.status, 200, "{}", response.text());
    let execution_id = execution_id_from(&response);
    let terminal = get_status(server.api_addr, &execution_id).await;
    assert_eq!(terminal.json()["status"], "success");
    assert_eq!(terminal.json()["output"], Value::Null);

    for attempt in [Some("1"), None] {
        let callback_response = callback_json(
            server.api_addr,
            &execution_id,
            attempt,
            json!({"success": true, "output": "late"}),
        )
        .await;
        assert_eq!(
            callback_response.status,
            204,
            "{}",
            callback_response.text()
        );
        let after = get_status(server.api_addr, &execution_id).await;
        assert_eq!(
            after.json(),
            terminal.json(),
            "a late callback replaced the HTTP-first outcome"
        );
    }
    assert_eq!(upstream.request_count(), 1);
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A positive attempt that does not match the current attempt is fenced. One
/// physical attempt is number 1; attempt 2 is stale in 2a.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_positive_attempt_does_not_mutate_the_execution() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fn",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move {
        invoke_json(
            addr,
            "fn",
            json!("p"),
            &[("X-Timeout-Ms".into(), "10".into())],
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();
    let timed_out = caller.await.expect("caller task");
    assert_eq!(timed_out.status, 408, "{}", timed_out.text());
    assert_eq!(
        get_status(addr, &execution_id).await.json()["status"],
        "running"
    );

    let stale = callback_json(
        addr,
        &execution_id,
        Some("2"),
        json!({"success": true, "output": "stale"}),
    )
    .await;
    assert_eq!(stale.status, 204, "{}", stale.text());
    let after_stale = get_status(addr, &execution_id).await;
    assert_eq!(
        after_stale.json()["status"],
        "running",
        "a stale attempt completed the current attempt"
    );
    assert_eq!(after_stale.json()["output"], Value::Null);

    let accepted = callback_json(
        addr,
        &execution_id,
        Some("1"),
        json!({"success": true, "output": "accepted"}),
    )
    .await;
    assert_eq!(accepted.status, 204, "{}", accepted.text());
    let terminal = get_status(addr, &execution_id).await;
    assert_eq!(terminal.json()["status"], "success");
    assert_eq!(terminal.json()["output"], Value::Null);

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// Absent, blank, unparsable, non-positive and overflowing attempt headers use
/// Java's unspecified legacy path: they may complete the current attempt and
/// are never a 4xx rejection or an implicit fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unspecified_attempt_values_use_legacy_completion() {
    for attempt in [
        None,
        Some(""),
        Some("not-an-int"),
        Some("0"),
        Some("-1"),
        Some("2147483648"),
    ] {
        let (release, gate) = watch::channel(false);
        let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
        let server = TestServer::start(experimental()).await;
        register_ok(
            &server,
            "fn",
            &upstream.url(),
            json!({"concurrency": 1, "timeoutMs": 30_000}),
        )
        .await;

        let addr = server.api_addr;
        let caller = tokio::spawn(async move {
            invoke_json(
                addr,
                "fn",
                json!("p"),
                &[("X-Timeout-Ms".into(), "10".into())],
            )
            .await
        });
        assert!(upstream.wait_for_requests(1, WAIT).await);
        let execution_id = upstream.requests()[0]
            .header("x-execution-id")
            .expect("upstream execution id")
            .to_string();
        assert_eq!(caller.await.expect("caller task").status, 408);

        let response = callback_json(
            addr,
            &execution_id,
            attempt,
            json!({"success": true, "output": "legacy"}),
        )
        .await;
        assert_eq!(
            response.status,
            204,
            "attempt {attempt:?} must not be rejected: {}",
            response.text()
        );
        let terminal = get_status(addr, &execution_id).await;
        assert_eq!(
            terminal.json()["status"],
            "success",
            "attempt {attempt:?} did not use the legacy completion path"
        );
        assert_eq!(terminal.json()["output"], Value::Null);

        release.send(true).expect("release upstream gate");
        wait_owners_zero(&server).await;
        server.shutdown().await;
        upstream.shutdown().await;
    }
}

/// Positive values accepted by `Integer.parseInt` without trimming: `+1` and
/// leading zeros are accepted, the maximum signed 32-bit value is a positive
/// (stale) attempt, and wire OWS is removed by the HTTP transport before the
/// controller sees it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn positive_attempt_parsing_matches_java_integer_semantics() {
    // Accepted as attempt 1: `+1`, `01`, and wire OWS around `1`.
    for attempt in [Some("+1"), Some("01"), Some(" 1 ")] {
        let (release, gate) = watch::channel(false);
        let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
        let server = TestServer::start(experimental()).await;
        register_ok(
            &server,
            "fn",
            &upstream.url(),
            json!({"concurrency": 1, "timeoutMs": 30_000}),
        )
        .await;
        let addr = server.api_addr;
        let caller = tokio::spawn(async move {
            invoke_json(
                addr,
                "fn",
                json!("p"),
                &[("X-Timeout-Ms".into(), "10".into())],
            )
            .await
        });
        assert!(upstream.wait_for_requests(1, WAIT).await);
        let execution_id = upstream.requests()[0]
            .header("x-execution-id")
            .expect("upstream execution id")
            .to_string();
        assert_eq!(caller.await.expect("caller task").status, 408);

        let response = callback_json(
            addr,
            &execution_id,
            attempt,
            json!({"success": true, "output": "accepted"}),
        )
        .await;
        assert_eq!(response.status, 204, "{}", response.text());
        assert_eq!(
            get_status(addr, &execution_id).await.json()["status"],
            "success",
            "attempt {attempt:?} must parse as the positive attempt 1"
        );
        release.send(true).expect("release upstream gate");
        wait_owners_zero(&server).await;
        server.shutdown().await;
        upstream.shutdown().await;
    }

    // The maximum signed 32-bit value parses as a positive but stale attempt.
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fn",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;
    let addr = server.api_addr;
    let caller = tokio::spawn(async move {
        invoke_json(
            addr,
            "fn",
            json!("p"),
            &[("X-Timeout-Ms".into(), "10".into())],
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();
    assert_eq!(caller.await.expect("caller task").status, 408);
    let max = callback_json(
        addr,
        &execution_id,
        Some("2147483647"),
        json!({"success": true, "output": "max"}),
    )
    .await;
    assert_eq!(max.status, 204, "{}", max.text());
    assert_eq!(
        get_status(addr, &execution_id).await.json()["status"],
        "running",
        "the maximum signed 32-bit attempt is positive and therefore stale"
    );
    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A late callback after the caller's 408 completes the shared execution; the
/// live status was running while the transport was held. Duplicates return 204
/// and never replace the selected outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_callback_after_waiter_timeout_completes_the_shared_execution() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "slow",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move {
        invoke_json(
            addr,
            "slow",
            json!("p"),
            &[("X-Timeout-Ms".into(), "10".into())],
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();
    let timed_out = caller.await.expect("caller task");
    assert_eq!(timed_out.status, 408, "{}", timed_out.text());
    assert_eq!(
        get_status(addr, &execution_id).await.json()["status"],
        "running"
    );

    let first = callback_json(
        addr,
        &execution_id,
        None,
        json!({"success": true, "output": "callback"}),
    )
    .await;
    assert_eq!(first.status, 204, "{}", first.text());
    let terminal = get_status(addr, &execution_id).await;
    assert_eq!(terminal.json()["status"], "success");
    assert_eq!(terminal.json()["output"], Value::Null);
    let settled = server.state.invocation_snapshot();
    assert_eq!(concurrency_in_flight(&settled), 1);
    assert_eq!(settled.executions_global, 0);
    assert!(settled.input_bytes_global > 0);

    let duplicate = callback_json(
        addr,
        &execution_id,
        None,
        json!({"success": true, "output": "duplicate"}),
    )
    .await;
    assert_eq!(duplicate.status, 204, "{}", duplicate.text());
    let after_duplicate = get_status(addr, &execution_id).await;
    assert_eq!(after_duplicate.json(), terminal.json());

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    let after_drain = get_status(addr, &execution_id).await;
    assert_eq!(
        after_drain.json(),
        terminal.json(),
        "the late HTTP answer replaced the callback outcome"
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A disconnected caller releases only its waiter. The callback still settles
/// the shared execution and the physical transport still drains.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_disconnect_does_not_cancel_callback_completion() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fn",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke_json(addr, "fn", json!("p"), &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();
    caller.abort();
    let _ = caller.await;

    wait_snapshot(&server, WAIT, |snapshot| snapshot.waiters_global == 0).await;
    let callback_response = callback_json(
        addr,
        &execution_id,
        Some("1"),
        json!({"success": true, "output": "callback"}),
    )
    .await;
    assert_eq!(
        callback_response.status,
        204,
        "{}",
        callback_response.text()
    );
    let terminal = get_status(addr, &execution_id).await;
    assert_eq!(terminal.json()["status"], "success");
    assert_eq!(terminal.json()["output"], Value::Null);
    assert_eq!(
        concurrency_in_flight(&server.state.invocation_snapshot()),
        1
    );

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// Shutdown after logical callback completion must still find and abort the
/// physical transport. The gated upstream is never released, so ownership can
/// reach zero only if shutdown cancelled the detached task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cancels_physical_transport_after_callback_completion() {
    let (_release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fn",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke_json(addr, "fn", json!("p"), &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();
    let callback_response = callback_json(
        addr,
        &execution_id,
        Some("1"),
        json!({"success": true, "output": "callback"}),
    )
    .await;
    assert_eq!(
        callback_response.status,
        204,
        "{}",
        callback_response.text()
    );
    let answer = timeout(Duration::from_secs(2), caller)
        .await
        .expect("callback must wake the caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(
        concurrency_in_flight(&server.state.invocation_snapshot()),
        1
    );

    let state = server.state.clone();
    server.shutdown().await;
    let deadline = Instant::now() + WAIT;
    loop {
        let snapshot = state.invocation_snapshot();
        if snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.concurrency_by_generation.is_empty()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "shutdown left physical ownership behind: {snapshot:?}"
        );
        sleep(POLL).await;
    }
    upstream.shutdown().await;
}

/// Delete/re-register creates a new generation. The old callback outcome and
/// its draining transport remain isolated from the new registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_recreate_isolates_old_callback_outcome_and_drain() {
    let (release, gate) = watch::channel(false);
    let old_upstream = FakeUpstream::start(gated_upstream(gate, br#""old-late""#)).await;
    let new_upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"new":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fn",
        &old_upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke_json(addr, "fn", json!("old"), &[]).await });
    assert!(old_upstream.wait_for_requests(1, WAIT).await);
    let old_execution_id = old_upstream.requests()[0]
        .header("x-execution-id")
        .expect("old execution id")
        .to_string();
    let callback_response = callback_json(
        addr,
        &old_execution_id,
        Some("1"),
        json!({"success": true, "output": "old-callback"}),
    )
    .await;
    assert_eq!(
        callback_response.status,
        204,
        "{}",
        callback_response.text()
    );
    let old_answer = timeout(Duration::from_secs(2), caller)
        .await
        .expect("callback must wake the caller")
        .expect("caller task");
    assert_eq!(old_answer.status, 200, "{}", old_answer.text());
    assert_eq!(old_answer.json()["output"], "old-callback");
    let old_terminal = get_status(addr, &old_execution_id).await;
    assert_eq!(old_terminal.json()["status"], "success");

    let deletion = request(addr, "DELETE", "/v1/functions/fn", &[], &[]).await;
    assert_eq!(deletion.status, 204, "{}", deletion.text());
    register_ok(
        &server,
        "fn",
        &new_upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let new_answer = invoke_json(addr, "fn", json!("new"), &[]).await;
    assert_eq!(new_answer.status, 200, "{}", new_answer.text());
    assert_eq!(new_answer.json()["output"], json!({"new": true}));
    assert_eq!(new_upstream.request_count(), 1);

    // The old execution id still resolves to the old outcome, and a duplicate
    // old callback cannot mutate it or attach to the new generation.
    let duplicate = callback_json(
        addr,
        &old_execution_id,
        Some("1"),
        json!({"success": true, "output": "replacement"}),
    )
    .await;
    assert_eq!(duplicate.status, 204, "{}", duplicate.text());
    assert_eq!(
        get_status(addr, &old_execution_id).await.json(),
        old_terminal.json()
    );
    assert_eq!(old_upstream.request_count(), 1);

    release.send(true).expect("release old upstream gate");
    wait_owners_zero(&server).await;
    server.shutdown().await;
    old_upstream.shutdown().await;
    new_upstream.shutdown().await;
}

/// Body binding and validation are unchanged by the removal of the callback
/// capability refusal: malformed JSON/null/empty are 400, unknown fields are
/// 400, wrong media type is 415, and a valid unknown execution still returns
/// 204.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_callback_bodies_are_rejected_before_completion() {
    let server = TestServer::start(experimental()).await;
    let addr = server.api_addr;

    for (content_type, body, expected) in [
        ("application/json", "{", 400),
        ("application/json", "", 400),
        ("application/json", "null", 400),
        ("application/json", r#"{"success":true,"unknown":1}"#, 400),
        ("application/json", r#"{"success":true,"error":"x"}"#, 400),
        (
            "application/json",
            r#"{"success":true,"statusCode":"abc"}"#,
            400,
        ),
        ("application/json", r#"{"success":true,"headers":[]}"#, 400),
        ("text/plain", "{}", 415),
        ("application/json", r#"{"success":true}"#, 204),
        ("application/json", r#"{"success":false}"#, 204),
    ] {
        let response = request(
            addr,
            "POST",
            "/v1/internal/executions/unknown:complete",
            &[("Content-Type".to_string(), content_type.to_string())],
            body.as_bytes(),
        )
        .await;
        assert_eq!(
            response.status,
            expected,
            "content type {content_type}, body {body:?}: {}",
            response.text()
        );
    }

    // A blank execution id is a path-variable validation failure, as Java's
    // @NotBlank maps to 400 before the callback is attempted.
    let blank_id = request(
        addr,
        "POST",
        "/v1/internal/executions/:complete",
        &json_headers(),
        br#"{"success":true}"#,
    )
    .await;
    assert_eq!(blank_id.status, 400, "{}", blank_id.text());
    server.shutdown().await;
}

/// Java `InvocationResult`'s compact constructor gives a failure without error
/// details the UNSPECIFIED_ERROR code. Every reader must see that error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failure_without_error_details_becomes_unspecified_error() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fn",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let addr = server.api_addr;
    let key = [("Idempotency-Key".into(), "bare-failure".into())];
    let original_key = key.clone();
    let caller =
        tokio::spawn(async move { invoke_json(addr, "fn", json!("p"), &original_key).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();
    let callback_response =
        callback_json(addr, &execution_id, Some("1"), json!({"success": false})).await;
    assert_eq!(
        callback_response.status,
        204,
        "{}",
        callback_response.text()
    );

    let answer = timeout(Duration::from_secs(2), caller)
        .await
        .expect("callback must wake the caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["status"], "error");
    assert_eq!(answer.json()["error"]["code"], "UNSPECIFIED_ERROR");
    assert_eq!(
        answer.json()["error"]["message"],
        "The function reported a failure without error details"
    );
    let terminal = get_status(addr, &execution_id).await;
    assert_eq!(terminal.json()["status"], "error");
    assert_eq!(terminal.json()["error"]["code"], "UNSPECIFIED_ERROR");
    assert_eq!(terminal.json()["output"], Value::Null);

    assert_eq!(
        concurrency_in_flight(&server.state.invocation_snapshot()),
        1
    );
    let replay = invoke_json(addr, "fn", json!("different"), &key).await;
    assert_eq!(replay.status, 200);
    assert_eq!(replay.header("x-execution-id"), Some(execution_id.as_str()));
    assert_eq!(replay.json(), answer.json());

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    let archived = invoke_json(addr, "fn", json!("different again"), &key).await;
    assert_eq!(archived.status, 200);
    assert_eq!(archived.json(), answer.json());
    assert_eq!(upstream.request_count(), 1);
    server.shutdown().await;
    upstream.shutdown().await;
}

/// The callback output is the function's raw JSON. Large integers must reach
/// the caller without a floating-point or u64 round trip.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_output_preserves_raw_number_precision() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "fn",
        &upstream.url(),
        json!({"concurrency": 1, "timeoutMs": 30_000}),
    )
    .await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke_json(addr, "fn", json!("p"), &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();
    let raw = br#"{"success":true,"output":{"wordCount":4,"topWords":[{"word":"the","count":1}],"total":123456789012345678901234567890},"error":null}"#;
    let callback_response = callback(addr, &execution_id, Some("1"), raw).await;
    assert_eq!(
        callback_response.status,
        204,
        "{}",
        callback_response.text()
    );

    let answer = timeout(Duration::from_secs(2), caller)
        .await
        .expect("callback must wake the caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert!(
        answer.text().contains("123456789012345678901234567890"),
        "the response lost the raw number lexeme: {}",
        answer.text()
    );
    let result = answer.json();
    assert_eq!(result["output"]["wordCount"], 4);
    assert_eq!(
        result["output"]["topWords"],
        json!([{"word":"the","count":1}])
    );
    assert_eq!(
        result["output"]["total"].to_string(),
        "123456789012345678901234567890"
    );
    assert_eq!(
        get_status(addr, &execution_id).await.json()["output"],
        Value::Null
    );

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn marked_http_and_callback_publish_the_same_keyed_result_in_both_orders() {
    for callback_first in [true, false] {
        let (release, gate) = watch::channel(false);
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            status: 202,
            headers: vec![
                ("Content-Type".into(), "text/plain".into()),
                ("X-NanoFaaS-Function-Status".into(), "true".into()),
            ],
            body: br#""hello""#.to_vec(),
            release: Some(gate),
            ..FakeUpstreamConfig::default()
        })
        .await;
        let server = TestServer::start(experimental()).await;
        register_ok(&server, "fn", &upstream.url(), json!({"concurrency": 1})).await;
        let addr = server.api_addr;
        let key = [("Idempotency-Key".into(), "marked-result".into())];
        let original_key = key.clone();
        let caller =
            tokio::spawn(async move { invoke_json(addr, "fn", json!("p"), &original_key).await });
        assert!(upstream.wait_for_requests(1, WAIT).await);
        let id = upstream.requests()[0]
            .header("x-execution-id")
            .unwrap()
            .to_owned();
        let complete = || {
            callback_json(
                addr,
                &id,
                Some("1"),
                json!({
                    "success": true, "output": "hello", "statusCode": 202,
                    "headers": {"Content-Type": "text/plain"}
                }),
            )
        };
        if callback_first {
            assert_eq!(complete().await.status, 204);
        } else {
            release.send(true).unwrap();
        }
        let answer = timeout(WAIT, caller).await.unwrap().unwrap();
        if callback_first {
            assert_eq!(
                concurrency_in_flight(&server.state.invocation_snapshot()),
                1
            );
            release.send(true).unwrap();
        } else {
            assert_eq!(complete().await.status, 204);
        }
        wait_owners_zero(&server).await;

        assert_eq!(answer.status, 202);
        assert_eq!(answer.header("x-nanofaas-function-status"), Some("true"));
        let envelope = answer.json();
        assert_eq!(envelope["executionId"], id);
        assert_eq!(envelope["output"], "hello");
        assert_eq!(envelope["statusCode"], 202);
        assert_eq!(envelope["headers"]["content-type"], "text/plain");
        let replay = invoke_json(addr, "fn", json!("different"), &key).await;
        assert_eq!(replay.status, 202);
        assert_eq!(replay.json(), envelope);
        assert_eq!(upstream.request_count(), 1);

        server.shutdown().await;
        upstream.shutdown().await;
    }
}

#[cfg(feature = "offload")]
#[tokio::test]
async fn offload_and_callback_keep_the_first_keyed_outcome() {
    for callback_first in [true, false] {
        let (release, gate) = watch::channel(false);
        let mut peer_response = gated_upstream(
            gate,
            br#"{"executionId":"peer-1","status":"success","output":"peer"}"#,
        );
        if callback_first {
            peer_response.status = 503;
            peer_response.body = b"unavailable".to_vec();
        }
        let peer = FakeUpstream::start(peer_response).await;
        let server = TestServer::start(experimental()).await;
        register_ok(
            &server,
            "fn",
            &peer.url(),
            json!({
                "executionMode": "LOCAL", "endpointUrl": null, "timeoutMs": 10_000,
                "offload": {"enabled": true, "mode": "ALWAYS", "targetUrl": peer.url()}
            }),
        )
        .await;

        let addr = server.api_addr;
        let key = [("Idempotency-Key".into(), "offload-completion".into())];
        let original_key = key.clone();
        let caller =
            tokio::spawn(
                async move { invoke_json(addr, "fn", json!("initial"), &original_key).await },
            );
        assert!(peer.wait_for_requests(1, WAIT).await);
        let captured = peer.requests();
        assert_eq!(captured[0].header("x-nanofaas-offload-hop"), Some("1"));
        let id = captured[0].header("x-execution-id").unwrap();
        let complete = || {
            callback_json(
                addr,
                id,
                Some("1"),
                json!({"success": true, "output": "callback", "statusCode": 201}),
            )
        };
        if callback_first {
            assert_eq!(complete().await.status, 204);
        } else {
            release.send(true).unwrap();
        }
        let answer = timeout(WAIT, caller).await.unwrap().unwrap();
        let expected = if callback_first {
            (201, "callback")
        } else {
            (200, "peer")
        };
        assert_eq!(answer.status, expected.0, "{}", answer.text());
        assert_eq!(answer.json()["executionId"], id);
        assert_eq!(answer.json()["output"], expected.1);
        if callback_first {
            let held = server.state.invocation_snapshot();
            assert_eq!(held.executions_global, 0);
            assert!(held.input_bytes_global > 0);
            release.send(true).unwrap();
        } else {
            assert_eq!(complete().await.status, 204);
        }
        let drained = wait_owners_zero(&server).await;
        assert_eq!(drained.outcomes, 1);
        if callback_first {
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
                    .any(|line| { line == r#"nanofaas_offload_failure_total{function="fn"} 1"# }),
                "the gateway must have processed the late 503"
            );
        }
        let replay = invoke_json(addr, "fn", json!("different"), &key).await;
        assert_eq!(replay.status, answer.status);
        assert_eq!(replay.json(), answer.json());
        assert_eq!(peer.request_count(), 1);

        server.shutdown().await;
        peer.shutdown().await;
    }
}

/// Selected status/header/encoding semantics are read from
/// `InvocationController.toResponse`: only [200,599] is a real function status,
/// the marker requires a successful function status, `Content-Type` stays in
/// the envelope rather than becoming this hop's header, and out-of-range values
/// fall back to 200 while remaining in the JSON envelope.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_selected_status_headers_and_encoding_follow_java_source() {
    // Success with a function-selected status, Location header and encoding.
    for (status, keyed) in [
        (200, false),
        (201, false),
        (404, false),
        (408, false),
        (404, true),
    ] {
        let (release, gate) = watch::channel(false);
        let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
        let server = TestServer::start(experimental()).await;
        register_ok(
            &server,
            "fn",
            &upstream.url(),
            json!({"concurrency": 1, "timeoutMs": 30_000, "maxRetries": 1}),
        )
        .await;
        let addr = server.api_addr;
        let key = [(
            "Idempotency-Key".to_string(),
            "terminal-envelope".to_string(),
        )];
        let caller_headers = if keyed { key.to_vec() } else { Vec::new() };
        let caller =
            tokio::spawn(async move { invoke_json(addr, "fn", json!("p"), &caller_headers).await });
        assert!(upstream.wait_for_requests(1, WAIT).await);
        let execution_id = upstream.requests()[0]
            .header("x-execution-id")
            .expect("upstream execution id")
            .to_string();
        let response = callback_json(
            addr,
            &execution_id,
            Some("1"),
            json!({
                "success": true,
                "output": "AAEC",
                "statusCode": status,
                "headers": {
                    "Location": "/x",
                    "Content-Type": "application/pdf",
                    "X-NanoFaaS-Execution-Node": "application-value"
                },
                "encoding": "base64"
            }),
        )
        .await;
        assert_eq!(response.status, 204, "{}", response.text());

        let answer = timeout(Duration::from_secs(2), caller)
            .await
            .expect("callback must wake the caller")
            .expect("caller task");
        assert_eq!(answer.status, status, "{}", answer.text());
        assert_eq!(answer.header("x-nanofaas-function-status"), Some("true"));
        assert_eq!(answer.header("x-nanofaas-encoding"), Some("base64"));
        assert!(answer.header("x-nanofaas-execution-node").is_none());
        assert_eq!(answer.header("location"), Some("/x"));
        assert!(
            answer
                .header("content-type")
                .expect("envelope content type")
                .starts_with("application/json")
        );
        let body = answer.json();
        assert_eq!(body["status"], "success");
        assert_eq!(body["statusCode"], status);
        assert_eq!(answer.header("x-execution-id"), Some(execution_id.as_str()));
        assert_eq!(body["executionId"], execution_id);
        assert_eq!(body["encoding"], "base64");
        assert_eq!(body["output"], "AAEC");
        assert_eq!(body["headers"]["location"], "/x");
        assert!(body["headers"].get("x-nanofaas-execution-node").is_none());
        assert_eq!(body["headers"]["content-type"], "application/pdf");
        let terminal = get_status(addr, &execution_id).await;
        assert_eq!(terminal.json()["status"], "success");
        assert_eq!(terminal.json()["statusCode"], status);
        if keyed {
            assert_eq!(terminal.json()["output"], "AAEC");
            assert_eq!(terminal.json()["headers"], body["headers"]);
            assert_eq!(terminal.json()["encoding"], "base64");
            let late_failure = callback_json(
                addr,
                &execution_id,
                Some("1"),
                json!({"success": false, "error": {"code": "RETRYABLE", "message": "late"}}),
            )
            .await;
            assert_eq!(late_failure.status, 204, "{}", late_failure.text());
        } else {
            // A keyless synchronous outcome retains the status and drops the
            // payload, ordinary headers, and encoding already sent to the caller.
            assert_eq!(terminal.json()["output"], Value::Null);
            assert_eq!(terminal.json()["headers"], Value::Null);
            assert_eq!(terminal.json()["encoding"], Value::Null);
        }

        release.send(true).expect("release upstream gate");
        wait_owners_zero(&server).await;
        if keyed {
            let after_drain = get_status(addr, &execution_id).await;
            assert_eq!(after_drain.json(), terminal.json());
            let replay = invoke_json(addr, "fn", json!("duplicate"), &key).await;
            assert_eq!(replay.status, status);
            assert_eq!(replay.json(), body);
            assert_eq!(upstream.request_count(), 1);
        }
        server.shutdown().await;
        upstream.shutdown().await;
    }

    // Failure with a valid status: the status is real, but there is no function marker.
    for (status, code) in [
        (429, "RUNTIME_HANDLER_SATURATED"),
        (503, "RUNTIME_STOPPING"),
        (504, "EXTERNAL_TIMEOUT"),
        (502, "EXTERNAL_ERROR"),
    ] {
        let (release, gate) = watch::channel(false);
        let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
        let server = TestServer::start(experimental()).await;
        register_ok(
            &server,
            "fn",
            &upstream.url(),
            json!({"concurrency": 1, "timeoutMs": 30_000}),
        )
        .await;
        let addr = server.api_addr;
        let caller = tokio::spawn(async move {
            let key = [(
                "Idempotency-Key".to_string(),
                "terminal-rejection".to_string(),
            )];
            invoke_json(addr, "fn", json!("p"), &key).await
        });
        assert!(upstream.wait_for_requests(1, WAIT).await);
        let execution_id = upstream.requests()[0]
            .header("x-execution-id")
            .expect("upstream execution id")
            .to_string();
        let response = callback_json(
            addr,
            &execution_id,
            Some("1"),
            json!({
                "success": false,
                "error": {"code": code, "message": "busy"},
                "statusCode": status,
                "headers": {"Retry-After": "1"}
            }),
        )
        .await;
        assert_eq!(response.status, 204, "{}", response.text());

        let answer = timeout(Duration::from_secs(2), caller)
            .await
            .expect("callback must wake the caller")
            .expect("caller task");
        assert_eq!(answer.status, status, "{}", answer.text());
        assert!(answer.header("x-nanofaas-function-status").is_none());
        assert_eq!(answer.header("retry-after"), Some("1"));
        let body = answer.json();
        assert_eq!(body["status"], "error");
        assert_eq!(body["statusCode"], status);
        assert_eq!(body["error"]["code"], code);
        assert_eq!(body["headers"]["retry-after"], "1");
        let archived = get_status(addr, &execution_id).await;
        assert_eq!(archived.status, 200);
        assert_eq!(archived.json()["statusCode"], status);
        assert_eq!(archived.json()["headers"]["retry-after"], "1");

        release.send(true).expect("release upstream gate");
        wait_owners_zero(&server).await;
        server.shutdown().await;
        upstream.shutdown().await;
    }

    // Out-of-range status values are not applied to the HTTP response but remain
    // in the envelope, including values outside u16.
    for status_code in [999_i64, 70_000_i64, -5_i64] {
        let (release, gate) = watch::channel(false);
        let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
        let server = TestServer::start(experimental()).await;
        register_ok(
            &server,
            "fn",
            &upstream.url(),
            json!({"concurrency": 1, "timeoutMs": 30_000}),
        )
        .await;
        let addr = server.api_addr;
        let caller = tokio::spawn(async move { invoke_json(addr, "fn", json!("p"), &[]).await });
        assert!(upstream.wait_for_requests(1, WAIT).await);
        let execution_id = upstream.requests()[0]
            .header("x-execution-id")
            .expect("upstream execution id")
            .to_string();
        let response = callback_json(
            addr,
            &execution_id,
            Some("1"),
            json!({
                "success": true,
                "output": "out",
                "statusCode": status_code,
                "headers": {"Location": "/out"}
            }),
        )
        .await;
        assert_eq!(response.status, 204, "{}", response.text());

        let answer = timeout(Duration::from_secs(2), caller)
            .await
            .expect("callback must wake the caller")
            .expect("caller task");
        assert_eq!(
            answer.status,
            200,
            "statusCode {status_code} must fall back to 200: {}",
            answer.text()
        );
        assert!(answer.header("x-nanofaas-function-status").is_none());
        assert_eq!(answer.header("location"), Some("/out"));
        assert_eq!(answer.json()["statusCode"], status_code);

        release.send(true).expect("release upstream gate");
        wait_owners_zero(&server).await;
        server.shutdown().await;
        upstream.shutdown().await;
    }
}
