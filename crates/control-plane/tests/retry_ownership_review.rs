//! Independent review of AttemptCompletion and the direct retry scheduler.
//! Physical capacity belongs to transports, even after a callback prepares retry.
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::json;
use tokio::sync::watch;
use tokio::time::{Duration, sleep, timeout};

fn headers() -> Vec<(String, String)> {
    vec![("Content-Type".into(), "application/json".into())]
}

async fn register(server: &TestServer, upstream: &FakeUpstream, concurrency: i32) {
    register_retries(server, upstream, concurrency, 1).await;
}

async fn register_retries(
    server: &TestServer,
    upstream: &FakeUpstream,
    concurrency: i32,
    retries: i32,
) {
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers(),
        &serde_json::to_vec(&json!({
            "name":"retry-review", "image":"unused", "executionMode":"EXTERNAL",
            "endpointUrl":upstream.url(), "maxRetries":retries,
            "concurrency":concurrency, "timeoutMs":30000
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
}

async fn callback(server: &TestServer, id: &str, attempt: i32, body: &[u8]) {
    let mut headers = headers();
    headers.push(("X-Dispatch-Attempt".into(), attempt.to_string()));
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

async fn drain(server: &TestServer) {
    timeout(Duration::from_secs(3), async {
        loop {
            let snapshot = server.state.invocation_snapshot();
            if snapshot.executions_global == 0
                && snapshot.input_bytes_global == 0
                && snapshot.concurrency_by_generation.is_empty()
            {
                break;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("retry/transport ownership did not drain");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_callback_retry_refusal_keeps_original_error_and_physical_lease() {
    callback_retry_refusal(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_after_retry_refusal_still_owns_undrained_transport() {
    callback_retry_refusal(true).await;
}

async fn callback_retry_refusal(shutdown_before_drain: bool) {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""late-http""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    register(&server, &upstream, 1).await;
    let addr = server.api_addr;
    let caller = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/retry-review:invoke",
            &headers(),
            br#"{"input":"original"}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    callback(&server, &id, 1,
             br#"{"success":false,"error":{"code":"CALLBACK_FAILED","message":"keep me"},"statusCode":503}"#).await;
    // The timer is bounded by the default100ms backoff, even though transport1
    // remains gated. The Java direct scheduler refuses the unavailable lease.
    let answer = timeout(Duration::from_secs(3), caller)
        .await
        .expect("retry must refuse occupied capacity, not wait for transport1")
        .unwrap();
    assert_eq!(answer.status, 503);
    assert_eq!(
        answer.json()["error"],
        json!({"code":"CALLBACK_FAILED","message":"keep me"})
    );
    assert_eq!(upstream.request_count(), 1);
    let snapshot = server.state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 0);
    assert!(snapshot.input_bytes_global > 0);
    assert_eq!(
        snapshot.concurrency_by_generation.values().sum::<usize>(),
        1
    );
    if shutdown_before_drain {
        let state = server.state.clone();
        timeout(Duration::from_secs(3), server.shutdown())
            .await
            .expect("shutdown lost the coordinator after retry refusal");
        timeout(Duration::from_secs(3), async {
            loop {
                let snapshot = state.invocation_snapshot();
                if snapshot.input_bytes_global == 0 && snapshot.concurrency_by_generation.is_empty()
                {
                    break;
                }
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("retry refusal detached an undrained transport from shutdown");
        upstream.shutdown().await;
        return;
    }
    let before = request(addr, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    release.send(true).unwrap();
    drain(&server).await;
    let after = request(addr, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    assert_eq!(
        after.json(),
        before.json(),
        "late HTTP replaced retry refusal"
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_retry_uses_fresh_capacity_and_fences_old_attempt_while_both_transports_drain() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""late-http""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::retry_default()
    })
    .await;
    register(&server, &upstream, 2).await;
    let addr = server.api_addr;
    let caller = tokio::spawn(async move {
        let mut h = headers();
        h.push(("X-Trace-Id".into(), "retry-review-trace".into()));
        request(
            addr,
            "POST",
            "/v1/functions/retry-review:invoke",
            &h,
            br#"{"input": { "precise": 2.500000000000000000001 }}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let first = upstream.requests()[0].clone();
    let id = first.header("x-execution-id").unwrap().to_owned();
    callback(
        &server,
        &id,
        1,
        // ExecutionCompletionHandler wraps callback results as DispatchResult.warm:
        // callback response headers are not the transport's retryNotBefore hint.
        br#"{"success":false,"error":{"code":"RETRY_ME","message":"first"},"headers":{"Retry-After":"600"}}"#,
    )
    .await;
    assert!(
        upstream.wait_for_requests(2, Duration::from_secs(3)).await,
        "a free second lease permits retry while the old transport still owns its first lease"
    );
    let second = upstream.requests()[1].clone();
    assert_eq!(second.header("x-execution-id"), Some(id.as_str()));
    assert_eq!(first.header("x-dispatch-attempt"), Some("1"));
    assert_eq!(second.header("x-dispatch-attempt"), Some("2"));
    assert_eq!(second.header("x-trace-id"), Some("retry-review-trace"));
    assert_eq!(
        second.body, first.body,
        "canonical raw input changed on retry"
    );
    let snapshot = server.state.invocation_snapshot();
    assert_eq!(
        snapshot.executions_global, 1,
        "failed attempt released logical quota"
    );
    assert_eq!(
        snapshot.concurrency_by_generation.values().sum::<usize>(),
        2,
        "old physical lease must not be reused or released by retry"
    );
    callback(&server, &id, 1, br#"{"success":true,"output":"stale"}"#).await;
    callback(&server, &id, 2, br#"{"success":true,"output":"attempt2"}"#).await;
    let answer = timeout(Duration::from_secs(3), caller)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer.json()["output"], "attempt2");
    assert_eq!(server.state.invocation_snapshot().executions_global, 0);
    assert_eq!(
        server
            .state
            .invocation_snapshot()
            .concurrency_by_generation
            .values()
            .sum::<usize>(),
        2
    );
    release.send(true).unwrap();
    drain(&server).await;
    assert_eq!(upstream.request_count(), 2);
    let stored = request(addr, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    assert_eq!(stored.json()["status"], "success");
    assert_eq!(stored.json()["output"], serde_json::Value::Null);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overflowing_retry_after_concludes_without_retry_and_preserves_wire_hint() {
    let hint = "999999999999999999999999999999999999";
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![("Retry-After".into(), hint.into())],
        body: b"unavailable".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    register(&server, &upstream, 1).await;
    let answer = request(
        server.api_addr,
        "POST",
        "/v1/functions/retry-review:invoke",
        &headers(),
        br#"{"input":0}"#,
    )
    .await;
    assert_eq!(answer.status, 503);
    assert_eq!(answer.header("retry-after"), Some(hint));
    assert_eq!(answer.json()["headers"]["retry-after"], hint);
    assert_eq!(
        upstream.request_count(),
        1,
        "overflow means beyond lifetime, not an absent hint"
    );
    drain(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_timeout_keeps_retry_input_and_queued_attempt_callback_cancels_wait() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![("Retry-After".into(), "60".into())],
        body: b"retry later".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::retry_default()
    })
    .await;
    register(&server, &upstream, 1).await;
    let mut h = headers();
    h.push(("X-Timeout-Ms".into(), "50".into()));
    let answer = request(
        server.api_addr,
        "POST",
        "/v1/functions/retry-review:invoke",
        &h,
        br#"{"input":"keep across wait"}"#,
    )
    .await;
    assert_eq!(
        answer.status, 408,
        "caller budget must not become final upstream failure"
    );
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    timeout(Duration::from_secs(3), async {
        loop {
            let snapshot = server.state.invocation_snapshot();
            let status = request(
                server.api_addr,
                "GET",
                &format!("/v1/executions/{id}"),
                &[],
                &[],
            )
            .await;
            if status.json()["status"] == "queued" && snapshot.concurrency_by_generation.is_empty()
            {
                assert_eq!(snapshot.executions_global, 1);
                assert!(snapshot.input_bytes_global > 0);
                assert_eq!(snapshot.waiters_global, 0);
                break;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("retry must retain logical/input ownership, but no physical lease while waiting");
    callback(&server, &id, 1, br#"{"success":true,"output":"stale"}"#).await;
    let queued = request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(queued.json()["status"], "queued");
    // Java fences by current attempt, not by whether its HTTP dispatch started.
    callback(
        &server,
        &id,
        2,
        br#"{"success":true,"output":"queued completion"}"#,
    )
    .await;
    drain(&server).await;
    let done = request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(done.json()["status"], "success");
    assert_eq!(upstream.request_count(), 1);
    server.shutdown().await;
    upstream.shutdown().await;
}

/// The direct scheduler's 8+256 outstanding bound only exists in the
/// no-feature core. With the async feature the artifact owns the engine
/// `RetryScheduler`, and a DIRECT profile refuses retry publication before a
/// direct job can be parked (Java's `EngineInvocationEnqueuer`), so the
/// queued-retry bound is the engine's, covered by the async tests.
#[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_direct_retry_budget_is_bounded_and_terminal_callback_reclaims_a_slot() {
    // InvocationEnqueuerAutoConfiguration fixes the direct scheduler at8+256.
    // A long hint keeps jobs parked without holding physical concurrency.
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![("Retry-After".into(), "600".into())],
        body: b"retry-budget-origin".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    register(&server, &upstream, 300).await;
    let mut callers = tokio::task::JoinSet::new();
    // Keep connection arrivals below mio's128-slot listen backlog. All264
    // retry jobs still coexist; this test targets their bound, not SYN bursts.
    let connections = std::sync::Arc::new(tokio::sync::Semaphore::new(32));
    for _ in 0..264 {
        let addr = server.api_addr;
        let connections = connections.clone();
        callers.spawn(async move {
            let _connection = connections.acquire_owned().await.unwrap();
            let mut h = headers();
            h.push(("X-Timeout-Ms".into(), "50".into()));
            common::try_request(
                addr,
                "POST",
                "/v1/functions/retry-review:invoke",
                &h,
                br#"{"input":0}"#,
            )
            .await
        });
    }
    let mut failures = Vec::new();
    while let Some(answer) = callers.join_next().await {
        match answer.unwrap() {
            Ok(answer) if answer.status == 408 => {}
            Ok(answer) => failures.push(format!("HTTP{} {}", answer.status, answer.text())),
            Err(error) => failures.push(error.to_string()),
        }
    }
    assert!(
        failures.is_empty(),
        "{failures:?}; upstream requests={}; snapshot={:?}",
        upstream.request_count(),
        server.state.invocation_snapshot()
    );
    assert!(
        upstream
            .wait_for_requests(264, Duration::from_secs(5))
            .await
    );
    timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = server.state.invocation_snapshot();
            if snapshot.executions_global == 264 && snapshot.concurrency_by_generation.is_empty() {
                break;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("all264 admitted executions must be parked with their inputs retained");
    let mut h = headers();
    h.push(("X-Timeout-Ms".into(), "2000".into()));
    let refused = request(
        server.api_addr,
        "POST",
        "/v1/functions/retry-review:invoke",
        &h,
        br#"{"input":0}"#,
    )
    .await;
    assert_eq!(refused.status, 503, "a265th waiting retry must be refused");
    assert_eq!(refused.json()["error"]["message"], "retry-budget-origin");
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    callback(
        &server,
        &id,
        2,
        br#"{"success":true,"output":"release retry slot"}"#,
    )
    .await;
    timeout(Duration::from_secs(3), async {
        while server.state.invocation_snapshot().executions_global != 263 {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("terminal callback did not release logical ownership");
    let mut h = headers();
    h.push(("X-Timeout-Ms".into(), "50".into()));
    let replacement = request(
        server.api_addr,
        "POST",
        "/v1/functions/retry-review:invoke",
        &h,
        br#"{"input":0}"#,
    )
    .await;
    assert_eq!(
        replacement.status, 408,
        "the released retry reservation must be reusable"
    );
    assert_eq!(server.state.invocation_snapshot().executions_global, 264);
    assert_eq!(upstream.request_count(), 266);
    let state = server.state.clone();
    server.shutdown().await;
    timeout(Duration::from_secs(3), async {
        loop {
            let snapshot = state.invocation_snapshot();
            if snapshot.executions_global == 0
                && snapshot.input_bytes_global == 0
                && snapshot.concurrency_by_generation.is_empty()
            {
                break;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("shutdown stranded retry input or admission reservations");
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callbacks_advancing_queued_attempts_leave_no_retry_reservation_after_settlement() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        retry_initial_backoff: Duration::from_secs(60),
        retry_max_backoff: Duration::from_secs(60),
        ..common::retry_default()
    })
    .await;
    register_retries(&server, &upstream, 1, 2).await;
    let mut h = headers();
    h.push(("X-Timeout-Ms".into(), "50".into()));
    let timed_out = request(
        server.api_addr,
        "POST",
        "/v1/functions/retry-review:invoke",
        &h,
        br#"{"input":"original"}"#,
    )
    .await;
    assert_eq!(timed_out.status, 408);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    for attempt in [1, 2] {
        callback(
            &server,
            &id,
            attempt,
            br#"{"success":false,"error":{"code":"RETRY_ME"}}"#,
        )
        .await;
        let status = request(
            server.api_addr,
            "GET",
            &format!("/v1/executions/{id}"),
            &[],
            &[],
        )
        .await;
        assert_eq!(status.json()["status"], "queued");
        assert_eq!(server.state.invocation_snapshot().executions_global, 1);
    }
    callback(&server, &id, 3, br#"{"success":true,"output":"finished"}"#).await;
    release.send(true).unwrap();
    drain(&server).await;
    assert_eq!(
        server.state.invocation_snapshot().retry_waiting,
        0,
        "replacing an already queued attempt leaked a retry reservation"
    );
    assert_eq!(upstream.request_count(), 1);
    server.shutdown().await;
    upstream.shutdown().await;
}

/// The direct enqueuer's `onRemove` retires a parked retry immediately. With
/// the async feature a DIRECT profile never parks a retry (Java's engine
/// enqueuer refuses publication), so deletion retirement is a no-feature core
/// concern; the feature covers deletion of queued tickets in the async tests.
#[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_function_retires_its_waiting_retry_without_waiting_for_the_due_time() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![("Retry-After".into(), "600".into())],
        body: b"previous failure".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    register(&server, &upstream, 1).await;
    let mut h = headers();
    h.push(("X-Timeout-Ms".into(), "50".into()));
    let timed_out = request(
        server.api_addr,
        "POST",
        "/v1/functions/retry-review:invoke",
        &h,
        br#"{"input":"old generation"}"#,
    )
    .await;
    assert_eq!(timed_out.status, 408);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    timeout(Duration::from_secs(3), async {
        loop {
            let snapshot = server.state.invocation_snapshot();
            if snapshot.retry_waiting == 1 && snapshot.concurrency_by_generation.is_empty() {
                break;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    let deleted = request(
        server.api_addr,
        "DELETE",
        "/v1/functions/retry-review",
        &[],
        &[],
    )
    .await;
    assert_eq!(deleted.status, 204);
    // ExecutorBackedInvocationEnqueuer.onRemove retires matching jobs now;
    // checking registry generation only when the timer fires is insufficient.
    drain(&server).await;
    assert_eq!(server.state.invocation_snapshot().retry_waiting, 0);
    let stored = request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(stored.json()["status"], "error");
    assert_eq!(stored.json()["error"]["message"], "previous failure");
    register_retries(&server, &upstream, 1, 0).await;
    let next = request(
        server.api_addr,
        "POST",
        "/v1/functions/retry-review:invoke",
        &headers(),
        br#"{"input":"new generation"}"#,
    )
    .await;
    assert_eq!(next.status, 503);
    assert_ne!(next.json()["executionId"], id);
    assert_eq!(upstream.request_count(), 2);
    drain(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_retry_after_occurrence_cannot_be_dropped_to_make_conflicting_values_valid() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        // HTTP permits obs-text bytes. HeaderValue::to_str rejects them, but
        // discarding that occurrence must not make the remaining600 valid.
        headers: vec![
            ("Retry-After".into(), "ÿ".into()),
            ("Retry-After".into(), "600".into()),
        ],
        body: b"conflicting hints".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::retry_default()
    })
    .await;
    register(&server, &upstream, 1).await;
    let mut h = headers();
    h.push(("X-Timeout-Ms".into(), "2000".into()));
    let answer = request(
        server.api_addr,
        "POST",
        "/v1/functions/retry-review:invoke",
        &h,
        br#"{"input":0}"#,
    )
    .await;
    assert_eq!(
        answer.status, 503,
        "conflicting hints must not postpone retry600seconds"
    );
    assert_eq!(upstream.request_count(), 2);
    assert_eq!(answer.header("retry-after"), None);
    assert!(answer.json()["headers"].is_null());
    drain(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}
