//! M2 Task 5b1 regression coverage: Java `AttemptCompletion` cold-start
//! metadata rules on retry paths and the archived `Outcome.NO_INIT` sentinel.
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};
use tokio::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_retry_discards_the_failed_attempt_cold_start_metadata() {
    // Java `concludeExhaustedRetry`/`retryExhaustedUnderLock` only records the
    // error, status and headers; it never calls `markColdStart`. A cold failed
    // attempt whose retry is retired therefore archives no cold metadata.
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-Cold-Start".into(), "true".into()),
            ("X-Init-Duration-Ms".into(), "42".into()),
        ],
        body: b"{}".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        // Keep the retry waiting long enough that the delete retires it.
        retry_initial_backoff: Duration::from_secs(60),
        retry_max_backoff: Duration::from_secs(60),
        ..common::retry_default()
    })
    .await;
    let base = vec![("Content-Type".into(), "application/json".into())];
    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &base,
        &serde_json::to_vec(&json!({
            "name": "cold-retry",
            "image": "unused",
            "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(),
            "maxRetries": 1,
            "timeoutMs": 30000
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    let addr = server.api_addr;
    let mut invoke_headers = base.clone();
    invoke_headers.push(("X-Timeout-Ms".into(), "5000".into()));
    let caller = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/cold-retry:invoke",
            &invoke_headers,
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    // The no-feature direct scheduler parks the retry in the live record;
    // with the feature the engine owns it, so the prepared retry is published
    // as a delayed engine ticket instead.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.state.queue_snapshot().delayed == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the retry must be published before deletion retires it");
    #[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.state.invocation_snapshot().retry_waiting == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the retry must be prepared before deletion retires it");

    let deletion = request(addr, "DELETE", "/v1/functions/cold-retry", &[], &[]).await;
    assert_eq!(deletion.status, 204, "{}", deletion.text());
    let answer = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .expect("retiring the retry must wake the caller")
        .unwrap();
    // The direct scheduler retires the parked job with the preceding failure.
    // The engine settles a removed queued ticket with FUNCTION_REMOVED, whose
    // absent statusCode leaves the sync envelope at HTTP 200; both archive no
    // cold metadata.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    {
        assert_eq!(answer.status, 200, "{}", answer.text());
        assert_eq!(answer.json()["error"]["code"], "FUNCTION_REMOVED");
    }
    #[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
    assert_eq!(answer.status, 503, "{}", answer.text());
    let id = answer.json()["executionId"]
        .as_str()
        .expect("execution id")
        .to_string();

    tokio::time::timeout(Duration::from_secs(2), async {
        while server.state.invocation_snapshot().live != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("physical ownership must drain before the archived read");

    let archived = request(addr, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    assert_eq!(archived.status, 200);
    let body = archived.json();
    assert_eq!(body["status"], "error", "{body}");
    assert_eq!(body["coldStart"], false, "{body}");
    assert_eq!(body["initDurationMs"], Value::Null, "{body}");

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_answer_ignores_an_init_duration_header() {
    // Java only calls `markColdStart` when `dispatchResult.coldStart()` is true.
    // A warm answer that still carries `X-Init-Duration-Ms` archives null.
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-Cold-Start".into(), "false".into()),
            ("X-Init-Duration-Ms".into(), "42".into()),
        ],
        body: b"{}".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    let base = vec![("Content-Type".into(), "application/json".into())];
    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &base,
        &serde_json::to_vec(&json!({
            "name": "warm-final",
            "image": "unused",
            "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(),
            "maxRetries": 0,
            "timeoutMs": 30000
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());
    let answer = request(
        server.api_addr,
        "POST",
        "/v1/functions/warm-final:invoke",
        &base,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let id = answer.json()["executionId"]
        .as_str()
        .expect("execution id")
        .to_string();
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.state.invocation_snapshot().live != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("physical ownership must drain before the archived read");
    let archived = request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(archived.status, 200);
    let body = archived.json();
    assert_eq!(body["coldStart"], false, "{body}");
    assert_eq!(body["initDurationMs"], Value::Null, "{body}");

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_function_during_cold_failure_archives_retry_exhaustion_without_metadata() {
    // Java prepares the retry first, then the enqueue refuses because the
    // function generation is gone; `concludeExhaustedRetry` records only the
    // failed answer's error, status and headers, never cold metadata.
    let (release, gate) = tokio::sync::watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-Cold-Start".into(), "true".into()),
            ("X-Init-Duration-Ms".into(), "42".into()),
        ],
        body: b"{}".to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::retry_default()
    })
    .await;
    let base = vec![("Content-Type".into(), "application/json".into())];
    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &base,
        &serde_json::to_vec(&json!({
            "name": "cold-deleted",
            "image": "unused",
            "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(),
            "maxRetries": 1,
            "timeoutMs": 30000
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    let addr = server.api_addr;
    let mut invoke_headers = base.clone();
    invoke_headers.push(("X-Timeout-Ms".into(), "5000".into()));
    let caller = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/cold-deleted:invoke",
            &invoke_headers,
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);

    // The upstream response is still withheld, so no retry has been prepared.
    let deletion = request(addr, "DELETE", "/v1/functions/cold-deleted", &[], &[]).await;
    assert_eq!(deletion.status, 204, "{}", deletion.text());
    release.send(true).unwrap();

    let answer = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .expect("the failed attempt must conclude after deletion")
        .unwrap();
    assert_eq!(answer.status, 503, "{}", answer.text());
    let id = answer.json()["executionId"]
        .as_str()
        .expect("execution id")
        .to_string();

    tokio::time::timeout(Duration::from_secs(2), async {
        while server.state.invocation_snapshot().live != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("physical ownership must drain before the archived read");

    let archived = request(addr, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    assert_eq!(archived.status, 200);
    let body = archived.json();
    assert_eq!(body["status"], "error", "{body}");
    assert_eq!(body["coldStart"], false, "{body}");
    assert_eq!(body["initDurationMs"], Value::Null, "{body}");

    server.shutdown().await;
    upstream.shutdown().await;
}
