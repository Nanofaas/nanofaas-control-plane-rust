//! M2 Task 5b1 regression coverage: Spring-style header binding and
//! byte-preserving header values. These complement the independent Codex
//! review tests; no Java oracle is weakened.
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::json;
use tokio::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_dispatch_attempt_joins_as_spring_string_before_parsing() {
    // Java binds `@RequestHeader String` from repeated values by joining them
    // with a comma. "2,1" therefore fails Integer.parseInt and follows the
    // unspecified completion path, so this callback is accepted even though the
    // execution is still on attempt 1.
    let (release, gate) = tokio::sync::watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let base = vec![("Content-Type".into(), "application/json".into())];
    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &base,
        &serde_json::to_vec(&json!({
            "name": "attempt-join",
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

    let addr = server.api_addr;
    let mut invoke_headers = base.clone();
    invoke_headers.push(("X-Timeout-Ms".into(), "2000".into()));
    let caller = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/attempt-join:invoke",
            &invoke_headers,
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("dispatch execution id")
        .to_owned();

    let mut callback_headers = base.clone();
    callback_headers.push(("X-Dispatch-Attempt".into(), "2".into()));
    callback_headers.push(("X-Dispatch-Attempt".into(), "1".into()));
    let callback = request(
        addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &callback_headers,
        br#"{"success":true,"output":"joined-unspecified"}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());

    let answer = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .expect("the unspecified callback must complete the invocation")
        .unwrap();
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["output"], "joined-unspecified");

    release.send(true).unwrap();
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn timeout_header_uses_spring_number_conversion_for_repeated_first_value() {
    // CollectionToObjectConverter converts the first repeated value; an empty
    // first value converts to null and therefore keeps the function timeout.
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let base = vec![("Content-Type".into(), "application/json".into())];
    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &base,
        br#"{"name":"timeout-first","image":"unused","executionMode":"LOCAL"}"#,
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    for (values, expected) in [
        (vec!["50", "100"], 200),
        (vec!["0", "100"], 400),
        (vec!["", "9"], 200),
        (vec!["10000", "invalid"], 200),
        (vec!["invalid", "10000"], 400),
    ] {
        let mut headers = base.clone();
        headers.extend(
            values
                .iter()
                .map(|value| ("X-Timeout-Ms".into(), value.to_string())),
        );
        let answer = request(
            server.api_addr,
            "POST",
            "/v1/functions/timeout-first:invoke",
            &headers,
            br#"{"input":1}"#,
        )
        .await;
        assert_eq!(answer.status, expected, "{values:?}: {}", answer.text());
    }
    server.shutdown().await;
}
