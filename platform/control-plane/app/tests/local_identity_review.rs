//! Independent public contracts for LOCAL identity dispatch (M2 Task 5a).
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::json;
use tokio::time::{Duration, timeout};

fn headers(key: Option<&str>) -> Vec<(String, String)> {
    let mut headers = vec![("Content-Type".into(), "application/json".into())];
    if let Some(key) = key {
        headers.push(("Idempotency-Key".into(), key.into()));
    }
    headers
}

async fn register(server: &TestServer, endpoint: Option<&str>) {
    let body = json!({"name":"local-review","image":"unused","executionMode":"LOCAL",
        "endpointUrl":endpoint,"runtimeCommand":"this-command-must-never-be-executed"});
    let answer = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers(None),
        &serde_json::to_vec(&body).unwrap(),
    )
    .await;
    assert_eq!(answer.status, 201, "{}", answer.text());
}

async fn drained(server: &TestServer) {
    timeout(Duration::from_secs(2), async {
        loop {
            let stats = server.state.invocation_snapshot();
            if stats.live == 0
                && stats.executions_global == 0
                && stats.input_bytes_global == 0
                && stats.waiters_global == 0
                && stats.concurrency_by_generation.values().all(|n| *n == 0)
                && stats.retry_waiting == 0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("LOCAL ownership did not drain");
}

#[tokio::test]
async fn local_ignores_endpoint_and_preserves_input_types_without_external_io() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        body: b"must not execute".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    register(&server, Some(&upstream.url())).await;
    for input in [
        r#"{"large":9223372036854775808123456789,"nested":[false,"text"]}"#,
        r#""a string""#,
        "false",
        "[]",
        "9007199254740993",
    ] {
        let answer = request(
            server.api_addr,
            "POST",
            "/v1/functions/local-review:invoke",
            &headers(None),
            format!("{{\"input\":{input}}}").as_bytes(),
        )
        .await;
        assert_eq!(answer.status, 200, "{}", answer.text());
        let body = answer.json();
        assert_eq!(body["status"], "success");
        assert_eq!(
            body["output"],
            serde_json::from_str::<serde_json::Value>(input).unwrap()
        );
        assert!(body["statusCode"].is_null());
        assert!(body["encoding"].is_null());
        assert!(answer.header("x-nanofaas-function-status").is_none());
        let id = body["executionId"].as_str().unwrap();
        let archived = request(
            server.api_addr,
            "GET",
            &format!("/v1/executions/{id}"),
            &[],
            &[],
        )
        .await;
        assert_eq!(archived.status, 200);
        assert!(
            archived.json()["output"].is_null(),
            "keyless result stays compact"
        );
        assert_eq!(archived.json()["coldStart"], false);
        assert!(archived.json()["initDurationMs"].is_null());
        drained(&server).await;
    }
    assert_eq!(
        upstream.request_count(),
        0,
        "LOCAL contacted its ignored HTTP endpoint"
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn local_without_endpoint_replays_original_keyed_value_and_retains_full_status() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    register(&server, None).await;
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/local-review:invoke",
        &headers(Some("original")),
        br#"{"input":{"original":9007199254740993}}"#,
    )
    .await;
    assert_eq!(first.status, 200, "{}", first.text());
    let replay = request(
        server.api_addr,
        "POST",
        "/v1/functions/local-review:invoke",
        &headers(Some("original")),
        br#"{"input":{"replacement":true}}"#,
    )
    .await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(first.json(), replay.json());
    let id = first.json()["executionId"].as_str().unwrap().to_owned();
    let archived = request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(archived.status, 200);
    assert_eq!(
        archived.json()["output"],
        json!({"original":9007199254740993_u64})
    );
    assert_eq!(archived.json()["coldStart"], false);
    assert!(archived.json()["initDurationMs"].is_null());
    drained(&server).await;
    assert_eq!(server.state.invocation_snapshot().idempotency_keys_held, 1);
    server.shutdown().await;
}
