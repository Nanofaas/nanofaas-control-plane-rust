//! Java ExternalDispatcher.decodeAnswer/decodeJson: only marked responses treat
//! JSON whitespace as empty. Plain text and binary bytes are meaningful payloads.
mod common;
use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};

async fn invoke_whitespace(content_type: &str) -> (u16, Value) {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), content_type.into())],
        body: b" \t\r\n".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let headers = [("Content-Type".into(), "application/json".into())];
    let spec = json!({"name":"review","image":"example:latest","executionMode":"EXTERNAL","maxRetries":0,"endpointUrl":upstream.url()});
    let registered = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers,
        &serde_json::to_vec(&spec).unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201);
    let invoked = request(
        server.api_addr,
        "POST",
        "/v1/functions/review:invoke",
        &headers,
        br#"{"input":1}"#,
    )
    .await;
    let result = (invoked.status, invoked.json());
    server.shutdown().await;
    upstream.shutdown().await;
    result
}

#[tokio::test]
async fn unmarked_plain_text_keeps_whitespace() {
    let (status, body) = invoke_whitespace("text/plain").await;
    assert_eq!(status, 200);
    assert_eq!(body["output"], " \t\r\n");
}

#[tokio::test]
async fn unmarked_binary_keeps_whitespace_bytes() {
    let (status, body) = invoke_whitespace("application/octet-stream").await;
    assert_eq!(status, 200);
    assert_eq!(body["output"], "IAkNCg==");
    assert_eq!(body["encoding"], "base64");
}

#[tokio::test]
async fn unmarked_json_whitespace_is_a_decode_error() {
    let (status, body) = invoke_whitespace("application/json").await;
    assert_eq!(status, 502);
    assert_eq!(body["error"]["code"], "EXTERNAL_ERROR");
}

/// Java `ExternalDispatcher.decodeAnswer`: an absent Content-Type is not JSON
/// and not text/plain, so the bytes travel as base64. JSON fixtures must
/// explicitly declare their Content-Type.
#[tokio::test]
async fn unmarked_absent_content_type_is_base64() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: Vec::new(),
        body: b"ok".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let headers = [("Content-Type".into(), "application/json".into())];
    let spec = json!({"name":"review","image":"example:latest","executionMode":"EXTERNAL","maxRetries":0,"endpointUrl":upstream.url()});
    let registered = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers,
        &serde_json::to_vec(&spec).unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201);
    let invoked = request(
        server.api_addr,
        "POST",
        "/v1/functions/review:invoke",
        &headers,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(invoked.status, 200);
    assert_eq!(invoked.json()["output"], "b2s=");
    assert_eq!(invoked.json()["encoding"], "base64");
    server.shutdown().await;
    upstream.shutdown().await;
}
