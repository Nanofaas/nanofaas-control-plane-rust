//! Java ExternalDispatcher.decodeAnswer/decodeJson: only marked responses treat
//! JSON whitespace as empty. Plain text and binary bytes are meaningful payloads.
mod common;
use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::collections::BTreeMap;

async fn invoke_whitespace(content_type: &str) -> (u16, Value) {
    let response = invoke_upstream(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), content_type.into())],
        body: b" \t\r\n".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    (response.status, response.json())
}

async fn invoke_upstream(config: FakeUpstreamConfig) -> HttpResponse {
    let upstream = FakeUpstream::start(config).await;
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
    assert_eq!(upstream.request_count(), 1);
    server.shutdown().await;
    upstream.shutdown().await;
    invoked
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
    let invoked = invoke_upstream(FakeUpstreamConfig {
        headers: Vec::new(),
        body: b"ok".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(invoked.status, 200);
    assert_eq!(invoked.json()["output"], "b2s=");
    assert_eq!(invoked.json()["encoding"], "base64");
}

#[tokio::test]
async fn empty_unmarked_upstream_success_has_no_output_or_encoding() {
    let response = invoke_upstream(FakeUpstreamConfig {
        status: 204,
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(response.status, 200);
    let envelope = response.json();
    assert_eq!(envelope["status"], "success");
    assert!(envelope["output"].is_null());
    assert!(envelope["encoding"].is_null());
}

#[tokio::test]
async fn unmarked_unknown_content_type_preserves_bytes_and_media_type() {
    let png: &[u8] = b"\x89PNG\r\n\x1a\n\0\xff";
    let response = invoke_upstream(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "image/png".into())],
        body: png.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    assert_eq!(response.status, 200, "{}", response.text());
    let envelope = response.json();
    assert_eq!(envelope["encoding"], "base64");
    assert_eq!(envelope["headers"]["content-type"], "image/png");
    assert_eq!(
        common::decode_base64(envelope["output"].as_str().unwrap()),
        png
    );
}

#[tokio::test]
async fn json_scalars_remain_values_without_an_encoding_header() {
    for (body, expected, marked) in [
        (r#""ok""#, json!("ok"), false),
        ("42", json!(42), false),
        (" true ", json!(true), true),
        ("null", Value::Null, false),
    ] {
        let mut headers = vec![("Content-Type".into(), "application/json".into())];
        if marked {
            headers.push(("X-NanoFaaS-Function-Status".into(), "true".into()));
        }
        let response = invoke_upstream(FakeUpstreamConfig {
            headers,
            body: body.as_bytes().to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        assert_eq!(response.status, 200, "{}", response.text());
        assert_eq!(
            response.header("x-nanofaas-function-status"),
            marked.then_some("true")
        );
        assert!(response.header("x-nanofaas-encoding").is_none());
        let envelope = response.json();
        assert_eq!(envelope["output"], expected);
        assert!(envelope["encoding"].is_null());
    }
}

#[tokio::test]
async fn marked_reply_uses_json_values_regardless_of_media_type() {
    for (media, body, expected) in [
        ("text/plain", r#""hello""#, json!("hello")),
        ("text/plain", r#"{"answer":42}"#, json!({"answer":42})),
        ("text/plain", "42", json!(42)),
        ("text/plain", "true", json!(true)),
        ("text/plain", "null", Value::Null),
        (
            "application/x-nanofaas-test",
            r#"{"answer":42}"#,
            json!({"answer":42}),
        ),
        ("application/x-nanofaas-test", "", Value::Null),
    ] {
        let response = invoke_upstream(FakeUpstreamConfig {
            status: 202,
            headers: vec![
                ("Content-Type".into(), media.into()),
                ("X-NanoFaaS-Function-Status".into(), "true".into()),
                ("X-NanoFaaS-Encoding".into(), "base64".into()),
                (
                    "X-NanoFaaS-Execution-Node".into(),
                    "application-value".into(),
                ),
                ("Location".into(), "/answer".into()),
                ("X-Unlisted-Header".into(), "ignored".into()),
            ],
            body: body.as_bytes().to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        assert_eq!(response.status, 202, "{media} {body}: {}", response.text());
        assert_eq!(response.header("x-nanofaas-function-status"), Some("true"));
        assert_eq!(response.header("x-nanofaas-encoding"), Some("base64"));
        assert!(response.header("x-nanofaas-execution-node").is_none());
        assert_eq!(response.header("location"), Some("/answer"));
        assert!(response.header("x-unlisted-header").is_none());
        let envelope = response.json();
        assert_eq!(envelope["output"], expected);
        assert_eq!(envelope["statusCode"], 202);
        assert_eq!(envelope["encoding"], "base64");
        assert_eq!(envelope["headers"]["content-type"], media);
        assert!(envelope["headers"].get("x-unlisted-header").is_none());
        assert!(
            envelope["headers"]
                .get("x-nanofaas-execution-node")
                .is_none()
        );
    }
}

#[tokio::test]
async fn marked_malformed_text_or_json_is_a_transport_decode_error() {
    for media in ["text/plain", "application/json"] {
        let response = invoke_upstream(FakeUpstreamConfig {
            headers: vec![
                ("Content-Type".into(), media.into()),
                ("X-NanoFaaS-Function-Status".into(), "true".into()),
            ],
            body: b"not json".to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        assert_eq!(response.status, 502, "{media}: {}", response.text());
        assert_eq!(response.json()["error"]["code"], "EXTERNAL_ERROR");
        assert!(response.header("x-nanofaas-function-status").is_none());
    }
}

#[tokio::test]
async fn structured_upstream_json_keeps_its_wire_spelling() {
    let document = "{\"a\": [1, 2.50, {\"b\": null}],\n \"città\": \"x\"}";
    for marked in [false, true] {
        let response = invoke_upstream(FakeUpstreamConfig {
            headers: json_headers(marked),
            body: document.as_bytes().to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        assert_eq!(response.status, 200);
        let envelope: BTreeMap<String, Box<RawValue>> =
            serde_json::from_str(&response.text()).unwrap();
        assert_eq!(envelope["output"].get(), document, "marked={marked}");
    }
}

#[tokio::test]
async fn invalid_structured_upstream_json_is_an_external_error() {
    for marked in [false, true] {
        for broken in [
            r#"{"a": [1, 2"#,
            r#"{"a": 1} trailing"#,
            "[1,,2]",
            r#"{"a": 1}{"b": 2}"#,
        ] {
            let response = invoke_upstream(FakeUpstreamConfig {
                headers: json_headers(marked),
                body: broken.as_bytes().to_vec(),
                ..FakeUpstreamConfig::default()
            })
            .await;
            assert_eq!(response.status, 502, "marked={marked}, {broken}");
            assert_eq!(response.json()["error"]["code"], "EXTERNAL_ERROR");
        }
    }
}

fn json_headers(marked: bool) -> Vec<(String, String)> {
    let mut headers = vec![("Content-Type".into(), "application/json".into())];
    if marked {
        headers.push(("X-NanoFaaS-Function-Status".into(), "true".into()));
    }
    headers
}
