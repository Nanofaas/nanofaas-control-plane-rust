//! Independent HTTP checks for approved D12, based on the executed Netty oracle.
mod common;
use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};

#[tokio::test]
async fn text_charsets_match_the_executed_netty_oracle_and_reject_out_of_scope_labels() {
    let rows: Vec<(&str, Vec<u8>, Option<Value>)> = vec![
        (
            "text/plain",
            vec![0x61, 0xff, 0x62],
            Some(json!("a\u{fffd}b")),
        ),
        (
            "text/plain; charset=UTF-8",
            vec![0xed, 0xa0, 0x80],
            Some(json!("\u{fffd}")),
        ),
        // Independently executed truncated-surrogate prefixes, absent from
        // the committed corpus: charset-prefix-results.tsv / CharsetPrefixProbe.
        (
            "text/plain; charset=UTF-8",
            vec![0xed, 0xa0],
            Some(json!("\u{fffd}")),
        ),
        (
            "text/plain; charset=UTF-8",
            vec![0xed, 0xbf],
            Some(json!("\u{fffd}")),
        ),
        (
            "text/plain; charset=UTF-8",
            vec![0xef, 0xbb, 0xbf, 0x41],
            Some(json!("\u{feff}A")),
        ),
        (
            "text/plain; charset=ISO-8859-1",
            vec![0x63, 0x61, 0x66, 0xe9, 0x80],
            Some(json!("café\u{80}")),
        ),
        (
            "text/plain; charset=US-ASCII",
            vec![0x41, 0x80, 0xff, 0x42],
            Some(json!("A\u{80}ÿB")),
        ),
        (
            "text/plain; charset=windows-1252",
            vec![0x80, 0x81, 0xe9],
            Some(json!("€\u{fffd}é")),
        ),
        (
            "text/plain; charset=UTF-16LE",
            vec![0xff, 0xfe, 0x41, 0x00],
            Some(json!("\u{feff}A")),
        ),
        (
            "text/plain; charset=UTF-16",
            vec![0xff, 0xfe, 0x41, 0x00],
            Some(json!("A")),
        ),
        (
            "text/plain; charset=UTF-16BE",
            vec![0x00, 0x41, 0xd8, 0x00, 0x00, 0x42],
            Some(json!("A\u{fffd}")),
        ),
        (
            "TEXT/PLAIN; Charset=UtF8",
            b"hello".to_vec(),
            Some(json!("hello")),
        ),
        (
            "text/plain; charset=\"UTF-8\"",
            b"hello".to_vec(),
            Some(json!("hello")),
        ),
        (
            "text/plain; charset='UTF-8'",
            b"hello".to_vec(),
            Some(json!("hello")),
        ),
        (
            "text/plain; foo=\"a;b\"; charset=latin1",
            vec![0xe9],
            Some(json!("é")),
        ),
        ("text/plain; charset=cp1252", vec![0x80], Some(json!("€"))),
        ("text/plain; charset=UTF-8", vec![], Some(Value::Null)),
        ("text/plain; charset=IBM437", b"hello".to_vec(), None),
        ("text/plain; charset=IBM437", vec![], None),
        ("text/plain; charset=does-not-exist", vec![], None),
        (
            "text/plain; charset=does-not-exist",
            b"hello".to_vec(),
            None,
        ),
        ("text/plain; charset=", b"hello".to_vec(), None),
        (
            "text/plain;charset=ISO-8859-1;charset=UTF-8",
            b"hello".to_vec(),
            None,
        ),
    ];
    let mut failures = Vec::new();
    for (content_type, body, expected) in rows {
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            headers: vec![("Content-Type".into(), content_type.into())],
            body,
            ..FakeUpstreamConfig::default()
        })
        .await;
        let server = TestServer::start(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await;
        let headers = vec![("Content-Type".into(), "application/json".into())];
        let registered = request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &headers,
            &serde_json::to_vec(&json!({
                "name": "charset-review", "image": "unused",
                "executionMode": "EXTERNAL", "endpointUrl": upstream.url(),
                "maxRetries": 0
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(registered.status, 201, "{}", registered.text());
        let answer = request(
            server.api_addr,
            "POST",
            "/v1/functions/charset-review:invoke",
            &headers,
            br#"{"input":1}"#,
        )
        .await;
        let payload = answer.json();
        let valid = match expected.as_ref() {
            Some(output) => {
                answer.status == 200
                    && payload["status"] == "success"
                    && payload["output"] == *output
            }
            None => answer.status == 502 && payload["error"]["code"] == "EXTERNAL_ERROR",
        };
        if !valid {
            failures.push(format!(
                "{content_type}: expected {expected:?}, got {} {payload}",
                answer.status
            ));
        }
        server.shutdown().await;
        upstream.shutdown().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn marked_envelopes_keep_json_decoding_despite_out_of_scope_text_charset_label() {
    for status in [200, 500] {
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            status,
            headers: vec![
                ("Content-Type".into(), "text/plain; charset=IBM437".into()),
                ("X-Nanofaas-Function-Status".into(), "true".into()),
            ],
            body: br#"{"n":9007199254740993}"#.to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        let server = TestServer::start(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await;
        let headers = vec![("Content-Type".into(), "application/json".into())];
        let registered = request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &headers,
            &serde_json::to_vec(&json!({
                "name": "marked-review", "image": "unused",
                "executionMode": "EXTERNAL", "endpointUrl": upstream.url(),
                "maxRetries": 0
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(registered.status, 201, "{}", registered.text());
        let answer = request(
            server.api_addr,
            "POST",
            "/v1/functions/marked-review:invoke",
            &headers,
            br#"{"input":1}"#,
        )
        .await;
        assert_eq!(answer.status, status, "{}", answer.text());
        assert_eq!(answer.json()["status"], "success");
        assert_eq!(answer.json()["output"], json!({"n":9007199254740993_u64}));
        assert_eq!(
            answer.json()["headers"]["content-type"],
            "text/plain; charset=IBM437"
        );
        server.shutdown().await;
        upstream.shutdown().await;
    }
}

#[tokio::test]
async fn error_bodies_decode_charset_before_runtime_error_extraction_and_keep_retry_headers() {
    let structured = r#"{"error":{"code":"RUNTIME_STOPPING","message":"fermé"}}"#;
    let rows = [
        (
            429,
            "text/plain; charset=ISO-8859-1",
            vec![0x63, 0x61, 0x66, 0xe9],
            "EXTERNAL_ERROR",
            "café",
        ),
        (
            503,
            "application/json; charset=UTF-16LE",
            structured
                .encode_utf16()
                .flat_map(u16::to_le_bytes)
                .collect(),
            "RUNTIME_STOPPING",
            "fermé",
        ),
        (
            500,
            "text/plain; charset=UTF-8",
            vec![0xed, 0xa0, 0x80],
            "EXTERNAL_ERROR",
            "\u{fffd}",
        ),
    ];
    for (status, content_type, body, code, message) in rows {
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            status,
            headers: vec![
                ("Content-Type".into(), content_type.into()),
                ("Retry-After".into(), "1".into()),
            ],
            body,
            ..FakeUpstreamConfig::default()
        })
        .await;
        let server = TestServer::start(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await;
        let headers = vec![("Content-Type".into(), "application/json".into())];
        let registered = request(server.api_addr, "POST", "/v1/functions", &headers, &serde_json::to_vec(&json!({"name":"error-charset-review","image":"unused","executionMode":"EXTERNAL","endpointUrl":upstream.url(),"maxRetries":0})).unwrap()).await;
        assert_eq!(registered.status, 201, "{}", registered.text());
        let answer = request(
            server.api_addr,
            "POST",
            "/v1/functions/error-charset-review:invoke",
            &headers,
            br#"{"input":1}"#,
        )
        .await;
        assert_eq!(
            answer.status,
            if status == 500 { 502 } else { status },
            "{}",
            answer.text()
        );
        assert_eq!(answer.json()["error"]["code"], code);
        assert_eq!(answer.json()["error"]["message"], message);
        if matches!(status, 429 | 503) {
            assert_eq!(answer.header("retry-after"), Some("1"));
            assert_eq!(answer.json()["headers"]["retry-after"], "1");
        } else {
            assert_eq!(answer.header("retry-after"), None);
        }
        server.shutdown().await;
        upstream.shutdown().await;
    }
}

#[tokio::test]
async fn unsupported_plaintext_charset_is_explicit_502_also_on_upstream_errors() {
    for (status, body) in [
        (429, b"hello".to_vec()),
        (503, b"hello".to_vec()),
        (503, vec![]),
    ] {
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            status,
            headers: vec![("Content-Type".into(), "text/plain; charset=IBM437".into())],
            body,
            ..FakeUpstreamConfig::default()
        })
        .await;
        let server = TestServer::start(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await;
        let headers = vec![("Content-Type".into(), "application/json".into())];
        let registered = request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &headers,
            &serde_json::to_vec(&json!({
                "name": "unsupported-error-charset", "image": "unused",
                "executionMode": "EXTERNAL", "endpointUrl": upstream.url(), "maxRetries": 0
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(registered.status, 201, "{}", registered.text());
        let answer = request(
            server.api_addr,
            "POST",
            "/v1/functions/unsupported-error-charset:invoke",
            &headers,
            br#"{"input":1}"#,
        )
        .await;
        assert_eq!(
            answer.status,
            502,
            "D12 requires an explicit 502 for unsupported plaintext charset: {}",
            answer.text()
        );
        assert_eq!(answer.json()["error"]["code"], "EXTERNAL_ERROR");
        assert!(
            answer.json()["error"]["message"]
                .as_str()
                .unwrap()
                .contains("IBM437")
        );
        server.shutdown().await;
        upstream.shutdown().await;
    }
}
