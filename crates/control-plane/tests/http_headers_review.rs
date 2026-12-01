//! Independent HTTP byte-preservation contracts; D10 changes names only.
mod common;
use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::json;

async fn setup(upstream: &FakeUpstream) -> TestServer {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let answer=request(server.api_addr,"POST","/v1/functions",&[("Content-Type".into(),"application/json".into())],&serde_json::to_vec(&json!({"name":"headers-review","image":"unused","executionMode":"EXTERNAL","endpointUrl":upstream.url(),"maxRetries":0})).unwrap()).await;
    assert_eq!(answer.status, 201, "{}", answer.text());
    server
}

#[tokio::test]
async fn response_obs_text_is_latin1_in_json_and_original_bytes_on_wire_and_replay() {
    // The test writer sends UTF-8 C3 A9. HTTP/1 Netty treats these as two
    // Latin-1 characters, U+00C3 U+00A9. Outward wire bytes must remain C3 A9.
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-Nanofaas-Function-Status".into(), "true".into()),
            ("ETag".into(), "\"é\"".into()),
        ],
        body: b"{}".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = setup(&upstream).await;
    for _ in 0..2 {
        let answer = request(
            server.api_addr,
            "POST",
            "/v1/functions/headers-review:invoke",
            &[
                ("Content-Type".into(), "application/json".into()),
                ("Idempotency-Key".into(), "same".into()),
            ],
            br#"{"input":1}"#,
        )
        .await;
        assert_eq!(answer.status, 200, "{}", answer.text());
        assert_eq!(
            answer.json()["headers"]["etag"],
            "\"\u{00c3}\u{00a9}\"",
            "D10 must preserve the Latin-1 value"
        );
        assert_eq!(
            answer.header("etag"),
            Some("\"é\""),
            "wire bytes must not be re-encoded as UTF-8 from the Latin-1 JSON value"
        );
    }
    assert_eq!(upstream.request_count(), 1);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn forwarded_caller_header_keeps_obs_text_in_json() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: b"{}".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = setup(&upstream).await;
    let answer = request(
        server.api_addr,
        "POST",
        "/v1/functions/headers-review:invoke",
        &[
            ("Content-Type".into(), "application/json".into()),
            ("X-Review".into(), "é".into()),
        ],
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let requests = upstream.requests();
    let payload: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(payload["headers"]["x-review"], "\u{00c3}\u{00a9}");
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn repeated_trace_header_uses_spring_string_binding() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: b"{}".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = setup(&upstream).await;
    let answer = request(
        server.api_addr,
        "POST",
        "/v1/functions/headers-review:invoke",
        &[
            ("Content-Type".into(), "application/json".into()),
            ("X-Trace-Id".into(), "alpha".into()),
            ("X-Trace-Id".into(), "beta".into()),
        ],
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let requests = upstream.requests();
    assert_eq!(requests[0].header("x-trace-id"), Some("alpha,beta"));
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn callback_unicode_headers_keep_json_and_use_netty_wire_encoding() {
    // Exact Netty HttpHeadersEncoder -> setCharSequence(US_ASCII):
    // each UTF-16 code unit above FF becomes '?', including both emoji surrogates.
    let (release, gate) = tokio::sync::watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = setup(&upstream).await;
    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/headers-review:invoke",
            &[
                ("Content-Type".into(), "application/json".into()),
                ("Idempotency-Key".into(), "callback-unicode".into()),
            ],
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(
        upstream
            .wait_for_requests(1, std::time::Duration::from_secs(2))
            .await
    );
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let completed = request(
        addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(
            &json!({"success":true,"output":1,"statusCode":200,"headers":{"ETag":"\"€😀\""},"encoding":"\u{2007}"}),
        )
        .unwrap(),
    )
    .await;
    assert_eq!(completed.status, 204);
    let first = first.await.unwrap();
    let replay = request(
        addr,
        "POST",
        "/v1/functions/headers-review:invoke",
        &[
            ("Content-Type".into(), "application/json".into()),
            ("Idempotency-Key".into(), "callback-unicode".into()),
        ],
        br#"{"input":2}"#,
    )
    .await;
    release.send(true).unwrap();
    server.shutdown().await;
    upstream.shutdown().await;
    for answer in [first, replay] {
        assert_eq!(answer.status, 200);
        assert_eq!(answer.json()["encoding"], "\u{2007}");
        assert_eq!(
            answer.header("x-nanofaas-encoding"),
            Some("?"),
            "Java isBlank excludes the non-breaking figure space"
        );
        assert_eq!(
            answer.json()["headers"]["etag"],
            "\"€😀\"",
            "JSON value is unchanged by wire encoding"
        );
        assert_eq!(
            answer.header("etag"),
            Some("\"???\""),
            "outward HTTP bytes follow Netty's UTF-16-unit substitution"
        );
    }
}

#[tokio::test]
async fn timeout_header_uses_spring_integer_conversion_before_range_validation() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &[("Content-Type".into(), "application/json".into())],
        br#"{"name":"timeout-review","image":"unused","executionMode":"LOCAL"}"#,
    )
    .await;
    assert_eq!(registration.status, 201);
    let mut failures = Vec::new();
    for (values, expected) in [
        (vec!["0x2710"], 200),
        (vec!["+0x2710"], 200),
        (vec!["0x+2710"], 400),
        (vec!["-0x-2710"], 400),
        (vec!["#-2710"], 400),
        (vec!["#2710"], 200),
        (vec!["1 0 0 0 0"], 200),
        (vec!["010000"], 200),
        (vec![""], 200),
        (vec!["", "9"], 200),
        (vec!["10000", "invalid"], 200),
        (vec!["invalid", "10000"], 400),
        (vec!["0x493e1"], 400),
        (vec!["0"], 400),
        (vec!["-1"], 400),
        (vec!["2147483648"], 400),
    ] {
        let mut headers = vec![("Content-Type".into(), "application/json".into())];
        headers.extend(
            values
                .iter()
                .map(|value| ("X-Timeout-Ms".into(), value.to_string())),
        );
        let answer = request(
            server.api_addr,
            "POST",
            "/v1/functions/timeout-review:invoke",
            &headers,
            br#"{"input":1}"#,
        )
        .await;
        if answer.status != expected {
            failures.push(format!(
                "{values:?}: expected {expected}, got {} {}",
                answer.status,
                answer.text()
            ));
        }
        // WebFlux conversion failures are distinct from Bean Validation range failures.
        if matches!(
            values[0],
            "0x+2710" | "-0x-2710" | "#-2710" | "invalid" | "2147483648"
        ) && answer.json() != json!({"error":"BAD_REQUEST","message":"Type mismatch."})
        {
            failures.push(format!(
                "{values:?}: conversion error body must match WebFlux: {}",
                answer.text()
            ));
        }
    }
    server.shutdown().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
