// Executed Spring path oracle and review: .local/m2-task5b3c1-path-review.md
//! Independent process checks for the canonical rate limit and early refusal.
mod common;

use common::process::{BINARY, ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::process::{isolated_command, spawn_isolated};
use common::request;
use serde_json::Value;
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

fn dump(args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut child = spawn_isolated(
        isolated_command(BINARY)
            .envs(envs.iter().copied())
            .args(args)
            .arg("--dump-config")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("configuration dump did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
fn value(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

async fn bounded_raw(stream: &mut TcpStream, data: &[u8]) -> std::io::Result<common::HttpResponse> {
    tokio::time::timeout(
        Duration::from_secs(5),
        common::raw_request_on_stream(stream, data),
    )
    .await
    .expect("HTTP response must finish within the test deadline")
}

#[test]
fn signed_rate_inputs_preserve_precedence_and_do_not_apply_capacity_normalization() {
    assert_eq!(value(dump(&[], &[]))["rate_max_per_second"], 1_000_000);
    for (input, expected) in [("0", 0), ("-1", -1), ("0x10", 16), ("2147483647", i32::MAX)] {
        assert_eq!(
            value(dump(&[], &[("NANOFAAS_RATE_MAXPERSECOND", input)]))["rate_max_per_second"],
            expected
        );
    }
    let configured = value(dump(
        &[
            "--nanofaas.rate.max-per-second=9",
            "--nanofaas.rate.max-per-second",
            "-2",
        ],
        &[("NANOFAAS_RATE_MAXPERSECOND", "invalid")],
    ));
    assert_eq!(configured["rate_max_per_second"], -2);
    for input in ["", "2147483648", "not-an-int"] {
        assert!(
            !dump(&[], &[("NANOFAAS_RATE_MAXPERSECOND", input)])
                .status
                .success()
        );
    }
}

#[tokio::test]
async fn zero_rate_refuses_before_parsing_but_preserves_ingress_bounds_and_other_routes() {
    // Fail immediately on an unsupported property instead of waiting for readiness.
    value(dump(&["--nanofaas.rate.max-per-second=0"], &[]));
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    args.extend([
        "--nanofaas.rate.max-per-second=0".into(),
        "--nanofaas.invocation-capacity.ingress-body-bytes=256".into(),
    ]);
    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let json_headers = vec![("Content-Type".into(), "application/json".into())];
    let registered = request(
        api,
        "POST",
        "/v1/functions",
        &json_headers,
        br#"{"name":"rate-review","image":"unused","executionMode":"ECHO","maxRetries":0}"#,
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());
    for path in [
        "/v1/functions/rate-review:invoke",
        "/v1/functions/missing:invoke",
        "/v1/functions/missing:enqueue",
        "/v1/functions/missing%3Ainvoke",
        "/v1/functions/:invoke",
        "/v1/functions/%3Ainvoke",
        "/v1/functions/missing:invoke;v=1",
        "/v1;v=1/functions/missing:invoke",
        "/v1/functions/semi%3Bcolon:invoke",
    ] {
        let response = request(
            api,
            "POST",
            path,
            &[("Content-Type".into(), "text/plain".into())],
            b"not JSON",
        )
        .await;
        assert_eq!(response.status, 429, "{path}: {}", response.text());
        assert!(response.body.is_empty());
        assert_eq!(response.header("retry-after"), Some("1"));
    }
    let callback = request(
        api,
        "POST",
        "/v1/internal/executions/unknown:complete",
        &json_headers,
        br#"{"success":true,"output":1}"#,
    )
    .await;
    assert_eq!(callback.status, 204);
    assert_eq!(
        request(api, "GET", "/v1/functions/rate-review", &[], &[])
            .await
            .status,
        200
    );
    assert_eq!(
        request(api, "POST", "/v1/functions/missing", &[], &[])
            .await
            .status,
        405
    );
    assert_eq!(
        request(api, "GET", "/v1/functions/missing:invoke", &[], &[])
            .await
            .status,
        404
    );
    assert_eq!(
        request(management, "GET", "/actuator/health", &[], &[])
            .await
            .status,
        200
    );

    let mut keyed_headers = json_headers.clone();
    keyed_headers.push(("Idempotency-Key".into(), "ingress-precedence".into()));
    let oversized = request(
        api,
        "POST",
        "/v1/functions/missing:invoke",
        &keyed_headers,
        &[b'x'; 257],
    )
    .await;
    assert_eq!(oversized.status, 413);
    assert!(oversized.body.is_empty());
    assert_eq!(oversized.header("retry-after"), None);
    let mut stream = TcpStream::connect(api).await.unwrap();
    let chunked = format!(
        "POST /v1/functions/missing:invoke HTTP/1.1\r\nHost: {api}\r\nConnection: close\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\n\r\n101\r\n{}\r\n0\r\n\r\n",
        "x".repeat(257)
    );
    let oversized = bounded_raw(&mut stream, chunked.as_bytes()).await.unwrap();
    assert_eq!(oversized.status, 413);
    assert_eq!(oversized.header("retry-after"), None);

    let mut persistent = TcpStream::connect(api).await.unwrap();
    let refused = format!(
        "POST /v1/functions/missing:invoke HTTP/1.1\r\nHost: {api}\r\nContent-Length: 4\r\n\r\nnull"
    );
    let response = bounded_raw(&mut persistent, refused.as_bytes())
        .await
        .unwrap();
    assert_eq!(response.status, 429);
    let next = format!("GET /v1/functions HTTP/1.1\r\nHost: {api}\r\nConnection: close\r\n\r\n");
    assert_eq!(
        bounded_raw(&mut persistent, next.as_bytes())
            .await
            .unwrap()
            .status,
        200
    );
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}
