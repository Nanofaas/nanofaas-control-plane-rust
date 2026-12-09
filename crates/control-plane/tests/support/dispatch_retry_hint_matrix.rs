use super::*;
use crate::kubernetes_http_fixture::{Fixture, Reply};

#[tokio::test]
async fn retry_hint_is_only_set_for_unmarked_429_and_503() {
    let upstream = Fixture::start().await;
    let shared = InvocationShared::new(Config::default()).unwrap();
    // Keep an absolute HTTP date in the future without adding a clock seam.
    let date = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(60));
    let date_wall = httpdate::parse_http_date(&date).unwrap();
    let cases = [
        (429, false, "1", Some("1")),
        (503, false, date.as_str(), Some(date.as_str())),
        (500, false, "1", None),
        (429, true, "1", Some("1")),
        (503, true, "1", Some("1")),
    ];
    for (status, marked, header, forwarded) in cases {
        let mut headers = vec![("Retry-After".into(), header.into())];
        if marked {
            headers.push(("X-NanoFaaS-Function-Status".into(), "true".into()));
        }
        upstream.push(
            "POST",
            "/invoke",
            Reply::JsonWithHeaders(status, serde_json::json!({"value": 7}), headers),
        );
        let before = Instant::now();
        let before_wall = SystemTime::now();
        let answer = dispatch_http(
            &shared,
            AttemptContext {
                execution_id: format!("{status}-{marked}"),
                attempt: 1,
                spec: DispatchSpec {
                    execution_mode: ExecutionMode::External,
                    timeout_ms: 2_000,
                    concurrency: 1,
                    max_retries: 0,
                    queue_size: 1,
                    endpoint_url: Some(format!("http://{}/invoke", upstream.addr)),
                    #[cfg(feature = "ordinary-offload-preview")]
                    offload: None,
                    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
                    containerd_deployment: false,
                },
                input: DispatchInput::External(Bytes::from_static(br#"{"input":1}"#)),
                idempotency_header: None,
                trace_id: None,
            },
            None,
            || Ok(()),
        )
        .await;
        let after_wall = SystemTime::now();
        let after = Instant::now();
        let expected_status = if status == 500 { 502 } else { status };
        assert_eq!(answer.status_code, Some(i32::from(expected_status)));
        assert_eq!(answer.state == TerminalState::Success, marked);
        assert_eq!(
            answer
                .headers
                .as_ref()
                .and_then(|headers| headers.get("retry-after"))
                .map(String::as_str),
            forwarded,
        );
        let due_window = match (status, marked) {
            (429, false) => Some((
                before + Duration::from_secs(1),
                after + Duration::from_secs(1),
            )),
            (503, false) => Some((
                before + date_wall.duration_since(after_wall).unwrap(),
                after + date_wall.duration_since(before_wall).unwrap(),
            )),
            _ => None,
        };
        match due_window {
            Some((earliest, latest)) => assert!(
                matches!(answer.retry_hint, Some(RetryHint::At(due)) if (earliest..=latest).contains(&due)),
                "unexpected deadline for {status}: {:?}",
                answer.retry_hint,
            ),
            None => assert_eq!(answer.retry_hint, None, "{status}, marked={marked}"),
        }
    }
    assert_eq!(upstream.requests().len(), cases.len());
    shared.pool.close();
    upstream.shutdown().await;
}
