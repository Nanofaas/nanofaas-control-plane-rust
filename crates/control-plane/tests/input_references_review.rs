// Independent source review: .local/m2-task5b3c2-review-notes.md
//! Real-process checks for the canonical input-reader cap.
mod common;

use common::process::isolated_command;
use common::process::{BINARY, ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::{FakeUpstream, FakeUpstreamConfig, request};
use serde_json::{Value, json};
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};
fn dump(args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut child = isolated_command(BINARY)
        .envs(envs.iter().copied())
        .args(args)
        .arg("--dump-config")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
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

#[test]
fn reader_cap_inputs_are_positive_java_ints_with_cli_precedence() {
    assert_eq!(value(dump(&[], &[]))["max_input_references"], 64);
    for (input, expected) in [("1", 1), ("2", 2), ("0x40", 64), ("2147483647", i32::MAX)] {
        assert_eq!(
            value(dump(
                &[],
                &[("NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES", input)]
            ))["max_input_references"],
            expected
        );
    }
    let configured = value(dump(
        &[
            "--nanofaas.invocation-capacity.max-input-references=3",
            "--nanofaas.invocation-capacity.max-input-references",
            "2",
        ],
        &[("NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES", "invalid")],
    ));
    assert_eq!(configured["max_input_references"], 2);
    for input in ["0", "-1", "", "2147483648", "invalid"] {
        assert!(
            !dump(
                &[],
                &[("NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES", input)]
            )
            .status
            .success(),
            "{input:?}"
        );
    }
}

#[tokio::test]
async fn base_owner_counts_and_reader_refusal_keeps_java_error_envelope_without_dispatch() {
    // Fail immediately for an unsupported property instead of waiting for ports.
    value(dump(
        &["--nanofaas.invocation-capacity.max-input-references=1"],
        &[],
    ));
    for cap in [1, 2] {
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            status: 200,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: br#"{"value":17}"#.to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        let (api, management) = free_addr_pair();
        let mut args = volatile_args(api, management);
        args.extend([
            format!("--nanofaas.invocation-capacity.max-input-references={cap}"),
            "--metrics-profile".into(),
            "soak".into(),
        ]);
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        args.push("--nanofaas.admission.profile=direct".into());
        let mut server = ServerProcess::spawn(&args, &[]);
        wait_until_ready(management).await;
        for mode in ["LOCAL", "EXTERNAL"] {
            let name = format!("reader-{}", mode.to_ascii_lowercase());
            let mut spec =
                json!({"name":name,"image":"unused","executionMode":mode,"maxRetries":0});
            if mode == "EXTERNAL" {
                spec["endpointUrl"] = json!(upstream.url());
            }
            let json_headers = vec![("Content-Type".into(), "application/json".into())];
            let registration = request(
                api,
                "POST",
                "/v1/functions",
                &json_headers,
                &serde_json::to_vec(&spec).unwrap(),
            )
            .await;
            assert_eq!(registration.status, 201, "{}", registration.text());
            let mut headers = json_headers;
            headers.push(("Idempotency-Key".into(), "same-key".into()));
            let path = format!("/v1/functions/{name}:invoke");
            let first = request(api, "POST", &path, &headers, br#"{"input":17}"#).await;
            assert_eq!(
                first.status,
                200,
                "cap={cap}, mode={mode}: {}",
                first.text()
            );
            let body = first.json();
            if cap == 1 {
                assert_eq!(body["status"], "error");
                assert_eq!(
                    body["error"],
                    json!({"code":"INPUT_CAPACITY_EXHAUSTED","message":"canonical input reader limit reached"})
                );
                assert_eq!(body["statusCode"], Value::Null);
                assert!(first.header("x-nanofaas-function-status").is_none());
                let status = request(
                    api,
                    "GET",
                    &format!("/v1/executions/{}", body["executionId"].as_str().unwrap()),
                    &[],
                    &[],
                )
                .await;
                assert_eq!(status.status, 200);
                assert_eq!(status.json()["coldStart"], false);
                assert_eq!(status.json()["initDurationMs"], Value::Null);
            } else {
                assert_eq!(body["status"], "success");
                assert_eq!(
                    body["output"],
                    if mode == "LOCAL" {
                        json!(17)
                    } else {
                        json!({"value":17})
                    }
                );
            }
            let replay = request(api, "POST", &path, &headers, br#"{"input":99}"#).await;
            assert_eq!(replay.status, 200);
            assert_eq!(
                replay.json(),
                body,
                "keyed replay must not dispatch another attempt"
            );
        }
        assert_eq!(upstream.requests().len(), if cap == 1 { 0 } else { 1 });
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let metrics = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
            let text = metrics.text();
            if [
                "invocation_canonical_input_bytes 0",
                "invocation_execution_reservations 0",
                "execution_in_flight_records 0",
                "execution_waiters_retained 0",
            ]
            .iter()
            .all(|line| text.lines().any(|actual| actual == *line))
            {
                break;
            }
            assert!(Instant::now() < deadline, "owners did not drain: {text}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        server.sigterm();
        assert!(server.wait(Duration::from_secs(5)).await.status.success());
        upstream.shutdown().await;
    }
}

/// The direct scheduler attempts the retry reader and completes warm with
/// `INPUT_CAPACITY_EXHAUSTED`. With the async feature a DIRECT profile refuses
/// retry publication before that reader attempt, matching Java's
/// `EngineInvocationEnqueuer`; the feature's DIRECT refusal and physical
/// retention are covered by `m3_async_queue`.
#[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
#[tokio::test]
async fn retry_cannot_open_another_reader_while_the_prior_transport_still_holds_input() {
    value(dump(
        &["--nanofaas.invocation-capacity.max-input-references=2"],
        &[],
    ));
    let (release, gate) = tokio::sync::watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        status: 200,
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"late":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    args.extend([
        "--nanofaas.invocation-capacity.max-input-references=2".into(),
        "--metrics-profile".into(),
        "soak".into(),
        "--nanofaas.retry.initial-backoff=1ms".into(),
        "--nanofaas.retry.max-backoff=1ms".into(),
    ]);
    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let headers = vec![("Content-Type".into(), "application/json".into())];
    let spec = json!({"name":"overlap-readers","image":"unused","executionMode":"EXTERNAL","endpointUrl":upstream.url(),"concurrency":2,"timeoutMs":5000,"maxRetries":1});
    assert_eq!(
        request(
            api,
            "POST",
            "/v1/functions",
            &headers,
            &serde_json::to_vec(&spec).unwrap()
        )
        .await
        .status,
        201
    );
    let caller = tokio::spawn(async move {
        request(
            api,
            "POST",
            "/v1/functions/overlap-readers:invoke",
            &[
                ("Content-Type".into(), "application/json".into()),
                ("Idempotency-Key".into(), "overlap".into()),
            ],
            br#"{"input":5}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_string();
    let callback_path = format!("/v1/internal/executions/{id}:complete");
    let callback_headers = vec![
        ("Content-Type".into(), "application/json".into()),
        ("X-Dispatch-Attempt".into(), "1".into()),
    ];
    let callback = request(
        api,
        "POST",
        &callback_path,
        &callback_headers,
        br#"{"success":false,"error":{"code":"RETRY","message":"retry"},"statusCode":503}"#,
    )
    .await;
    assert_eq!(callback.status, 204);
    let result = tokio::time::timeout(Duration::from_secs(3), caller)
        .await
        .expect("retry reader refusal must not wait for prior transport drain")
        .unwrap();
    assert_eq!(result.status, 200, "{}", result.text());
    let terminal = result.json();
    assert_eq!(terminal["error"]["code"], "INPUT_CAPACITY_EXHAUSTED");
    assert_eq!(terminal["statusCode"], Value::Null);
    assert_eq!(
        upstream.requests().len(),
        1,
        "no second physical reader may dispatch"
    );
    let metrics = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
    let retained = metrics
        .text()
        .lines()
        .find_map(|line| line.strip_prefix("invocation_canonical_input_bytes "))
        .unwrap()
        .parse::<usize>()
        .unwrap();
    assert!(
        retained > 0,
        "old physical reader must still own input after logical failure"
    );
    release.send(true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let metrics = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
        if [
            "invocation_canonical_input_bytes 0",
            "invocation_execution_reservations 0",
            "execution_in_flight_records 0",
            "execution_waiters_retained 0",
        ]
        .iter()
        .all(|target| metrics.text().lines().any(|line| line == *target))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "physical owners did not drain: {}",
            metrics.text()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        request(
            api,
            "POST",
            &callback_path,
            &callback_headers,
            br#"{"success":true,"output":999}"#
        )
        .await
        .status,
        204
    );
    let replay = request(
        api,
        "POST",
        "/v1/functions/overlap-readers:invoke",
        &[
            ("Content-Type".into(), "application/json".into()),
            ("Idempotency-Key".into(), "overlap".into()),
        ],
        br#"{"input":99}"#,
    )
    .await;
    assert_eq!(replay.status, 200);
    assert_eq!(
        replay.json(),
        terminal,
        "late transport or stale callback changed the terminal result"
    );
    assert_eq!(upstream.requests().len(), 1);
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
    upstream.shutdown().await;
}
