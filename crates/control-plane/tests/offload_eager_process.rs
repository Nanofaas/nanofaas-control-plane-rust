//! Verify the ordinary offload HTTP hop between two local processes.
#![cfg(unix)]

mod common;

use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::{FakeUpstream, FakeUpstreamConfig, request};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload binary"]
async fn terminal_cloud_replays_attribution_and_rejects_an_inactive_grant() {
    let binary = PathBuf::from(std::env::var_os("NANOFAAS_TEST_OFFLOAD_BINARY").unwrap());
    let (api, management) = free_addr_pair();
    let mut node = ServerProcess::spawn_binary(&binary, &volatile_args(api, management), &[]);
    wait_until_ready(management).await;
    let worker = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            (
                "X-NanoFaaS-Execution-Node".into(),
                "application-value".into(),
            ),
        ],
        body: br#""executed""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let registered = request(
        api,
        "POST",
        "/v1/functions",
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&json!({
            "name":"terminal", "image":"unused", "executionMode":"EXTERNAL",
            "endpointUrl":worker.url(), "timeoutMs":5000, "maxRetries":0,
            "offload":{"enabled":true, "mode":"ALWAYS", "targetUrl":"http://127.0.0.1:1"}
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let headers = |assignment: &str| {
        [
            ("Content-Type".into(), "application/json".into()),
            ("Idempotency-Key".into(), "terminal-replay".into()),
            ("X-NanoFaaS-Offload-Hop".into(), "1".into()),
            ("X-NanoFaaS-Offload-Version".into(), "1".into()),
            ("X-NanoFaaS-Offload-Origin".into(), "buyer@buyer-run".into()),
            ("X-NanoFaaS-Offload-Epoch".into(), "1".into()),
            ("X-NanoFaaS-Offload-Assignment".into(), assignment.into()),
        ]
    };
    let path = "/v1/functions/terminal:invoke";
    let input = br#"{"input":{}}"#;

    let rejected = request(api, "POST", path, &headers("stale-grant"), input).await;
    assert_eq!(rejected.status, 429, "{}", rejected.text());
    assert_eq!(rejected.json()["error"], "ONE_SHOT_ADMISSION_REJECTED");
    assert!(rejected.header("X-NanoFaaS-Execution-Node").is_none());
    assert!(worker.requests().is_empty());

    let mut invalid = headers("cloud").to_vec();
    invalid.push(("X-NanoFaaS-Offload-Epoch".into(), "1".into()));
    let rejected = request(api, "POST", path, &invalid, input).await;
    assert_eq!(rejected.status, 400);
    assert_eq!(
        rejected.json(),
        json!({"error":"INVALID_ONE_SHOT_METADATA"})
    );
    assert!(rejected.header("X-NanoFaaS-Execution-Node").is_none());
    assert!(worker.requests().is_empty());

    let first = request(api, "POST", path, &headers("cloud"), input).await;
    assert_eq!(first.status, 200, "{}", first.text());
    assert_eq!(first.header("X-NanoFaaS-Execution-Node"), Some("cloud"));
    let first_body = first.json();
    assert_eq!(first_body["output"], "executed");
    if let Some(headers) = first_body["headers"].as_object() {
        assert!(
            headers
                .keys()
                .all(|name| !name.eq_ignore_ascii_case("x-nanofaas-execution-node"))
        );
    }
    let execution_id = first_body["executionId"].as_str().unwrap();

    let replay = request(api, "POST", path, &headers("cloud"), input).await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.header("X-NanoFaaS-Execution-Node"), Some("cloud"));
    assert_eq!(replay.json()["executionId"], execution_id);
    let invalid_replay = request(api, "POST", path, &invalid, input).await;
    assert_eq!(invalid_replay.status, 400);
    assert_eq!(
        invalid_replay.json(),
        json!({"error":"INVALID_ONE_SHOT_METADATA"})
    );
    assert!(invalid_replay.header("X-NanoFaaS-Execution-Node").is_none());
    assert_eq!(worker.requests().len(), 1);

    node.sigterm();
    assert!(node.wait(Duration::from_secs(5)).await.status.success());
    worker.shutdown().await;
}

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload binary"]
async fn remote_native_refusal_keeps_live_and_replay_views_distinct() {
    let binary = PathBuf::from(std::env::var_os("NANOFAAS_TEST_OFFLOAD_BINARY").unwrap());
    let (api, management) = free_addr_pair();
    let mut origin = ServerProcess::spawn_binary(&binary, &volatile_args(api, management), &[]);
    wait_until_ready(management).await;

    let refusal = r#"{"error":"ONE_SHOT_ADMISSION_REJECTED","message":"inbound assignment absent or quota exhausted"}"#;
    let remote = FakeUpstream::start(FakeUpstreamConfig {
        status: 429,
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            ("Retry-After".into(), "1".into()),
            (
                "X-NanoFaaS-Terminal-Execution-Id".into(),
                "unexpected-id".into(),
            ),
            ("X-NanoFaaS-Execution-Node".into(), "unexpected-node".into()),
        ],
        body: refusal.as_bytes().to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let target = remote.url();
    let registered = request(
        api,
        "POST",
        "/v1/functions",
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&json!({
            "name": "refused", "image": "unused", "executionMode": "LOCAL", "timeoutMs": 4000,
            "maxRetries": 0, "offload": {"enabled": true, "mode": "ALWAYS", "targetUrl": target}
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let path = "/v1/functions/refused:invoke";
    let headers = [
        ("Content-Type".into(), "application/json".into()),
        ("Idempotency-Key".into(), "same-refusal".into()),
    ];
    let message = format!("remote {target} returned 429: {refusal}");
    let first = request(api, "POST", path, &headers, br#"{"input":"first"}"#).await;
    assert_eq!(first.status, 429);
    assert_eq!(first.header("Retry-After"), Some("1"));
    assert_eq!(first.header("X-NanoFaaS-Offloaded"), Some(target.as_str()));
    assert_eq!(
        first.json(),
        json!({"error": "OFFLOAD_FAILED", "message": message})
    );
    assert!(first.header("X-Execution-Id").is_none());
    assert!(first.header("X-NanoFaaS-Terminal-Execution-Id").is_none());
    assert!(first.header("X-NanoFaaS-Execution-Node").is_none());

    let replay = request(api, "POST", path, &headers, br#"{"input":"replacement"}"#).await;
    assert_eq!(replay.status, 429);
    assert_eq!(replay.header("Retry-After"), Some("1"));
    assert!(replay.header("X-NanoFaaS-Offloaded").is_none());
    assert!(replay.header("X-NanoFaaS-Terminal-Execution-Id").is_none());
    assert!(replay.header("X-NanoFaaS-Execution-Node").is_none());
    let replay_id = replay.header("X-Execution-Id").unwrap();
    assert_ne!(replay_id, "unexpected-id");
    let replay = replay.json();
    assert_eq!(replay["executionId"], replay_id);
    assert_eq!(replay["status"], "error");
    assert_eq!(
        replay["error"],
        json!({"code": "OFFLOAD_FAILED", "message": message})
    );
    let archived = request(api, "GET", &format!("/v1/executions/{replay_id}"), &[], &[]).await;
    assert_eq!(archived.status, 200, "{}", archived.text());
    let archived = archived.json();
    assert_eq!(archived["executionId"], replay_id);
    assert_eq!(archived["status"], "error");
    assert_eq!(archived["statusCode"], 429);
    assert_eq!(archived["headers"]["retry-after"], "1");
    assert_eq!(archived["error"], replay["error"]);
    assert_eq!(remote.requests().len(), 1);
    let metrics = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
    assert_eq!(metrics.status, 200);
    assert!(
        metrics
            .text()
            .lines()
            .any(|line| line == r#"nanofaas_offload_total{function="refused",trigger="eager"} 1"#)
    );
    assert!(
        metrics
            .text()
            .lines()
            .any(|line| line == r#"nanofaas_offload_failure_total{function="refused"} 1"#)
    );

    origin.sigterm();
    assert!(origin.wait(Duration::from_secs(5)).await.status.success());
    remote.shutdown().await;
}

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload binary"]
async fn remote_refusal_after_short_waiter_timeout_still_settles_the_owner() {
    let binary = PathBuf::from(std::env::var_os("NANOFAAS_TEST_OFFLOAD_BINARY").unwrap());
    let (api, management) = free_addr_pair();
    let mut origin = ServerProcess::spawn_binary(&binary, &volatile_args(api, management), &[]);
    wait_until_ready(management).await;

    let (release, gate) = tokio::sync::watch::channel(false);
    let remote = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        status: 429,
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            ("Retry-After".into(), "1".into()),
        ],
        body: br#"{"error":"ONE_SHOT_ADMISSION_REJECTED","message":"peer busy"}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let target = remote.url();
    let content_type = [("Content-Type".into(), "application/json".into())];
    let registered = request(
        api,
        "POST",
        "/v1/functions",
        &content_type,
        &serde_json::to_vec(&json!({
            "name":"timed-refusal", "image":"unused", "executionMode":"LOCAL", "timeoutMs":4000,
            "maxRetries":0, "offload":{"enabled":true, "mode":"ALWAYS", "targetUrl":&target}
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let path = "/v1/functions/timed-refusal:invoke";
    let headers = |milliseconds: &str| {
        [
            ("Content-Type".into(), "application/json".into()),
            ("Idempotency-Key".into(), "shared-offload-failure".into()),
            ("X-Timeout-Ms".into(), milliseconds.into()),
        ]
    };
    let owner = tokio::spawn(async move {
        request(api, "POST", path, &headers("3500"), br#"{"input":"owner"}"#).await
    });
    let bound = Duration::from_secs(2);
    assert!(remote.wait_for_requests(1, bound).await);
    let short = request(api, "POST", path, &headers("50"), br#"{"input":"short"}"#).await;
    assert_eq!(short.status, 408, "{}", short.text());
    assert_eq!(short.json()["status"], "timeout");
    assert!(short.json().get("waiterTimedOut").is_none());
    assert!(short.header("x-nanofaas-function-status").is_none());
    let id = short.header("x-execution-id").unwrap();
    assert_eq!(short.json()["executionId"], id);
    let status_path = format!("/v1/executions/{id}");
    let live = request(api, "GET", &status_path, &[], &[]).await;
    assert_eq!(live.json()["status"], "running");
    assert!(!owner.is_finished());
    assert_eq!(remote.request_count(), 1);

    release.send(true).unwrap();
    let outcome = tokio::time::timeout(bound, owner).await.unwrap().unwrap();
    assert_eq!(outcome.status, 429, "{}", outcome.text());
    assert_eq!(outcome.json()["error"], "OFFLOAD_FAILED");
    assert_eq!(outcome.header("Retry-After"), Some("1"));
    assert_eq!(
        outcome.header("X-NanoFaaS-Offloaded"),
        Some(target.as_str())
    );
    let archive = request(api, "GET", &status_path, &[], &[]).await;
    assert_eq!(archive.status, 200);
    assert_eq!(archive.json()["executionId"], id);
    assert_eq!(archive.json()["status"], "error");
    assert_eq!(archive.json()["statusCode"], 429);
    assert_eq!(archive.json()["headers"]["retry-after"], "1");
    assert_eq!(archive.json()["error"]["code"], "OFFLOAD_FAILED");
    let replay = request(
        api,
        "POST",
        path,
        &headers("2000"),
        br#"{"input":"replay"}"#,
    )
    .await;
    assert_eq!(replay.status, 429);
    assert_eq!(replay.header("X-Execution-Id"), Some(id));
    assert_eq!(replay.header("Retry-After"), Some("1"));
    assert_eq!(replay.json()["error"], archive.json()["error"]);
    assert_eq!(remote.request_count(), 1);
    origin.sigterm();
    assert!(origin.wait(Duration::from_secs(5)).await.status.success());
    remote.shutdown().await;
}

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload binary"]
async fn first_waiter_timeout_does_not_cancel_keyed_remote_dispatch() {
    let binary = PathBuf::from(std::env::var_os("NANOFAAS_TEST_OFFLOAD_BINARY").unwrap());
    let (api, management) = free_addr_pair();
    let mut origin = ServerProcess::spawn_binary(&binary, &volatile_args(api, management), &[]);
    wait_until_ready(management).await;

    let (release, gate) = tokio::sync::watch::channel(false);
    let remote = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-NanoFaaS-Execution-Node".into(), "unexpected-node".into()),
        ],
        body: br#"{"executionId":"remote-1","status":"success","output":"remote","headers":{"X-NanoFaaS-Execution-Node":"application-value"}}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let registered = request(
        api,
        "POST",
        "/v1/functions",
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&json!({
            "name":"budget", "image":"unused", "executionMode":"LOCAL", "timeoutMs":4000,
            "maxRetries":0,
            "offload":{"enabled":true, "mode":"ALWAYS", "targetUrl":remote.url()}
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let path = "/v1/functions/budget:invoke";
    let headers = |milliseconds: &str| {
        [
            ("Content-Type".into(), "application/json".into()),
            ("Idempotency-Key".into(), "same-execution".into()),
            ("X-Timeout-Ms".into(), milliseconds.into()),
            ("X-Trace-Id".into(), "caller-trace".into()),
            ("traceparent".into(), "00-real-parent-01".into()),
            ("tracestate".into(), "real=vendor".into()),
            ("X-Tenant".into(), "acme".into()),
        ]
    };
    let payload = serde_json::to_vec(&json!({
        "input": "first",
        "headers": {
            "X-NanoFaaS-Execution-Node": "forged-node",
            "X-NanoFaaS-Terminal-Execution-Id": "forged-id",
            "x-nanofaas-offload-hop": "forged-hop",
            "x-trace-id": "forged-trace",
            "traceparent": "00-forged-parent-01",
            "tracestate": "forged=vendor",
            "content-type": "text/plain",
            "content-length": "999",
            "host": "forged-host"
        }
    }))
    .unwrap();
    let first = request(api, "POST", path, &headers("50"), &payload).await;
    assert_eq!(first.status, 408, "{}", first.text());
    let id = first.header("X-Execution-Id").unwrap();
    assert!(remote.wait_for_requests(1, Duration::from_secs(2)).await);
    let running = request(api, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
    assert_eq!(running.status, 200);
    assert_eq!(running.json()["status"], "running");

    release.send(true).unwrap();
    let replay = request(
        api,
        "POST",
        path,
        &headers("2000"),
        br#"{"input":"changed"}"#,
    )
    .await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.json()["executionId"], id);
    assert_eq!(replay.json()["output"], "remote");
    assert!(replay.header("X-NanoFaaS-Execution-Node").is_none());
    assert!(
        replay.json()["headers"]
            .get("X-NanoFaaS-Execution-Node")
            .is_none()
    );
    let captured = remote.requests();
    assert_eq!(captured.len(), 1);
    let outbound = &captured[0];
    let body: Value = serde_json::from_slice(&outbound.body).unwrap();
    assert_eq!(body["input"], "first");
    for (name, value) in [
        ("X-NanoFaaS-Offload-Hop", "1"),
        ("X-Trace-Id", "caller-trace"),
        ("traceparent", "00-real-parent-01"),
        ("tracestate", "real=vendor"),
        ("X-Tenant", "acme"),
        ("Content-Type", "application/json"),
        ("Host", remote.url().trim_start_matches("http://")),
    ] {
        assert_eq!(outbound.header_values(name), [value], "header {name}");
    }
    assert_eq!(
        outbound.header_values("Content-Length"),
        [outbound.body.len().to_string()]
    );
    assert!(
        outbound
            .header_values("X-NanoFaaS-Terminal-Execution-Id")
            .is_empty()
    );
    assert!(
        outbound
            .header_values("X-NanoFaaS-Execution-Node")
            .is_empty()
    );
    let metrics = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
    assert_eq!(metrics.status, 200);
    assert!(
        metrics
            .text()
            .lines()
            .any(|line| line == r#"nanofaas_offload_total{function="budget",trigger="eager"} 1"#)
    );
    assert!(!metrics.text().contains("nanofaas_offload_failure_total"));

    origin.sigterm();
    assert!(origin.wait(Duration::from_secs(5)).await.status.success());
    remote.shutdown().await;
}

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload binary"]
async fn eager_offload_reaches_the_remote_function_and_never_relays_an_incoming_hop() {
    let binary = PathBuf::from(std::env::var_os("NANOFAAS_TEST_OFFLOAD_BINARY").unwrap());
    let (api, management) = free_addr_pair();
    let (remote_api, remote_management) = free_addr_pair();
    let kubeconfig = std::env::var("NANOFAAS_TEST_OFFLOAD_KUBECONFIG").ok();
    let environment = kubeconfig.as_deref().map(|path| {
        [
            ("KUBECONFIG", path),
            ("NANOFAAS_OFFLOAD_ONESHOT_ENABLED", "false"),
        ]
    });
    let environment = environment
        .as_ref()
        .map_or(&[][..], |items| items.as_slice());
    let mut origin_args = volatile_args(api, management);
    origin_args.extend(["--metrics-profile".into(), "soak".into()]);
    let mut origin = ServerProcess::spawn_binary(&binary, &origin_args, environment);
    let mut remote = ServerProcess::spawn_binary(
        &binary,
        &volatile_args(remote_api, remote_management),
        environment,
    );
    wait_until_ready(management).await;
    wait_until_ready(remote_management).await;

    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"target":"remote"}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let content_type = [("Content-Type".into(), "application/json".into())];
    let register = |name, enabled| {
        json!({
            "name": name, "image": "unused", "executionMode": "LOCAL", "maxRetries": 0,
            "offload": {"enabled": enabled, "mode": "ALWAYS", "targetUrl": format!("http://{remote_api}/")}
        })
    };
    let remote_spec = |name| {
        json!({
            "name": name, "image": "unused", "executionMode": "EXTERNAL", "maxRetries": 0,
            "endpointUrl": upstream.url()
        })
    };
    for (name, enabled) in [("echo", true), ("local", false)] {
        for (addr, spec) in [
            (api, register(name, enabled)),
            (remote_api, remote_spec(name)),
        ] {
            let response = request(
                addr,
                "POST",
                "/v1/functions",
                &content_type,
                &serde_json::to_vec(&spec).unwrap(),
            )
            .await;
            assert_eq!(response.status, 201, "{}", response.text());
        }
    }

    let mut headers = content_type.to_vec();
    headers.push(("X-Test-Application".into(), "pass-through".into()));
    headers.push(("X-Trace-Id".into(), "caller-trace".into()));
    headers.push(("Connection".into(), "X-Test-Transient".into()));
    headers.push(("X-Test-Transient".into(), "single-hop".into()));
    let input = br#"{"input":{"target":"local"}}"#;
    let forwarded = request(api, "POST", "/v1/functions/echo:invoke", &headers, input).await;
    assert_eq!(forwarded.status, 200, "{}", forwarded.text());
    assert_eq!(forwarded.json()["output"], json!({"target":"remote"}));
    let target = format!("http://{remote_api}");
    assert_eq!(
        forwarded.header("x-nanofaas-offloaded"),
        Some(target.as_str())
    );
    let captured = upstream.requests();
    assert_eq!(captured.len(), 1);
    let body: Value = serde_json::from_slice(&captured[0].body).unwrap();
    assert_eq!(body["headers"]["x-test-application"], "pass-through");
    assert_eq!(captured[0].header("X-Trace-Id"), Some("caller-trace"));
    assert!(body["headers"].get("x-test-transient").is_none());
    assert!(captured[0].header("x-test-transient").is_none());

    let direct = request(
        remote_api,
        "POST",
        "/v1/functions/echo:invoke",
        &headers,
        input,
    )
    .await;
    assert_eq!(direct.status, 200, "{}", direct.text());
    assert!(direct.header("x-nanofaas-offloaded").is_none());
    let captured = upstream.requests();
    assert_eq!(captured.len(), 2);
    let body: Value = serde_json::from_slice(&captured[1].body).unwrap();
    assert_eq!(body["headers"]["x-test-application"], "pass-through");
    assert!(body["headers"].get("x-test-transient").is_none());

    headers.push(("X-NanoFaaS-Offload-Hop".into(), "1".into()));
    let arrived_by_hop = request(api, "POST", "/v1/functions/echo:invoke", &headers, input).await;
    let mut cloud_headers = headers.clone();
    cloud_headers.extend([
        ("X-NanoFaaS-Offload-Version".into(), "1".into()),
        (
            "X-NanoFaaS-Offload-Origin".into(),
            "edge@incarnation".into(),
        ),
        ("X-NanoFaaS-Offload-Epoch".into(), "2".into()),
        ("X-NanoFaaS-Offload-Assignment".into(), "cloud".into()),
    ]);
    let arrived_by_cloud = request(
        api,
        "POST",
        "/v1/functions/echo:invoke",
        &cloud_headers,
        input,
    )
    .await;
    assert_eq!(
        arrived_by_cloud.header("X-NanoFaaS-Execution-Node"),
        Some("cloud")
    );
    assert!(arrived_by_hop.header("X-NanoFaaS-Execution-Node").is_none());
    let mut legacy_headers = content_type.to_vec();
    legacy_headers.push(("X-NanoFaaS-Offload-Hop".into(), "bad".into()));
    let arrived_by_legacy = request(
        api,
        "POST",
        "/v1/functions/echo:invoke",
        &legacy_headers,
        input,
    )
    .await;
    let explicitly_disabled = request(
        api,
        "POST",
        "/v1/functions/local:invoke",
        &content_type,
        input,
    )
    .await;
    for response in [
        arrived_by_hop,
        arrived_by_cloud,
        arrived_by_legacy,
        explicitly_disabled,
    ] {
        assert_eq!(response.status, 200, "{}", response.text());
        assert_eq!(response.json()["output"], json!({"target":"local"}));
        assert!(response.header("x-nanofaas-offloaded").is_none());
    }
    assert_eq!(upstream.requests().len(), 2);

    let mut keyed_headers = content_type.to_vec();
    keyed_headers.push(("Idempotency-Key".into(), "keep-local".into()));
    let keyed = request(
        api,
        "POST",
        "/v1/functions/echo:invoke",
        &keyed_headers,
        input,
    )
    .await;
    assert_eq!(keyed.status, 200, "{}", keyed.text());
    assert_eq!(keyed.json()["output"], json!({"target":"remote"}));
    let replay = request(
        api,
        "POST",
        "/v1/functions/echo:invoke",
        &keyed_headers,
        br#"{"input":{"target":"changed"}}"#,
    )
    .await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.json()["executionId"], keyed.json()["executionId"]);
    assert_eq!(replay.json()["output"], keyed.json()["output"]);
    let captured = upstream.requests();
    assert_eq!(captured.len(), 3);
    assert!(captured[2].header("idempotency-key").is_none());

    let spec = request(api, "GET", "/openapi.yaml", &[], &[]).await;
    assert_eq!(spec.status, 200);
    let spec = spec.json();
    let responses = &spec["paths"]["/v1/functions/{name}:invoke"]["post"]["responses"];
    for status in ["200", "502", "504"] {
        assert!(
            responses[status]["headers"]
                .get("X-NanoFaaS-Offloaded")
                .is_some(),
            "missing ordinary offload header for HTTP {status}"
        );
    }
    let remote_errors = [
        (
            "unregistered",
            FakeUpstreamConfig {
                status: 404,
                body: br#"{"error":"FUNCTION_NOT_FOUND"}"#.to_vec(),
                ..FakeUpstreamConfig::default()
            },
            502,
            "OFFLOAD_FAILED",
            true,
        ),
        (
            "disconnected",
            FakeUpstreamConfig {
                close_without_response: true,
                ..FakeUpstreamConfig::default()
            },
            502,
            "OFFLOAD_FAILED",
            true,
        ),
        (
            "error",
            FakeUpstreamConfig {
                status: 502,
                ..FakeUpstreamConfig::default()
            },
            502,
            "OFFLOAD_FAILED",
            true,
        ),
        (
            "timeout",
            FakeUpstreamConfig {
                delay_ms: 2_000,
                ..FakeUpstreamConfig::default()
            },
            504,
            "OFFLOAD_TIMEOUT",
            true,
        ),
        (
            "runtime-error",
            FakeUpstreamConfig {
                status: 429,
                body: br#"{"executionId":"remote-1","status":"error","statusCode":429,"error":{"code":"OFFLOAD_FAILED","message":"runtime busy"}}"#.to_vec(),
                ..FakeUpstreamConfig::default()
            },
            429,
            "OFFLOAD_FAILED",
            false,
        ),
    ];
    for (name, fixture, status, code, gateway_failed) in remote_errors {
        let upstream = FakeUpstream::start(fixture).await;
        let base = upstream.url();
        let response = request(
            api,
            "POST",
            "/v1/functions",
            &content_type,
            &serde_json::to_vec(&json!({
                "name": name, "image": "unused", "executionMode": "LOCAL",
                "timeoutMs": 800, "maxRetries": 0,
                "offload": {"enabled": true, "mode": "ALWAYS", "targetUrl": &base}
            }))
            .unwrap(),
        )
        .await;
        assert_eq!(response.status, 201, "{}", response.text());
        let response = request(
            api,
            "POST",
            &format!("/v1/functions/{name}:invoke"),
            &content_type,
            input,
        )
        .await;
        assert_eq!(response.status, status, "{}", response.text());
        assert_eq!(
            response.header("x-nanofaas-offloaded"),
            Some(base.trim_end_matches('/'))
        );
        assert_eq!(response.json()["error"]["code"], code);
        assert_eq!(upstream.requests().len(), 1);
        let metrics = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
        assert_eq!(metrics.status, 200);
        for sample in [
            "invocation_execution_reservations 0",
            "invocation_canonical_input_bytes 0",
            "execution_waiters_retained 0",
        ] {
            assert!(
                metrics.text().lines().any(|line| line == sample),
                "{sample}"
            );
        }
        let attempt = format!(r#"nanofaas_offload_total{{function="{name}",trigger="eager"}} 1"#);
        let failure = format!(r#"nanofaas_offload_failure_total{{function="{name}"}} "#);
        assert!(metrics.text().lines().any(|line| line == attempt));
        assert_eq!(
            metrics
                .text()
                .lines()
                .find_map(|line| line.strip_prefix(&failure)),
            gateway_failed.then_some("1"),
            "unexpected gateway failure metric for {name}"
        );
        upstream.shutdown().await;
    }

    origin.sigterm();
    remote.sigterm();
    assert!(origin.wait(Duration::from_secs(5)).await.status.success());
    assert!(remote.wait(Duration::from_secs(5)).await.status.success());
    upstream.shutdown().await;
}

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload binary"]
async fn global_target_respects_master_switch_with_pressure_disabled() {
    let binary = PathBuf::from(std::env::var_os("NANOFAAS_TEST_OFFLOAD_BINARY").unwrap());
    let (remote_api, remote_management) = free_addr_pair();
    let target = format!("http://{remote_api}");
    let mut remote =
        ServerProcess::spawn_binary(&binary, &volatile_args(remote_api, remote_management), &[]);
    wait_until_ready(remote_management).await;
    let headers = [("Content-Type".into(), "application/json".into())];
    let register = |addr, spec: serde_json::Value| {
        let headers = headers.clone();
        async move {
            let response = request(
                addr,
                "POST",
                "/v1/functions",
                &headers,
                &serde_json::to_vec(&spec).unwrap(),
            )
            .await;
            assert_eq!(response.status, 201, "{}", response.text());
        }
    };
    register(
        remote_api,
        json!({"name":"echo", "image":"unused", "executionMode":"LOCAL", "maxRetries":0}),
    )
    .await;
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: headers.to_vec(),
        body: br#""local""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;

    for (enabled, expected) in [(true, "remote"), (false, "local")] {
        let (api, management) = free_addr_pair();
        let mut args = volatile_args(api, management);
        args.extend([
            format!("--nanofaas.offload.enabled={enabled}"),
            format!("--nanofaas.offload.target-url={target}"),
            "--nanofaas.offload.pressure-enabled=false".into(),
        ]);
        let mut origin = ServerProcess::spawn_binary(
            &binary,
            &args,
            &[("NANOFAAS_OFFLOAD_TARGETURL", "http://127.0.0.1:1")],
        );
        wait_until_ready(management).await;
        register(
            api,
            json!({
                "name":"echo", "image":"unused", "executionMode":"EXTERNAL",
                "endpointUrl":upstream.url(), "maxRetries":0, "offload":{"mode":"ALWAYS"}
            }),
        )
        .await;
        let invoked = request(
            api,
            "POST",
            "/v1/functions/echo:invoke",
            &headers,
            br#"{"input":"remote"}"#,
        )
        .await;
        assert_eq!(invoked.status, 200, "{}", invoked.text());
        assert_eq!(invoked.json()["output"], expected);
        assert_eq!(
            invoked.header("x-nanofaas-offloaded"),
            enabled.then_some(target.as_str())
        );
        origin.sigterm();
        assert!(origin.wait(Duration::from_secs(5)).await.status.success());
    }
    assert_eq!(upstream.request_count(), 1);
    remote.sigterm();
    assert!(remote.wait(Duration::from_secs(5)).await.status.success());
    upstream.shutdown().await;
}
