//! Verify the ordinary offload HTTP hop between two local processes.
#![cfg(unix)]

mod common;

use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::{FakeUpstream, FakeUpstreamConfig, request};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};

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
    let mut origin =
        ServerProcess::spawn_binary(&binary, &volatile_args(api, management), environment);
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

    headers.push(("X-NanoFaaS-Offload-Hop".into(), "1".into()));
    let arrived_by_hop = request(api, "POST", "/v1/functions/echo:invoke", &headers, input).await;
    let explicitly_disabled = request(
        api,
        "POST",
        "/v1/functions/local:invoke",
        &content_type,
        input,
    )
    .await;
    for response in [arrived_by_hop, explicitly_disabled] {
        assert_eq!(response.status, 200, "{}", response.text());
        assert_eq!(response.json()["output"], json!({"target":"local"}));
        assert!(response.header("x-nanofaas-offloaded").is_none());
    }
    assert_eq!(upstream.requests().len(), 1);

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
    assert_eq!(captured.len(), 2);
    assert!(captured[1].header("idempotency-key").is_none());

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
    let failures = [
        (
            "error",
            FakeUpstreamConfig {
                status: 502,
                ..FakeUpstreamConfig::default()
            },
            502,
            "OFFLOAD_FAILED",
        ),
        (
            "timeout",
            FakeUpstreamConfig {
                delay_ms: 2_000,
                ..FakeUpstreamConfig::default()
            },
            504,
            "OFFLOAD_TIMEOUT",
        ),
    ];
    for (name, fixture, status, code) in failures {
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
