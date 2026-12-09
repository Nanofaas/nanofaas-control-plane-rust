//! Verify ordinary pressure offload using real control-plane processes.
#![cfg(unix)]

mod common;

use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::{FakeUpstream, FakeUpstreamConfig, request};
use serde_json::json;
use std::{path::PathBuf, time::Duration};
use tokio::sync::watch;

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload and sync-queue binary"]
async fn sync_depth_offloads_once_while_the_local_lease_and_queue_remain_occupied() {
    assert_pressure_offloads(
        "depth",
        "--sync-queue.max-depth=1",
        "--sync-queue.admission-enabled=false",
        true,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload and sync-queue binary"]
async fn sync_estimated_wait_offloads_once_while_the_local_lease_and_queue_remain_occupied() {
    assert_pressure_offloads(
        "est_wait",
        "--sync-queue.max-depth=16",
        "--sync-queue.max-estimated-wait=2s",
        true,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires an explicitly assembled ordinary-offload and sync-queue binary"]
async fn declined_pressure_offload_retains_the_original_queue_refusal() {
    assert_pressure_offloads(
        "depth",
        "--sync-queue.max-depth=1",
        "--sync-queue.admission-enabled=false",
        false,
    )
    .await;
}

async fn assert_pressure_offloads(
    reason: &str,
    max_depth: &str,
    admission_setting: &str,
    offload_enabled: bool,
) {
    let binary = PathBuf::from(std::env::var_os("NANOFAAS_TEST_OFFLOAD_BINARY").unwrap());
    let (api, management) = free_addr_pair();
    let (remote_api, remote_management) = free_addr_pair();
    let target = format!("http://{remote_api}");
    let mut origin_args = volatile_args(api, management);
    origin_args.extend([
        "--nanofaas.admission.profile=sync-queue".into(),
        "--sync-queue.enabled=true".into(),
        max_depth.into(),
        "--sync-queue.max-queue-wait=4s".into(),
        admission_setting.into(),
    ]);
    let mut remote_args = volatile_args(remote_api, remote_management);
    remote_args.extend([
        "--nanofaas.admission.profile=direct".into(),
        "--sync-queue.enabled=false".into(),
    ]);
    let mut origin = ServerProcess::spawn_binary(&binary, &origin_args, &[]);
    let mut remote = ServerProcess::spawn_binary(&binary, &remote_args, &[]);
    wait_until_ready(management).await;
    wait_until_ready(remote_management).await;

    let (release, gate) = watch::channel(false);
    let local = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        body: br#""local""#.to_vec(),
        headers: vec![("Content-Type".into(), "application/json".into())],
        ..FakeUpstreamConfig::default()
    })
    .await;
    let local_spec = json!({
        "name": "echo", "image": "unused", "executionMode": "EXTERNAL",
        "endpointUrl": local.url(), "timeoutMs": 5_000, "concurrency": 1,
        "queueSize": 10, "maxRetries": 0,
        "offload": {"enabled": offload_enabled, "targetUrl": target}
    });
    let remote_spec = json!({
        "name": "echo", "image": "unused", "executionMode": "LOCAL", "maxRetries": 0
    });
    let content_type = [("Content-Type".into(), "application/json".into())];
    for (addr, spec) in [(api, local_spec), (remote_api, remote_spec)] {
        let registered = request(
            addr,
            "POST",
            "/v1/functions",
            &content_type,
            &serde_json::to_vec(&spec).unwrap(),
        )
        .await;
        assert_eq!(registered.status, 201, "{}", registered.text());
    }
    let invoke_headers = |key: &str, wait_ms: &str, hop: bool| {
        let mut headers = content_type.to_vec();
        headers.push(("Idempotency-Key".into(), key.into()));
        headers.push(("X-Timeout-Ms".into(), wait_ms.into()));
        if hop {
            headers.push(("X-NanoFaaS-Offload-Hop".into(), "1".into()));
        }
        headers
    };
    let path = "/v1/functions/echo:invoke";
    let input = br#"{"input":"overflow"}"#;
    let first = request(
        api,
        "POST",
        path,
        &invoke_headers("first", "20", false),
        input,
    )
    .await;
    assert_eq!(first.status, 408, "{}", first.text());
    assert!(local.wait_for_requests(1, Duration::from_secs(3)).await);
    let second = request(
        api,
        "POST",
        path,
        &invoke_headers("second", "20", false),
        input,
    )
    .await;
    assert_eq!(second.status, 408, "{}", second.text());
    let hop = request(
        api,
        "POST",
        path,
        &invoke_headers("hop", "1500", true),
        input,
    )
    .await;
    let overflow = request(
        api,
        "POST",
        path,
        &invoke_headers("overflow", "1500", false),
        input,
    )
    .await;
    assert_eq!(
        local.request_count(),
        1,
        "offload must not acquire a local slot"
    );
    assert_eq!(hop.status, 429, "{}", hop.text());
    assert_eq!(hop.header("x-queue-reject-reason"), Some(reason));
    let timed_out = request(
        api,
        "POST",
        path,
        &invoke_headers("second", "5000", false),
        input,
    )
    .await;
    assert_eq!(timed_out.status, 429, "{}", timed_out.text());
    assert_eq!(timed_out.header("x-queue-reject-reason"), Some("timeout"));
    assert!(timed_out.header("x-nanofaas-offloaded").is_none());
    assert_eq!(local.request_count(), 1);
    let _ = release.send(true);

    if offload_enabled {
        assert_eq!(
            overflow.status,
            200,
            "queue reason: {:?}, {}",
            overflow.header("x-queue-reject-reason"),
            overflow.text()
        );
        assert_eq!(
            overflow.header("x-nanofaas-offloaded"),
            Some(target.as_str())
        );
        assert_eq!(overflow.json()["output"], "overflow");
        assert!(
            overflow.json()["headers"]
                .get("x-nanofaas-offloaded")
                .is_none()
        );
        let replay = request(
            api,
            "POST",
            path,
            &invoke_headers("overflow", "1500", false),
            input,
        )
        .await;
        assert_eq!(replay.status, 200, "{}", replay.text());
        assert!(replay.header("x-nanofaas-offloaded").is_none());
        assert_eq!(replay.json()["executionId"], overflow.json()["executionId"]);
    } else {
        assert_eq!(overflow.status, hop.status, "{}", overflow.text());
        assert_eq!(overflow.header("x-queue-reject-reason"), Some(reason));
        assert_eq!(overflow.header("retry-after"), hop.header("retry-after"));
        assert!(overflow.header("x-nanofaas-offloaded").is_none());
    }

    let metrics = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
    assert_eq!(metrics.status, 200);
    if offload_enabled {
        let expected = format!(r#"nanofaas_offload_total{{function="echo",trigger="{reason}"}} 1"#);
        assert_eq!(
            metrics
                .text()
                .lines()
                .filter(|line| line.starts_with("nanofaas_offload_total{"))
                .collect::<Vec<_>>(),
            [expected],
        );
    } else {
        assert!(!metrics.text().contains("nanofaas_offload_total"));
    }
    assert!(!metrics.text().contains("nanofaas_offload_failure_total"));
    assert!(
        metrics
            .text()
            .lines()
            .any(|line| line == r#"function_retry_total{function="echo"} 0"#)
    );

    origin.sigterm();
    remote.sigterm();
    assert!(origin.wait(Duration::from_secs(5)).await.status.success());
    assert!(remote.wait(Duration::from_secs(5)).await.status.success());
    local.shutdown().await;
}
