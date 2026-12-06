//! Exercise the private manual offload entry point through the real binary.
#![cfg(all(unix, feature = "offload-runtime-preview"))]

mod common;

use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::request;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn one_shot_routes_mount_only_when_enabled_and_start_unconfigured() {
    const STATUS: &str = "/v1/admin/offload/one-shot/status";
    let startup_args = |api, management| {
        let mut args = volatile_args(api, management);
        // No replicas are registered. Startup only probes the CLI's exit status.
        let probe = ["/usr/bin/true", "/bin/true"]
            .into_iter()
            .find(|path| std::path::Path::new(path).is_file())
            .expect("system true executable");
        args.push(format!(
            "--nanofaas.container-local.runtime-adapter={probe}"
        ));
        args
    };
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(&startup_args(api, management), &[]);
    wait_until_ready(management).await;
    assert_eq!(request(api, "GET", STATUS, &[], &[]).await.status, 404);
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());

    let (api, management) = free_addr_pair();
    let invocation_uri = format!("http://{api}/");
    let mut args = startup_args(api, management);
    args.extend(
        [
            "--nanofaas.p2p.enabled=true",
            "--nanofaas.p2p.external-host=127.0.0.1",
            "--nanofaas.p2p.node-id=edge",
            "--nanofaas.forecasting.enabled=true",
            "--nanofaas.forecasting.node-id=edge",
            "--nanofaas.forecasting.window=1s",
            "--nanofaas.forecasting.max-age=5m",
            "--nanofaas.offload.one-shot.enabled=true",
            "--nanofaas.offload.one-shot.peer-timeout=500ms",
            "--nanofaas.offload.one-shot.preparation-budget=5s",
            "--nanofaas.offload.one-shot.drain-grace=0s",
            "--nanofaas.offload.one-shot.clock-threshold=100ms",
            "--nanofaas.offload.one-shot.clock-max-age=5m",
        ]
        .into_iter()
        .map(str::to_owned),
    );
    args.push(format!("--nanofaas.p2p.invocation-uri={invocation_uri}"));
    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;

    let status = request(api, "GET", STATUS, &[], &[]).await;
    assert_eq!(status.status, 200, "{}", status.text());
    let status = status.json();
    assert_eq!(status["state"], "UNCONFIGURED");
    assert_eq!(status["revision"], 0);
    assert!(status.get("sessionId").is_none());
    assert_eq!(status["localEndpoint"]["invocationUri"], invocation_uri);
    assert_eq!(status["clockHealthy"], false);

    let sample = json!({
        "offset": "PT0S",
        "measuredAt": jiff::Timestamp::now().to_string()
    });
    let clock = request(
        api,
        "PUT",
        "/v1/admin/offload/one-shot/clock-health",
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&sample).unwrap(),
    )
    .await;
    assert_eq!(clock.status, 200, "{}", clock.text());
    assert_eq!(clock.json(), json!({"healthy": true}));
    assert_eq!(
        request(api, "GET", STATUS, &[], &[]).await.json()["clockHealthy"],
        true
    );

    server.sigterm();
    let output = server.wait(Duration::from_secs(5)).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
