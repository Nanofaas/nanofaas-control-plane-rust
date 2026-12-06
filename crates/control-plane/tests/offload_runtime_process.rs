//! Exercise the private manual offload entry point through the real binary.
#![cfg(all(unix, offload_one_shot))]

mod common;

use common::process::{ServerProcess, free_addr, free_addr_pair, volatile_args, wait_until_ready};
use common::request;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn one_shot_routes_mount_only_when_enabled_and_start_unconfigured() {
    const STATUS: &str = "/v1/admin/offload/one-shot/status";
    const PROFILE: &str = "/v1/admin/offload/one-shot/profiles/example";
    let upload = |api| async move {
        request(
            api,
            "PUT",
            PROFILE,
            &[("Content-Type".into(), "application/json".into())],
            b"{}",
        )
        .await
    };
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
    if cfg!(feature = "offload") {
        assert_eq!(upload(api).await.status, 404);
    }
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());

    let (api, management) = free_addr_pair();
    let invocation_uri = format!("http://{api}/");
    let p2p_address = free_addr();
    let mut args = startup_args(api, management);
    args.extend(
        [
            "--nanofaas.p2p.enabled=true",
            "--nanofaas.p2p.admin.enabled=true",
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
    args.push(format!("--nanofaas.p2p.port={}", p2p_address.port()));
    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;

    assert_eq!(upload(api).await.status, 400);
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

    let mut incarnation = status["localEndpoint"]["incarnation"].clone();
    assert!(incarnation.as_str().is_some_and(|id| !id.is_empty()));
    let set_state = |state: &'static str| async move {
        request(
            api,
            "PUT",
            "/v1/admin/p2p/state",
            &[("Content-Type".into(), "application/json".into())],
            &serde_json::to_vec(&json!({"state": state})).unwrap(),
        )
        .await
    };
    for (state, new_session) in [
        ("ACTIVE", false),
        ("ISOLATED", false),
        ("ACTIVE", true),
        ("LEFT", false),
        ("ACTIVE", true),
    ] {
        let response = set_state(state).await;
        assert_eq!(response.status, 200, "{}", response.text());
        let response = request(api, "GET", STATUS, &[], &[]).await;
        assert_eq!(response.status, 200, "{}", response.text());
        let endpoint = &response.json()["localEndpoint"];
        if state == "ACTIVE" {
            assert_eq!(endpoint["invocationUri"], invocation_uri);
            let current = &endpoint["incarnation"];
            assert!(current.as_str().is_some_and(|id| !id.is_empty()));
            assert_eq!(current != &incarnation, new_session, "state {state}");
            incarnation = current.clone();
        } else {
            assert_eq!(*endpoint, json!({}), "state {state}");
        }
        if state == "LEFT" {
            let occupied = std::net::TcpListener::bind(p2p_address)
                .expect("leaving releases the P2P listener");
            assert_eq!(set_state("ACTIVE").await.status, 409);
            let response = request(api, "GET", STATUS, &[], &[]).await;
            assert_eq!(response.status, 200, "{}", response.text());
            assert_eq!(response.json()["localEndpoint"], json!({}));
            drop(occupied);
        }
    }

    server.sigterm();
    let output = server.wait(Duration::from_secs(5)).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
