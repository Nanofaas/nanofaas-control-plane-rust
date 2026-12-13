use common::process::{
    ServerProcess, free_addr, free_addr_pair,
    volatile_args_with_container_version_probe as startup_args, wait_until_ready,
};
use common::{FakeUpstream, FakeUpstreamConfig, request};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn waiter_timeout_preserves_marked_text_and_replays_one_execution() {
    let (release, gate) = tokio::sync::watch::channel(false);
    let backend = FakeUpstream::start(FakeUpstreamConfig {
        status: 202,
        headers: vec![
            ("Content-Type".into(), "text/plain".into()),
            ("X-NanoFaaS-Function-Status".into(), "true".into()),
        ],
        body: br#""hello""#.to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(&startup_args(api, management), &[]);
    wait_until_ready(management).await;
    let json_headers = [("Content-Type".into(), "application/json".into())];
    let spec = json!({
        "name":"marked", "image":"external", "executionMode":"EXTERNAL",
        "runtimeMode":"HTTP", "endpointUrl":backend.url(), "timeoutMs":10000,
        "concurrency":1, "queueSize":10, "maxRetries":0
    });
    let registration = request(
        api,
        "POST",
        "/v1/functions",
        &json_headers,
        &serde_json::to_vec(&spec).unwrap(),
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());
    let invoke = |timeout_ms: &'static str| async move {
        request(
            api,
            "POST",
            "/v1/functions/marked:invoke",
            &[
                ("Content-Type".into(), "application/json".into()),
                ("Idempotency-Key".into(), "shared-http".into()),
                ("X-Timeout-Ms".into(), timeout_ms.into()),
            ],
            br#"{"input":"p"}"#,
        )
        .await
    };
    let timed_out = invoke("50").await;
    assert_eq!(timed_out.status, 408, "{}", timed_out.text());
    assert!(backend.wait_for_requests(1, Duration::from_secs(2)).await);
    let timeout = timed_out.json();
    assert_eq!(timeout["status"], "timeout");
    assert!(timeout.get("waiterTimedOut").is_none());
    let id = timeout["executionId"].as_str().unwrap();
    assert!(!id.is_empty());
    release.send(true).unwrap();
    for _ in 0..2 {
        let response = invoke("5000").await;
        assert_eq!(response.status, 202, "{}", response.text());
        let answer = response.json();
        assert_eq!(answer["executionId"], id);
        assert_eq!(answer["output"], "hello");
        assert_eq!(answer["statusCode"], 202);
    }
    assert_eq!(backend.request_count(), 1);
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
    backend.shutdown().await;
}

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
            // P2P listens on the wildcard address. Darwin can allow a wildcard
            // listener alongside one bound only to loopback on the same port.
            let occupied =
                std::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, p2p_address.port()))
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
