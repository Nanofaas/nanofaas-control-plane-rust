//! Minimal real metrics and effective configuration needed by local footprint runs.
mod common;

use common::process::isolated_command;
use common::{TestServer, request};
use nanofaas_control_plane::{Config, config::MetricsProfile};
use serde_json::Value;
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

fn configuration_command(args: &[&str]) -> Output {
    let mut child = isolated_command(env!("CARGO_BIN_EXE_nanofaas-control-plane"))
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("configuration command started a server instead of exiting");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn dump_config_reports_effective_values_without_binding_ports() {
    let api = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let management = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let api_address = api.local_addr().unwrap().to_string();
    let management_address = management.local_addr().unwrap().to_string();
    let result = configuration_command(&[
        "--experimental-in-memory",
        "--listen",
        &api_address,
        "--management-listen",
        &management_address,
        "--metrics-profile",
        "soak",
        "--dump-config",
    ]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["api_listen"], api_address);
    assert_eq!(value["management_listen"], management_address);
    assert_eq!(value["metrics_profile"], "soak");
    assert_eq!(value["experimental_in_memory"], true);
    assert_eq!(value["input_bytes_global"], 134_217_728);
    assert_eq!(value["ttl"], serde_json::json!({"secs": 300, "nanos": 0}));
    assert_eq!(
        value["sync_outcome_ttl"],
        serde_json::json!({"secs": 30, "nanos": 0})
    );
    assert_eq!(value["max_keys"], 100_000);
    assert_eq!(value["max_response_body_bytes"], 16 * 1024 * 1024);
}

#[test]
fn dump_config_reports_idempotency_limits() {
    let result = configuration_command(&[
        "--experimental-in-memory",
        "--nanofaas.execution-store.ttl",
        "1234",
        "--nanofaas.execution-store.max-keys",
        "7",
        "--dump-config",
    ]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(
        value["ttl"],
        serde_json::json!({"secs": 1, "nanos": 234_000_000})
    );
    assert_eq!(value["max_keys"], 7);
}

#[test]
fn dump_config_keeps_startup_validation() {
    // Persistent mode is the default now: a dump must succeed without the
    // volatile flag and report the effective Java catalog path mapping.
    let result = configuration_command(&["--dump-config"]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["experimental_in_memory"], false);
    assert_eq!(value["catalog_path"], "build/nanofaas/functions.json");
    assert_eq!(value["catalog_max_bytes"], 8 * 1024 * 1024);

    for args in [
        vec![
            "--experimental-in-memory",
            "--catalog-path",
            "/tmp/nanofaas-ambiguous.json",
            "--dump-config",
        ],
        vec![
            "--experimental-in-memory",
            "--metrics-profile=unknown",
            "--dump-config",
        ],
        vec!["--catalog-max-bytes", "0", "--dump-config"],
        vec!["--catalog-path", "", "--dump-config"],
    ] {
        let result = configuration_command(&args);
        assert!(!result.status.success(), "{args:?}");
        assert!(result.stdout.is_empty());
    }
}

#[tokio::test]
async fn basic_metrics_are_management_only_and_omit_soak_metrics() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let response = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(response.status, 200);
    assert!(
        response
            .header("content-type")
            .unwrap()
            .starts_with("text/plain")
    );
    assert!(
        response
            .text()
            .lines()
            .any(|line| line == "execution_store_size 0")
    );
    assert!(
        response
            .text()
            .lines()
            .any(|line| line == "execution_in_flight_records 0")
    );
    assert!(
        !response
            .text()
            .contains("invocation_execution_reservations")
    );
    assert!(!response.text().contains("deployment_wakeups_in_flight"));
    assert!(
        !response
            .text()
            .contains("deployment_wakeup_protected_functions")
    );
    assert!(
        !response
            .text()
            .contains("deployment_wakeup_tracked_generations")
    );
    assert_eq!(
        request(server.api_addr, "GET", "/actuator/prometheus", &[], &[])
            .await
            .status,
        404
    );
    server.shutdown().await;
}

#[tokio::test]
async fn soak_metrics_track_live_owners_and_release_after_completion() {
    for profile in [
        MetricsProfile::Basic,
        MetricsProfile::Advanced,
        MetricsProfile::Soak,
    ] {
        assert_owner_metrics_for_profile(profile).await;
    }
}

async fn assert_owner_metrics_for_profile(profile: MetricsProfile) {
    use common::{FakeUpstream, FakeUpstreamConfig};
    use serde_json::json;
    use tokio::sync::watch;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: b"1".to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: profile,
        ..Config::default()
    })
    .await;
    let registered = request(server.api_addr, "POST", "/v1/functions",
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&json!({"name":"metrics","image":"test","executionMode":"EXTERNAL","maxRetries":0,"endpointUrl":upstream.url()})).unwrap()).await;
    assert_eq!(registered.status, 201);
    let address = server.api_addr;
    let caller = tokio::spawn(async move {
        request(
            address,
            "POST",
            "/v1/functions/metrics:invoke",
            &[("Content-Type".into(), "application/json".into())],
            br#"{"input":1}"#,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while upstream.request_count() != 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("upstream must be holding the admitted execution");
    let during = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(metric(during.text(), "execution_store_size"), 0);
    assert_eq!(metric(during.text(), "execution_in_flight_records"), 1);
    let owner_gauges = [
        ("invocation_execution_reservations", 1),
        ("invocation_canonical_input_bytes", 65),
        ("execution_waiters_retained", 1),
    ];
    for (name, occupied) in owner_gauges {
        if profile == MetricsProfile::Soak {
            assert_eq!(metric(during.text(), name), occupied);
        } else {
            assert!(!during.text().contains(name), "{profile:?} exposes {name}");
        }
    }
    release.send(true).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), caller)
            .await
            .unwrap()
            .unwrap()
            .status,
        200
    );
    let after = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(metric(after.text(), "execution_store_size"), 1);
    assert_eq!(metric(after.text(), "execution_in_flight_records"), 0);
    if profile == MetricsProfile::Soak {
        for (name, _) in owner_gauges {
            assert_eq!(metric(after.text(), name), 0, "{name} remains owned");
        }
    }
    server.shutdown().await;
    upstream.shutdown().await;
}

fn metric(body: &str, name: &str) -> usize {
    body.lines()
        .find_map(|line| {
            let (key, value) = line.split_once(' ')?;
            (key == name).then(|| value.parse().unwrap())
        })
        .unwrap_or_else(|| panic!("missing metric {name}: {body}"))
}

#[tokio::test]
async fn scraping_metrics_does_not_perform_retention_maintenance() {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use common::{FakeUpstream, FakeUpstreamConfig};
    use nanofaas_control_plane::{AppState, management_router, router};
    use serde_json::json;
    use tower::ServiceExt;

    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: b"1".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    // Deliberately omit the maintenance task. A scrape must expose this failure,
    // not silently repair it and make a load/drain measurement look healthy.
    let state = AppState::new(Config {
        experimental_in_memory: true,
        sync_outcome_ttl: Duration::from_millis(10),
        ..Config::default()
    })
    .await
    .unwrap();
    let api = router(state.clone());
    let registration = api.clone().oneshot(Request::builder()
        .method("POST").uri("/v1/functions").header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&json!({"name":"scrape","image":"test","executionMode":"EXTERNAL","maxRetries":0,"endpointUrl":upstream.url()})).unwrap())).unwrap()).await.unwrap();
    assert_eq!(registration.status(), 201);
    let response = api
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/functions/scrape:invoke")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let metrics = management_router(state.clone())
        .oneshot(
            Request::builder()
                .uri("/actuator/prometheus")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = to_bytes(metrics.into_body(), 8192).await.unwrap();
    let observed = metric(std::str::from_utf8(&body).unwrap(), "execution_store_size");
    state.begin_shutdown();
    upstream.shutdown().await;
    assert_eq!(
        observed, 1,
        "scraping must not evict an expired but still retained outcome"
    );
}
