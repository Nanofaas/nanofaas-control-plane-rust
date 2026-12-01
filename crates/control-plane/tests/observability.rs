//! Minimal real metrics and effective configuration needed by local footprint runs.
mod common;
use common::{TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::Value;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

fn configuration_command(args: &[&str]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_nanofaas-control-plane"))
        .env_clear()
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
    assert_eq!(value["sync_outcome_ttl_ms"], 30_000);
    assert_eq!(value["max_response_body_bytes"], 16 * 1024 * 1024);
}

#[test]
fn dump_config_keeps_startup_validation() {
    for args in [
        vec!["--dump-config"],
        vec![
            "--experimental-in-memory",
            "--metrics-profile=unknown",
            "--dump-config",
        ],
    ] {
        let result = configuration_command(&args);
        assert!(!result.status.success());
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
    use common::{FakeUpstream, FakeUpstreamConfig};
    use nanofaas_control_plane::config::MetricsProfile;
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
        metrics_profile: MetricsProfile::Soak,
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
    assert_eq!(
        metric(during.text(), "invocation_execution_reservations"),
        1
    );
    assert_eq!(
        metric(during.text(), "invocation_canonical_input_bytes"),
        65
    );
    assert_eq!(metric(during.text(), "execution_waiters_retained"), 1);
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
    for name in [
        "execution_in_flight_records",
        "invocation_execution_reservations",
        "invocation_canonical_input_bytes",
        "execution_waiters_retained",
    ] {
        assert_eq!(metric(after.text(), name), 0, "{name} remains owned");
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
