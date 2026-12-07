#![cfg(unix)]

mod common;

use common::process::{
    ServerProcess, assert_port_closed, free_addr_pair, persistent_args, volatile_args,
    wait_until_ready,
};
use common::request;
use serde_json::json;
use std::process::Output;
use std::time::Duration;

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[tokio::test]
async fn persistent_mode_starts_without_the_experimental_flag() {
    let directory = std::env::temp_dir().join(format!(
        "nanofaas-process-persistent-{}",
        std::process::id()
    ));
    let catalog_path = directory.join("functions.json");
    let (api, management) = free_addr_pair();
    let args = persistent_args(api, management, &catalog_path);
    let mut process = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    process.sigterm();
    let output = process.wait(Duration::from_secs(5)).await;
    assert!(
        output.status.success(),
        "persistent mode must start without the volatile flag; stderr={}",
        stderr(&output)
    );
    assert!(
        stderr(&output).contains("persistent function catalog"),
        "startup must report the effective catalog path: {}",
        stderr(&output)
    );
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn catalog_path_without_a_value_is_rejected_before_binding() {
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    args.push("--catalog-path".to_string());
    let mut process = ServerProcess::spawn(&args, &[]);
    let output = process.wait(Duration::from_secs(5)).await;

    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("catalog-path"),
        "diagnostic must name the rejected option: {}",
        stderr(&output)
    );
    assert_port_closed(api).await;
    assert_port_closed(management).await;
}

#[tokio::test]
async fn volatile_mode_rejects_an_explicit_catalog_path_before_binding() {
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    args.extend([
        "--catalog-path".to_string(),
        "/tmp/nanofaas-m1-catalog.json".to_string(),
    ]);
    let mut process = ServerProcess::spawn(&args, &[]);
    let output = process.wait(Duration::from_secs(5)).await;

    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("catalog-path"),
        "diagnostic must name the ambiguous input: {}",
        stderr(&output)
    );
    assert_port_closed(api).await;
    assert_port_closed(management).await;
}

#[tokio::test]
async fn help_exits_zero_without_binding() {
    let mut process = ServerProcess::spawn(&["--help".to_string()], &[]);
    let output = process.wait(Duration::from_secs(5)).await;

    assert!(output.status.success());
    let usage = stdout(&output);
    assert!(usage.contains("--experimental-in-memory"), "{usage}");
    assert!(usage.contains("--catalog-path"), "{usage}");
    assert!(usage.contains("--catalog-max-bytes"), "{usage}");
    assert!(usage.contains("--listen"), "{usage}");
    assert!(usage.contains("--management-listen"), "{usage}");
}

#[tokio::test]
async fn custom_ports_health_and_graceful_sigterm() {
    let (api, management) = free_addr_pair();
    let mut process = ServerProcess::spawn(&volatile_args(api, management), &[]);
    wait_until_ready(management).await;

    for path in [
        "/actuator/health",
        "/actuator/health/liveness",
        "/actuator/health/readiness",
    ] {
        let response = request(management, "GET", path, &[], &[]).await;
        assert_eq!(response.status, 200, "{path}");
        assert_eq!(response.json(), json!({"status": "UP"}));
    }

    let body = serde_json::to_vec(&json!({
        "name": "echo",
        "image": "img:latest",
        "executionMode": "EXTERNAL",
        "endpointUrl": "http://127.0.0.1:1/invoke",
        "maxRetries": 0
    }))
    .expect("registration JSON");
    let response = request(
        api,
        "POST",
        "/v1/functions",
        &[("Content-Type".to_string(), "application/json".to_string())],
        &body,
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());

    let list = request(api, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(list.status, 200);
    assert_eq!(list.json().as_array().expect("list array").len(), 1);

    process.sigterm();
    let output = process.wait(Duration::from_secs(5)).await;
    assert!(
        output.status.success(),
        "SIGTERM must produce a clean exit; stderr={}",
        stderr(&output)
    );
    assert!(
        stderr(&output).contains("volatile") || stderr(&output).contains("in-memory"),
        "startup must warn that the registry is volatile: {}",
        stderr(&output)
    );
}

#[tokio::test]
async fn volatile_catalog_restart() {
    let (api, management) = free_addr_pair();
    let body = serde_json::to_vec(&json!({
        "name": "echo",
        "image": "img:latest",
        "executionMode": "EXTERNAL",
        "endpointUrl": "http://127.0.0.1:1/invoke",
        "maxRetries": 0
    }))
    .expect("registration JSON");

    let mut first = ServerProcess::spawn(&volatile_args(api, management), &[]);
    wait_until_ready(management).await;
    let response = request(
        api,
        "POST",
        "/v1/functions",
        &[("Content-Type".to_string(), "application/json".to_string())],
        &body,
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
    let list = request(api, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(list.json().as_array().expect("list array").len(), 1);

    first.sigterm();
    let first_output = first.wait(Duration::from_secs(5)).await;
    assert!(first_output.status.success());
    assert!(
        stderr(&first_output).contains("volatile") || stderr(&first_output).contains("in-memory"),
        "first startup must warn about volatility: {}",
        stderr(&first_output)
    );

    let mut second = ServerProcess::spawn(&volatile_args(api, management), &[]);
    wait_until_ready(management).await;
    let list = request(api, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(list.status, 200);
    assert_eq!(
        list.json().as_array().expect("list array").len(),
        0,
        "in-memory registry must start empty"
    );

    second.sigterm();
    let second_output = second.wait(Duration::from_secs(5)).await;
    assert!(second_output.status.success());
    assert!(
        stderr(&second_output).contains("volatile") || stderr(&second_output).contains("in-memory"),
        "second startup must warn about volatility: {}",
        stderr(&second_output)
    );
}

#[tokio::test]
async fn review_unsupported_capacity_environment_is_rejected() {
    // Hold both listeners for the entire child execution. The child must reject
    // configuration before binding; an occupied port would otherwise produce a
    // bind-failure diagnostic instead of the expected configuration rejection.
    let api_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve API port");
    let management_listener =
        std::net::TcpListener::bind("127.0.0.1:0").expect("reserve management port");
    let api = api_listener.local_addr().expect("reserved API address");
    let management = management_listener
        .local_addr()
        .expect("reserved management address");
    assert_ne!(api, management, "reserved ports must differ");

    let mut process = ServerProcess::spawn(
        &volatile_args(api, management),
        &[("NANOFAAS_EXECUTION_STORE_TTL", "1s")],
    );
    let output = process.wait(Duration::from_secs(2)).await;

    assert!(!output.status.success());
    let diagnostic = stderr(&output);
    assert_eq!(
        diagnostic.trim(),
        "error: unsupported environment input NANOFAAS_EXECUTION_STORE_TTL: this build reads only the recognized configuration inputs listed by --help",
        "startup must reject configuration before binding, not report a bind failure"
    );
    assert!(!diagnostic.contains("failed to bind listeners"));

    // Keep the reservations until after the child has exited; no post-exit TCP
    // probe is used because a freed port can be reused by another fixture.
    drop(api_listener);
    drop(management_listener);
}
