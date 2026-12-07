#![cfg(unix)]

mod common;

use common::process::isolated_command;
use common::{request, try_request};
use serde_json::json;
use std::net::SocketAddr;
use std::process::{Child, Output, Stdio};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::time::sleep;

const BINARY: &str = env!("CARGO_BIN_EXE_nanofaas-control-plane");

struct ServerProcess {
    child: Option<Child>,
}

impl ServerProcess {
    fn spawn(args: &[String], envs: &[(&str, &str)]) -> Self {
        let mut command = isolated_command(BINARY);
        command
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (key, value) in envs {
            command.env(key, value);
        }
        Self {
            child: Some(command.spawn().expect("spawn server process")),
        }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("child is running").id()
    }

    fn sigterm(&self) {
        let result = unsafe { libc::kill(self.pid() as libc::pid_t, libc::SIGTERM) };
        assert_eq!(result, 0, "SIGTERM must be delivered");
    }

    async fn wait(&mut self, limit: Duration) -> Output {
        let deadline = Instant::now() + limit;
        loop {
            let child = self.child.as_mut().expect("child is running");
            match child.try_wait().expect("poll child") {
                Some(_) => {
                    let child = self.child.take().expect("child is running");
                    return child.wait_with_output().expect("collect process output");
                }
                None if Instant::now() >= deadline => {
                    let _ = child.kill();
                    let child = self.child.take().expect("child is running");
                    let output = child.wait_with_output().expect("collect process output");
                    panic!(
                        "server process did not exit in time; stdout={}, stderr={}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
                None => sleep(Duration::from_millis(25)).await,
            }
        }
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("ephemeral address");
    drop(listener);
    addr
}

fn free_addr_pair() -> (SocketAddr, SocketAddr) {
    loop {
        let first = free_addr();
        let second = free_addr();
        if first != second {
            return (first, second);
        }
    }
}

fn flag_args(api: SocketAddr, management: SocketAddr) -> Vec<String> {
    vec![
        "--experimental-in-memory".to_string(),
        "--listen".to_string(),
        api.to_string(),
        "--management-listen".to_string(),
        management.to_string(),
    ]
}

async fn wait_until_ready(process: &mut ServerProcess, addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(response) = try_request(addr, "GET", "/actuator/health", &[], &[]).await
            && response.status == 200
        {
            return;
        }
        let child = process.child.as_mut().expect("child is running");
        let exited = child.try_wait().expect("poll child during readiness");
        if exited.is_some() || Instant::now() >= deadline {
            if exited.is_none() {
                let _ = child.kill();
            }
            let output = process
                .child
                .take()
                .expect("child is running")
                .wait_with_output()
                .expect("collect failed startup output");
            panic!(
                "management endpoint {addr} did not become ready; status={}, stdout={}, stderr={}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_port_closed(addr: SocketAddr) {
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "port {addr} must not accept connections"
    );
}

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
    let args = vec![
        "--listen".to_string(),
        api.to_string(),
        "--management-listen".to_string(),
        management.to_string(),
        "--catalog-path".to_string(),
        catalog_path.to_string_lossy().into_owned(),
    ];
    let mut process = ServerProcess::spawn(&args, &[]);
    wait_until_ready(&mut process, management).await;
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
    let mut args = flag_args(api, management);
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
    let mut args = flag_args(api, management);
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
    let mut process = ServerProcess::spawn(&flag_args(api, management), &[]);
    wait_until_ready(&mut process, management).await;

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

    let mut first = ServerProcess::spawn(&flag_args(api, management), &[]);
    wait_until_ready(&mut first, management).await;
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

    let mut second = ServerProcess::spawn(&flag_args(api, management), &[]);
    wait_until_ready(&mut second, management).await;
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
        &flag_args(api, management),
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
