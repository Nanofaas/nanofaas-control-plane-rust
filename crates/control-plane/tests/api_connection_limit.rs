//! The explicit Rust CLI bound controls API sockets, not outbound HTTP pools.
mod common;

use common::process::isolated_command;
use common::process::{BINARY, ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::{request, try_request};
use nanofaas_control_plane::Config;
use serde_json::Value;
use std::process::Output;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

fn dump(args: &[&str]) -> Output {
    isolated_command(BINARY)
        .args(args)
        .arg("--dump-config")
        .output()
        .unwrap()
}
fn connections(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice::<Value>(&output.stdout).unwrap()["max_connections"].clone()
}

#[test]
fn inbound_cli_limit_is_explicit_positive_and_within_the_native_semaphore_range() {
    assert_eq!(connections(dump(&[])), 1024);
    assert_eq!(
        connections(dump(&[
            "--max-api-connections",
            "2",
            "--max-api-connections=1"
        ])),
        1
    );
    let max = tokio::sync::Semaphore::MAX_PERMITS;
    assert_eq!(
        connections(dump(&[&format!("--max-api-connections={max}")])),
        max
    );
    for value in [
        "0".to_string(),
        "-1".into(),
        "".into(),
        "not-a-number".into(),
        (max + 1).to_string(),
        format!("{}0", usize::MAX),
    ] {
        let output = dump(&[&format!("--max-api-connections={value}")]);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{value}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!String::from_utf8_lossy(&output.stderr).contains("panicked"));
    }
    let invalid = Config {
        max_connections: max + 1,
        ..Config::default()
    };
    assert!(
        invalid.validate().is_err(),
        "programmatic config must not panic later in Semaphore::new"
    );
    let outbound = dump(&[
        "--max-api-connections=1",
        "--nanofaas.http-client.max-connections=1",
    ]);
    assert!(
        outbound.status.success(),
        "{}",
        String::from_utf8_lossy(&outbound.stderr)
    );
    let outbound: Value = serde_json::from_slice(&outbound.stdout).unwrap();
    assert_eq!(outbound["max_connections"], 1);
    assert_eq!(outbound["http_pool_max_connections"], 1);
    assert_eq!(outbound["http_pool_pending_acquire_max_count"], 2);

    // The two limits stay independent: configuring only the outbound pool
    // leaves the inbound API ceiling at its own default.
    let isolated = dump(&["--nanofaas.http-client.max-connections=3"]);
    assert!(isolated.status.success());
    let isolated: Value = serde_json::from_slice(&isolated.stdout).unwrap();
    assert_eq!(isolated["max_connections"], 1024);
    assert_eq!(isolated["http_pool_max_connections"], 3);
    assert_eq!(isolated["http_pool_pending_acquire_max_count"], 6);
}

#[tokio::test]
async fn process_flag_caps_api_connections_without_consuming_management_capacity() {
    // Fail on the flag diagnostic before waiting for a server that cannot start.
    assert_eq!(connections(dump(&["--max-api-connections=1"])), 1);
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    args.push("--max-api-connections=1".into());
    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let mut held = TcpStream::connect(api).await.unwrap();
    held.write_all(b"POST /v1/functions/missing:invoke HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 100\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    let mut interim = Vec::new();
    timeout(Duration::from_secs(2), async {
        while !interim.ends_with(b"\r\n\r\n") {
            interim.push(held.read_u8().await.unwrap());
            assert!(interim.len() < 1024);
        }
    })
    .await
    .unwrap();
    assert!(interim.starts_with(b"HTTP/1.1 100"));
    assert_eq!(
        request(management, "GET", "/actuator/health", &[], &[])
            .await
            .status,
        200
    );
    timeout(Duration::from_secs(2), async {
        if let Ok(mut excess) = TcpStream::connect(api).await {
            assert!(matches!(excess.read(&mut [0]).await, Ok(0) | Err(_)));
        }
    })
    .await
    .expect("excess socket closes without queueing");
    drop(held);
    timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(response) = try_request(api, "GET", "/v1/functions", &[], &[]).await {
                assert_eq!(response.status, 200);
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("API permit is reusable after the held socket closes");
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}
