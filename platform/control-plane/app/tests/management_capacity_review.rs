//! Independent real TCP tests for bounded listener admission isolation.
mod common;
use common::{TestServer, raw_request_on_stream, request};
use nanofaas_control_plane::Config;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

async fn assert_closed_without_queue(addr: SocketAddr) {
    timeout(Duration::from_secs(2), async {
        if let Ok(mut stream) = TcpStream::connect(addr).await {
            // No request needed: admission closes excess accepted sockets.
            let mut byte = [0];
            match stream.read(&mut byte).await {
                Ok(0) | Err(_) => (),
                Ok(_) => panic!("excess socket unexpectedly served bytes"),
            }
        }
    })
    .await
    .expect("excess socket must close promptly, not queue");
}

#[tokio::test]
async fn held_api_capacity_does_not_prevent_health_and_api_excess_still_closes() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_connections: 1,
        ..Config::default()
    })
    .await;
    let mut held = TcpStream::connect(server.api_addr).await.unwrap();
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
        request(server.management_addr, "GET", "/actuator/health", &[], &[])
            .await
            .status,
        200
    );
    assert_closed_without_queue(server.api_addr).await;
    drop(held);
    server.shutdown().await;
}

#[tokio::test]
async fn management_has_its_own_finite_ceiling_and_cannot_take_api_capacity() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_connections: 1,
        ..Config::default()
    })
    .await;
    let mut held = Vec::new();
    // Proposed dedicated management ceiling: eight persistent connections.
    for _ in 0..8 {
        let mut stream = TcpStream::connect(server.management_addr).await.unwrap();
        let response=timeout(Duration::from_secs(2), raw_request_on_stream(&mut stream,b"GET /actuator/health HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n")).await.unwrap().unwrap();
        assert_eq!(response.status, 200);
        held.push(stream);
    }
    assert_closed_without_queue(server.management_addr).await;
    assert_eq!(
        request(server.api_addr, "GET", "/v1/functions", &[], &[])
            .await
            .status,
        200
    );
    drop(held);
    server.shutdown().await;
}
