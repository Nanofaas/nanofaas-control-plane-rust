//! Independent root regressions for private pool ownership. Include after agent finishes.
use crate::http_pool::{Endpoint, HttpPool, PoolConfig};
use crate::http_pool_fixture::{Fixture, Mode};
use axum::body::Bytes;
use http_body_util::BodyExt;
use hyper::Request;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};

fn pool() -> Arc<HttpPool> {
    HttpPool::new(PoolConfig {
        max_connections: 1,
        pending_max: 1,
        acquire_timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(5),
    })
}

#[tokio::test]
async fn unread_response_body_cannot_return_connection_to_idle() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (closed_tx, closed_rx) = oneshot::channel();
    let fixture = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut io = BufReader::new(socket);
        loop {
            let mut line = String::new();
            assert!(io.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
        }
        // Request body is empty. Response deliberately remains incomplete.
        io.get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\na")
            .await
            .unwrap();
        let mut byte = [0];
        let eof = io.read(&mut byte).await.unwrap() == 0;
        let _ = closed_tx.send(eof);
    });
    let pool = pool();
    let url = format!("http://{addr}/partial");
    let key = Endpoint::parse(&url).unwrap().key().clone();
    let mut lease = pool.acquire(&url).await.unwrap();
    let request = Request::builder()
        .method("POST")
        .uri(lease.path_and_query())
        .header("host", lease.host_header())
        .body(Bytes::new())
        .unwrap();
    let status = lease
        .exchange(request, |response| async move {
            // Abandon an Incoming body whose advertised bytes have not arrived.
            Ok(response.status().as_u16())
        })
        .await
        .unwrap();
    assert_eq!(status, 200);
    let _ = lease.release();
    assert_eq!(
        pool.idle(&key),
        0,
        "an undrained response must never enter idle"
    );
    assert_eq!(pool.physical(&key), 0);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), closed_rx)
            .await
            .unwrap()
            .unwrap()
    );
    fixture.await.unwrap();
}

#[tokio::test]
async fn canceled_second_exchange_cannot_inherit_reusability_from_first() {
    let (release_tx, release_rx) = watch::channel(true);
    let fixture = Fixture::start(Mode::Hold(release_rx)).await;
    let pool = pool();
    let url = fixture.url("/same-lease");
    let key = Endpoint::parse(&url).unwrap().key().clone();
    let mut lease = pool.acquire(&url).await.unwrap();
    let request = Request::builder()
        .method("POST")
        .uri(lease.path_and_query())
        .header("host", lease.host_header())
        .body(Bytes::new())
        .unwrap();
    lease
        .exchange(request, |response| async move {
            response
                .into_body()
                .collect()
                .await
                .map(|_| ())
                .map_err(|error| crate::http_pool::PoolError::Transport(error.to_string()))
        })
        .await
        .unwrap();
    release_tx.send(false).unwrap();
    let request = Request::builder()
        .method("POST")
        .uri(lease.path_and_query())
        .header("host", lease.host_header())
        .body(Bytes::new())
        .unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_millis(100),
        lease.exchange(request, |response| async move {
            response
                .into_body()
                .collect()
                .await
                .map(|_| ())
                .map_err(|error| crate::http_pool::PoolError::Transport(error.to_string()))
        }),
    )
    .await;
    assert!(outcome.is_err(), "second response is held by the fixture");
    assert_eq!(
        fixture.paths().len(),
        2,
        "second request actually reached the upstream"
    );
    let _ = lease.release();
    assert_eq!(
        pool.idle(&key),
        0,
        "cancellation invalidates previous successful state"
    );
    assert_eq!(pool.physical(&key), 0);
    fixture.shutdown().await;
}

#[test]
fn endpoint_auth_matches_locked_reqwest_for_percent_escapes() {
    let client = reqwest::Client::new();
    for userinfo in [
        "user:password",
        "u%40:p%3Ass",
        "%C3%A9:%C3%B1",
        "%FF:pass",
        "user:%FF",
        ":pass",
        "user:",
        ":",
        "user%zz:pass",
        "user%2G:pass",
        "user%:pass",
        "user:pass%zz",
        "user%00:pass",
    ] {
        let address = format!("http://{userinfo}@localhost:8123/a?q=1");
        let expected = client.get(&address).build().unwrap();
        let expected = expected
            .headers()
            .get("authorization")
            .map(|v| v.to_str().unwrap());
        let endpoint = Endpoint::parse(&address).unwrap();
        assert_eq!(endpoint.authorization(), expected, "userinfo: {userinfo}");
        assert_eq!(endpoint.path_and_query(), "/a?q=1");
        assert_eq!(endpoint.host_header(), "localhost:8123");
    }
}
