//! Independent actual peer-close check while the test process remains alive.
use crate::http_pool::{Endpoint, HttpPool, PoolConfig};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

#[tokio::test]
async fn canceled_tls_handshake_closes_peer_before_test_process_exit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (hello_tx, hello_rx) = oneshot::channel();
    let (eof_tx, eof_rx) = oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = [0; 8192];
        let count = socket.read(&mut bytes).await.unwrap();
        assert!(count > 0, "client must actually begin the TLS handshake");
        hello_tx.send(()).unwrap();
        loop {
            if socket.read(&mut bytes).await.unwrap() == 0 {
                break;
            }
        }
        eof_tx.send(()).unwrap();
    });
    let pool = HttpPool::new(PoolConfig {
        max_connections: 1,
        pending_max: 1,
        acquire_timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(5),
    });
    let url = format!("https://{address}/");
    let key = Endpoint::parse(&url).unwrap().key().clone();
    let mut acquisition = Box::pin(pool.acquire(&url));
    tokio::select! {
        result = &mut acquisition => panic!("handshake should be pending: {:?}", result.err()),
        hello = hello_rx => hello.unwrap(),
        _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("TLS ClientHello not received"),
    }
    assert_eq!(pool.connecting(&key), 1);
    // Drop the owned future while this process and its peer task remain live.
    drop(acquisition);
    assert_eq!(pool.physical(&key), 0);
    tokio::time::timeout(Duration::from_secs(1), eof_rx)
        .await
        .unwrap()
        .unwrap();
    peer.await.unwrap();
}
