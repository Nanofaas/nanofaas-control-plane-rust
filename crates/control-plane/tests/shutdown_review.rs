//! Independent review: shutdown must close owned connections before returning.
use nanofaas_control_plane::{AppState, Config, serve_with_shutdown};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::{Duration, timeout},
};

#[tokio::test]
async fn shutdown_closes_incomplete_request_without_dropping_runtime() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        shutdown_drain_ms: 30,
        ..Config::default()
    })
    .await
    .unwrap();
    let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = api.local_addr().unwrap();
    let management = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, rx) = oneshot::channel();
    let server = tokio::spawn(serve_with_shutdown(state, api, management, async {
        let _ = rx.await;
    }));
    let mut stream = TcpStream::connect(address).await.unwrap();
    // Expect/continue is an observable barrier: the server has entered body reading.
    stream.write_all(b"POST /v1/functions/missing:invoke HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 100\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    let mut interim = vec![];
    timeout(Duration::from_secs(2), async {
        while !interim.ends_with(b"\r\n\r\n") {
            interim.push(stream.read_u8().await.unwrap());
        }
    })
    .await
    .expect("server must start reading request body");
    assert!(interim.starts_with(b"HTTP/1.1 100"));
    tx.send(()).unwrap();
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut remaining = vec![];
    let closed = timeout(
        Duration::from_millis(300),
        stream.read_to_end(&mut remaining),
    )
    .await;
    assert!(
        closed.is_ok(),
        "server returned from shutdown but left its connection task alive"
    );
}
