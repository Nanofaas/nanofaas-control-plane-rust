use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_util::rt::TokioIo;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
struct Payload {
    bytes: Box<[u8]>,
    dropped: Arc<AtomicBool>,
}
impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl Drop for Payload {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (done_tx, done_rx) = oneshot::channel();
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
        io.get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
        // Deliberately never drain the large request body.
        done_rx.await.unwrap();
    });
    let socket = TcpStream::connect(addr).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    let mut driver = Box::pin(connection);
    let dropped = Arc::new(AtomicBool::new(false));
    let payload = Bytes::from_owner(Payload {
        bytes: vec![b'x'; 8 * 1024 * 1024].into_boxed_slice(),
        dropped: dropped.clone(),
    });
    let result = tokio::time::timeout(Duration::from_secs(2), async {
        let exchange = async {
            let response = sender
                .send_request(
                    Request::builder()
                        .uri("/")
                        .header("host", addr.to_string())
                        .body(Full::new(payload))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                "ok"
            );
        };
        tokio::select! {_=exchange=>{},done=&mut driver=>panic!("driver early completion {done:?}")}
    })
    .await;
    assert!(
        result.is_ok(),
        "early response must arrive without reading full upload"
    );
    let retained_before_drop = !dropped.load(Ordering::SeqCst);
    drop(driver);
    drop(sender);
    assert!(
        dropped.load(Ordering::SeqCst),
        "payload owner must drop synchronously with connection"
    );
    done_tx.send(()).unwrap();
    fixture.await.unwrap();
    println!(
        "early_response_completed=true payload_retained_before_driver_drop={retained_before_drop} payload_released_after_driver_drop=true client_driver_tasks=0"
    );
}
