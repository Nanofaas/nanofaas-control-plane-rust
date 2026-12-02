use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::Request;
use hyper_util::rt::TokioIo;
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fixture = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut io = BufReader::new(socket);
        for request in 1..=3 {
            loop {
                let mut line = String::new();
                assert!(io.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
            }
            if request < 3 {
                io.get_mut()
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await
                    .unwrap();
            }
        }
        let mut tail = String::new();
        assert_eq!(
            io.read_line(&mut tail).await.unwrap(),
            0,
            "canceled inline driver must close TCP"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err(),
            "no extra socket"
        );
        3
    });
    let socket = TcpStream::connect(addr).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    let mut driver = Box::pin(connection);
    for _ in 0..2 {
        let exchange = async {
            sender.ready().await.unwrap();
            let response = sender
                .send_request(
                    Request::builder()
                        .uri("/")
                        .header("host", addr.to_string())
                        .body(Empty::<Bytes>::new())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                "ok"
            );
            sender.ready().await.unwrap();
        };
        tokio::select! {
            _=exchange=>{},
            done=&mut driver=>panic!("driver ended early: {done:?}"),
        }
        // Both sender and unspawned driver can be retained as one idle pool entry.
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let canceled = tokio::time::timeout(Duration::from_millis(50), async move {
        let exchange = async {
            let _ = sender
                .send_request(
                    Request::builder()
                        .uri("/")
                        .header("host", addr.to_string())
                        .body(Empty::<Bytes>::new())
                        .unwrap(),
                )
                .await
                .unwrap();
        };
        tokio::select! {
            _=exchange=>panic!("held response unexpectedly completed"),
            done=&mut driver=>panic!("held driver ended: {done:?}"),
        }
    })
    .await;
    assert!(canceled.is_err());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), fixture)
            .await
            .unwrap()
            .unwrap(),
        3
    );
    println!(
        "completed=2 accepted_sockets=1 canceled_held_request=1 peer_observed_eof=true client_driver_tasks=0"
    );
}
