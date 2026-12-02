use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::{
    Request, Uri,
    rt::{Read, ReadBufCursor, Write},
};
use hyper_util::{
    client::legacy::{
        Client,
        connect::{Connected, Connection},
    },
    rt::{TokioExecutor, TokioIo, TokioTimer},
};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
};
use tower_service::Service;

#[derive(Default)]
struct Counts {
    pending: AtomicUsize,
    sockets: AtomicUsize,
    calls: AtomicUsize,
}
struct Pending(Arc<Counts>);
impl Drop for Pending {
    fn drop(&mut self) {
        self.0.pending.fetch_sub(1, Ordering::SeqCst);
    }
}
struct Socket {
    inner: TokioIo<TcpStream>,
    _permit: OwnedSemaphorePermit,
    counts: Arc<Counts>,
}
impl Drop for Socket {
    fn drop(&mut self) {
        self.counts.sockets.fetch_sub(1, Ordering::SeqCst);
    }
}
impl Connection for Socket {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}
impl Read for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl Write for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
#[derive(Clone)]
struct Connector {
    permits: Arc<Semaphore>,
    counts: Arc<Counts>,
}
impl Service<Uri> for Connector {
    type Response = Socket;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Socket>> + Send>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, uri: Uri) -> Self::Future {
        let this = self.clone();
        Box::pin(async move {
            this.counts.calls.fetch_add(1, Ordering::SeqCst);
            this.counts.pending.fetch_add(1, Ordering::SeqCst);
            let pending = Pending(this.counts.clone());
            let permit = tokio::time::timeout(Duration::from_secs(2), this.permits.acquire_owned())
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "connection permit timed out")
                })?
                .map_err(io::Error::other)?;
            drop(pending);
            let stream = TcpStream::connect((uri.host().unwrap(), uri.port_u16().unwrap())).await?;
            this.counts.sockets.fetch_add(1, Ordering::SeqCst);
            Ok(Socket {
                inner: TokioIo::new(stream),
                _permit: permit,
                counts: this.counts,
            })
        })
    }
}
async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("condition deadline");
}
#[tokio::main(flavor = "current_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (arrived_tx, arrived_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut arrived = Some(arrived_tx);
        let mut release = Some(release_rx);
        for _ in 0..2 {
            loop {
                let mut line = Vec::new();
                let n = stream.read_until(b'\n', &mut line).await.unwrap();
                assert!(n > 0);
                if line == b"\r\n" {
                    break;
                }
            }
            if let Some(tx) = arrived.take() {
                tx.send(()).unwrap();
                release.take().unwrap().await.unwrap();
            }
            stream
                .get_mut()
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
                )
                .await
                .unwrap();
        }
        // Keep the accepted socket alive while the client returns it to its idle pool.
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    let counts = Arc::new(Counts::default());
    let connector = Connector {
        permits: Arc::new(Semaphore::new(1)),
        counts: counts.clone(),
    };
    let client = Client::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .pool_idle_timeout(Duration::from_secs(10))
        .build::<_, Empty<Bytes>>(connector);
    let uri: Uri = format!("http://{address}/").parse().unwrap();
    let first_client = client.clone();
    let first_uri = uri.clone();
    let first = tokio::spawn(async move {
        first_client
            .request(Request::get(first_uri).body(Empty::new()).unwrap())
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap();
    });
    arrived_rx.await.unwrap();
    let second_client = client.clone();
    let second = tokio::spawn(async move {
        second_client
            .request(Request::get(uri).body(Empty::new()).unwrap())
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap();
    });
    until(|| counts.pending.load(Ordering::SeqCst) == 1).await;
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        first.await.unwrap();
        second.await.unwrap();
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let pending = counts.pending.load(Ordering::SeqCst);
    let sockets = counts.sockets.load(Ordering::SeqCst);
    println!(
        "completed_requests=2 connector_calls={} sockets={} pending_after_both_responses={}",
        counts.calls.load(Ordering::SeqCst),
        sockets,
        pending
    );
    assert_eq!(sockets, 1);
    assert_eq!(
        pending, 1,
        "native pool keeps the losing connector future alive in background"
    );
    drop(client);
    tokio::time::sleep(Duration::from_millis(2100)).await;
    println!(
        "after_acquire_timeout: sockets={} pending={}",
        counts.sockets.load(Ordering::SeqCst),
        counts.pending.load(Ordering::SeqCst)
    );
    assert_eq!(counts.pending.load(Ordering::SeqCst), 0);
    assert_eq!(counts.sockets.load(Ordering::SeqCst), 0);
    server.abort();
    let _ = server.await;
}
