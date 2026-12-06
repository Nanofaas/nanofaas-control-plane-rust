//! Bounded TCP connections and delivery for the ScalaCube frame format.

use std::{io, net::SocketAddr, time::Duration};

use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

use crate::p2p_frame::{read_frame, write_frame};

pub(crate) const FRAME_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) struct PeerTransport {
    address: SocketAddr,
    inbox: mpsc::Receiver<Vec<u8>>,
    stop: Option<oneshot::Sender<()>>,
    listener: JoinHandle<io::Result<()>>,
}

impl PeerTransport {
    pub(crate) async fn bind(address: SocketAddr, capacity: usize) -> io::Result<Self> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&capacity) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid P2P connection and inbox capacity",
            ));
        }
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let (sender, inbox) = mpsc::channel(capacity);
        let (stop, shutdown) = oneshot::channel();
        let listener = tokio::spawn(accept_frames(listener, sender, shutdown, capacity));
        Ok(Self {
            address,
            inbox,
            stop: Some(stop),
            listener,
        })
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) async fn receive(&mut self) -> Option<Vec<u8>> {
        self.inbox.recv().await
    }

    pub(crate) async fn close(mut self) -> io::Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        (&mut self.listener).await.map_err(io::Error::other)?
    }
}

impl Drop for PeerTransport {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

pub(crate) async fn send(address: &str, frame: &[u8]) -> io::Result<()> {
    timeout(FRAME_TIMEOUT, async {
        let mut connection = TcpStream::connect(address).await?;
        write_frame(&mut connection, frame).await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "sending P2P frame timed out"))?
}

async fn accept_frames(
    listener: TcpListener,
    sender: mpsc::Sender<Vec<u8>>,
    mut shutdown: oneshot::Receiver<()>,
    capacity: usize,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            _ = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept(), if connections.len() < capacity => {
                let (connection, _) = accepted?;
                connections.spawn(receive_frames(connection, sender.clone()));
            }
        }
    }
    drop(listener);
    connections.shutdown().await;
    Ok(())
}

async fn receive_frames(
    mut connection: TcpStream,
    sender: mpsc::Sender<Vec<u8>>,
) -> io::Result<()> {
    let mut first = [0];
    while connection.read(&mut first).await? != 0 {
        // Java holds connections open between complete messages.
        let mut frame_reader = first.as_slice().chain(&mut connection);
        let frame = timeout(FRAME_TIMEOUT, read_frame(&mut frame_reader))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "receiving P2P frame timed out")
            })?;
        let Some(frame) = frame? else {
            return Ok(());
        };
        if sender.send(frame).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        time::timeout,
    };

    use super::*;
    use crate::p2p_frame::write_frame;

    #[tokio::test]
    async fn p2p_transport_receives_complete_frames_and_closes_its_connections() {
        let mut transport = PeerTransport::bind("127.0.0.1:0".parse().unwrap(), 2)
            .await
            .unwrap();
        let address = transport.address();
        let mut peer = TcpStream::connect(address).await.unwrap();
        write_frame(&mut peer, b"one").await.unwrap();
        write_frame(&mut peer, b"two").await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(2), transport.receive())
                .await
                .unwrap(),
            Some(b"one".to_vec())
        );
        assert_eq!(
            timeout(Duration::from_secs(2), transport.receive())
                .await
                .unwrap(),
            Some(b"two".to_vec())
        );

        send(&address.to_string(), b"three").await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(2), transport.receive())
                .await
                .unwrap(),
            Some(b"three".to_vec())
        );
        peer.write_all(&[0, 0]).await.unwrap();
        timeout(Duration::from_secs(2), transport.close())
            .await
            .unwrap()
            .unwrap();
        let mut byte = [0];
        let closed = timeout(Duration::from_secs(2), peer.read(&mut byte))
            .await
            .unwrap();
        assert!(matches!(closed, Ok(0) | Err(_)));
        assert!(TcpStream::connect(address).await.is_err());
    }

    #[tokio::test]
    async fn p2p_transport_reclaims_a_connection_after_a_partial_frame_times_out() {
        let mut transport = PeerTransport::bind("127.0.0.1:0".parse().unwrap(), 1)
            .await
            .unwrap();
        let address = transport.address();
        let mut partial = TcpStream::connect(address).await.unwrap();
        partial.write_all(&[0, 0]).await.unwrap();

        let mut byte = [0];
        let closed = timeout(
            FRAME_TIMEOUT + Duration::from_secs(2),
            partial.read(&mut byte),
        )
        .await
        .expect("stalled connection did not close");
        assert!(matches!(closed, Ok(0) | Err(_)));

        send(&address.to_string(), b"complete").await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(2), transport.receive())
                .await
                .unwrap(),
            Some(b"complete".to_vec())
        );
        transport.close().await.unwrap();
    }
}
