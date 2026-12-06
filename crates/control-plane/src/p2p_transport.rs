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

struct IsolationCommand {
    isolated: bool,
    applied: oneshot::Sender<()>,
}

struct BoundListener {
    inbox: mpsc::Receiver<Vec<u8>>,
    isolation: mpsc::Sender<IsolationCommand>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

pub(crate) struct PeerTransport {
    address: SocketAddr,
    capacity: usize,
    listener: Option<BoundListener>,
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
        Ok(Self {
            address: listener.local_addr()?,
            capacity,
            listener: Some(start_listener(listener, capacity)),
        })
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) fn is_bound(&self) -> bool {
        self.listener.is_some()
    }

    pub(crate) async fn receive(&mut self) -> Option<Vec<u8>> {
        self.listener.as_mut()?.inbox.recv().await
    }

    /// Keep the socket bound and close the old readers before discarding their
    /// queued frames. Once isolation is acknowledged no reader can publish.
    pub(crate) async fn set_isolated(&mut self, isolated: bool) -> io::Result<()> {
        let listener = self.listener.as_mut().ok_or_else(listener_stopped)?;
        let (applied, confirmation) = oneshot::channel();
        listener
            .isolation
            .send(IsolationCommand { isolated, applied })
            .await
            .map_err(|_| listener_stopped())?;
        confirmation.await.map_err(|_| listener_stopped())?;
        if isolated {
            while listener.inbox.try_recv().is_ok() {}
        }
        Ok(())
    }

    /// Release the socket but keep the transport's original address.
    pub(crate) async fn close_listener(&mut self) -> io::Result<()> {
        let Some(BoundListener { stop, task, .. }) = self.listener.take() else {
            return Ok(());
        };
        let _ = stop.send(());
        task.await.map_err(io::Error::other)?
    }

    pub(crate) async fn rebind(&mut self) -> io::Result<()> {
        if self.is_bound() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "P2P listener is already bound",
            ));
        }
        let listener = TcpListener::bind(self.address).await?;
        self.listener = Some(start_listener(listener, self.capacity));
        Ok(())
    }

    pub(crate) async fn close(mut self) -> io::Result<()> {
        self.close_listener().await
    }
}

impl Drop for PeerTransport {
    fn drop(&mut self) {
        if let Some(listener) = &self.listener {
            listener.task.abort();
        }
    }
}

fn start_listener(listener: TcpListener, capacity: usize) -> BoundListener {
    let (sender, inbox) = mpsc::channel(capacity);
    let (stop, shutdown) = oneshot::channel();
    let (isolation, controls) = mpsc::channel(1);
    let task = tokio::spawn(accept_frames(
        listener, sender, controls, shutdown, capacity,
    ));
    BoundListener {
        inbox,
        isolation,
        stop,
        task,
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

fn listener_stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "P2P listener stopped")
}

async fn accept_frames(
    listener: TcpListener,
    sender: mpsc::Sender<Vec<u8>>,
    mut controls: mpsc::Receiver<IsolationCommand>,
    mut shutdown: oneshot::Receiver<()>,
    capacity: usize,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    let mut isolated = false;
    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            Some(command) = controls.recv() => {
                isolated = command.isolated;
                if isolated {
                    connections.shutdown().await;
                }
                let _ = command.applied.send(());
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept(), if isolated || connections.len() < capacity => {
                let (connection, _) = accepted?;
                if !isolated {
                    connections.spawn(receive_frames(connection, sender.clone()));
                }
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
