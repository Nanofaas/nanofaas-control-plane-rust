//! Loopback HTTP/1.1 fixture for the cfg(test) inline-driver pool foundation.
//!
//! Server tasks may be spawned; the client driver under test is never spawned.

#![allow(dead_code)]

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};

#[derive(Clone)]
pub(crate) enum Mode {
    /// Keep the connection open and answer each request until EOF/shutdown.
    Normal,
    /// Withhold each response until the watch value becomes true.
    Hold(watch::Receiver<bool>),
    /// Answer once, then close the connection.
    CloseAfterResponse,
    /// Answer once, then close when the signal becomes true.
    CloseOnSignal(watch::Receiver<bool>),
    /// Read headers, answer without draining the request body, then wait.
    EarlyResponseNoDrain,
    /// Read headers, never answer, and wait for the client to close.
    HoldNoResponse,
}

pub(crate) struct Fixture {
    pub addr: SocketAddr,
    accepts: Arc<AtomicUsize>,
    paths: Arc<Mutex<Vec<String>>>,
    connection_paths: Arc<Mutex<Vec<Vec<String>>>>,
    eofs: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    shutdown: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl Fixture {
    pub async fn start(mode: Mode) -> Self {
        Self::start_at(mode, SocketAddr::from(([127, 0, 0, 1], 0))).await
    }

    pub async fn start_at(mode: Mode, addr: SocketAddr) -> Self {
        let listener = TcpListener::bind(addr).await.expect("bind pool fixture");
        let addr = listener.local_addr().expect("fixture address");
        let accepts = Arc::new(AtomicUsize::new(0));
        let paths = Arc::new(Mutex::new(Vec::new()));
        let connection_paths = Arc::new(Mutex::new(Vec::new()));
        let eofs = Arc::new(AtomicUsize::new(0));
        let closes = Arc::new(AtomicUsize::new(0));
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

        let task_accepts = Arc::clone(&accepts);
        let task_paths = Arc::clone(&paths);
        let task_connection_paths = Arc::clone(&connection_paths);
        let task_eofs = Arc::clone(&eofs);
        let task_closes = Arc::clone(&closes);
        let handle = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        task_accepts.fetch_add(1, Ordering::SeqCst);
                        let mode = mode.clone();
                        let paths = Arc::clone(&task_paths);
                        let connection_paths = Arc::clone(&task_connection_paths);
                        let connection_id = {
                            let mut all = connection_paths
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            all.push(Vec::new());
                            all.len() - 1
                        };
                        let eofs = Arc::clone(&task_eofs);
                        let closes = Arc::clone(&task_closes);
                        connections.spawn(async move {
                            let _ = handle_connection(
                                stream,
                                mode,
                                paths,
                                connection_paths,
                                connection_id,
                                eofs,
                                closes,
                            )
                            .await;
                        });
                    }
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                }
            }
            connections.shutdown().await;
        });

        Self {
            addr,
            accepts,
            paths,
            connection_paths,
            eofs,
            closes,
            shutdown: Some(shutdown_tx),
            handle: Some(handle),
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    pub fn accepts(&self) -> usize {
        self.accepts.load(Ordering::SeqCst)
    }

    pub fn eofs(&self) -> usize {
        self.eofs.load(Ordering::SeqCst)
    }

    pub fn closes(&self) -> usize {
        self.closes.load(Ordering::SeqCst)
    }

    pub fn paths(&self) -> Vec<String> {
        self.paths
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn connection_paths(&self) -> Vec<Vec<String>> {
        self.connection_paths
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn handle_connection(
    stream: TcpStream,
    mut mode: Mode,
    paths: Arc<Mutex<Vec<String>>>,
    connection_paths: Arc<Mutex<Vec<Vec<String>>>>,
    connection_id: usize,
    eofs: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
) -> io::Result<()> {
    let mut reader = BufReader::new(stream);
    loop {
        let Some((path, content_length)) = read_request(&mut reader).await? else {
            eofs.fetch_add(1, Ordering::SeqCst);
            return Ok(());
        };
        paths
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(path.clone());
        if let Some(connection) = connection_paths
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get_mut(connection_id)
        {
            connection.push(path);
        }

        match mode {
            Mode::Normal => {
                read_body(&mut reader, content_length).await?;
                write_ok(&mut reader).await?;
            }
            Mode::Hold(ref mut release) => {
                read_body(&mut reader, content_length).await?;
                while !*release.borrow() {
                    if release.changed().await.is_err() {
                        return Ok(());
                    }
                }
                write_ok(&mut reader).await?;
            }
            Mode::CloseAfterResponse => {
                read_body(&mut reader, content_length).await?;
                write_ok(&mut reader).await?;
                closes.fetch_add(1, Ordering::SeqCst);
                return Ok(());
            }
            Mode::CloseOnSignal(ref mut close) => {
                read_body(&mut reader, content_length).await?;
                write_ok(&mut reader).await?;
                while !*close.borrow() {
                    if close.changed().await.is_err() {
                        return Ok(());
                    }
                }
                closes.fetch_add(1, Ordering::SeqCst);
                return Ok(());
            }
            Mode::EarlyResponseNoDrain => {
                write_ok(&mut reader).await?;
                // Never drain the upload. Wait for the fixture owner to shut
                // the server down; the client-side witness proves retention.
                std::future::pending::<()>().await;
            }
            Mode::HoldNoResponse => {
                let mut buf = [0u8; 1024];
                loop {
                    match reader.read(&mut buf).await {
                        Ok(0) => {
                            eofs.fetch_add(1, Ordering::SeqCst);
                            return Ok(());
                        }
                        Ok(_) => {}
                        Err(_) => return Ok(()),
                    }
                }
            }
        }
    }
}

async fn read_request(reader: &mut BufReader<TcpStream>) -> io::Result<Option<(String, usize)>> {
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).await? == 0 {
        return Ok(None);
    }
    let path = request_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("/")
        .to_string();
    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            break;
        }
        if line == "\r\n" {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(value) = lower.strip_prefix("content-length:") {
            content_length = value.trim().parse().unwrap_or(0);
        }
    }
    Ok(Some((path, content_length)))
}

async fn read_body(reader: &mut BufReader<TcpStream>, content_length: usize) -> io::Result<()> {
    if content_length == 0 {
        return Ok(());
    }
    let mut body = vec![0u8; content_length];
    reader.read_exact(&mut body).await?;
    Ok(())
}

async fn write_ok(reader: &mut BufReader<TcpStream>) -> io::Result<()> {
    reader
        .get_mut()
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
        .await
}
