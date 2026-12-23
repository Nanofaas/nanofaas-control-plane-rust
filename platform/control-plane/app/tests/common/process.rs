//! Child-process helpers shared by the local process-level tests.
//!
//! These helpers spawn the real `nanofaas-control-plane` binary. They are
//! intentionally independent of the in-process `TestServer`: persistence and
//! startup ordering are only meaningful across a real process boundary.

#![allow(dead_code)]

use std::collections::HashSet;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::{Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::time::sleep;

pub const BINARY: &str = env!("CARGO_BIN_EXE_nanofaas-control-plane");

pub fn isolated_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(program);
    // Keep application configuration isolated while collecting child coverage.
    command.env_clear();
    if let Some(path) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", path);
    }
    command
}

pub struct ServerProcess {
    child: Option<CapturedChild>,
}

struct CapturedChild {
    process: Child,
    stdout: JoinHandle<io::Result<Vec<u8>>>,
    stderr: JoinHandle<io::Result<Vec<u8>>>,
}

fn drain(mut pipe: impl Read + Send + 'static) -> JoinHandle<io::Result<Vec<u8>>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        pipe.read_to_end(&mut bytes)?;
        Ok(bytes)
    })
}

impl CapturedChild {
    fn collect(self, status: ExitStatus) -> io::Result<Output> {
        let stdout = self.stdout.join();
        let stderr = self.stderr.join();
        Ok(Output {
            status,
            stdout: stdout.map_err(|_| io::Error::other("stdout reader panicked"))??,
            stderr: stderr.map_err(|_| io::Error::other("stderr reader panicked"))??,
        })
    }
}

impl ServerProcess {
    pub fn spawn(args: &[String], envs: &[(&str, &str)]) -> Self {
        Self::spawn_binary(std::path::Path::new(BINARY), args, envs)
    }

    pub fn spawn_binary(binary: &std::path::Path, args: &[String], envs: &[(&str, &str)]) -> Self {
        let mut command = isolated_command(binary);
        // Generic process tests only need the startup version probe. Explicit
        // provider fixtures still override this default via environment or CLI.
        #[cfg(feature = "container-deployment-provider")]
        if binary == std::path::Path::new(BINARY) {
            command.env(
                "NANOFAAS_CONTAINERLOCAL_RUNTIMEADAPTER",
                super::CONTAINER_VERSION_PROBE,
            );
        }
        command
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (key, value) in envs {
            command.env(key, value);
        }
        let mut process = spawn_isolated(&mut command).expect("spawn server process");
        // A server can generate more than a pipe buffer before the test stops it.
        let stdout = drain(process.stdout.take().expect("piped stdout"));
        let stderr = drain(process.stderr.take().expect("piped stderr"));
        Self {
            child: Some(CapturedChild {
                process,
                stdout,
                stderr,
            }),
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.as_ref().expect("child is running").process.id()
    }

    pub fn sigterm(&self) {
        let result = unsafe { libc::kill(self.pid() as libc::pid_t, libc::SIGTERM) };
        assert_eq!(result, 0, "SIGTERM must be delivered");
    }

    pub fn sigkill(&self) {
        let result = unsafe { libc::kill(self.pid() as libc::pid_t, libc::SIGKILL) };
        assert_eq!(result, 0, "SIGKILL must be delivered");
    }

    pub async fn wait(&mut self, limit: Duration) -> Output {
        let deadline = Instant::now() + limit;
        loop {
            let child = self.child.as_mut().expect("child is running");
            match child.process.try_wait().expect("poll child") {
                Some(status) => {
                    let child = self.child.take().expect("child is running");
                    return child.collect(status).expect("collect process output");
                }
                None if Instant::now() >= deadline => {
                    let mut child = self.child.take().expect("child is running");
                    let _ = child.process.kill();
                    let status = child.process.wait().expect("reap timed out child");
                    let output = child.collect(status).expect("collect process output");
                    panic!(
                        "server process did not exit in time; stdout={}, stderr={}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
                None => sleep(Duration::from_millis(25)).await,
            }
        }
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.process.kill();
            if let Ok(status) = child.process.wait()
                && let Ok(output) = child.collect(status)
                && thread::panicking()
            {
                // Preserve startup failures instead of reporting only a readiness timeout.
                // Diagnostics must not panic again while unwinding the failed test.
                use std::io::Write;
                let stderr = &output.stderr[..output.stderr.len().min(4096)];
                let _ = writeln!(
                    io::stderr(),
                    "server process during failed test: status={}, stderr={}",
                    output.status,
                    String::from_utf8_lossy(stderr)
                );
            }
        }
    }
}

/// Held while a probe listener is open and while a child is being created.
/// Without it a child started by a concurrent test can inherit the probe
/// socket (macOS sets close-on-exec only after `socket`), keeping the port
/// taken after `free_addr` has returned it.
static PROBE_OR_SPAWN: Mutex<()> = Mutex::new(());

pub fn spawn_isolated(command: &mut Command) -> io::Result<Child> {
    let _guard = PROBE_OR_SPAWN
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    command.spawn()
}

fn handed_out_addrs() -> &'static Mutex<HashSet<SocketAddr>> {
    static ADDRS: OnceLock<Mutex<HashSet<SocketAddr>>> = OnceLock::new();
    ADDRS.get_or_init(|| Mutex::new(HashSet::new()))
}

/// Returns a loopback address never handed out by `free_addr` in this test
/// binary. The address is claimed while the ephemeral listener is still bound,
/// so concurrent callers cannot receive the same port. This only prevents
/// reuse within this process; it does not reserve against unrelated processes.
pub fn free_addr() -> SocketAddr {
    let _guard = PROBE_OR_SPAWN
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    loop {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = listener.local_addr().expect("ephemeral address");
        let fresh = handed_out_addrs()
            .lock()
            .expect("port allocation lock")
            .insert(addr);
        drop(listener);
        if fresh {
            return addr;
        }
    }
}

pub fn free_addr_pair() -> (SocketAddr, SocketAddr) {
    (free_addr(), free_addr())
}

/// Volatile test mode: no catalog path is supplied and no disk is touched.
pub fn volatile_args(api: SocketAddr, management: SocketAddr) -> Vec<String> {
    vec![
        "--experimental-in-memory".to_string(),
        "--listen".to_string(),
        api.to_string(),
        "--management-listen".to_string(),
        management.to_string(),
    ]
}

/// A provider compiled into these binaries is only probed at startup.
pub fn volatile_args_with_container_version_probe(
    api: SocketAddr,
    management: SocketAddr,
) -> Vec<String> {
    let args = volatile_args(api, management);
    #[cfg(feature = "container-deployment-provider")]
    let args = {
        let mut args = args;
        args.push(format!(
            "--nanofaas.container-local.runtime-adapter={}",
            super::CONTAINER_VERSION_PROBE
        ));
        args
    };
    args
}

/// Persistent mode with an explicit catalog path. The default path is never
/// used by tests so no repository artifact is created implicitly.
pub fn persistent_args(
    api: SocketAddr,
    management: SocketAddr,
    catalog_path: impl AsRef<std::path::Path>,
) -> Vec<String> {
    vec![
        "--listen".to_string(),
        api.to_string(),
        "--management-listen".to_string(),
        management.to_string(),
        "--catalog-path".to_string(),
        catalog_path.as_ref().to_string_lossy().into_owned(),
    ]
}

pub async fn wait_until_ready(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(response) =
            crate::common::try_request(addr, "GET", "/actuator/health", &[], &[]).await
            && response.status == 200
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "management endpoint {addr} did not become ready"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

pub async fn assert_port_closed(addr: SocketAddr) {
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "port {addr} must not accept connections"
    );
}
