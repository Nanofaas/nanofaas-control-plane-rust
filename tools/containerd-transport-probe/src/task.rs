//! Native containerd Tasks operations for one caller-owned container identity.

use std::{fmt, time::Duration};

use containerd_client::{
    Client,
    services::v1::{CreateTaskRequest, DeleteTaskRequest, KillRequest, StartRequest, WaitRequest},
    tonic::{Code, metadata::AsciiMetadataValue},
    types::Mount,
};

/// The caller owns the namespace, container metadata and snapshot, serializes
/// lifecycle operations and decides any compensation. Containerd owns task
/// state; this module only translates calls and reports the gRPC code.
pub struct Task<'a> {
    namespace: &'a AsciiMetadataValue,
    container_id: &'a str,
}

#[derive(Debug)]
pub enum TaskError {
    InvalidIdentity,
    InvalidMounts,
    InvalidTimeout,
    AmbiguousIdentity,
    AmbiguousPid,
    Rpc(Code),
}

impl fmt::Display for TaskError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdentity => {
                out.write_str("containerd task requires a namespace and container id")
            }
            Self::InvalidMounts => {
                out.write_str("containerd task create requires overlayfs mounts")
            }
            Self::InvalidTimeout => out.write_str("invalid containerd RPC timeout"),
            Self::AmbiguousIdentity => {
                out.write_str("containerd task returned an unexpected container identity")
            }
            Self::AmbiguousPid => out.write_str("containerd task reported an ambiguous process id"),
            Self::Rpc(code) => write!(out, "containerd task RPC failed ({code})"),
        }
    }
}

impl std::error::Error for TaskError {}

impl<'a> Task<'a> {
    pub fn new(
        namespace: &'a AsciiMetadataValue,
        container_id: &'a str,
    ) -> Result<Self, TaskError> {
        if !namespace
            .to_str()
            .is_ok_and(|value| !value.trim().is_empty())
            || container_id.trim().is_empty()
        {
            return Err(TaskError::InvalidIdentity);
        }
        Ok(Self {
            namespace,
            container_id,
        })
    }

    /// The caller supplies mounts from its owned overlayfs snapshot. A rejected,
    /// timed-out or ambiguous create does not authorize any cleanup here.
    pub async fn create(
        &self,
        client: &Client,
        mounts: Vec<Mount>,
        timeout: Duration,
    ) -> Result<u32, TaskError> {
        if mounts.is_empty() {
            return Err(TaskError::InvalidMounts);
        }
        let request = crate::request(
            self.namespace,
            CreateTaskRequest {
                container_id: self.container_id.to_owned(),
                rootfs: mounts,
                ..CreateTaskRequest::default()
            },
            timeout,
        )
        .ok_or(TaskError::InvalidTimeout)?;
        let response = crate::receive(client.tasks().create(request), timeout)
            .await
            .map_err(|status| TaskError::Rpc(status.code()))?;
        if response.container_id != self.container_id {
            return Err(TaskError::AmbiguousIdentity);
        }
        non_zero_pid(response.pid)
    }

    /// An empty exec id selects the container's main task.
    pub async fn start(&self, client: &Client, timeout: Duration) -> Result<u32, TaskError> {
        let request = crate::request(
            self.namespace,
            StartRequest {
                container_id: self.container_id.to_owned(),
                exec_id: String::new(),
            },
            timeout,
        )
        .ok_or(TaskError::InvalidTimeout)?;
        let response = crate::receive(client.tasks().start(request), timeout)
            .await
            .map_err(|status| TaskError::Rpc(status.code()))?;
        non_zero_pid(response.pid)
    }

    /// An empty exec id selects the container's main task.
    pub async fn wait(&self, client: &Client, timeout: Duration) -> Result<u32, TaskError> {
        if timeout.is_zero() {
            return Err(TaskError::InvalidTimeout);
        }
        let request = crate::request(
            self.namespace,
            WaitRequest {
                container_id: self.container_id.to_owned(),
                exec_id: String::new(),
            },
            // Let the local timer classify expiry before the wire deadline.
            // Tonic or the shim can otherwise surface this same boundary as
            // CANCELLED or UNKNOWN while a disconnected task is still live.
            timeout.saturating_add(Duration::from_secs(1)),
        )
        .ok_or(TaskError::InvalidTimeout)?;
        let response = crate::receive(client.tasks().wait(request), timeout)
            .await
            .map_err(|status| TaskError::Rpc(status.code()))?;
        Ok(response.exit_status)
    }

    /// Stop a task whose identity the caller has verified. Containerd delivers
    /// signals to the entire task. The caller retains cleanup ownership until
    /// an exit or task absence is confirmed and handles any ambiguous error.
    pub async fn stop_owned(
        &self,
        client: &Client,
        timeout: Duration,
    ) -> Result<Option<u32>, TaskError> {
        const SIGTERM: u32 = 15;
        const SIGKILL: u32 = 9;
        match self.signal_owned(client, SIGTERM, timeout).await {
            Ok(()) => {}
            Err(TaskError::Rpc(Code::NotFound)) => return Ok(None),
            Err(error) => return Err(error),
        }
        let exit = match self.wait(client, timeout).await {
            Err(TaskError::Rpc(Code::DeadlineExceeded)) => {
                match self.signal_owned(client, SIGKILL, timeout).await {
                    Ok(()) => self.wait(client, timeout).await,
                    Err(error) => Err(error),
                }
            }
            result => result,
        };
        match exit {
            Ok(status) => Ok(Some(status)),
            Err(TaskError::Rpc(Code::NotFound)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn signal_owned(
        &self,
        client: &Client,
        signal: u32,
        timeout: Duration,
    ) -> Result<(), TaskError> {
        let request = crate::request(
            self.namespace,
            KillRequest {
                container_id: self.container_id.to_owned(),
                exec_id: String::new(),
                signal,
                all: true,
            },
            timeout,
        )
        .ok_or(TaskError::InvalidTimeout)?;
        crate::receive(client.tasks().kill(request), timeout)
            .await
            .map_err(|status| TaskError::Rpc(status.code()))
    }

    /// The daemon rejects deletion of a live task. NotFound is the only
    /// response treated as an already-released task; every other failure leaves
    /// ownership and cleanup with the caller.
    pub async fn delete_exited(&self, client: &Client, timeout: Duration) -> Result<(), TaskError> {
        let request = crate::request(
            self.namespace,
            DeleteTaskRequest {
                container_id: self.container_id.to_owned(),
            },
            timeout,
        )
        .ok_or(TaskError::InvalidTimeout)?;
        match crate::receive(client.tasks().delete(request), timeout).await {
            Ok(_) => Ok(()),
            Err(status) if status.code() == Code::NotFound => Ok(()),
            Err(status) => Err(TaskError::Rpc(status.code())),
        }
    }
}

fn non_zero_pid(pid: u32) -> Result<u32, TaskError> {
    if pid == 0 {
        Err(TaskError::AmbiguousPid)
    } else {
        Ok(pid)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use axum::{
        Router,
        body::{Body, Bytes},
        http::{HeaderMap, Response},
        routing::post,
    };
    use containerd_client::{
        Client,
        services::v1::{
            CreateTaskRequest, CreateTaskResponse, DeleteResponse, DeleteTaskRequest, KillRequest,
            StartRequest, StartResponse, WaitRequest, WaitResponse,
        },
        tonic::{Code, metadata::AsciiMetadataValue},
        types::Mount,
    };
    use prost::Message;
    use tokio::net::UnixListener;

    use super::{Task, TaskError};

    const CREATE: &str = "/containerd.services.tasks.v1.Tasks/Create";
    const START: &str = "/containerd.services.tasks.v1.Tasks/Start";
    const WAIT: &str = "/containerd.services.tasks.v1.Tasks/Wait";
    const DELETE: &str = "/containerd.services.tasks.v1.Tasks/Delete";

    fn response(code: Code, message: impl Message) -> Response<Body> {
        let body = if code == Code::Ok {
            let encoded = message.encode_to_vec();
            let mut frame = vec![0];
            frame.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            frame.extend_from_slice(&encoded);
            frame
        } else {
            Vec::new()
        };
        Response::builder()
            .header("content-type", "application/grpc")
            .header("grpc-status", (code as i32).to_string())
            .body(Body::from(body))
            .unwrap()
    }

    fn assert_scope(headers: &HeaderMap) {
        assert_eq!(headers["containerd-namespace"], "edge");
        assert!(headers.contains_key("grpc-timeout"));
    }

    async fn serve(app: Router, label: &str) -> (Client, PathBuf, tokio::task::JoinHandle<()>) {
        let path =
            std::env::temp_dir().join(format!("nanofaas-task-{label}-{}.sock", std::process::id()));
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (Client::from_path(&path).await.unwrap(), path, server)
    }

    async fn stop(server: tokio::task::JoinHandle<()>, path: PathBuf) {
        server.abort();
        let _ = server.await;
        std::fs::remove_file(path).unwrap();
    }

    fn mount() -> Mount {
        Mount {
            r#type: "overlay".into(),
            source: "overlay".into(),
            options: vec!["lowerdir=/snapshot/lower".into()],
            ..Mount::default()
        }
    }

    #[tokio::test]
    async fn create_start_wait_delete_match_native_task_wire_and_scope() {
        let app = Router::new()
            .route(
                CREATE,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = CreateTaskRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.container_id, "replica-r1");
                    assert_eq!(request.rootfs, [mount()]);
                    assert!(request.stdin.is_empty());
                    assert!(request.stdout.is_empty());
                    assert!(request.stderr.is_empty());
                    assert!(!request.terminal);
                    assert!(request.checkpoint.is_none());
                    assert!(request.options.is_none());
                    assert!(request.runtime_path.is_empty());
                    response(
                        Code::Ok,
                        CreateTaskResponse {
                            pid: 41,
                            container_id: "replica-r1".into(),
                        },
                    )
                }),
            )
            .route(
                START,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = StartRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.container_id, "replica-r1");
                    assert!(request.exec_id.is_empty());
                    response(Code::Ok, StartResponse { pid: 41 })
                }),
            )
            .route(
                WAIT,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = WaitRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.container_id, "replica-r1");
                    assert!(request.exec_id.is_empty());
                    response(
                        Code::Ok,
                        WaitResponse {
                            exit_status: 7,
                            exited_at: None,
                        },
                    )
                }),
            )
            .route(
                DELETE,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = DeleteTaskRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.container_id, "replica-r1");
                    response(Code::Ok, DeleteResponse::default())
                }),
            );
        let (client, path, server) = serve(app, "flow").await;
        let namespace = "edge".parse().unwrap();
        let task = Task::new(&namespace, "replica-r1").unwrap();
        let timeout = Duration::from_secs(2);
        assert_eq!(
            task.create(&client, vec![mount()], timeout).await.unwrap(),
            41
        );
        assert_eq!(task.start(&client, timeout).await.unwrap(), 41);
        assert_eq!(task.wait(&client, timeout).await.unwrap(), 7);
        task.delete_exited(&client, timeout).await.unwrap();
        stop(server, path).await;
    }

    #[tokio::test]
    async fn blank_identity_empty_mounts_and_zero_pid_are_rejected() {
        let namespace: AsciiMetadataValue = "edge".parse().unwrap();
        assert!(matches!(
            Task::new(&" ".parse().unwrap(), "replica-r1"),
            Err(TaskError::InvalidIdentity)
        ));
        assert!(matches!(
            Task::new(&namespace, "  "),
            Err(TaskError::InvalidIdentity)
        ));

        let app = Router::new()
            .route(
                CREATE,
                post(|body: Bytes| async move {
                    let request = CreateTaskRequest::decode(&body[5..]).unwrap();
                    response(
                        Code::Ok,
                        CreateTaskResponse {
                            container_id: "replica-r1".to_owned(),
                            pid: if request.container_id == "replica-r1" {
                                0
                            } else {
                                41
                            },
                        },
                    )
                }),
            )
            .route(
                START,
                post(|| async { response(Code::Ok, StartResponse { pid: 0 }) }),
            )
            .route(DELETE, post(|| async { response(Code::NotFound, ()) }));
        let (client, path, server) = serve(app, "reject").await;
        let task = Task::new(&namespace, "replica-r1").unwrap();
        let timeout = Duration::from_secs(2);
        assert!(matches!(
            task.create(&client, Vec::new(), timeout).await,
            Err(TaskError::InvalidMounts)
        ));
        assert!(matches!(
            task.create(&client, vec![mount()], timeout).await,
            Err(TaskError::AmbiguousPid)
        ));
        let other = Task::new(&namespace, "replica-r2").unwrap();
        assert!(matches!(
            other.create(&client, vec![mount()], timeout).await,
            Err(TaskError::AmbiguousIdentity)
        ));
        assert!(matches!(
            task.start(&client, timeout).await,
            Err(TaskError::AmbiguousPid)
        ));
        task.delete_exited(&client, timeout).await.unwrap();
        stop(server, path).await;
    }

    #[tokio::test]
    async fn rpc_failures_expose_only_the_code_and_do_not_claim_release() {
        let deletes = Arc::new(AtomicUsize::new(0));
        let delete_calls = deletes.clone();
        let app = Router::new()
            .route(CREATE, post(|| async { response(Code::Unavailable, ()) }))
            .route(
                DELETE,
                post(move || {
                    let delete_calls = delete_calls.clone();
                    async move {
                        if delete_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            response(Code::NotFound, ())
                        } else {
                            response(Code::Unavailable, ())
                        }
                    }
                }),
            );
        let (client, path, server) = serve(app, "failure").await;
        let namespace = "edge".parse().unwrap();
        let task = Task::new(&namespace, "replica-r1").unwrap();
        assert!(matches!(
            task.create(&client, vec![mount()], Duration::ZERO).await,
            Err(TaskError::InvalidTimeout)
        ));
        assert!(matches!(
            task.create(&client, vec![mount()], Duration::from_secs(2))
                .await,
            Err(TaskError::Rpc(Code::Unavailable))
        ));
        task.delete_exited(&client, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(matches!(
            task.delete_exited(&client, Duration::from_secs(2)).await,
            Err(TaskError::Rpc(Code::Unavailable))
        ));
        stop(server, path).await;
    }

    #[tokio::test]
    async fn stop_escalates_only_after_the_graceful_wait_expires() {
        use std::sync::Mutex;

        const KILL: &str = "/containerd.services.tasks.v1.Tasks/Kill";
        for (code, expected) in [
            (Code::Ok, &[15, 0][..]),
            (Code::DeadlineExceeded, &[15, 0, 9, 0][..]),
            (Code::NotFound, &[15, 0][..]),
            (Code::Unavailable, &[15, 0][..]),
            (Code::Cancelled, &[15, 0][..]),
        ] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let app = Router::new()
                .route(
                    KILL,
                    post({
                        let calls = calls.clone();
                        move |headers: HeaderMap, body: Bytes| async move {
                            assert_scope(&headers);
                            let request = KillRequest::decode(&body[5..]).unwrap();
                            assert_eq!(request.container_id, "replica-r1");
                            assert!(request.exec_id.is_empty() && request.all);
                            calls.lock().unwrap().push(request.signal);
                            response(Code::Ok, ())
                        }
                    }),
                )
                .route(
                    WAIT,
                    post({
                        let calls = calls.clone();
                        move |headers: HeaderMap| async move {
                            assert_scope(&headers);
                            let mut calls = calls.lock().unwrap();
                            let status = if calls.contains(&9) { Code::Ok } else { code };
                            calls.push(0);
                            response(
                                status,
                                WaitResponse {
                                    exit_status: 42,
                                    exited_at: None,
                                },
                            )
                        }
                    }),
                );
            let (client, path, server) = serve(app, "stop").await;
            let namespace = "edge".parse().unwrap();
            let task = Task::new(&namespace, "replica-r1").unwrap();
            let outcome = task.stop_owned(&client, Duration::from_secs(2)).await;
            match code {
                Code::NotFound => assert_eq!(outcome.unwrap(), None),
                Code::Unavailable | Code::Cancelled => {
                    assert!(matches!(outcome, Err(TaskError::Rpc(actual)) if actual == code));
                }
                _ => assert_eq!(outcome.unwrap(), Some(42)),
            }
            assert_eq!(calls.lock().unwrap().as_slice(), expected);
            stop(server, path).await;
        }
    }
}
