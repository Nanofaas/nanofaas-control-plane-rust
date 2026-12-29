//! Native containerd Tasks operations for one caller-owned container identity.

use std::{
    fmt,
    time::{Duration, SystemTime},
};

use containerd_client::{
    Client,
    services::v1::{
        CreateTaskRequest, DeleteTaskRequest, GetRequest, KillRequest, MetricsRequest,
        StartRequest, UpdateTaskRequest, WaitRequest,
    },
    tonic::{Code, metadata::AsciiMetadataValue},
    types::{Mount, v1::Status},
};
use prost::Message;
use prost_types::Any;

/// The part of a containerd/cgroups v2 `Metrics` message used here: the message
/// is not in the containerd API the client is generated from.
#[derive(Clone, PartialEq, Message)]
struct CgroupMetrics {
    #[prost(message, optional, tag = "2")]
    cpu: Option<CgroupCpu>,
    #[prost(message, optional, tag = "4")]
    memory: Option<CgroupMemory>,
}

#[derive(Clone, PartialEq, Message)]
struct CgroupCpu {
    #[prost(uint64, tag = "1")]
    usage_usec: u64,
}

#[derive(Clone, PartialEq, Message)]
struct CgroupMemory {
    #[prost(uint64, tag = "13")]
    inactive_file: u64,
    #[prost(uint64, tag = "32")]
    usage: u64,
    #[prost(uint64, tag = "33")]
    usage_limit: u64,
}

/// The memory of a running task, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryUsage {
    /// What it holds, page cache included, which is what the kernel compares
    /// with the limit.
    pub used: u64,
    /// The most it may hold; `u64::MAX` without a limit.
    pub limit: u64,
}

/// What a running task has used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskUsage {
    /// When containerd read it.
    pub measured_at: SystemTime,
    /// CPU time since the task started, which is when it was last zero.
    pub cpu_time: Duration,
    /// The bytes it holds now, page cache included.
    pub memory: u64,
    /// The part of `memory` that is page cache the kernel can drop at once.
    pub inactive_file: u64,
}

/// Read-only view of the container's main task. `status` is reported exactly
/// as containerd returned it; paused states are never relabelled as running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskObservation {
    pub status: Status,
    pub pid: u32,
}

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
    MissingProcess,
    UnknownStatus,
    NoMemoryUsage,
    NoUsage,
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
            Self::MissingProcess => out.write_str("containerd task Get returned no process"),
            Self::UnknownStatus => out.write_str("containerd task reported an unknown status"),
            Self::NoMemoryUsage => out.write_str("containerd reports no memory use for the task"),
            Self::NoUsage => out.write_str("containerd reports no usage for the task"),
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

    /// Read-only observation of the main task. Container ownership is the
    /// caller's prior check, so this never authorizes mutation by name alone.
    /// Absence is `None`; unavailable or ambiguous responses remain distinct
    /// errors for the recovery gate. Actual containerd sets `Process.id` to the
    /// task id and leaves `Process.container_id` empty, so both the task id and
    /// any nonempty container id must match this record.
    pub async fn observe(
        &self,
        client: &Client,
        timeout: Duration,
    ) -> Result<Option<TaskObservation>, TaskError> {
        let request = crate::request(
            self.namespace,
            GetRequest {
                container_id: self.container_id.to_owned(),
                exec_id: String::new(),
            },
            timeout,
        )
        .ok_or(TaskError::InvalidTimeout)?;
        let process = match crate::receive(client.tasks().get(request), timeout).await {
            Ok(response) => response.process.ok_or(TaskError::MissingProcess)?,
            Err(status) if status.code() == Code::NotFound => return Ok(None),
            Err(status) => return Err(TaskError::Rpc(status.code())),
        };
        if process.id != self.container_id
            || (!process.container_id.is_empty() && process.container_id != self.container_id)
        {
            return Err(TaskError::AmbiguousIdentity);
        }
        let status = Status::try_from(process.status).map_err(|_| TaskError::UnknownStatus)?;
        if status == Status::Unknown {
            return Err(TaskError::UnknownStatus);
        }
        if status == Status::Running && process.pid == 0 {
            return Err(TaskError::AmbiguousPid);
        }
        Ok(Some(TaskObservation {
            status,
            pid: process.pid,
        }))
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

    /// Change the limits of a live task in place. `resources` holds only what
    /// changes; the caller has verified the container's identity.
    pub async fn update(
        &self,
        client: &Client,
        resources: Any,
        timeout: Duration,
    ) -> Result<(), TaskError> {
        let request = crate::request(
            self.namespace,
            UpdateTaskRequest {
                container_id: self.container_id.to_owned(),
                resources: Some(resources),
                ..UpdateTaskRequest::default()
            },
            timeout,
        )
        .ok_or(TaskError::InvalidTimeout)?;
        crate::receive(client.tasks().update(request), timeout)
            .await
            .map_err(|status| TaskError::Rpc(status.code()))
    }

    /// The memory the task holds and its limit. A cgroup v1 host does not
    /// report them.
    pub async fn memory_usage(
        &self,
        client: &Client,
        timeout: Duration,
    ) -> Result<MemoryUsage, TaskError> {
        self.metrics(client, timeout)
            .await?
            .filter_map(|(_, metrics)| metrics.memory)
            .map(|memory| MemoryUsage {
                used: memory.usage,
                limit: memory.usage_limit,
            })
            .find(|memory| memory.used > 0 && memory.limit > 0)
            .ok_or(TaskError::NoMemoryUsage)
    }

    /// The CPU time and the memory the task's cgroup has counted. A cgroup v1
    /// host does not report them.
    pub async fn usage(&self, client: &Client, timeout: Duration) -> Result<TaskUsage, TaskError> {
        self.metrics(client, timeout)
            .await?
            .filter_map(|(measured_at, metrics)| {
                let memory = metrics.memory?;
                Some(TaskUsage {
                    measured_at: measured_at?,
                    cpu_time: Duration::from_micros(metrics.cpu?.usage_usec),
                    memory: memory.usage,
                    inactive_file: memory.inactive_file,
                })
            })
            .find(|usage| !usage.cpu_time.is_zero() && usage.memory > 0)
            .ok_or(TaskError::NoUsage)
    }

    async fn metrics(
        &self,
        client: &Client,
        timeout: Duration,
    ) -> Result<impl Iterator<Item = (Option<SystemTime>, CgroupMetrics)>, TaskError> {
        let request = crate::request(
            self.namespace,
            MetricsRequest {
                filters: vec![format!("id==\"{}\"", self.container_id)],
            },
            timeout,
        )
        .ok_or(TaskError::InvalidTimeout)?;
        let response = crate::receive(client.tasks().metrics(request), timeout)
            .await
            .map_err(|status| TaskError::Rpc(status.code()))?;
        // Containerd leaves out a task it cannot measure. The id is checked
        // here too: a use must never belong to another container.
        Ok(response
            .metrics
            .into_iter()
            .filter(|metric| metric.id == self.container_id)
            .filter_map(|metric| {
                let at = metric.timestamp.and_then(|at| at.try_into().ok());
                Some((at, metric.data?))
            })
            .filter(|(_, data)| data.type_url.ends_with("io.containerd.cgroups.v2.Metrics"))
            .filter_map(|(at, data)| {
                Some((at, CgroupMetrics::decode(data.value.as_slice()).ok()?))
            }))
    }

    /// Stop a task whose identity the caller has verified. Containerd delivers
    /// signals to the entire task. The caller retains cleanup ownership until
    /// an exit or task absence is confirmed and handles any ambiguous error.
    pub async fn stop_owned(
        &self,
        client: &Client,
        rpc_timeout: Duration,
        stop_timeout: Duration,
    ) -> Result<Option<u32>, TaskError> {
        if stop_timeout.is_zero() {
            return Err(TaskError::InvalidTimeout);
        }
        const SIGTERM: u32 = 15;
        const SIGKILL: u32 = 9;
        match self.signal_owned(client, SIGTERM, rpc_timeout).await {
            Ok(()) => {}
            Err(TaskError::Rpc(Code::NotFound)) => return Ok(None),
            Err(error) => return Err(error),
        }
        let exit = match self.wait(client, stop_timeout).await {
            Err(TaskError::Rpc(Code::DeadlineExceeded)) => {
                match self.signal_owned(client, SIGKILL, rpc_timeout).await {
                    Ok(()) => self.wait(client, stop_timeout).await,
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
            CreateTaskRequest, CreateTaskResponse, DeleteResponse, DeleteTaskRequest, GetRequest,
            GetResponse, KillRequest, MetricsRequest, MetricsResponse, StartRequest, StartResponse,
            UpdateTaskRequest, WaitRequest, WaitResponse,
        },
        tonic::{Code, metadata::AsciiMetadataValue},
        types::{
            Metric, Mount,
            v1::{Process, Status},
        },
    };
    use prost::Message;
    use prost_types::Any;
    use tokio::net::UnixListener;

    use super::{
        CgroupCpu, CgroupMemory, CgroupMetrics, MemoryUsage, Task, TaskError, TaskObservation,
        TaskUsage,
    };

    const CREATE: &str = "/containerd.services.tasks.v1.Tasks/Create";
    const GET: &str = "/containerd.services.tasks.v1.Tasks/Get";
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
    async fn observe_reports_status_and_pid_without_relabelling_paused_or_absence() {
        let app = Router::new().route(
            GET,
            post(|headers: HeaderMap, body: Bytes| async move {
                assert_scope(&headers);
                let request = GetRequest::decode(&body[5..]).unwrap();
                assert!(request.exec_id.is_empty());
                match request.container_id.as_str() {
                    "running" => response(
                        Code::Ok,
                        GetResponse {
                            process: Some(Process {
                                id: "running".into(),
                                status: Status::Running as i32,
                                pid: 41,
                                ..Process::default()
                            }),
                        },
                    ),
                    "paused" => response(
                        Code::Ok,
                        GetResponse {
                            process: Some(Process {
                                id: "paused".into(),
                                status: Status::Paused as i32,
                                pid: 41,
                                ..Process::default()
                            }),
                        },
                    ),
                    "stopped" => response(
                        Code::Ok,
                        GetResponse {
                            process: Some(Process {
                                id: "stopped".into(),
                                container_id: "stopped".into(),
                                status: Status::Stopped as i32,
                                pid: 0,
                                ..Process::default()
                            }),
                        },
                    ),
                    "missing-task" => response(Code::NotFound, ()),
                    "missing-process" => response(Code::Ok, GetResponse { process: None }),
                    other => panic!("unexpected task {other}"),
                }
            }),
        );
        let (client, path, server) = serve(app, "observe").await;
        let namespace = "edge".parse().unwrap();
        let timeout = Duration::from_secs(2);

        let running = Task::new(&namespace, "running").unwrap();
        assert_eq!(
            running.observe(&client, timeout).await.unwrap(),
            Some(TaskObservation {
                status: Status::Running,
                pid: 41,
            })
        );
        let paused = Task::new(&namespace, "paused").unwrap();
        assert_eq!(
            paused.observe(&client, timeout).await.unwrap(),
            Some(TaskObservation {
                status: Status::Paused,
                pid: 41,
            })
        );
        let stopped = Task::new(&namespace, "stopped").unwrap();
        assert_eq!(
            stopped.observe(&client, timeout).await.unwrap(),
            Some(TaskObservation {
                status: Status::Stopped,
                pid: 0,
            })
        );
        let missing_task = Task::new(&namespace, "missing-task").unwrap();
        assert!(
            missing_task
                .observe(&client, timeout)
                .await
                .unwrap()
                .is_none()
        );
        let missing_process = Task::new(&namespace, "missing-process").unwrap();
        assert!(matches!(
            missing_process.observe(&client, timeout).await,
            Err(TaskError::MissingProcess)
        ));
        stop(server, path).await;
    }

    #[tokio::test]
    async fn observe_rejects_foreign_or_unknown_process_identity_and_status() {
        let app = Router::new().route(
            GET,
            post(|headers: HeaderMap, body: Bytes| async move {
                assert_scope(&headers);
                let request = GetRequest::decode(&body[5..]).unwrap();
                assert!(request.exec_id.is_empty());
                match request.container_id.as_str() {
                    "wrong-id" => response(
                        Code::Ok,
                        GetResponse {
                            process: Some(Process {
                                id: "other".into(),
                                status: Status::Running as i32,
                                pid: 41,
                                ..Process::default()
                            }),
                        },
                    ),
                    "foreign-container" => response(
                        Code::Ok,
                        GetResponse {
                            process: Some(Process {
                                id: "foreign-container".into(),
                                container_id: "other".into(),
                                status: Status::Running as i32,
                                pid: 41,
                                ..Process::default()
                            }),
                        },
                    ),
                    "unknown-status" => response(
                        Code::Ok,
                        GetResponse {
                            process: Some(Process {
                                id: "unknown-status".into(),
                                status: 99,
                                pid: 41,
                                ..Process::default()
                            }),
                        },
                    ),
                    "unset-status" => response(
                        Code::Ok,
                        GetResponse {
                            process: Some(Process {
                                id: "unset-status".into(),
                                status: Status::Unknown as i32,
                                pid: 41,
                                ..Process::default()
                            }),
                        },
                    ),
                    "zero-pid" => response(
                        Code::Ok,
                        GetResponse {
                            process: Some(Process {
                                id: "zero-pid".into(),
                                status: Status::Running as i32,
                                pid: 0,
                                ..Process::default()
                            }),
                        },
                    ),
                    "unavailable" => response(Code::Unavailable, ()),
                    other => panic!("unexpected task {other}"),
                }
            }),
        );
        let (client, path, server) = serve(app, "reject-observe").await;
        let namespace = "edge".parse().unwrap();
        let timeout = Duration::from_secs(2);

        let wrong_id = Task::new(&namespace, "wrong-id").unwrap();
        assert!(matches!(
            wrong_id.observe(&client, timeout).await,
            Err(TaskError::AmbiguousIdentity)
        ));
        let foreign = Task::new(&namespace, "foreign-container").unwrap();
        assert!(matches!(
            foreign.observe(&client, timeout).await,
            Err(TaskError::AmbiguousIdentity)
        ));
        let unknown = Task::new(&namespace, "unknown-status").unwrap();
        assert!(matches!(
            unknown.observe(&client, timeout).await,
            Err(TaskError::UnknownStatus)
        ));
        let unset = Task::new(&namespace, "unset-status").unwrap();
        assert!(matches!(
            unset.observe(&client, timeout).await,
            Err(TaskError::UnknownStatus)
        ));
        let zero_pid = Task::new(&namespace, "zero-pid").unwrap();
        assert!(matches!(
            zero_pid.observe(&client, timeout).await,
            Err(TaskError::AmbiguousPid)
        ));
        let unavailable = Task::new(&namespace, "unavailable").unwrap();
        assert!(matches!(
            unavailable.observe(&client, timeout).await,
            Err(TaskError::Rpc(Code::Unavailable))
        ));
        assert!(matches!(
            wrong_id.observe(&client, Duration::ZERO).await,
            Err(TaskError::InvalidTimeout)
        ));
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
    async fn update_sends_only_the_given_resources_and_reports_a_refusal() {
        const UPDATE: &str = "/containerd.services.tasks.v1.Tasks/Update";
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route(
            UPDATE,
            post({
                let calls = calls.clone();
                move |headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = UpdateTaskRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.container_id, "replica-r1");
                    assert!(request.annotations.is_empty());
                    let resources = request.resources.unwrap();
                    assert_eq!(resources.type_url, "resources");
                    assert_eq!(resources.value, b"{}");
                    let refused = calls.fetch_add(1, Ordering::SeqCst) > 0;
                    response(if refused { Code::Internal } else { Code::Ok }, ())
                }
            }),
        );
        let (client, path, server) = serve(app, "update").await;
        let namespace = "edge".parse().unwrap();
        let task = Task::new(&namespace, "replica-r1").unwrap();
        let resources = || Any {
            type_url: "resources".into(),
            value: b"{}".to_vec(),
        };
        let timeout = Duration::from_secs(2);
        task.update(&client, resources(), timeout).await.unwrap();
        assert!(matches!(
            task.update(&client, resources(), timeout).await,
            Err(TaskError::Rpc(Code::Internal))
        ));
        stop(server, path).await;
    }

    #[tokio::test]
    async fn memory_usage_is_read_only_from_the_cgroup_v2_metrics_of_this_container() {
        const METRICS: &str = "/containerd.services.tasks.v1.Tasks/Metrics";
        const V2: &str = "io.containerd.cgroups.v2.Metrics";
        let metric = |id: &str, type_url: &str, usage: u64, usage_limit: u64| Metric {
            id: id.into(),
            data: Some(Any {
                type_url: type_url.into(),
                value: CgroupMetrics {
                    memory: Some(CgroupMemory {
                        usage,
                        usage_limit,
                        ..CgroupMemory::default()
                    }),
                    ..CgroupMetrics::default()
                }
                .encode_to_vec(),
            }),
            ..Metric::default()
        };
        let other = metric("replica-r10", V2, 1, 2);
        for (metrics, expected) in [
            (
                vec![other.clone(), metric("replica-r1", V2, 40, u64::MAX)],
                Some(MemoryUsage {
                    used: 40,
                    limit: u64::MAX,
                }),
            ),
            (vec![other], None),
            (
                vec![metric(
                    "replica-r1",
                    "io.containerd.cgroups.v1.Metrics",
                    40,
                    64,
                )],
                None,
            ),
            (vec![metric("replica-r1", V2, 0, 64)], None),
            (vec![], None),
        ] {
            let app = Router::new().route(
                METRICS,
                post(move |headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = MetricsRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.filters, [r#"id=="replica-r1""#]);
                    response(Code::Ok, MetricsResponse { metrics })
                }),
            );
            let (client, path, server) = serve(app, "metrics").await;
            let namespace = "edge".parse().unwrap();
            let task = Task::new(&namespace, "replica-r1").unwrap();
            let usage = task.memory_usage(&client, Duration::from_secs(2)).await;
            match expected {
                Some(expected) => assert_eq!(usage.unwrap(), expected),
                None => assert!(matches!(usage, Err(TaskError::NoMemoryUsage))),
            }
            stop(server, path).await;
        }
    }

    #[tokio::test]
    async fn usage_is_what_the_containers_cgroup_has_counted() {
        const METRICS: &str = "/containerd.services.tasks.v1.Tasks/Metrics";
        const V2: &str = "io.containerd.cgroups.v2.Metrics";
        let at = prost_types::Timestamp {
            seconds: 1_798_441_912,
            nanos: 298_000_000,
        };
        let metric = |id: &str, type_url: &str, cpu: Option<u64>, usage, inactive_file| Metric {
            id: id.into(),
            timestamp: Some(at),
            data: Some(Any {
                type_url: type_url.into(),
                value: CgroupMetrics {
                    cpu: cpu.map(|usage_usec| CgroupCpu { usage_usec }),
                    memory: Some(CgroupMemory {
                        inactive_file,
                        usage,
                        usage_limit: u64::MAX,
                    }),
                }
                .encode_to_vec(),
            }),
        };
        let measured = |cpu, memory, inactive_file| TaskUsage {
            measured_at: std::time::UNIX_EPOCH + Duration::from_millis(1_798_441_912_298),
            cpu_time: Duration::from_micros(cpu),
            memory,
            inactive_file,
        };
        let other = metric("replica-r10", V2, Some(1), 2, 3);
        let undated = Metric {
            timestamp: None,
            ..metric("replica-r1", V2, Some(1_000), 4_096, 0)
        };
        for (metrics, expected) in [
            (
                vec![
                    other.clone(),
                    metric("replica-r1", V2, Some(270_801), 120_909_824, 64_839_680),
                ],
                Some(measured(270_801, 120_909_824, 64_839_680)),
            ),
            // Protobuf leaves out a zero, which is what a container that read no file has.
            (
                vec![metric("replica-r1", V2, Some(1_000), 4_096, 0)],
                Some(measured(1_000, 4_096, 0)),
            ),
            (vec![other], None),
            (
                vec![metric(
                    "replica-r1",
                    "io.containerd.cgroups.v1.Metrics",
                    Some(1_000),
                    4_096,
                    0,
                )],
                None,
            ),
            (vec![metric("replica-r1", V2, None, 4_096, 0)], None),
            (vec![metric("replica-r1", V2, Some(0), 4_096, 0)], None),
            (vec![metric("replica-r1", V2, Some(1_000), 0, 0)], None),
            (vec![undated], None),
            (vec![], None),
        ] {
            let app = Router::new().route(
                METRICS,
                post(move |headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = MetricsRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.filters, [r#"id=="replica-r1""#]);
                    response(Code::Ok, MetricsResponse { metrics })
                }),
            );
            let (client, path, server) = serve(app, "usage").await;
            let namespace = "edge".parse().unwrap();
            let task = Task::new(&namespace, "replica-r1").unwrap();
            let usage = task.usage(&client, Duration::from_secs(2)).await;
            match expected {
                Some(expected) => assert_eq!(usage.unwrap(), expected),
                None => assert!(matches!(usage, Err(TaskError::NoUsage))),
            }
            stop(server, path).await;
        }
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
                            assert_eq!(headers["grpc-timeout"], "2000000u");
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
                            // The wire wait gives the local 5 s deadline a 1 s margin.
                            assert_eq!(headers["grpc-timeout"], "6000000u");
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
            assert!(matches!(
                task.stop_owned(&client, Duration::from_secs(2), Duration::ZERO)
                    .await,
                Err(TaskError::InvalidTimeout)
            ));
            assert!(calls.lock().unwrap().is_empty());
            let outcome = task
                .stop_owned(&client, Duration::from_secs(2), Duration::from_secs(5))
                .await;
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
