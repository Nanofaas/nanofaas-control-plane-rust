//! Private lifecycle for one catalog-owned containerd replica attempt.
//!
//! `begin_attempt` is the entry point the catalog coordinator calls after it
//! has durably saved the pending intent. It verifies that the network and
//! launch inputs carry the same daemon namespace, container ID and owner
//! token, attaches the attempt's network through the private CNI lifecycle,
//! pins the exact returned namespace path in the OCI options and launches the
//! task. It returns the CNI-selected address and the task PID. A failure is
//! reported with its stage and typed cause; this path performs no rollback, so
//! the caller can run `cleanup_attempt` against the same persisted attempt.
//!
//! `cleanup_attempt` quiesces the owned task, releases the saved CNI receipt
//! and then removes the owned metadata, snapshot and lease. It stops at the
//! first rejected or uncertain stage and leaves the remaining durable identity
//! in place so the same persisted attempt can retry. The parent chain ID and
//! lease are supplied by the caller's persisted attempt and are not
//! re-resolved from a mutable image reference.
//!
//! The lower-level launch, quiesce and artifact-release steps remain private
//! and ownership-checked. This module never removes or mutates a resource
//! whose identity it has not verified.

use std::{
    fmt, io,
    net::IpAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use nanofaas_containerd_transport_probe::{
    Client, Container, ContainerRecord, ImageProcess, LeaseError, LeaseRecord, MetadataError,
    MountedUserError, OciProcessOverrides, Runtime, RuntimeOptions, Snapshot, SnapshotError, Task,
    TaskError, TaskObservation, TaskStatus, compose_oci_spec_any, release_scratch_mountpoint,
    resolve_user_in_overlayfs_mount,
};
use nanofaas_protocol::ResourceSpec;

use crate::containerd_cni_lifecycle::{
    NetworkError, NetworkRequest, attach, recover_address, release,
};
use crate::containerd_resources::{ContainerdResourceError, oci_resource_settings};

const SNAPSHOTTER: &str = "overlayfs";
const RUNTIME_NAME: &str = "io.containerd.runc.v2";

/// Caller-owned identities and inputs for one launch attempt.
pub(crate) struct LaunchRequest<'a> {
    /// The immutable containerd namespace shared by every owned resource.
    pub namespace: &'a str,
    pub container_id: &'a str,
    /// Random token binding the lease, snapshot and metadata to this attempt.
    pub owner: [u8; 16],
    pub snapshot_id: &'a str,
    pub lease_id: &'a str,
    /// Image reference recorded in the owned container metadata.
    pub image_reference: &'a str,
    /// The image's process configuration, already read from its config blob.
    pub image_process: &'a ImageProcess,
    /// The unpacked overlayfs parent recorded by containerd.
    pub snapshot_parent: &'a str,
    /// Bound applied to each image account file read from the scratch mount.
    pub max_account_bytes: usize,
    /// Function process, namespace and placement settings. Resources are normalized below.
    pub overrides: OciProcessOverrides<'a>,
    pub resources: Option<&'a ResourceSpec>,
    /// runc options supplied by the caller's deployment configuration.
    pub runtime: &'a RuntimeOptions,
    pub timeout: Duration,
}

/// Resources that need observation after a failed launch. This never proves ownership.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct MayExist {
    pub lease: bool,
    pub snapshot: bool,
    pub container: bool,
    pub task: bool,
}

#[derive(Debug)]
pub(crate) struct LaunchError {
    /// Which resources may exist. The caller must observe each one with
    /// the probe's ownership-checked calls before deciding on any removal.
    pub may_exist: MayExist,
    pub detail: LaunchFailure,
}

#[derive(Debug)]
pub(crate) enum LaunchFailure {
    InvalidNamespace,
    Resources(ContainerdResourceError),
    Spec(io::Error),
    Lease(LeaseError),
    Snapshot(SnapshotError),
    User(MountedUserError),
    UserTask(io::Error),
    Metadata(MetadataError),
    TaskCreate(TaskError),
    TaskStart(TaskError),
    /// Start succeeded but reported a process other than the created task.
    StartPidMismatch {
        created: u32,
        started: u32,
    },
}

impl LaunchError {
    fn new(may_exist: MayExist, detail: LaunchFailure) -> Self {
        Self { may_exist, detail }
    }
}

impl fmt::Display for LaunchError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "containerd launch failed: {}", self.detail)
    }
}

impl fmt::Display for LaunchFailure {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNamespace => out.write_str("invalid containerd namespace"),
            Self::Resources(error) => write!(out, "invalid resource request ({error:?})"),
            Self::Spec(error) => write!(out, "invalid OCI runtime specification ({error})"),
            Self::Lease(error) => write!(out, "lease operation failed ({error})"),
            Self::Snapshot(error) => write!(out, "snapshot operation failed ({error})"),
            Self::User(error) => write!(out, "image user resolution failed ({error})"),
            Self::UserTask(error) => {
                write!(out, "image user resolution task failed ({error})")
            }
            Self::Metadata(error) => write!(out, "container metadata operation failed ({error})"),
            Self::TaskCreate(error) => write!(out, "task create failed ({error})"),
            Self::TaskStart(error) => write!(out, "task start failed ({error})"),
            Self::StartPidMismatch { created, started } => write!(
                out,
                "task start reported pid {started} for the task created as pid {created}"
            ),
        }
    }
}

impl std::error::Error for LaunchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.detail {
            LaunchFailure::Spec(error) => Some(error),
            LaunchFailure::Lease(error) => Some(error),
            LaunchFailure::Snapshot(error) => Some(error),
            LaunchFailure::User(error) => Some(error),
            LaunchFailure::UserTask(error) => Some(error),
            LaunchFailure::Metadata(error) => Some(error),
            LaunchFailure::TaskCreate(error) | LaunchFailure::TaskStart(error) => Some(error),
            LaunchFailure::InvalidNamespace
            | LaunchFailure::Resources(_)
            | LaunchFailure::StartPidMismatch { .. } => None,
        }
    }
}

/// Launch one replica through the caller-owned containerd identities.
///
/// RPC order mirrors the native probe: create the lease, prepare the overlayfs
/// snapshot under that lease, resolve the image user from that same prepared
/// rootfs through the caller's scratch mount, create the owned container
/// metadata, create the task from the prepared mounts, then start it. No
/// cleanup happens here.
async fn launch(
    client: &Client,
    request: LaunchRequest<'_>,
    user_mountpoint: &Path,
) -> Result<u32, LaunchError> {
    let namespace = request
        .namespace
        .parse()
        .map_err(|_| LaunchError::new(MayExist::default(), LaunchFailure::InvalidNamespace))?;

    let resources = oci_resource_settings(request.resources)
        .map_err(|error| LaunchError::new(MayExist::default(), LaunchFailure::Resources(error)))?;

    let lease = LeaseRecord::new(&namespace, request.lease_id, request.owner)
        .map_err(|error| LaunchError::new(MayExist::default(), LaunchFailure::Lease(error)))?;
    let snapshot = Snapshot::new(
        request.namespace,
        request.snapshot_id,
        request.snapshot_parent,
        request.owner,
    )
    .map_err(|error| LaunchError::new(MayExist::default(), LaunchFailure::Snapshot(error)))?;
    let record = ContainerRecord::new(
        &namespace,
        request.container_id,
        request.snapshot_id,
        request.owner,
    )
    .map_err(|error| LaunchError::new(MayExist::default(), LaunchFailure::Metadata(error)))?;
    let task = Task::new(&namespace, request.container_id)
        .map_err(|error| LaunchError::new(MayExist::default(), LaunchFailure::TaskCreate(error)))?;

    let mut owned = MayExist::default();
    lease
        .create(client, request.timeout)
        .await
        .map_err(|error| {
            LaunchError::new(
                MayExist {
                    lease: lease_may_exist(&error),
                    ..MayExist::default()
                },
                LaunchFailure::Lease(error),
            )
        })?;
    owned.lease = true;

    let mounts = snapshot
        .prepare(client, request.lease_id, request.timeout)
        .await
        .map_err(|error| {
            LaunchError::new(
                MayExist {
                    snapshot: snapshot_may_exist(&error),
                    ..owned
                },
                LaunchFailure::Snapshot(error),
            )
        })?;
    owned.snapshot = true;

    // Resolve the declared user against the exact prepared mounts handed to
    // the task below. The synchronous mount, lookup and explicit unmount share
    // one blocking task, so dropping this future cannot strand the mount.
    let mountpoint = user_mountpoint.to_path_buf();
    let declared_user = request.image_process.user.clone();
    let account_limit = request.max_account_bytes;
    let (image_user, mounts) = tokio::task::spawn_blocking(move || {
        let user = resolve_user_in_overlayfs_mount(
            &mounts,
            &mountpoint,
            declared_user.as_deref(),
            account_limit,
        )?;
        Ok((user, mounts))
    })
    .await
    .map_err(|error| LaunchError::new(owned, LaunchFailure::UserTask(io::Error::other(error))))?
    .map_err(|error| LaunchError::new(owned, LaunchFailure::User(error)))?;

    let spec = compose_oci_spec_any(
        request.image_process,
        &image_user,
        OciProcessOverrides {
            resources,
            ..request.overrides
        },
    )
    .map_err(|error| LaunchError::new(owned, LaunchFailure::Spec(error)))?;

    let container = Container {
        id: request.container_id.to_owned(),
        image: request.image_reference.to_owned(),
        snapshotter: SNAPSHOTTER.to_owned(),
        snapshot_key: request.snapshot_id.to_owned(),
        spec: Some(spec),
        runtime: Some(Runtime {
            name: RUNTIME_NAME.to_owned(),
            options: Some(request.runtime.to_any()),
        }),
        ..Container::default()
    };
    record
        .create(client, container, request.timeout)
        .await
        .map_err(|error| {
            LaunchError::new(
                MayExist {
                    container: metadata_may_exist(&error),
                    ..owned
                },
                LaunchFailure::Metadata(error),
            )
        })?;
    owned.container = true;

    let pid = task
        .create(client, mounts, request.timeout)
        .await
        .map_err(|error| {
            LaunchError::new(
                MayExist {
                    task: task_create_may_exist(&error),
                    ..owned
                },
                LaunchFailure::TaskCreate(error),
            )
        })?;
    owned.task = true;

    let started = task
        .start(client, request.timeout)
        .await
        .map_err(|error| LaunchError::new(owned, LaunchFailure::TaskStart(error)))?;
    if started != pid {
        return Err(LaunchError::new(
            owned,
            LaunchFailure::StartPidMismatch {
                created: pid,
                started,
            },
        ));
    }

    Ok(started)
}

/// Caller-owned identities for cleaning up one replica attempt.
#[derive(Clone, Copy)]
pub(crate) struct CleanupRequest<'a> {
    /// The immutable containerd namespace shared by every owned resource.
    pub namespace: &'a str,
    pub container_id: &'a str,
    /// The snapshot key recorded in the owned container metadata.
    pub snapshot_id: &'a str,
    /// The same random token used by the launch attempt.
    pub owner: [u8; 16],
    /// Bound for ordinary RPCs, including sending the stop signals.
    pub timeout: Duration,
    /// Wait for task exit after sending each stop signal.
    pub stop_timeout: Duration,
}

#[derive(Debug)]
pub(crate) enum CleanupFailure {
    InvalidNamespace,
    /// The metadata check failed, including a foreign or malformed record.
    Metadata(MetadataError),
    Snapshot(SnapshotError),
    Lease(LeaseError),
    /// No owned metadata exists, but a task still uses this container id.
    /// Its ownership cannot be established, so it is never mutated.
    MetadataAbsentTaskPresent,
    Task(TaskError),
    /// Deletion succeeded but the task remained observable afterwards.
    TaskStillPresent,
    /// The task reported a state this lifecycle cannot handle.
    UnsupportedStatus(TaskStatus),
}

impl fmt::Display for CleanupFailure {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNamespace => out.write_str("invalid containerd namespace"),
            Self::Metadata(error) => write!(out, "container metadata operation failed ({error})"),
            Self::Snapshot(error) => write!(out, "snapshot cleanup failed ({error})"),
            Self::Lease(error) => write!(out, "lease cleanup failed ({error})"),
            Self::MetadataAbsentTaskPresent => {
                out.write_str("container metadata is absent while the task still exists")
            }
            Self::Task(error) => write!(out, "task operation failed ({error})"),
            Self::TaskStillPresent => {
                out.write_str("task deletion was acknowledged but the task is still observable")
            }
            Self::UnsupportedStatus(status) => {
                write!(out, "task state {status:?} is unsupported for this attempt")
            }
        }
    }
}

impl std::error::Error for CleanupFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Metadata(error) => Some(error),
            Self::Snapshot(error) => Some(error),
            Self::Lease(error) => Some(error),
            Self::Task(error) => Some(error),
            _ => None,
        }
    }
}

/// Stop and delete the attempt's task after verifying container ownership.
///
/// The caller serializes lifecycle operations for this attempt. No task
/// mutation is attempted unless `observe_owned` confirms the metadata still
/// carries the exact id, snapshot and owner token; a missing, foreign or
/// ambiguous metadata response fails closed. An absent task is already
/// released and needs no mutation. A created or stopped task is deleted
/// directly; a running task is stopped first. The final observation confirms
/// the task is absent before success. Paused and pausing tasks are rejected
/// as unsupported because the probe has no verified thaw path.
///
/// The metadata, snapshot and lease are deliberately left in place; the
/// caller removes them after network cleanup.
async fn quiesce_owned_task(
    client: &Client,
    request: CleanupRequest<'_>,
) -> Result<(), CleanupFailure> {
    let namespace = request
        .namespace
        .parse()
        .map_err(|_| CleanupFailure::InvalidNamespace)?;
    let record = ContainerRecord::new(
        &namespace,
        request.container_id,
        request.snapshot_id,
        request.owner,
    )
    .map_err(CleanupFailure::Metadata)?;
    let task = Task::new(&namespace, request.container_id).map_err(CleanupFailure::Task)?;

    let Some(observation) = owned_task_status(client, &record, &task, request.timeout).await?
    else {
        return Ok(());
    };

    let delete = match observation.status {
        TaskStatus::Created | TaskStatus::Stopped => true,
        TaskStatus::Running => task
            .stop_owned(client, request.timeout, request.stop_timeout)
            .await
            .map_err(CleanupFailure::Task)?
            .is_some(),
        status => return Err(CleanupFailure::UnsupportedStatus(status)),
    };
    if delete {
        task.delete_exited(client, request.timeout)
            .await
            .map_err(CleanupFailure::Task)?;
    }

    // Success means the task is confirmed absent, not merely that a delete was
    // acknowledged. A contradictory observation is retryable by the caller.
    match task.observe(client, request.timeout).await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(CleanupFailure::TaskStillPresent),
        Err(error) => Err(CleanupFailure::Task(error)),
    }
}

async fn owned_task_status(
    client: &Client,
    record: &ContainerRecord<'_>,
    task: &Task<'_>,
    timeout: Duration,
) -> Result<Option<TaskObservation>, CleanupFailure> {
    let owned = record
        .observe_owned(client, timeout)
        .await
        .map_err(CleanupFailure::Metadata)?
        .is_some();
    let observation = task
        .observe(client, timeout)
        .await
        .map_err(CleanupFailure::Task)?;
    if observation.is_some() && !owned {
        return Err(CleanupFailure::MetadataAbsentTaskPresent);
    }
    Ok(observation)
}

/// Releases the runtime artifacts after the caller has confirmed task absence
/// and released the network. The attempt remains in the caller's catalog
/// until every removal succeeds. Each deletion verifies ownership again.
async fn release_runtime_artifacts(
    client: &Client,
    request: CleanupRequest<'_>,
    snapshot_parent: &str,
    lease_id: &str,
) -> Result<(), CleanupFailure> {
    let namespace = request
        .namespace
        .parse()
        .map_err(|_| CleanupFailure::InvalidNamespace)?;
    let record = ContainerRecord::new(
        &namespace,
        request.container_id,
        request.snapshot_id,
        request.owner,
    )
    .map_err(CleanupFailure::Metadata)?;
    let snapshot = Snapshot::new(
        request.namespace,
        request.snapshot_id,
        snapshot_parent,
        request.owner,
    )
    .map_err(CleanupFailure::Snapshot)?;
    let lease =
        LeaseRecord::new(&namespace, lease_id, request.owner).map_err(CleanupFailure::Lease)?;

    record
        .remove_checked(client, request.timeout)
        .await
        .map_err(CleanupFailure::Metadata)?;
    snapshot
        .remove_checked(client, request.timeout)
        .await
        .map_err(CleanupFailure::Snapshot)?;
    lease
        .release_checked(client, request.timeout)
        .await
        .map_err(CleanupFailure::Lease)
}

/// The observable result of one begun attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StartedAttempt {
    /// Address selected by CNI for the task interface.
    pub(crate) address: IpAddr,
    /// PID reported by containerd when the task started.
    pub(crate) pid: u32,
}

#[derive(Debug)]
pub(crate) enum AttemptError {
    IdentityMismatch,
    InvalidNamespacePath,
    Attach(NetworkError),
    Scratch(io::Error),
    Launch(LaunchError),
    ObserveTask(CleanupFailure),
    ObserveNetwork(NetworkError),
    Quiesce(CleanupFailure),
    ReleaseNetwork(NetworkError),
    ReleaseArtifacts(CleanupFailure),
}

impl fmt::Display for AttemptError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdentityMismatch => out.write_str("the persisted attempt identities disagree"),
            Self::InvalidNamespacePath => {
                out.write_str("the attempt namespace path is not valid UTF-8")
            }
            Self::Attach(error) => write!(out, "containerd network attachment failed ({error})"),
            Self::Scratch(error) => write!(out, "containerd scratch operation failed ({error})"),
            Self::Launch(error) => write!(out, "{error}"),
            Self::ObserveTask(error) => write!(out, "containerd task observation failed ({error})"),
            Self::ObserveNetwork(error) => {
                write!(out, "containerd network observation failed ({error})")
            }
            Self::Quiesce(error) => write!(out, "containerd task quiescence failed ({error})"),
            Self::ReleaseNetwork(error) => {
                write!(out, "containerd network release failed ({error})")
            }
            Self::ReleaseArtifacts(error) => {
                write!(out, "containerd artifact release failed ({error})")
            }
        }
    }
}

impl std::error::Error for AttemptError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Attach(error) | Self::ObserveNetwork(error) | Self::ReleaseNetwork(error) => {
                Some(error)
            }
            Self::Scratch(error) => Some(error),
            Self::Launch(error) => Some(error),
            Self::ObserveTask(error) | Self::Quiesce(error) | Self::ReleaseArtifacts(error) => {
                Some(error)
            }
            Self::IdentityMismatch | Self::InvalidNamespacePath => None,
        }
    }
}

/// Starts one attempt after its intent is durable. A failure leaves the
/// original attempt identity available to the caller for cleanup.
pub(crate) async fn begin_attempt(
    client: &Client,
    network: &NetworkRequest<'_>,
    request: LaunchRequest<'_>,
) -> Result<StartedAttempt, AttemptError> {
    validate_attempt(
        network,
        request.namespace,
        request.container_id,
        request.owner,
    )?;
    if network.namespace_path().to_str().is_none() {
        return Err(AttemptError::InvalidNamespacePath);
    }
    let attached = attach(network).await.map_err(AttemptError::Attach)?;
    let namespace_path = attached
        .namespace_path
        .to_str()
        .ok_or(AttemptError::InvalidNamespacePath)?;
    let scratch = scratch_path(network);
    let reserved = scratch.clone();
    tokio::task::spawn_blocking(move || std::fs::create_dir(reserved))
        .await
        .map_err(io::Error::other)
        .flatten()
        .map_err(AttemptError::Scratch)?;
    let request = LaunchRequest {
        overrides: OciProcessOverrides {
            network_namespace: Some(namespace_path),
            ..request.overrides
        },
        ..request
    };
    let pid = launch(client, request, &scratch)
        .await
        .map_err(AttemptError::Launch)?;
    release_scratch(scratch).await?;
    Ok(StartedAttempt {
        address: attached.address,
        pid,
    })
}

/// Inspect an owned attempt for startup adoption without changing runtime state.
/// A stopped or absent task needs reconciliation. An observation failure or
/// an unverified attachment cannot authorize replacement or dispatch.
pub(crate) async fn observe_running_attempt(
    client: &Client,
    network: &NetworkRequest<'_>,
    request: CleanupRequest<'_>,
) -> Result<Option<StartedAttempt>, AttemptError> {
    validate_attempt(
        network,
        request.namespace,
        request.container_id,
        request.owner,
    )?;
    let namespace = request
        .namespace
        .parse()
        .map_err(|_| AttemptError::ObserveTask(CleanupFailure::InvalidNamespace))?;
    let record = ContainerRecord::new(
        &namespace,
        request.container_id,
        request.snapshot_id,
        request.owner,
    )
    .map_err(|error| AttemptError::ObserveTask(CleanupFailure::Metadata(error)))?;
    let task = Task::new(&namespace, request.container_id)
        .map_err(|error| AttemptError::ObserveTask(CleanupFailure::Task(error)))?;
    let Some(observation) = owned_task_status(client, &record, &task, request.timeout)
        .await
        .map_err(AttemptError::ObserveTask)?
    else {
        return Ok(None);
    };
    match observation.status {
        TaskStatus::Created | TaskStatus::Stopped => Ok(None),
        TaskStatus::Running => {
            let address = recover_address(network)
                .await
                .map_err(AttemptError::ObserveNetwork)?;
            Ok(Some(StartedAttempt {
                address,
                pid: observation.pid,
            }))
        }
        status => Err(AttemptError::ObserveTask(
            CleanupFailure::UnsupportedStatus(status),
        )),
    }
}

/// Retries cleanup against the same durable attempt. Each stage must
/// confirm success before the next stage can remove an ownership record.
pub(crate) async fn cleanup_attempt(
    client: &Client,
    network: &NetworkRequest<'_>,
    cleanup: CleanupRequest<'_>,
    snapshot_parent: &str,
    lease_id: &str,
) -> Result<(), AttemptError> {
    validate_attempt(
        network,
        cleanup.namespace,
        cleanup.container_id,
        cleanup.owner,
    )?;
    quiesce_owned_task(client, cleanup)
        .await
        .map_err(AttemptError::Quiesce)?;
    release(network)
        .await
        .map_err(AttemptError::ReleaseNetwork)?;
    release_scratch(scratch_path(network)).await?;
    release_runtime_artifacts(client, cleanup, snapshot_parent, lease_id)
        .await
        .map_err(AttemptError::ReleaseArtifacts)
}

fn validate_attempt(
    network: &NetworkRequest<'_>,
    namespace: &str,
    container_id: &str,
    owner: [u8; 16],
) -> Result<(), AttemptError> {
    if network.namespace != namespace
        || network.container_id != container_id
        || network.token != owner
    {
        return Err(AttemptError::IdentityMismatch);
    }
    Ok(())
}

fn scratch_path(network: &NetworkRequest<'_>) -> PathBuf {
    network
        .state_directory
        .join(format!("{}.rootfs", network.attempt_key()))
}

async fn release_scratch(path: PathBuf) -> Result<(), AttemptError> {
    tokio::task::spawn_blocking(move || release_scratch_mountpoint(&path))
        .await
        .map_err(io::Error::other)
        .flatten()
        .map_err(AttemptError::Scratch)
}

/// Local validation and timeout errors cannot have reached containerd. Every
/// other lease outcome leaves an owned or foreign lease possibly present.
fn lease_may_exist(error: &LeaseError) -> bool {
    !matches!(
        error,
        LeaseError::InvalidIdentity | LeaseError::InvalidTimeout
    )
}

/// A prepare that was attempted may have created the snapshot even when it
/// reported a transport or response failure.
fn snapshot_may_exist(error: &SnapshotError) -> bool {
    !matches!(
        error,
        SnapshotError::InvalidIdentity
            | SnapshotError::InvalidLease
            | SnapshotError::InvalidTimeout
    )
}

/// Any create that reached the daemon may have persisted the container.
fn metadata_may_exist(error: &MetadataError) -> bool {
    !matches!(
        error,
        MetadataError::InvalidIdentity | MetadataError::InvalidTimeout
    )
}

/// Any create that reached the daemon may have persisted the task.
fn task_create_may_exist(error: &TaskError) -> bool {
    !matches!(
        error,
        TaskError::InvalidIdentity | TaskError::InvalidMounts | TaskError::InvalidTimeout
    )
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires an isolated native containerd and registry fixture"]
async fn product_launch_on_native_daemon() {
    use crate::containerd_cni_attachment::{CniAttachmentError, CniAttachmentStore};
    use crate::containerd_cni_lifecycle::{NetworkError, NetworkRequest, attach, release};
    use crate::containerd_lifecycle::{ContainerdConfig, LifecycleError, cleanup, prepare};
    use crate::containerd_recovery::{
        AttemptIntent, AttemptPhase, RecordError, RecoveryLocation, read_single, store_single,
    };
    use nanofaas_containerd_transport_probe::{
        Platform, connect_version, first_task_address, load_image, pull_overlayfs,
    };
    use std::env;

    let dir = PathBuf::from(env::var_os("NANOFAAS_NATIVE_CONTAINERD_DIR").unwrap());
    let timeout = Duration::from_secs(8);
    let namespace = "nanofaas-test";
    let metadata_namespace = namespace.parse().unwrap();
    let (client, _) = connect_version(&dir.join("containerd.sock"), &metadata_namespace, timeout)
        .await
        .unwrap();
    let image_id = "registry.invalid/nanofaas/probe:task";
    let (architecture, variant) = match env::consts::ARCH {
        "x86_64" => ("amd64", ""),
        "aarch64" => ("arm64", "v8"),
        _ => panic!("provide a registry fixture for this test architecture"),
    };
    let platform = Platform {
        os: "linux".into(),
        architecture: architecture.into(),
        variant: variant.into(),
        ..Platform::default()
    };
    pull_overlayfs(
        &client,
        &metadata_namespace,
        image_id,
        Some(&dir.join("registry-hosts")),
        platform.clone(),
        timeout,
    )
    .await
    .unwrap();
    let image = load_image(&client, namespace, image_id, &platform, 1_048_576, timeout)
        .await
        .unwrap();
    let id = "product-launch-r1";
    let lease_id = "product-launch-lease";
    let plugin_directory = PathBuf::from(
        env::var_os("NANOFAAS_NATIVE_CNI")
            .expect("the control-plane fixture must supply the CNI plugin directory"),
    );
    let state_directory = PathBuf::from(
        env::var_os("NANOFAAS_NATIVE_CNI_STATE")
            .expect("the control-plane fixture must supply a private CNI state directory"),
    );
    let config_directory = PathBuf::from(
        env::var_os("NANOFAAS_NATIVE_CNI_CONFIG")
            .expect("the control-plane fixture must supply the synthetic CNI configuration"),
    );
    let cgroup = env::var("NANOFAAS_NATIVE_CGROUP").ok();

    // The fixture supplies the identity that the coordinator will persist.
    let receipt_directory = dir.join("cni-receipts");
    let request = NetworkRequest {
        namespace,
        container_id: id,
        token: [1; 16],
        state_directory: &state_directory,
        receipt_directory: &receipt_directory,
        plugin_directory: &plugin_directory,
        config_directory: &config_directory,
        network_name: "nanofaas-test",
        interface: "eth0",
        timeout,
        max_conflist_bytes: 4096,
        max_receipt_bytes: 4096,
    };
    let store = CniAttachmentStore::new(&receipt_directory, 4096);
    let runtime = env::var("NANOFAAS_NATIVE_CRUN").unwrap();
    let invalid_image = ImageProcess {
        user: Some("missing-image-account".into()),
        ..ImageProcess::default()
    };
    let runtime_options = RuntimeOptions {
        no_new_keyring: true,
        binary_name: runtime.clone(),
        root: dir.join("crun").to_str().unwrap().into(),
        ..RuntimeOptions::default()
    };
    let launch_request = |owner, image_process| LaunchRequest {
        namespace,
        container_id: id,
        owner,
        snapshot_id: id,
        lease_id,
        image_reference: image_id,
        image_process,
        snapshot_parent: &image.snapshot_parent,
        max_account_bytes: 65_536,
        overrides: OciProcessOverrides {
            cgroups_path: cgroup.as_deref(),
            ..OciProcessOverrides::default()
        },
        resources: None,
        runtime: &runtime_options,
        timeout,
    };
    let cleanup_request = |owner| CleanupRequest {
        namespace,
        container_id: id,
        snapshot_id: id,
        owner,
        timeout,
        stop_timeout: timeout,
    };

    let started = begin_attempt(&client, &request, launch_request([1; 16], &image.process))
        .await
        .expect("the control plane begins one replica attempt");
    assert_eq!(started.address.to_string(), "10.90.10.2");
    assert_ne!(started.pid, 0);
    assert!(request.namespace_path().is_file());

    // A release with an unrelated daemon namespace or container prefix must be
    // rejected before any mutation, leaving this attempt's namespace intact.
    for (foreign_namespace, foreign_container) in
        [("another-daemon", id), (namespace, "unrelated-prefix-r1")]
    {
        let foreign = NetworkRequest {
            namespace: foreign_namespace,
            container_id: foreign_container,
            ..request
        };
        assert!(matches!(
            release(&foreign).await,
            Err(NetworkError::Receipt(CniAttachmentError::IdentityMismatch))
        ));
        assert!(request.namespace_path().is_file());
    }

    let peer = NetworkRequest {
        namespace: "unrelated-daemon",
        container_id: "unrelated-prefix-r1",
        token: [9; 16],
        ..request
    };
    let peer_attachment = attach(&peer).await.unwrap();
    let ipam_directory = dir.join("ipam/nanofaas-test");
    let own_allocation = ipam_directory.join(started.address.to_string());
    let peer_allocation = ipam_directory.join(peer_attachment.address.to_string());
    assert!(own_allocation.exists() && peer_allocation.exists());

    // A launch with a foreign owner cannot create its own lease.
    let foreign = launch(
        &client,
        launch_request([2; 16], &image.process),
        &scratch_path(&request),
    )
    .await
    .unwrap_err();
    assert!(matches!(foreign.detail, LaunchFailure::Lease(_)));
    assert_eq!(
        foreign.may_exist,
        MayExist {
            lease: true,
            ..MayExist::default()
        }
    );
    let record = ContainerRecord::new(&metadata_namespace, id, id, [1; 16]).unwrap();
    assert!(
        record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_some()
    );
    let task = Task::new(&metadata_namespace, id).unwrap();
    // Exit 42 proves the image process also reached the fixture registry
    // through the CNI gateway at 10.90.10.1:5284.
    assert_eq!(task.wait(&client, timeout).await.unwrap(), 42);
    assert_eq!(
        task.observe(&client, timeout)
            .await
            .unwrap()
            .map(|observed| observed.status),
        Some(TaskStatus::Stopped)
    );

    // A foreign token must be refused before any task mutation. The owned task
    // is still present and stopped after the refusal.
    let foreign_quiesce = quiesce_owned_task(&client, cleanup_request([2; 16]))
        .await
        .unwrap_err();
    assert!(matches!(
        foreign_quiesce,
        CleanupFailure::Metadata(MetadataError::OwnershipMismatch)
    ));
    // The cleanup boundary also rejects mismatched persisted identities before
    // any side effect.
    let foreign_cleanup = cleanup_attempt(
        &client,
        &request,
        cleanup_request([2; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .unwrap_err();
    assert!(matches!(foreign_cleanup, AttemptError::IdentityMismatch));
    assert!(
        record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_some()
    );
    assert!(request.namespace_path().is_file());
    assert!(
        store
            .read_owned(&request.attempt_key(), namespace, id)
            .is_ok()
    );
    assert_eq!(
        task.observe(&client, timeout)
            .await
            .unwrap()
            .map(|observed| observed.status),
        Some(TaskStatus::Stopped)
    );
    // A foreign owner cannot remove the runtime artifacts either.
    assert!(matches!(
        release_runtime_artifacts(
            &client,
            cleanup_request([2; 16]),
            &image.snapshot_parent,
            lease_id,
        )
        .await,
        Err(CleanupFailure::Metadata(MetadataError::OwnershipMismatch))
    ));

    // Remove the operator's conflist before cleanup. The durable receipt is
    // the only source for the reverse-order DEL, so the saved original
    // configuration must still release the host-local lease.
    let config_path = config_directory.join("10-nanofaas.conflist");
    let conflist_bytes = std::fs::read(&config_path).unwrap();
    std::fs::remove_file(&config_path).unwrap();
    cleanup_attempt(
        &client,
        &request,
        cleanup_request([1; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .expect("cleanup quiesces the stopped task, releases the receipt and artifacts");
    assert!(
        !own_allocation.exists(),
        "host-local lease was not released"
    );
    assert!(!request.namespace_path().exists());
    assert!(matches!(
        store.read_owned(&request.attempt_key(), namespace, id),
        Err(CniAttachmentError::Missing)
    ));
    assert!(
        record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert!(task.observe(&client, timeout).await.unwrap().is_none());
    assert!(peer_allocation.exists() && peer_attachment.namespace_path.is_file());

    // Repeating cleanup against the same persisted attempt is idempotent.
    cleanup_attempt(
        &client,
        &request,
        cleanup_request([1; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .expect("repeated cleanup also succeeds after the artifacts are gone");
    release(&peer).await.unwrap();
    assert!(!peer_allocation.exists());

    if cgroup.is_some() {
        std::fs::write(&config_path, &conflist_bytes).unwrap();
        let live_request = NetworkRequest {
            token: [4; 16],
            ..request
        };
        let sleep = ["/bin/busybox".into(), "sleep".into(), "60".into()];
        let mut running = launch_request(live_request.token, &image.process);
        running.overrides.command = Some(&sleep);
        let live_started = begin_attempt(&client, &live_request, running)
            .await
            .unwrap();
        let observed = task.observe(&client, timeout).await.unwrap().unwrap();
        assert_eq!(
            (observed.pid, observed.status),
            (live_started.pid, TaskStatus::Running)
        );
        std::fs::remove_file(&config_path).unwrap();
        let expected = cleanup_request(live_request.token);
        assert_eq!(
            observe_running_attempt(&client, &live_request, expected)
                .await
                .unwrap(),
            Some(live_started)
        );
        let foreign = NetworkRequest {
            token: [5; 16],
            ..live_request
        };
        assert!(matches!(
            observe_running_attempt(&client, &foreign, cleanup_request(foreign.token)).await,
            Err(AttemptError::ObserveTask(CleanupFailure::Metadata(
                MetadataError::OwnershipMismatch
            )))
        ));
        let other_directory = dir.join("other-live-network-state");
        let displaced = NetworkRequest {
            state_directory: &other_directory,
            ..live_request
        };
        assert!(matches!(
            observe_running_attempt(&client, &displaced, expected).await,
            Err(AttemptError::ObserveNetwork(
                NetworkError::NamespaceNotMounted
            ))
        ));
        cleanup_attempt(
            &client,
            &live_request,
            cleanup_request(live_request.token),
            &image.snapshot_parent,
            lease_id,
        )
        .await
        .unwrap();
        assert!(task.observe(&client, timeout).await.unwrap().is_none());
        assert!(
            observe_running_attempt(&client, &live_request, expected)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!live_request.namespace_path().exists());
        assert!(matches!(
            store.read_owned(&live_request.attempt_key(), namespace, id),
            Err(CniAttachmentError::Missing)
        ));
        assert!(
            ContainerRecord::new(&metadata_namespace, id, id, live_request.token)
                .unwrap()
                .observe_owned(&client, timeout)
                .await
                .unwrap()
                .is_none()
        );
    }

    // A failed user resolution after the network attachment leaves the lease
    // and snapshot behind. Cleanup releases the network first and then the
    // owned artifacts, and can be retried against the same persisted attempt.
    std::fs::write(&config_path, &conflist_bytes).unwrap();
    let invalid_request = NetworkRequest {
        token: [3; 16],
        ..request
    };
    let invalid = begin_attempt(
        &client,
        &invalid_request,
        launch_request([3; 16], &invalid_image),
    )
    .await
    .unwrap_err();
    match invalid {
        AttemptError::Launch(error) => {
            assert!(matches!(
                error.detail,
                LaunchFailure::User(MountedUserError::Resolve {
                    unmount: Ok(()),
                    ..
                })
            ));
            assert_eq!(
                error.may_exist,
                MayExist {
                    lease: true,
                    snapshot: true,
                    ..MayExist::default()
                }
            );
        }
        other => panic!("unexpected begin failure: {other:?}"),
    }
    let invalid_record = ContainerRecord::new(&metadata_namespace, id, id, [3; 16]).unwrap();
    assert!(
        invalid_record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert!(task.observe(&client, timeout).await.unwrap().is_none());
    assert!(invalid_request.namespace_path().is_file());
    let receipt = store
        .read_owned(&invalid_request.attempt_key(), namespace, id)
        .unwrap();
    let invalid_address = first_task_address(
        receipt
            .add_result
            .as_ref()
            .expect("ADD result is persisted before user resolution"),
        &invalid_request.namespace_path(),
        request.interface,
    )
    .unwrap()
    .unwrap();
    let invalid_allocation = ipam_directory.join(invalid_address.to_string());
    assert!(invalid_allocation.exists());

    // Simulate retry with a scratch mount left behind after account lookup.
    let scratch = scratch_path(&invalid_request);
    let held = dir.join("held-scratch-fixture");
    std::fs::create_dir(&held).unwrap();
    assert!(
        std::process::Command::new("mount")
            .arg("--bind")
            .arg(&held)
            .arg(&scratch)
            .status()
            .unwrap()
            .success()
    );

    std::fs::remove_file(&config_path).unwrap();
    cleanup_attempt(
        &client,
        &invalid_request,
        cleanup_request([3; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .expect("cleanup releases the network and artifacts left by the failed user resolution");
    assert!(!invalid_allocation.exists());
    assert!(!scratch.exists());
    std::fs::remove_dir(held).unwrap();
    assert!(!invalid_request.namespace_path().exists());
    assert!(matches!(
        store.read_owned(&invalid_request.attempt_key(), namespace, id),
        Err(CniAttachmentError::Missing)
    ));
    assert!(
        invalid_record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_none()
    );
    cleanup_attempt(
        &client,
        &invalid_request,
        cleanup_request([3; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .expect("cleanup is retryable after a failed user resolution");

    // Exercise the same native daemon through the coordinator-facing facade.
    let path_text = |path: &std::path::Path| path.to_str().unwrap().to_owned();
    let config = std::sync::Arc::new(ContainerdConfig {
        location: RecoveryLocation {
            socket_path: path_text(&dir.join("containerd.sock")),
            namespace: namespace.to_owned(),
            state_directory: path_text(&state_directory),
            receipt_directory: path_text(&receipt_directory),
        },
        plugin_directory,
        config_directory,
        network_name: "nanofaas-test".to_owned(),
        callback_url: None,
        cpuset: None,
        timeout,
        availability_timeout: None,
        stop_timeout: Duration::from_secs(10),
        cni_plugin_timeout: Duration::from_secs(30),
        readiness_timeout: Duration::from_secs(20),
        readiness_poll_interval: Duration::from_millis(250),
        max_conflist_bytes: 4096,
        max_receipt_bytes: 4096,
        max_account_bytes: 65_536,
        max_blob_bytes: 1_048_576,
        registry_hosts: Some(dir.join("registry-hosts")),
        platform,
        runtime: RuntimeOptions {
            no_new_keyring: true,
            binary_name: runtime,
            root: path_text(&dir.join("crun")),
            ..RuntimeOptions::default()
        },
        cgroups_path: cgroup.clone(),
    });
    std::fs::write(&config_path, &conflist_bytes).unwrap();
    crate::containerd_catalog_intent_tests::verify_pending_catalog(&dir, &config, image_id).await;
    if cgroup.is_some() {
        // Drive each async fixture in its own task. Debug futures otherwise
        // accumulate on the native harness stack as the lifecycle suite grows.
        macro_rules! run_case {
            ($case:path, $image:expr) => {{
                let case_dir = dir.clone();
                let case_config = config.clone();
                tokio::spawn(async move { $case(&case_dir, case_config, $image).await })
                    .await
                    .unwrap();
            }};
        }
        run_case!(
            crate::containerd_catalog_intent_tests::verify_registration,
            image_id
        );
        run_case!(
            crate::containerd_one_shot_tests::verify_missing_one_shot_proof,
            image_id
        );
        if std::env::var_os("NANOFAAS_NATIVE_ONE_SHOT_ROOTFS").is_some_and(|path| !path.is_empty())
        {
            let sdk = "registry.invalid/nanofaas/probe:sdk";
            run_case!(
                crate::containerd_catalog_intent_tests::verify_http_dispatch,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_multi_replica_startup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_sparse_multi_startup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_multi_replica_delete,
                sdk
            );
            run_case!(
                crate::containerd_multi_registration_tests::verify_multi_registration,
                sdk
            );
            run_case!(
                crate::containerd_one_shot_tests::verify_one_shot_admission,
                sdk
            );
            run_case!(
                crate::containerd_one_shot_tests::verify_one_shot_repair,
                sdk
            );
            run_case!(crate::containerd_scaling_tests::verify_scaling, sdk);
            run_case!(
                crate::containerd_catalog_intent_tests::verify_failed_start_cleanup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_published_startup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_replacement_startup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_pending_startup,
                sdk
            );
            run_case!(
                crate::containerd_startup_save_fault_tests::verify_startup_save_faults,
                sdk
            );
        }
    }
    // Run the adapter cleanup fixture outside the larger integration future.
    tokio::spawn(async move {
        let mut config = std::sync::Arc::into_inner(config).unwrap();
        let receipt_count = std::fs::read_dir(&receipt_directory).unwrap().count();
        let prepared = prepare(&config, image_id).await.unwrap();
        let mut objects = std::collections::BTreeMap::new();
        store_single(
            &mut objects,
            AttemptIntent::Cleanup,
            prepared.record(),
            4096,
        )
        .unwrap();
        let persisted = read_single(&objects, 4096).unwrap().unwrap();
        let identity = &persisted.identity;
        let metadata = ContainerRecord::new(
            &metadata_namespace,
            &identity.container_id,
            &identity.snapshot_key,
            identity.token,
        )
        .unwrap();
        let task = Task::new(&metadata_namespace, &identity.container_id).unwrap();
        assert!(
            metadata
                .observe_owned(&client, timeout)
                .await
                .unwrap()
                .is_none()
        );
        assert!(task.observe(&client, timeout).await.unwrap().is_none());
        assert_eq!(
            std::fs::read_dir(&receipt_directory).unwrap().count(),
            receipt_count
        );

        let started = prepared
            .launch(&config, OciProcessOverrides::default(), None)
            .await
            .unwrap();
        assert_eq!(task.wait(&client, timeout).await.unwrap(), 42);
        let allocation = ipam_directory.join(started.address.to_string());
        assert!(allocation.exists());

        assert_eq!(persisted.phase, AttemptPhase::Pending);
        let actual_receipt_directory = std::mem::replace(
            &mut config.location.receipt_directory,
            path_text(&dir.join("unrelated-receipts")),
        );
        assert!(matches!(
            cleanup(&config, &persisted).await,
            Err(LifecycleError::Record(RecordError::LocationMismatch))
        ));
        assert!(allocation.exists());
        config.location.receipt_directory = actual_receipt_directory;
        config.platform = Platform::default();
        std::fs::remove_file(config_path).unwrap();
        cleanup(&config, &persisted).await.unwrap();
        cleanup(&config, &persisted).await.unwrap();
        assert!(!allocation.exists());
        assert!(task.observe(&client, timeout).await.unwrap().is_none());
        assert!(
            metadata
                .observe_owned(&client, timeout)
                .await
                .unwrap()
                .is_none()
        );
    })
    .await
    .unwrap();
}
