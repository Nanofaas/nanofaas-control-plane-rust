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

use nanofaas_containerd::{
    Client, Container, ContainerRecord, ImageProcess, LeaseError, LeaseRecord, MetadataError,
    MountedUserError, OciProcessOverrides, OciResourceSettings, Owner, Runtime, RuntimeOptions,
    Snapshot, SnapshotError, Task, TaskError, TaskObservation, TaskStatus, compose_oci_spec_any,
    release_scratch_mountpoint, resolve_user_in_overlayfs_mount, stored_resources, with_resources,
};
use nanofaas_execution_runtime::resource_limits::check_held_memory;
use nanofaas_protocol::ResourceSpec;

use crate::containerd_cni_lifecycle::{
    NetworkError, NetworkRequest, attach, recover_address, release,
};
use crate::containerd_resources::{ContainerdResourceError, oci_resource_settings};

const SNAPSHOTTER: &str = "overlayfs";
const RUNTIME_NAME: &str = "io.containerd.runc.v2";

/// Marks the resources of one attempt. A later version must keep the prefix, or
/// it would not recognize the replicas that are already running.
pub fn owner(token: [u8; 16]) -> Owner<'static> {
    Owner {
        label_prefix: "io.nanofaas",
        token,
    }
}

/// Caller-owned identities and inputs for one launch attempt.
pub struct LaunchRequest<'a> {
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
pub struct MayExist {
    pub lease: bool,
    pub snapshot: bool,
    pub container: bool,
    pub task: bool,
}

#[derive(Debug)]
pub struct LaunchError {
    /// Which resources may exist. The caller must observe each one with
    /// the probe's ownership-checked calls before deciding on any removal.
    pub may_exist: MayExist,
    pub detail: LaunchFailure,
}

#[derive(Debug)]
pub enum LaunchFailure {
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
pub async fn launch(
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

    let lease = LeaseRecord::new(&namespace, request.lease_id, owner(request.owner))
        .map_err(|error| LaunchError::new(MayExist::default(), LaunchFailure::Lease(error)))?;
    let snapshot = Snapshot::new(
        request.namespace,
        request.snapshot_id,
        request.snapshot_parent,
        owner(request.owner),
    )
    .map_err(|error| LaunchError::new(MayExist::default(), LaunchFailure::Snapshot(error)))?;
    let record = ContainerRecord::new(
        &namespace,
        request.container_id,
        request.snapshot_id,
        owner(request.owner),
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
pub struct CleanupRequest<'a> {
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
pub enum CleanupFailure {
    InvalidNamespace,
    /// The metadata check failed, including a foreign or malformed record.
    Metadata(MetadataError),
    /// The stored runtime specification cannot be read.
    Spec(io::Error),
    /// The task holds more than the memory limit it should get.
    MemoryHeld(String),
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
            Self::Spec(error) => write!(out, "invalid stored runtime specification ({error})"),
            Self::MemoryHeld(reason) => out.write_str(reason),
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
            Self::Spec(error) => Some(error),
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
pub async fn quiesce_owned_task(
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
        owner(request.owner),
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

/// Change the limits of one attempt without restarting its task. `false` when it
/// has no container. A memory limit below what the task holds is refused, with
/// the rest of the change.
///
/// The task comes first: a value the runtime refuses must not wait in the
/// stored spec for a later start. Without a live task only the spec changes.
pub async fn update_resources(
    client: &Client,
    request: CleanupRequest<'_>,
    resources: OciResourceSettings,
) -> Result<bool, CleanupFailure> {
    let namespace = request
        .namespace
        .parse()
        .map_err(|_| CleanupFailure::InvalidNamespace)?;
    let record = ContainerRecord::new(
        &namespace,
        request.container_id,
        request.snapshot_id,
        owner(request.owner),
    )
    .map_err(CleanupFailure::Metadata)?;
    let task = Task::new(&namespace, request.container_id).map_err(CleanupFailure::Task)?;
    let Some(container) = record
        .observe_owned(client, request.timeout)
        .await
        .map_err(CleanupFailure::Metadata)?
    else {
        return Ok(false);
    };
    let (spec, change) = with_resources(&container.spec.unwrap_or_default(), resources)
        .map_err(CleanupFailure::Spec)?;
    let live = task
        .observe(client, request.timeout)
        .await
        .map_err(CleanupFailure::Task)?
        .is_some_and(|task| task.status != TaskStatus::Stopped);
    if live {
        if let Some(limit) = resources.memory_limit {
            // Not the stored limit: a task may have got one that could not be stored.
            let memory = task
                .memory_usage(client, request.timeout)
                .await
                .map_err(CleanupFailure::Task)?;
            let bytes = |value| i64::try_from(value).unwrap_or(i64::MAX);
            if limit < bytes(memory.limit) {
                check_held_memory(
                    request.container_id,
                    bytes(memory.used),
                    i32::try_from(limit >> 20).unwrap_or(i32::MAX),
                )
                .map_err(CleanupFailure::MemoryHeld)?;
            }
        }
        task.update(client, change, request.timeout)
            .await
            .map_err(CleanupFailure::Task)?;
    }
    record
        .update_spec(client, spec, request.timeout)
        .await
        .map_err(CleanupFailure::Metadata)?;
    Ok(true)
}

/// The resources in the stored spec of one attempt, if it has a container.
pub async fn stored_settings(
    client: &Client,
    request: CleanupRequest<'_>,
) -> Result<Option<OciResourceSettings>, CleanupFailure> {
    let namespace = request
        .namespace
        .parse()
        .map_err(|_| CleanupFailure::InvalidNamespace)?;
    let record = ContainerRecord::new(
        &namespace,
        request.container_id,
        request.snapshot_id,
        owner(request.owner),
    )
    .map_err(CleanupFailure::Metadata)?;
    let container = record
        .observe_owned(client, request.timeout)
        .await
        .map_err(CleanupFailure::Metadata)?;
    Ok(container.map(|container| stored_resources(&container.spec.unwrap_or_default())))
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
pub async fn release_runtime_artifacts(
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
        owner(request.owner),
    )
    .map_err(CleanupFailure::Metadata)?;
    let snapshot = Snapshot::new(
        request.namespace,
        request.snapshot_id,
        snapshot_parent,
        owner(request.owner),
    )
    .map_err(CleanupFailure::Snapshot)?;
    let lease = LeaseRecord::new(&namespace, lease_id, owner(request.owner))
        .map_err(CleanupFailure::Lease)?;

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
pub struct StartedAttempt {
    /// Address selected by CNI for the task interface.
    pub address: IpAddr,
    /// PID reported by containerd when the task started.
    pub pid: u32,
}

#[derive(Debug)]
pub enum AttemptError {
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
pub async fn begin_attempt(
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
pub async fn observe_running_attempt(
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
        owner(request.owner),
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
pub async fn cleanup_attempt(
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

pub fn scratch_path(network: &NetworkRequest<'_>) -> PathBuf {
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
