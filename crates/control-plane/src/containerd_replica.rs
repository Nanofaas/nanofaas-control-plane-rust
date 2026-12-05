//! Private launch of one already-attached containerd replica.
//!
//! The caller owns the immutable namespace, the attempt identity, the random
//! owner token, the timeout and lifecycle serialization. The launch path
//! performs exactly one attempt through the probe library's existing lease,
//! snapshot, metadata and task operations. The quiesce path releases the
//! attempt's task only after verifying the same ownership. This module never
//! removes or mutates a resource whose identity it has not verified, and it
//! reports the owned resources that may exist after a failure so the caller
//! can observe them with the probe's ownership-checked calls.
//!
//! The caller supplies the image process, its unpacked snapshot parent, an
//! owned scratch mountpoint in its private directory and an existing CNI
//! network namespace. The launch mounts the prepared overlayfs snapshot at
//! that scratch mountpoint, resolves the image accounts from the same rootfs,
//! explicitly unmounts, and composes the OCI spec from those credentials.
//! Configuring CNI or DNS stays outside this increment.
//!
//! The separate quiesce step releases only the task of an attempt whose
//! container metadata still carries the caller's owner token. It leaves the
//! metadata, snapshot and lease for the caller to remove after network
//! cleanup.

use std::{fmt, io, path::Path, time::Duration};

use nanofaas_containerd_transport_probe::{
    Client, Container, ContainerRecord, ImageProcess, LeaseError, LeaseRecord, MetadataError,
    MountedUserError, OciProcessOverrides, Runtime, RuntimeOptions, Snapshot, SnapshotError, Task,
    TaskError, TaskStatus, compose_oci_spec_any, resolve_user_in_overlayfs_mount,
};
use nanofaas_protocol::ResourceSpec;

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
    /// An owned, unique scratch mountpoint in the caller's private directory.
    /// The launch mounts the prepared snapshot here only to read its accounts.
    pub user_mountpoint: &'a Path,
    /// Bound applied to each image account file read from the scratch mount.
    pub max_account_bytes: usize,
    /// Function process, namespace and placement settings. Resources are normalized below.
    pub overrides: OciProcessOverrides<'a>,
    pub resources: Option<&'a ResourceSpec>,
    /// runc options supplied by the caller's deployment configuration.
    pub runtime: RuntimeOptions,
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
pub(crate) async fn launch(
    client: &Client,
    request: LaunchRequest<'_>,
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
    let mountpoint = request.user_mountpoint.to_path_buf();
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
pub(crate) struct CleanupRequest<'a> {
    /// The immutable containerd namespace shared by every owned resource.
    pub namespace: &'a str,
    pub container_id: &'a str,
    /// The snapshot key recorded in the owned container metadata.
    pub snapshot_id: &'a str,
    /// The same random token used by the launch attempt.
    pub owner: [u8; 16],
    /// Bound applied to every observation and mutation RPC.
    pub timeout: Duration,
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
    /// The task reported a state this bounded step cannot quiesce.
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
                write!(
                    out,
                    "task state {status:?} is not handled by this cleanup step"
                )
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
pub(crate) async fn quiesce_owned_task(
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

    let owned = record
        .observe_owned(client, request.timeout)
        .await
        .map_err(CleanupFailure::Metadata)?
        .is_some();
    let Some(observation) = task
        .observe(client, request.timeout)
        .await
        .map_err(CleanupFailure::Task)?
    else {
        return Ok(());
    };
    if !owned {
        return Err(CleanupFailure::MetadataAbsentTaskPresent);
    }

    let delete = match observation.status {
        TaskStatus::Created | TaskStatus::Stopped => true,
        TaskStatus::Running => task
            .stop_owned(client, request.timeout)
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

/// Releases the runtime artifacts after the caller has confirmed task absence
/// and released the network. The attempt remains in the caller's catalog
/// until every removal succeeds. Each deletion verifies ownership again.
pub(crate) async fn release_runtime_artifacts(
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
    use nanofaas_containerd_transport_probe::{Platform, load_image, pull_overlayfs};
    use std::{env, path::PathBuf};

    let dir = PathBuf::from(env::var_os("NANOFAAS_NATIVE_CONTAINERD_DIR").unwrap());
    let timeout = Duration::from_secs(8);
    let namespace = "nanofaas-test";
    let metadata_namespace = namespace.parse().unwrap();
    let client = Client::from_path(dir.join("containerd.sock"))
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

    // The control plane owns the attachment: create the namespace and run ADD
    // through the product lifecycle, then launch the task from that exact path.
    let request = NetworkRequest {
        namespace,
        container_id: id,
        token: [1; 16],
        state_directory: &state_directory,
        plugin_directory: &plugin_directory,
        config_directory: &config_directory,
        network_name: "nanofaas-test",
        interface: "eth0",
        timeout,
        max_conflist_bytes: 4096,
        max_receipt_bytes: 4096,
    };
    let attached = attach(&request)
        .await
        .expect("the control plane attaches the task network through Rust");
    assert_eq!(attached.address.to_string(), "10.90.10.2");
    assert_eq!(attached.namespace_path, request.namespace_path());
    assert!(attached.namespace_path.is_file());
    let network = attached.namespace_path.to_str().unwrap().to_owned();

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
        assert!(attached.namespace_path.is_file());
    }

    let peer = NetworkRequest {
        namespace: "unrelated-daemon",
        container_id: "unrelated-prefix-r1",
        token: [9; 16],
        ..request
    };
    let peer_attachment = attach(&peer).await.unwrap();
    let ipam_directory = dir.join("ipam/nanofaas-test");
    let own_allocation = ipam_directory.join(attached.address.to_string());
    let peer_allocation = ipam_directory.join(peer_attachment.address.to_string());
    assert!(own_allocation.exists() && peer_allocation.exists());
    let store = CniAttachmentStore::new(&state_directory, 4096);

    let quiesce_request = |owner| CleanupRequest {
        namespace,
        container_id: id,
        snapshot_id: id,
        owner,
        timeout,
    };
    let runtime = env::var("NANOFAAS_NATIVE_CRUN").unwrap();
    // Each attempt owns a private scratch mountpoint. The launch reads the
    // fixture accounts from the same prepared snapshot it hands to the task.
    let scratch = |owner: [u8; 16]| dir.join(format!("product-launch-rootfs-{}", owner[0]));
    let owned_scratch = scratch([1; 16]);
    let foreign_scratch = scratch([2; 16]);
    std::fs::create_dir(&owned_scratch).unwrap();
    std::fs::create_dir(&foreign_scratch).unwrap();
    let invalid_scratch = scratch([3; 16]);
    let live_scratch = scratch([4; 16]);
    std::fs::create_dir(&invalid_scratch).unwrap();
    let invalid_image = ImageProcess {
        user: Some("missing-image-account".into()),
        ..ImageProcess::default()
    };
    let launch_request = |owner, user_mountpoint, image_process| LaunchRequest {
        namespace,
        container_id: id,
        owner,
        snapshot_id: id,
        lease_id,
        image_reference: image_id,
        image_process,
        snapshot_parent: &image.snapshot_parent,
        user_mountpoint,
        max_account_bytes: 65_536,
        overrides: OciProcessOverrides {
            network_namespace: Some(network.as_str()),
            cgroups_path: cgroup.as_deref(),
            ..OciProcessOverrides::default()
        },
        resources: None,
        runtime: RuntimeOptions {
            no_new_keyring: true,
            binary_name: runtime.clone(),
            root: dir.join("crun").to_str().unwrap().into(),
            ..RuntimeOptions::default()
        },
        timeout,
    };
    let launched = launch(
        &client,
        launch_request([1; 16], &owned_scratch, &image.process),
    )
    .await
    .unwrap();
    assert_ne!(launched, 0);
    let foreign = launch(
        &client,
        launch_request([2; 16], &foreign_scratch, &image.process),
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
    // A foreign token must be refused before any task mutation. The owned task
    // is still present and stopped after the refusal.
    let foreign_quiesce = quiesce_owned_task(&client, quiesce_request([2; 16]))
        .await
        .unwrap_err();
    assert!(matches!(
        foreign_quiesce,
        CleanupFailure::Metadata(MetadataError::OwnershipMismatch)
    ));
    assert_eq!(
        task.observe(&client, timeout)
            .await
            .unwrap()
            .map(|observed| observed.status),
        Some(TaskStatus::Stopped)
    );
    quiesce_owned_task(&client, quiesce_request([1; 16]))
        .await
        .unwrap();
    assert!(task.observe(&client, timeout).await.unwrap().is_none());
    // Quiescing releases only the task; metadata removal stays with the caller.
    assert!(
        record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_some()
    );

    // Remove the operator's conflist before release. The durable receipt is
    // the only source for the reverse-order DEL, so the saved original
    // configuration must still release the host-local lease.
    let config_path = config_directory.join("10-nanofaas.conflist");
    let conflist_bytes = std::fs::read(&config_path).unwrap();
    std::fs::remove_file(&config_path).unwrap();
    release(&request)
        .await
        .expect("release uses the receipt's original conflist after the operator file is gone");
    assert!(
        !own_allocation.exists(),
        "host-local lease was not released"
    );
    assert!(!attached.namespace_path.exists());
    assert!(matches!(
        store.read_owned(&request.attempt_key(), namespace, id),
        Err(CniAttachmentError::Missing)
    ));
    assert!(peer_allocation.exists() && peer_attachment.namespace_path.is_file());
    release(&peer).await.unwrap();
    assert!(!peer_allocation.exists());

    let release_artifacts = |owner| {
        release_runtime_artifacts(
            &client,
            quiesce_request(owner),
            &image.snapshot_parent,
            lease_id,
        )
    };
    assert!(matches!(
        release_artifacts([2; 16]).await,
        Err(CleanupFailure::Metadata(MetadataError::OwnershipMismatch))
    ));
    // Metadata, snapshot and lease are released in that order after the
    // network is gone.
    release_artifacts([1; 16]).await.unwrap();
    assert!(
        record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_none()
    );
    if cgroup.is_some() {
        std::fs::write(&config_path, &conflist_bytes).unwrap();
        let live_request = NetworkRequest {
            token: [4; 16],
            ..request
        };
        let reattached = attach(&live_request).await.unwrap();
        std::fs::create_dir(&live_scratch).unwrap();
        let sleep = ["/bin/busybox".into(), "sleep".into(), "60".into()];
        let mut running = launch_request(live_request.token, &live_scratch, &image.process);
        running.overrides.command = Some(&sleep);
        running.overrides.network_namespace = Some(reattached.namespace_path.to_str().unwrap());
        let pid = launch(&client, running).await.unwrap();
        let observed = task.observe(&client, timeout).await.unwrap().unwrap();
        assert_eq!((observed.pid, observed.status), (pid, TaskStatus::Running));
        quiesce_owned_task(&client, quiesce_request(live_request.token))
            .await
            .unwrap();
        assert!(task.observe(&client, timeout).await.unwrap().is_none());
        std::fs::remove_file(&config_path).unwrap();
        release(&live_request).await.unwrap();
        release_artifacts(live_request.token).await.unwrap();
        std::fs::remove_dir(&live_scratch).unwrap();
    }
    quiesce_owned_task(&client, quiesce_request([1; 16]))
        .await
        .expect("repeated cleanup also succeeds after metadata removal");
    release(&request)
        .await
        .expect("repeated network release is idempotent");
    release_artifacts([1; 16]).await.unwrap();
    let mut invalid_request = launch_request([3; 16], &invalid_scratch, &invalid_image);
    invalid_request.overrides.network_namespace = None;
    let invalid = launch(&client, invalid_request).await.unwrap_err();
    assert!(matches!(
        invalid.detail,
        LaunchFailure::User(MountedUserError::Resolve {
            unmount: Ok(()),
            ..
        })
    ));
    assert_eq!(
        invalid.may_exist,
        MayExist {
            lease: true,
            snapshot: true,
            ..MayExist::default()
        }
    );
    let invalid_record = ContainerRecord::new(&metadata_namespace, id, id, [3; 16]).unwrap();
    assert!(
        invalid_record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert!(task.observe(&client, timeout).await.unwrap().is_none());
    std::fs::remove_dir(&invalid_scratch).unwrap();
    release_artifacts([3; 16]).await.unwrap();
    std::fs::remove_dir(&owned_scratch).unwrap();
    std::fs::remove_dir(&foreign_scratch).unwrap();
}
