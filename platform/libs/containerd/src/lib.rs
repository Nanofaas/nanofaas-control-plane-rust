//! Native containerd operations exercised on a local Unix socket.

use std::{future::Future, path::Path, time::Duration};

use containerd_client::tonic::{Request, Response, Status, metadata::AsciiMetadataValue};

mod content;
mod image_config;
mod image_transfer;
mod image_user;
mod lease;
mod metadata;
mod network_attachment;
mod oci_spec;
mod owner;
mod snapshot;
mod task;

pub use containerd_client::Client;
pub use containerd_client::services::v1::{Container, container::Runtime};
pub use content::{ContentError, read_image_blob};
pub use image_config::{ImageConfigError, ImageProcess, LoadedImage, load_image};
pub use image_transfer::{TransferError, pull_overlayfs};
pub use image_user::{ImageUser, ImageUserError, resolve_image_user};
#[cfg(target_os = "linux")]
pub use image_user::{
    MountedUserError, release_scratch_mountpoint, resolve_rootfs_user,
    resolve_user_in_overlayfs_mount,
};
pub use lease::{LeaseError, LeaseRecord};
pub use metadata::{ContainerRecord, MetadataError};
pub use network_attachment::first_task_address;
pub use oci_spec::{
    OciProcessOverrides, OciResourceSettings, RuntimeOptions, compose_oci_spec_any,
    stored_resources, with_resources,
};
pub use owner::Owner;
pub use snapshot::{Snapshot, SnapshotError, unpacked_overlayfs_parent};
pub use task::{MemoryUsage, Task, TaskError, TaskObservation, TaskUsage};

const SNAPSHOTTER: &str = "overlayfs";

/// Connects to the daemon and verifies Version within a single local deadline.
pub async fn connect_version(
    socket: &Path,
    namespace: &AsciiMetadataValue,
    timeout: Duration,
) -> Result<(Client, String), Box<Status>> {
    if timeout.is_zero() {
        return Err(Box::new(Status::invalid_argument(
            "invalid startup timeout",
        )));
    }
    // Let the local deadline classify expiry before the wire deadline.
    let probe = request(
        namespace,
        (),
        timeout.saturating_add(Duration::from_secs(1)),
    )
    .ok_or_else(|| Box::new(Status::invalid_argument("invalid startup timeout")))?;
    tokio::time::timeout(timeout, async {
        let client = Client::from_path(socket).await.map_err(|error| {
            Box::new(Status::unavailable(format!(
                "cannot connect to containerd: {error}"
            )))
        })?;
        let version = client.version().version(probe).await.map_err(Box::new)?;
        Ok((client, version.into_inner().version))
    })
    .await
    .map_err(|_| {
        Box::new(Status::deadline_exceeded(
            "containerd startup deadline exceeded",
        ))
    })?
}

fn request<T>(namespace: &AsciiMetadataValue, message: T, timeout: Duration) -> Option<Request<T>> {
    // gRPC encodes timeouts as at most eight digits, with hours as the largest unit.
    if timeout.is_zero() || timeout.as_secs() / 3600 > 99_999_999 {
        return None;
    }
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("containerd-namespace", namespace.clone());
    request.set_timeout(timeout);
    Some(request)
}

async fn receive<T>(
    response: impl Future<Output = Result<Response<T>, Status>>,
    timeout: Duration,
) -> Result<T, Box<Status>> {
    tokio::time::timeout(timeout, response)
        .await
        .map_err(|_| {
            Box::new(Status::deadline_exceeded(
                "local containerd RPC deadline exceeded",
            ))
        })?
        .map(Response::into_inner)
        .map_err(Box::new)
}

fn is_sha256(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

pub use containerd_client::types::{Platform, v1::Status as TaskStatus};

#[path = "../api/mod.rs"]
pub mod api;
