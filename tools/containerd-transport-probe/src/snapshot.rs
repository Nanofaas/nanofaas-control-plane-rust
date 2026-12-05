//! An overlayfs snapshot belongs to one uniquely identified replica attempt.

use std::{collections::HashMap, fmt, time::Duration};

use containerd_client::{
    Client,
    services::v1::InfoRequest,
    services::v1::snapshots::{
        Kind, PrepareSnapshotRequest, RemoveSnapshotRequest, StatSnapshotRequest,
    },
    tonic::{Code, Status, metadata::AsciiMetadataValue},
    types::Mount,
};

const SNAPSHOTTER: &str = "overlayfs";
const OWNER_LABEL: &str = "io.nanofaas.snapshot-owner";
const OVERLAYFS_PARENT_LABEL: &str = "containerd.io/gc.ref.snapshot.overlayfs";

/// The lifecycle supplies a unique key and a persisted token for the attempt.
/// It serializes prepare and cleanup and retains this identity on RPC failures.
pub struct Snapshot {
    namespace: AsciiMetadataValue,
    key: String,
    parent: String,
    owner: String,
}

#[derive(Debug)]
pub enum SnapshotError {
    InvalidIdentity,
    InvalidLease,
    InvalidTimeout,
    Rpc(Box<Status>),
    MissingMounts,
    MissingInfo,
    InvalidImageConfig,
    ImageNotUnpacked,
    OwnershipMismatch,
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdentity => out.write_str("invalid overlayfs snapshot identity"),
            Self::InvalidLease => out.write_str("invalid containerd lease identifier"),
            Self::InvalidTimeout => out.write_str("invalid containerd RPC timeout"),
            Self::Rpc(status) => write!(out, "containerd snapshot RPC failed ({})", status.code()),
            Self::MissingMounts => out.write_str("overlayfs prepare returned no mounts"),
            Self::MissingInfo => out.write_str("overlayfs stat returned no snapshot information"),
            Self::InvalidImageConfig => out.write_str("invalid containerd image config metadata"),
            Self::ImageNotUnpacked => {
                out.write_str("image config has no overlayfs snapshot reference")
            }
            Self::OwnershipMismatch => {
                out.write_str("overlayfs snapshot ownership could not be verified")
            }
        }
    }
}

impl std::error::Error for SnapshotError {}

impl Snapshot {
    pub fn new(
        namespace: &str,
        key: &str,
        parent: &str,
        owner: [u8; 16],
    ) -> Result<Self, SnapshotError> {
        if namespace.trim().is_empty() || key.trim().is_empty() || key == parent {
            return Err(SnapshotError::InvalidIdentity);
        }
        Ok(Self {
            namespace: namespace
                .parse()
                .map_err(|_| SnapshotError::InvalidIdentity)?,
            key: key.to_owned(),
            parent: parent.to_owned(),
            owner: format!("{:032x}", u128::from_be_bytes(owner)),
        })
    }

    /// The caller holds a native lease until container metadata refers to the
    /// snapshot. The prepared mount list is the input to Tasks/Create.
    pub async fn prepare(
        &self,
        client: &Client,
        lease: &str,
        timeout: Duration,
    ) -> Result<Vec<Mount>, SnapshotError> {
        let lease = lease
            .parse::<AsciiMetadataValue>()
            .map_err(|_| SnapshotError::InvalidLease)?;
        if lease.is_empty() {
            return Err(SnapshotError::InvalidLease);
        }
        let mut request = crate::request(
            &self.namespace,
            PrepareSnapshotRequest {
                snapshotter: SNAPSHOTTER.to_owned(),
                key: self.key.clone(),
                parent: self.parent.clone(),
                labels: HashMap::from([(OWNER_LABEL.to_owned(), self.owner.clone())]),
            },
            timeout,
        )
        .ok_or(SnapshotError::InvalidTimeout)?;
        request.metadata_mut().insert("containerd-lease", lease);
        let prepared = crate::receive(client.snapshots().prepare(request), timeout)
            .await
            .map_err(SnapshotError::Rpc)?;
        if prepared.mounts.is_empty() {
            return Err(SnapshotError::MissingMounts);
        }
        Ok(prepared.mounts)
    }

    /// Cleanup first proves that the active snapshot still belongs to this
    /// attempt. The caller must stop and remove any task using it before this.
    pub async fn remove_checked(
        &self,
        client: &Client,
        timeout: Duration,
    ) -> Result<(), SnapshotError> {
        let request = crate::request(
            &self.namespace,
            StatSnapshotRequest {
                snapshotter: SNAPSHOTTER.to_owned(),
                key: self.key.clone(),
            },
            timeout,
        )
        .ok_or(SnapshotError::InvalidTimeout)?;
        let mut snapshots = client.snapshots();
        let info = match crate::receive(snapshots.stat(request), timeout).await {
            Ok(response) => response.info.ok_or(SnapshotError::MissingInfo)?,
            Err(error) if error.code() == Code::NotFound => return Ok(()),
            Err(error) => return Err(SnapshotError::Rpc(error)),
        };
        if info.name != self.key
            || info.parent != self.parent
            || info.kind != Kind::Active as i32
            || info.labels.get(OWNER_LABEL) != Some(&self.owner)
        {
            return Err(SnapshotError::OwnershipMismatch);
        }
        let request = crate::request(
            &self.namespace,
            RemoveSnapshotRequest {
                snapshotter: SNAPSHOTTER.to_owned(),
                key: self.key.clone(),
            },
            timeout,
        )
        .ok_or(SnapshotError::InvalidTimeout)?;
        match crate::receive(snapshots.remove(request), timeout).await {
            Ok(()) => Ok(()),
            Err(error) if error.code() == Code::NotFound => Ok(()),
            Err(error) => Err(SnapshotError::Rpc(error)),
        }
    }
}

/// Containerd records the final chain ID on the config blob after unpack.
/// The caller selects the config digest from the platform's image manifest.
pub async fn unpacked_overlayfs_parent(
    client: &Client,
    namespace: &str,
    config_digest: &str,
    timeout: Duration,
) -> Result<String, SnapshotError> {
    if namespace.trim().is_empty() || !is_sha256(config_digest) {
        return Err(SnapshotError::InvalidImageConfig);
    }
    let namespace = namespace
        .parse()
        .map_err(|_| SnapshotError::InvalidImageConfig)?;
    let request = crate::request(
        &namespace,
        InfoRequest {
            digest: config_digest.to_owned(),
        },
        timeout,
    )
    .ok_or(SnapshotError::InvalidTimeout)?;
    let content = crate::receive(client.content().info(request), timeout)
        .await
        .map_err(SnapshotError::Rpc)?;
    let info = content
        .info
        .filter(|info| info.digest == config_digest)
        .ok_or(SnapshotError::InvalidImageConfig)?;
    let parent = info
        .labels
        .get(OVERLAYFS_PARENT_LABEL)
        .ok_or(SnapshotError::ImageNotUnpacked)?;
    if !parent.is_empty() && !is_sha256(parent) {
        return Err(SnapshotError::InvalidImageConfig);
    }
    Ok(parent.clone())
}

fn is_sha256(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, path::PathBuf, time::Duration};

    use axum::{
        Router,
        body::{Body, Bytes},
        http::{HeaderMap, Response},
        routing::post,
    };
    use containerd_client::{
        Client,
        services::v1::snapshots::{
            Info, Kind, PrepareSnapshotRequest, PrepareSnapshotResponse, RemoveSnapshotRequest,
            StatSnapshotRequest, StatSnapshotResponse,
        },
        services::v1::{Info as ContentInfo, InfoRequest, InfoResponse},
        tonic::Code,
        types::Mount,
    };
    use prost::Message;
    use tokio::net::UnixListener;

    use super::{Snapshot, SnapshotError, unpacked_overlayfs_parent};

    const PREPARE: &str = "/containerd.services.snapshots.v1.Snapshots/Prepare";
    const STAT: &str = "/containerd.services.snapshots.v1.Snapshots/Stat";
    const REMOVE: &str = "/containerd.services.snapshots.v1.Snapshots/Remove";
    const CONTENT_INFO: &str = "/containerd.services.content.v1.Content/Info";
    const OWNER_DIGEST: &str = "01010101010101010101010101010101";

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
        let path = std::env::temp_dir().join(format!(
            "nanofaas-snapshot-{label}-{}.sock",
            std::process::id()
        ));
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (Client::from_path(&path).await.unwrap(), path, server)
    }

    fn snapshot() -> Snapshot {
        Snapshot::new("edge", "replica-attempt", "sha256:parent", [1; 16]).unwrap()
    }

    #[tokio::test]
    async fn overlayfs_prepare_returns_mounts_and_cleanup_requires_the_same_owner() {
        let app = Router::new()
            .route(
                PREPARE,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    assert_eq!(headers["containerd-lease"], "attempt-lease");
                    let request = PrepareSnapshotRequest::decode(&body[5..]).unwrap();
                    assert_eq!(
                        (
                            request.snapshotter.as_str(),
                            request.key.as_str(),
                            request.parent.as_str()
                        ),
                        ("overlayfs", "replica-attempt", "sha256:parent")
                    );
                    assert_eq!(request.labels["io.nanofaas.snapshot-owner"], OWNER_DIGEST);
                    response(
                        Code::Ok,
                        PrepareSnapshotResponse {
                            mounts: vec![Mount {
                                r#type: "overlay".into(),
                                source: "overlay".into(),
                                ..Mount::default()
                            }],
                        },
                    )
                }),
            )
            .route(
                STAT,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = StatSnapshotRequest::decode(&body[5..]).unwrap();
                    assert_eq!(
                        (request.snapshotter.as_str(), request.key.as_str()),
                        ("overlayfs", "replica-attempt")
                    );
                    response(
                        Code::Ok,
                        StatSnapshotResponse {
                            info: Some(Info {
                                name: request.key,
                                parent: "sha256:parent".into(),
                                kind: Kind::Active as i32,
                                labels: HashMap::from([(
                                    "io.nanofaas.snapshot-owner".into(),
                                    OWNER_DIGEST.into(),
                                )]),
                                ..Info::default()
                            }),
                        },
                    )
                }),
            )
            .route(
                REMOVE,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = RemoveSnapshotRequest::decode(&body[5..]).unwrap();
                    assert_eq!(
                        (request.snapshotter.as_str(), request.key.as_str()),
                        ("overlayfs", "replica-attempt")
                    );
                    response(Code::Ok, ())
                }),
            );
        let (client, path, server) = serve(app, "owned").await;
        let owner = snapshot();
        assert!(matches!(
            owner.prepare(&client, "", Duration::from_secs(2)).await,
            Err(SnapshotError::InvalidLease)
        ));
        let mounts = owner
            .prepare(&client, "attempt-lease", Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(mounts[0].source, "overlay");
        owner
            .remove_checked(&client, Duration::from_secs(2))
            .await
            .unwrap();
        server.abort();
        let _ = server.await;
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn failed_prepare_and_foreign_snapshot_do_not_authorize_removal() {
        let app = Router::new()
            .route(
                PREPARE,
                post(|| async { response(Code::AlreadyExists, ()) }),
            )
            .route(
                STAT,
                post(|| async {
                    response(
                        Code::Ok,
                        StatSnapshotResponse {
                            info: Some(Info {
                                name: "replica-attempt".into(),
                                parent: "sha256:parent".into(),
                                kind: Kind::Active as i32,
                                labels: HashMap::from([(
                                    "io.nanofaas.snapshot-owner".into(),
                                    "other-owner".into(),
                                )]),
                                ..Info::default()
                            }),
                        },
                    )
                }),
            )
            .route(
                REMOVE,
                post(|| async {
                    panic!("a foreign snapshot must never be removed");
                    #[allow(unreachable_code)]
                    response(Code::Ok, ())
                }),
            );
        let (client, path, server) = serve(app, "foreign").await;
        let owner = snapshot();
        assert!(
            matches!(owner.prepare(&client, "attempt-lease", Duration::from_secs(2)).await,
            Err(SnapshotError::Rpc(status)) if status.code() == Code::AlreadyExists)
        );
        assert!(matches!(
            owner.remove_checked(&client, Duration::from_secs(2)).await,
            Err(SnapshotError::OwnershipMismatch)
        ));
        server.abort();
        let _ = server.await;
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn uses_containerds_platform_config_parent_and_distinguishes_a_missing_reference() {
        let parent = format!("sha256:{}", "d".repeat(64));
        let reported = parent.clone();
        let app = Router::new().route(
            CONTENT_INFO,
            post(move |headers: HeaderMap, body: Bytes| {
                let reported = reported.clone();
                async move {
                    assert_scope(&headers);
                    let request = InfoRequest::decode(&body[5..]).unwrap();
                    let label = match request.digest.as_bytes().last() {
                        Some(b'a') => Some(reported),
                        Some(b'b') => Some(String::new()),
                        Some(b'c') => None,
                        _ => panic!("unexpected image config lookup"),
                    };
                    response(
                        Code::Ok,
                        InfoResponse {
                            info: Some(ContentInfo {
                                digest: request.digest,
                                labels: label
                                    .map(|value| (super::OVERLAYFS_PARENT_LABEL.to_owned(), value))
                                    .into_iter()
                                    .collect(),
                                ..ContentInfo::default()
                            }),
                        },
                    )
                }
            }),
        );
        let (client, path, server) = serve(app, "parent").await;
        let timeout = Duration::from_secs(2);
        let digest = |character: &str| format!("sha256:{}", character.repeat(64));
        assert_eq!(
            unpacked_overlayfs_parent(&client, "edge", &digest("a"), timeout)
                .await
                .unwrap(),
            parent
        );
        assert_eq!(
            unpacked_overlayfs_parent(&client, "edge", &digest("b"), timeout)
                .await
                .unwrap(),
            ""
        );
        assert!(matches!(
            unpacked_overlayfs_parent(&client, "edge", &digest("c"), timeout).await,
            Err(SnapshotError::ImageNotUnpacked)
        ));
        server.abort();
        let _ = server.await;
        std::fs::remove_file(path).unwrap();
    }
}
