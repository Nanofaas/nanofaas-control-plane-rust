//! Caller-owned containerd container metadata.
//!
//! The calling future persists the identity, serializes lifecycle operations
//! and proves that no task or CNI attachment still uses the container before
//! removal. Containerd owns the metadata; this module keeps no duplicate store,
//! global lock, background worker, automatic cleanup or retry.

use std::{fmt, time::Duration};

use containerd_client::{
    Client,
    services::v1::{
        Container, CreateContainerRequest, DeleteContainerRequest, GetContainerRequest,
        UpdateContainerRequest,
    },
    tonic::{Code, metadata::AsciiMetadataValue},
};
use prost_types::{Any, FieldMask};

use crate::{
    SNAPSHOTTER,
    owner::{Owner, OwnerLabel},
};

/// One uniquely identified replica attempt in a namespace.
pub struct ContainerRecord<'a> {
    namespace: &'a AsciiMetadataValue,
    id: &'a str,
    snapshot_key: &'a str,
    owner: OwnerLabel,
}

#[derive(Debug)]
pub enum MetadataError {
    InvalidIdentity,
    InvalidTimeout,
    Rpc(Code),
    MissingContainer,
    OwnershipMismatch,
}

impl fmt::Display for MetadataError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdentity => out.write_str("invalid containerd container identity"),
            Self::InvalidTimeout => out.write_str("invalid containerd RPC timeout"),
            Self::Rpc(code) => write!(out, "containerd container RPC failed ({code})"),
            Self::MissingContainer => {
                out.write_str("containerd container RPC returned no container")
            }
            Self::OwnershipMismatch => {
                out.write_str("containerd container ownership could not be verified")
            }
        }
    }
}

impl std::error::Error for MetadataError {}

impl<'a> ContainerRecord<'a> {
    pub fn new(
        namespace: &'a AsciiMetadataValue,
        id: &'a str,
        snapshot_key: &'a str,
        owner: Owner<'_>,
    ) -> Result<Self, MetadataError> {
        if !namespace
            .to_str()
            .is_ok_and(|value| !value.trim().is_empty())
            || id.trim().is_empty()
            || snapshot_key.trim().is_empty()
        {
            return Err(MetadataError::InvalidIdentity);
        }
        Ok(Self {
            namespace,
            id,
            snapshot_key,
            owner: owner.label("container"),
        })
    }

    /// The caller composes the OCI spec and runtime. A rejected, timed-out or
    /// ambiguous create is reported as-is and does not authorize cleanup here.
    pub async fn create(
        &self,
        client: &Client,
        mut container: Container,
        timeout: Duration,
    ) -> Result<(), MetadataError> {
        if container.id != self.id
            || container.snapshot_key != self.snapshot_key
            || container.snapshotter != SNAPSHOTTER
        {
            return Err(MetadataError::InvalidIdentity);
        }
        container.labels.extend([self.owner.entry()]);
        let request = crate::request(
            self.namespace,
            CreateContainerRequest {
                container: Some(container),
            },
            timeout,
        )
        .ok_or(MetadataError::InvalidTimeout)?;
        let response = crate::receive(client.containers().create(request), timeout)
            .await
            .map_err(|status| MetadataError::Rpc(status.code()))?;
        let created = response.container.ok_or(MetadataError::MissingContainer)?;
        if !self.matches_identity(&created) {
            return Err(MetadataError::OwnershipMismatch);
        }
        Ok(())
    }

    /// The caller prevents concurrent replacement of the same (namespace, id)
    /// for the duration of this check. containerd offers no atomic
    /// compare-and-delete, so a replacement between Get and Delete cannot be
    /// detected here.
    pub async fn remove_checked(
        &self,
        client: &Client,
        timeout: Duration,
    ) -> Result<(), MetadataError> {
        if self.observe_owned(client, timeout).await?.is_none() {
            return Ok(());
        }
        let request = crate::request(
            self.namespace,
            DeleteContainerRequest {
                id: self.id.to_owned(),
            },
            timeout,
        )
        .ok_or(MetadataError::InvalidTimeout)?;
        match crate::receive(client.containers().delete(request), timeout).await {
            Ok(_) => Ok(()),
            Err(status) if status.code() == Code::NotFound => Ok(()),
            Err(status) => Err(MetadataError::Rpc(status.code())),
        }
    }

    /// Replaces the stored spec, which a later task of this container starts
    /// with. Every other field is left to whoever writes it. The caller has just
    /// observed the owned record.
    pub async fn update_spec(
        &self,
        client: &Client,
        spec: Any,
        timeout: Duration,
    ) -> Result<(), MetadataError> {
        let request = crate::request(
            self.namespace,
            UpdateContainerRequest {
                container: Some(Container {
                    id: self.id.to_owned(),
                    spec: Some(spec),
                    ..Container::default()
                }),
                update_mask: Some(FieldMask {
                    paths: vec!["spec".to_owned()],
                }),
            },
            timeout,
        )
        .ok_or(MetadataError::InvalidTimeout)?;
        crate::receive(client.containers().update(request), timeout)
            .await
            .map(|_| ())
            .map_err(|status| MetadataError::Rpc(status.code()))
    }

    /// Reads the record only if its id, snapshot and owner label still match.
    /// A missing record is distinct from a foreign or malformed one.
    pub async fn observe_owned(
        &self,
        client: &Client,
        timeout: Duration,
    ) -> Result<Option<Container>, MetadataError> {
        let request = crate::request(
            self.namespace,
            GetContainerRequest {
                id: self.id.to_owned(),
            },
            timeout,
        )
        .ok_or(MetadataError::InvalidTimeout)?;
        let container = match crate::receive(client.containers().get(request), timeout).await {
            Ok(response) => response.container.ok_or(MetadataError::MissingContainer)?,
            Err(status) if status.code() == Code::NotFound => return Ok(None),
            Err(status) => return Err(MetadataError::Rpc(status.code())),
        };
        if !self.matches_identity(&container) {
            return Err(MetadataError::OwnershipMismatch);
        }
        Ok(Some(container))
    }

    fn matches_identity(&self, container: &Container) -> bool {
        container.id == self.id
            && container.snapshot_key == self.snapshot_key
            && container.snapshotter == SNAPSHOTTER
            && self.owner.marks(&container.labels)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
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
            Container, CreateContainerRequest, CreateContainerResponse, DeleteContainerRequest,
            GetContainerRequest, GetContainerResponse, UpdateContainerRequest,
            UpdateContainerResponse,
        },
        tonic::{Code, metadata::AsciiMetadataValue},
    };
    use prost::Message;
    use prost_types::Any;
    use tokio::net::UnixListener;

    use super::{ContainerRecord, MetadataError};

    const CREATE: &str = "/containerd.services.containers.v1.Containers/Create";
    const GET: &str = "/containerd.services.containers.v1.Containers/Get";
    const DELETE: &str = "/containerd.services.containers.v1.Containers/Delete";
    const OWNER_LABEL: &str = "org.example.container-owner";
    const OWNED: crate::Owner = crate::Owner {
        label_prefix: "org.example",
        token: [1; 16],
    };
    const OWNER: &str = "01010101010101010101010101010101";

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
            "nanofaas-metadata-{label}-{}.sock",
            std::process::id()
        ));
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (Client::from_path(&path).await.unwrap(), path, server)
    }

    async fn stop(server: tokio::task::JoinHandle<()>, path: PathBuf) {
        server.abort();
        let _ = server.await;
        std::fs::remove_file(path).unwrap();
    }

    fn container(id: &str, owner: &str) -> Container {
        Container {
            id: id.to_owned(),
            snapshotter: "overlayfs".to_owned(),
            snapshot_key: id.to_owned(),
            labels: HashMap::from([(OWNER_LABEL.to_owned(), owner.to_owned())]),
            ..Container::default()
        }
    }

    fn record<'a>(namespace: &'a AsciiMetadataValue, id: &'a str) -> ContainerRecord<'a> {
        ContainerRecord::new(namespace, id, id, OWNED).unwrap()
    }

    #[test]
    fn blank_identity_is_rejected() {
        let namespace: AsciiMetadataValue = "edge".parse().unwrap();
        let blank_namespace: AsciiMetadataValue = " ".parse().unwrap();
        assert!(matches!(
            ContainerRecord::new(&namespace, " ", "key", OWNED),
            Err(MetadataError::InvalidIdentity)
        ));
        assert!(matches!(
            ContainerRecord::new(&namespace, "id", "\t", OWNED),
            Err(MetadataError::InvalidIdentity)
        ));
        assert!(matches!(
            ContainerRecord::new(&blank_namespace, "id", "key", OWNED),
            Err(MetadataError::InvalidIdentity)
        ));
    }

    #[tokio::test]
    async fn create_writes_ownership_then_checked_removal_is_idempotent() {
        let deleted = Arc::new(AtomicBool::new(false));
        let deletes = Arc::new(AtomicUsize::new(0));
        let get_deleted = deleted.clone();
        let delete_deleted = deleted.clone();
        let delete_calls = deletes.clone();
        let app = Router::new()
            .route(
                CREATE,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = CreateContainerRequest::decode(&body[5..]).unwrap();
                    let container = request.container.unwrap();
                    assert_eq!(
                        (
                            container.id.as_str(),
                            container.snapshot_key.as_str(),
                            container.snapshotter.as_str()
                        ),
                        ("replica-r1", "replica-r1", "overlayfs")
                    );
                    assert_eq!(container.labels[OWNER_LABEL], OWNER);
                    response(
                        Code::Ok,
                        CreateContainerResponse {
                            container: Some(container),
                        },
                    )
                }),
            )
            .route(
                GET,
                post(move |headers: HeaderMap, body: Bytes| {
                    let deleted = get_deleted.clone();
                    async move {
                        assert_scope(&headers);
                        let request = GetContainerRequest::decode(&body[5..]).unwrap();
                        assert_eq!(request.id, "replica-r1");
                        if deleted.load(Ordering::SeqCst) {
                            response(Code::NotFound, ())
                        } else {
                            response(
                                Code::Ok,
                                GetContainerResponse {
                                    container: Some(container("replica-r1", OWNER)),
                                },
                            )
                        }
                    }
                }),
            )
            .route(
                DELETE,
                post(move |headers: HeaderMap, body: Bytes| {
                    let deleted = delete_deleted.clone();
                    let calls = delete_calls.clone();
                    async move {
                        assert_scope(&headers);
                        let request = DeleteContainerRequest::decode(&body[5..]).unwrap();
                        assert_eq!(request.id, "replica-r1");
                        calls.fetch_add(1, Ordering::SeqCst);
                        deleted.store(true, Ordering::SeqCst);
                        response(Code::Ok, ())
                    }
                }),
            );
        let (client, path, server) = serve(app, "owned").await;
        let namespace = "edge".parse().unwrap();
        let record = record(&namespace, "replica-r1");
        let timeout = Duration::from_secs(2);
        record
            .create(&client, container("replica-r1", OWNER), timeout)
            .await
            .unwrap();
        record.remove_checked(&client, timeout).await.unwrap();
        record.remove_checked(&client, timeout).await.unwrap();
        assert_eq!(deletes.load(Ordering::SeqCst), 1);
        stop(server, path).await;
    }

    #[tokio::test]
    async fn update_replaces_only_the_stored_spec() {
        const UPDATE: &str = "/containerd.services.containers.v1.Containers/Update";
        let spec = Any {
            type_url: "spec".into(),
            value: b"{}".to_vec(),
        };
        let app = Router::new().route(
            UPDATE,
            post({
                let spec = spec.clone();
                move |headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = UpdateContainerRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.update_mask.unwrap().paths, ["spec"]);
                    let sent = Container {
                        id: "replica-r1".into(),
                        spec: Some(spec),
                        ..Container::default()
                    };
                    assert_eq!(request.container, Some(sent));
                    response(Code::Ok, UpdateContainerResponse::default())
                }
            }),
        );
        let (client, path, server) = serve(app, "update").await;
        let namespace = "edge".parse().unwrap();
        record(&namespace, "replica-r1")
            .update_spec(&client, spec, Duration::from_secs(2))
            .await
            .unwrap();
        stop(server, path).await;
    }

    #[tokio::test]
    async fn foreign_or_missing_metadata_is_never_deleted() {
        let calls = Arc::new(AtomicUsize::new(0));
        let get_calls = calls.clone();
        let app = Router::new()
            .route(
                GET,
                post(move |headers: HeaderMap, body: Bytes| {
                    let calls = get_calls.clone();
                    async move {
                        assert_scope(&headers);
                        let request = GetContainerRequest::decode(&body[5..]).unwrap();
                        assert_eq!(request.id, "replica-r1");
                        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            response(Code::Ok, GetContainerResponse { container: None })
                        } else {
                            response(
                                Code::Ok,
                                GetContainerResponse {
                                    container: Some(container("replica-r1", "other-owner")),
                                },
                            )
                        }
                    }
                }),
            )
            .route(
                DELETE,
                post(|| async {
                    panic!("metadata without the exact ownership token must never be deleted");
                    #[allow(unreachable_code)]
                    response(Code::Ok, ())
                }),
            );
        let (client, path, server) = serve(app, "foreign").await;
        let namespace = "edge".parse().unwrap();
        let record = record(&namespace, "replica-r1");
        let timeout = Duration::from_secs(2);
        assert!(matches!(
            record.remove_checked(&client, timeout).await,
            Err(MetadataError::MissingContainer)
        ));
        assert!(matches!(
            record.remove_checked(&client, timeout).await,
            Err(MetadataError::OwnershipMismatch)
        ));
        stop(server, path).await;
    }

    #[tokio::test]
    async fn malformed_create_response_and_already_exists_do_not_delete() {
        let app = Router::new()
            .route(
                CREATE,
                post(|body: Bytes| async move {
                    let request = CreateContainerRequest::decode(&body[5..]).unwrap();
                    let container = request.container.unwrap();
                    assert_eq!(container.labels[OWNER_LABEL], OWNER);
                    match container.id.as_str() {
                        "malformed" => {
                            response(Code::Ok, CreateContainerResponse { container: None })
                        }
                        "ambiguous" => {
                            let mut response_container = container;
                            response_container.snapshot_key = "other-snapshot".to_owned();
                            response(
                                Code::Ok,
                                CreateContainerResponse {
                                    container: Some(response_container),
                                },
                            )
                        }
                        "exists" => response(Code::AlreadyExists, ()),
                        _ => panic!("unexpected create request"),
                    }
                }),
            )
            .route(
                DELETE,
                post(|| async {
                    panic!("a rejected create must never trigger a compensating delete");
                    #[allow(unreachable_code)]
                    response(Code::Ok, ())
                }),
            );
        let (client, path, server) = serve(app, "rejected").await;
        let namespace = "edge".parse().unwrap();
        let timeout = Duration::from_secs(2);
        let malformed = record(&namespace, "malformed");
        assert!(matches!(
            malformed
                .create(&client, container("malformed", OWNER), timeout)
                .await,
            Err(MetadataError::MissingContainer)
        ));
        let ambiguous = record(&namespace, "ambiguous");
        assert!(matches!(
            ambiguous
                .create(&client, container("ambiguous", OWNER), timeout)
                .await,
            Err(MetadataError::OwnershipMismatch)
        ));
        let exists = record(&namespace, "exists");
        assert!(matches!(
            exists
                .create(&client, container("exists", OWNER), timeout)
                .await,
            Err(MetadataError::Rpc(Code::AlreadyExists))
        ));
        stop(server, path).await;
    }

    #[tokio::test]
    async fn observe_reports_absence_and_rejects_malformed_or_foreign_metadata() {
        let calls = Arc::new(AtomicUsize::new(0));
        let get_calls = calls.clone();
        let app = Router::new().route(
            GET,
            post(move |headers: HeaderMap, body: Bytes| {
                let calls = get_calls.clone();
                async move {
                    assert_scope(&headers);
                    let request = GetContainerRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.id, "replica-r1");
                    match calls.fetch_add(1, Ordering::SeqCst) {
                        0 => response(Code::NotFound, ()),
                        1 => response(Code::Ok, GetContainerResponse { container: None }),
                        2 => response(
                            Code::Ok,
                            GetContainerResponse {
                                container: Some(container("replica-r1", "other-owner")),
                            },
                        ),
                        _ => response(
                            Code::Ok,
                            GetContainerResponse {
                                container: Some(container("replica-r1", OWNER)),
                            },
                        ),
                    }
                }
            }),
        );
        let (client, path, server) = serve(app, "observe").await;
        let namespace = "edge".parse().unwrap();
        let record = record(&namespace, "replica-r1");
        let timeout = Duration::from_secs(2);
        assert!(
            record
                .observe_owned(&client, timeout)
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            record.observe_owned(&client, timeout).await,
            Err(MetadataError::MissingContainer)
        ));
        assert!(matches!(
            record.observe_owned(&client, timeout).await,
            Err(MetadataError::OwnershipMismatch)
        ));
        let observed = record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                observed.id.as_str(),
                observed.snapshot_key.as_str(),
                observed.snapshotter.as_str(),
                observed.labels[OWNER_LABEL].as_str(),
            ),
            ("replica-r1", "replica-r1", "overlayfs", OWNER)
        );
        stop(server, path).await;
    }

    #[tokio::test]
    async fn delete_not_found_is_idempotent() {
        let app = Router::new()
            .route(
                GET,
                post(|| async {
                    response(
                        Code::Ok,
                        GetContainerResponse {
                            container: Some(container("replica-r1", OWNER)),
                        },
                    )
                }),
            )
            .route(DELETE, post(|| async { response(Code::NotFound, ()) }));
        let (client, path, server) = serve(app, "gone").await;
        let namespace = "edge".parse().unwrap();
        let record = record(&namespace, "replica-r1");
        record
            .remove_checked(&client, Duration::from_secs(2))
            .await
            .unwrap();
        stop(server, path).await;
    }
}
