//! Caller-owned containerd leases for one replica attempt.
//!
//! The caller persists the lease id and owner token, serializes every lease
//! operation for a given namespace/id and hands the lease id to
//! [`Snapshot::prepare`](crate::Snapshot::prepare). In the successful path the
//! lease survives until the daemon has acknowledged owned container metadata
//! that references the snapshot. On failure the caller retains ownership and
//! decides whether to retry.
//!
//! containerd exposes no atomic List+Delete ownership guard. Callers must
//! serialize same-identity writes: a replacement between the check and the
//! delete cannot be detected here. This module keeps no duplicate store,
//! lock, worker, implicit release, Drop side effect or retry loop.

use std::{collections::HashMap, fmt, time::Duration};

use containerd_client::{
    Client,
    services::v1::{CreateRequest, DeleteRequest, ListRequest},
    tonic::{Code, metadata::AsciiMetadataValue},
};

const OWNER_LABEL: &str = "io.nanofaas.lease-owner";

/// One uniquely identified lease in a namespace.
pub struct LeaseRecord<'a> {
    namespace: &'a AsciiMetadataValue,
    id: &'a str,
    owner: String,
}

#[derive(Debug)]
pub enum LeaseError {
    InvalidIdentity,
    InvalidTimeout,
    MissingLease,
    InconsistentResponse,
    OwnershipMismatch,
    Rpc(Code),
}

impl fmt::Display for LeaseError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdentity => out.write_str("invalid containerd lease identity"),
            Self::InvalidTimeout => out.write_str("invalid containerd RPC timeout"),
            Self::MissingLease => out.write_str("containerd lease RPC returned no lease"),
            Self::InconsistentResponse => {
                out.write_str("containerd lease RPC returned an inconsistent response")
            }
            Self::OwnershipMismatch => {
                out.write_str("containerd lease ownership could not be verified")
            }
            Self::Rpc(code) => write!(out, "containerd lease RPC failed ({code})"),
        }
    }
}

impl std::error::Error for LeaseError {}

impl<'a> LeaseRecord<'a> {
    pub fn new(
        namespace: &'a AsciiMetadataValue,
        id: &'a str,
        owner: [u8; 16],
    ) -> Result<Self, LeaseError> {
        if !namespace
            .to_str()
            .is_ok_and(|value| !value.trim().is_empty())
            || !valid_lease_id(id)
        {
            return Err(LeaseError::InvalidIdentity);
        }
        Ok(Self {
            namespace,
            id,
            owner: format!("{:032x}", u128::from_be_bytes(owner)),
        })
    }

    /// Create the lease with the caller's ownership token. containerd does not
    /// expire leases automatically in this increment. A rejected, timed-out or
    /// ambiguous create leaves ownership with the caller; no delete is issued.
    pub async fn create(&self, client: &Client, timeout: Duration) -> Result<(), LeaseError> {
        let request = crate::request(
            self.namespace,
            CreateRequest {
                id: self.id.to_owned(),
                labels: HashMap::from([(OWNER_LABEL.to_owned(), self.owner.clone())]),
            },
            timeout,
        )
        .ok_or(LeaseError::InvalidTimeout)?;
        let response = crate::receive(client.leases().create(request), timeout)
            .await
            .map_err(|status| LeaseError::Rpc(status.code()))?;
        let lease = response.lease.ok_or(LeaseError::MissingLease)?;
        if lease.id != self.id {
            return Err(LeaseError::InconsistentResponse);
        }
        if lease.labels.get(OWNER_LABEL).map(String::as_str) != Some(self.owner.as_str()) {
            return Err(LeaseError::OwnershipMismatch);
        }
        Ok(())
    }

    /// Release only a lease that still carries this attempt's owner token.
    ///
    /// The caller must serialize same-identity writes: containerd cannot make
    /// the List check and Delete atomic. An absent lease and a Delete
    /// NotFound are idempotent successes; every other failure keeps ownership
    /// with the caller for a later retry.
    pub async fn release_checked(
        &self,
        client: &Client,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        let request = crate::request(
            self.namespace,
            ListRequest {
                filters: vec![format!("id=={}", self.id)],
            },
            timeout,
        )
        .ok_or(LeaseError::InvalidTimeout)?;
        let response = crate::receive(client.leases().list(request), timeout)
            .await
            .map_err(|status| LeaseError::Rpc(status.code()))?;
        let lease = match response.leases.as_slice() {
            [] => return Ok(()),
            [lease] if lease.id == self.id => lease,
            _ => return Err(LeaseError::InconsistentResponse),
        };
        if lease.labels.get(OWNER_LABEL).map(String::as_str) != Some(self.owner.as_str()) {
            return Err(LeaseError::OwnershipMismatch);
        }
        let request = crate::request(
            self.namespace,
            DeleteRequest {
                id: self.id.to_owned(),
                sync: true,
            },
            timeout,
        )
        .ok_or(LeaseError::InvalidTimeout)?;
        match crate::receive(client.leases().delete(request), timeout).await {
            Ok(()) => Ok(()),
            Err(status) if status.code() == Code::NotFound => Ok(()),
            Err(status) => Err(LeaseError::Rpc(status.code())),
        }
    }
}

/// NanoFaaS uses lease IDs made of ASCII alphanumerics, `.`, `_` and `-`.
/// Those IDs fit the unquoted `id==<id>` filter without escaping.
fn valid_lease_id(id: &str) -> bool {
    let mut bytes = id.bytes();
    bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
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
            CreateRequest, CreateResponse, DeleteRequest, Lease, ListRequest, ListResponse,
        },
        tonic::{Code, metadata::AsciiMetadataValue},
    };
    use prost::Message;
    use tokio::net::UnixListener;

    use super::{LeaseError, LeaseRecord, OWNER_LABEL};

    const CREATE: &str = "/containerd.services.leases.v1.Leases/Create";
    const LIST: &str = "/containerd.services.leases.v1.Leases/List";
    const DELETE: &str = "/containerd.services.leases.v1.Leases/Delete";
    const OWNER: &str = "01010101010101010101010101010101";
    const ID: &str = "nanofaas-task-test-lease";
    const FILTER: &str = "id==nanofaas-task-test-lease";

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
            "nanofaas-lease-{label}-{}.sock",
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

    fn lease(id: &str, owner: &str) -> Lease {
        Lease {
            id: id.to_owned(),
            labels: std::collections::HashMap::from([(OWNER_LABEL.to_owned(), owner.to_owned())]),
            ..Lease::default()
        }
    }

    fn record<'a>(namespace: &'a AsciiMetadataValue, id: &'a str) -> LeaseRecord<'a> {
        LeaseRecord::new(namespace, id, [1; 16]).unwrap()
    }

    #[test]
    fn blank_and_filter_unsafe_identities_are_rejected() {
        let namespace: AsciiMetadataValue = "edge".parse().unwrap();
        let blank: AsciiMetadataValue = " ".parse().unwrap();
        assert!(matches!(
            LeaseRecord::new(&blank, ID, [1; 16]),
            Err(LeaseError::InvalidIdentity)
        ));
        for id in [
            "", " ", " leading", "a b", "a=b", "a~b", "a\"b", "a\\b", ".a", "-a", "a/b", "é",
        ] {
            assert!(
                matches!(
                    LeaseRecord::new(&namespace, id, [1; 16]),
                    Err(LeaseError::InvalidIdentity)
                ),
                "{id:?} must be rejected"
            );
        }
        LeaseRecord::new(&namespace, ID, [1; 16]).unwrap();
    }

    #[tokio::test]
    async fn create_writes_the_owner_label_and_verifies_the_echo() {
        let app = Router::new()
            .route(
                CREATE,
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_scope(&headers);
                    let request = CreateRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.labels[OWNER_LABEL], OWNER);
                    let echoed = match request.id.as_str() {
                        ID => Some(lease(ID, OWNER)),
                        "missing" => None,
                        "ambiguous" => Some(lease("other-lease", OWNER)),
                        "foreign" => Some(lease("foreign", "other-owner")),
                        _ => panic!("unexpected lease create"),
                    };
                    response(Code::Ok, CreateResponse { lease: echoed })
                }),
            )
            .route(
                DELETE,
                post(|| async {
                    panic!("a rejected create must never trigger a delete");
                    #[allow(unreachable_code)]
                    response(Code::Ok, ())
                }),
            );
        let (client, path, server) = serve(app, "create").await;
        let namespace = "edge".parse().unwrap();
        let timeout = Duration::from_secs(2);
        record(&namespace, ID)
            .create(&client, timeout)
            .await
            .unwrap();
        for (id, expected) in [
            ("missing", "missing"),
            ("ambiguous", "inconsistent"),
            ("foreign", "ownership"),
        ] {
            let result = record(&namespace, id).create(&client, timeout).await;
            match expected {
                "missing" => assert!(matches!(result, Err(LeaseError::MissingLease))),
                "inconsistent" => {
                    assert!(matches!(result, Err(LeaseError::InconsistentResponse)))
                }
                _ => assert!(matches!(result, Err(LeaseError::OwnershipMismatch))),
            }
        }
        stop(server, path).await;
    }

    #[tokio::test]
    async fn foreign_and_inconsistent_lists_never_delete() {
        let lists = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                LIST,
                post(move |headers: HeaderMap, body: Bytes| {
                    let lists = lists.clone();
                    async move {
                        assert_scope(&headers);
                        let request = ListRequest::decode(&body[5..]).unwrap();
                        assert_eq!(request.filters, [FILTER]);
                        let leases = match lists.fetch_add(1, Ordering::SeqCst) {
                            0 => vec![lease(ID, "other-owner")],
                            1 => vec![lease(ID, OWNER), lease(ID, OWNER)],
                            _ => vec![lease("other-lease", OWNER)],
                        };
                        response(Code::Ok, ListResponse { leases })
                    }
                }),
            )
            .route(
                DELETE,
                post(|| async {
                    panic!("an unverified lease must never be deleted");
                    #[allow(unreachable_code)]
                    response(Code::Ok, ())
                }),
            );
        let (client, path, server) = serve(app, "foreign").await;
        let namespace = "edge".parse().unwrap();
        let record = record(&namespace, ID);
        let timeout = Duration::from_secs(2);
        assert!(matches!(
            record.release_checked(&client, timeout).await,
            Err(LeaseError::OwnershipMismatch)
        ));
        for _ in 0..2 {
            assert!(matches!(
                record.release_checked(&client, timeout).await,
                Err(LeaseError::InconsistentResponse)
            ));
        }
        stop(server, path).await;
    }

    #[tokio::test]
    async fn release_deletes_an_owned_lease_and_absence_is_idempotent() {
        let lists = Arc::new(AtomicUsize::new(0));
        let deletes = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                LIST,
                post({
                    let lists = lists.clone();
                    move |headers: HeaderMap, body: Bytes| async move {
                        assert_scope(&headers);
                        let request = ListRequest::decode(&body[5..]).unwrap();
                        assert_eq!(request.filters, [FILTER]);
                        let leases = if lists.fetch_add(1, Ordering::SeqCst) == 0 {
                            vec![lease(ID, OWNER)]
                        } else {
                            Vec::new()
                        };
                        response(Code::Ok, ListResponse { leases })
                    }
                }),
            )
            .route(
                DELETE,
                post({
                    let deletes = deletes.clone();
                    move |headers: HeaderMap, body: Bytes| async move {
                        assert_scope(&headers);
                        let request = DeleteRequest::decode(&body[5..]).unwrap();
                        assert_eq!((request.id.as_str(), request.sync), (ID, true));
                        deletes.fetch_add(1, Ordering::SeqCst);
                        response(Code::Ok, ())
                    }
                }),
            );
        let (client, path, server) = serve(app, "owned").await;
        let namespace = "edge".parse().unwrap();
        let record = record(&namespace, ID);
        let timeout = Duration::from_secs(2);
        record.release_checked(&client, timeout).await.unwrap();
        record.release_checked(&client, timeout).await.unwrap();
        assert_eq!(deletes.load(Ordering::SeqCst), 1);
        stop(server, path).await;
    }

    #[tokio::test]
    async fn delete_not_found_is_idempotent() {
        let app = Router::new()
            .route(
                LIST,
                post(|| async {
                    response(
                        Code::Ok,
                        ListResponse {
                            leases: vec![lease(ID, OWNER)],
                        },
                    )
                }),
            )
            .route(DELETE, post(|| async { response(Code::NotFound, ()) }));
        let (client, path, server) = serve(app, "gone").await;
        let namespace = "edge".parse().unwrap();
        record(&namespace, ID)
            .release_checked(&client, Duration::from_secs(2))
            .await
            .unwrap();
        stop(server, path).await;
    }
}
