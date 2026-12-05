//! Ask the containerd daemon to fetch and unpack an image in a namespace.

use std::{fmt, path::Path, time::Duration};

use containerd_client::{
    Client,
    services::v1::TransferRequest,
    tonic::{Code, metadata::AsciiMetadataValue},
    types::{
        Platform,
        transfer::{ImageStore, OciRegistry, RegistryResolver, UnpackConfiguration},
    },
};
use prost::Name;
use prost_types::Any;

#[derive(Debug)]
pub enum TransferError {
    Invalid(&'static str),
    Rpc(Code),
}

impl fmt::Display for TransferError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => out.write_str(reason),
            Self::Rpc(code) => write!(out, "containerd image transfer failed ({code})"),
        }
    }
}

impl std::error::Error for TransferError {}

pub async fn pull_overlayfs(
    client: &Client,
    namespace: &AsciiMetadataValue,
    image: &str,
    registry_hosts: Option<&Path>,
    platform: Platform,
    timeout: Duration,
) -> Result<(), TransferError> {
    if namespace.is_empty() || image.trim().is_empty() {
        return Err(TransferError::Invalid(
            "containerd transfer requires a namespace and image",
        ));
    }
    if platform.os != "linux" || platform.architecture.trim().is_empty() {
        return Err(TransferError::Invalid(
            "containerd transfer requires a Linux platform",
        ));
    }
    let resolver = registry_hosts
        .map(|path| {
            let host_dir =
                path.to_str()
                    .filter(|_| path.is_absolute())
                    .ok_or(TransferError::Invalid(
                        "registry hosts directory must be an absolute UTF-8 path",
                    ))?;
            Ok(RegistryResolver {
                host_dir: host_dir.to_owned(),
                ..RegistryResolver::default()
            })
        })
        .transpose()?;
    let source = OciRegistry {
        reference: image.to_owned(),
        resolver,
    };
    let destination = ImageStore {
        name: image.to_owned(),
        platforms: vec![platform.clone()],
        all_metadata: true,
        unpacks: vec![UnpackConfiguration {
            platform: Some(platform),
            snapshotter: crate::SNAPSHOTTER.to_owned(),
        }],
        ..ImageStore::default()
    };
    let request = crate::request(
        namespace,
        TransferRequest {
            source: Some(pack(source)),
            destination: Some(pack(destination)),
            options: None,
        },
        timeout,
    )
    .ok_or(TransferError::Invalid("invalid containerd RPC timeout"))?;
    crate::receive(client.transfer().transfer(request), timeout)
        .await
        .map_err(|status| TransferError::Rpc(status.code()))
}

// The pinned Java dependency uses the protobuf descriptor's full name, with
// no URL prefix. Use that wire name instead of prost's slash-prefixed default.
fn pack<T: Name>(message: T) -> Any {
    Any {
        type_url: T::full_name(),
        value: message.encode_to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        body::{Body, Bytes},
        http::{HeaderMap, Response},
        routing::post,
    };
    use prost::Message;
    use tokio::net::UnixListener;

    const IMAGE: &str = "registry.example/nanofaas/echo:1";
    const HOSTS: &str = "/daemon/registry-hosts";

    #[tokio::test]
    async fn transfer_wire_matches_the_java_oci_registry_and_unpack_request() {
        let app = Router::new().route(
            "/containerd.services.transfer.v1.Transfer/Transfer",
            post(|headers: HeaderMap, body: Bytes| async move {
                assert_eq!(headers["containerd-namespace"], "edge");
                assert!(headers.contains_key("grpc-timeout"));
                let request = TransferRequest::decode(&body[5..]).unwrap();
                let source = request.source.unwrap();
                assert_eq!(source.type_url, "containerd.types.transfer.OCIRegistry");
                let source = OciRegistry::decode(source.value.as_slice()).unwrap();
                assert_eq!(source.reference, IMAGE);
                assert_eq!(source.resolver.unwrap().host_dir, HOSTS);
                let target = request.destination.unwrap();
                assert_eq!(target.type_url, "containerd.types.transfer.ImageStore");
                let target = ImageStore::decode(target.value.as_slice()).unwrap();
                assert_eq!(target.name, IMAGE);
                assert!(target.all_metadata);
                assert_eq!(target.platforms.len(), 1);
                assert_eq!(target.platforms[0].architecture, "arm64");
                assert_eq!(
                    target.unpacks[0].platform.as_ref(),
                    Some(&target.platforms[0])
                );
                assert_eq!(target.unpacks[0].snapshotter, "overlayfs");
                Response::builder()
                    .header("content-type", "application/grpc")
                    .header("grpc-status", "0")
                    .body(Body::from(vec![0; 5]))
                    .unwrap()
            }),
        );
        let path = std::env::temp_dir().join(format!(
            "nanofaas-transfer-test-{}.sock",
            std::process::id()
        ));
        let listener = UnixListener::bind(&path).unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::from_path(&path).await.unwrap();
        let linux = Platform {
            os: "linux".to_owned(),
            architecture: "arm64".to_owned(),
            variant: "v8".to_owned(),
            ..Platform::default()
        };
        let namespace = "edge".parse().unwrap();
        assert!(matches!(
            pull_overlayfs(
                &client,
                &namespace,
                IMAGE,
                Some(Path::new("relative")),
                linux.clone(),
                Duration::from_secs(2)
            )
            .await,
            Err(TransferError::Invalid(_))
        ));
        pull_overlayfs(
            &client,
            &namespace,
            IMAGE,
            Some(Path::new(HOSTS)),
            linux,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        task.abort();
        let _ = task.await;
        std::fs::remove_file(path).unwrap();
    }
}
