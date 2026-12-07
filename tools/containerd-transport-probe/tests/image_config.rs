use std::time::Duration;

use axum::{
    Router,
    body::{Body, Bytes},
    http::{HeaderMap, Response},
    routing::post,
};
use containerd_client::{
    services::v1::{
        GetImageRequest, GetImageResponse, Image, Info, InfoRequest, InfoResponse,
        ReadContentRequest, ReadContentResponse,
    },
    types::{Descriptor, Platform},
};
use nanofaas_containerd_transport_probe::{Client, ImageConfigError, load_image};
use prost::Message;
use serde_json::json;
use tokio::net::UnixListener;

const IMAGE: &str = "registry.invalid/nanofaas/fixture:latest";
const INDEX: &str = "application/vnd.oci.image.index.v1+json";
const MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
const CONFIG: &str = "application/vnd.oci.image.config.v1+json";

fn digest(digit: char) -> String {
    format!("sha256:{}", digit.to_string().repeat(64))
}

fn response(message: impl Message) -> Response<Body> {
    let encoded = message.encode_to_vec();
    let mut frame = vec![0];
    frame.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    frame.extend_from_slice(&encoded);
    Response::builder()
        .header("content-type", "application/grpc")
        .header("grpc-status", "0")
        .body(Body::from(frame))
        .unwrap()
}

fn check_scope(headers: &HeaderMap) {
    assert_eq!(headers["containerd-namespace"], "edge");
    assert!(headers.contains_key("grpc-timeout"));
}

#[tokio::test]
async fn loads_only_the_matching_platform_and_keeps_process_defaults() {
    let config = serde_json::to_vec(&json!({
        "config": {"Entrypoint": ["/workload"], "Cmd": null, "Env": ["MODE=edge"],
                   "WorkingDir": "/app"}
    }))
    .unwrap();
    let manifest = serde_json::to_vec(&json!({
        "schemaVersion": 2, "mediaType": MANIFEST,
        "config": {"mediaType": CONFIG, "digest": digest('c'), "size": config.len()}
    }))
    .unwrap();
    let index = serde_json::to_vec(&json!({
        "schemaVersion": 2, "mediaType": INDEX,
        "manifests": [
            {"mediaType": MANIFEST, "digest": digest('d'), "size": 1,
             "platform": {"os": "linux", "architecture": "arm64", "variant": "v8"}},
            {"mediaType": MANIFEST, "digest": digest('b'), "size": manifest.len(),
             "platform": {"os": "linux", "architecture": "amd64", "variant": "v1"}}
        ]
    }))
    .unwrap();
    let index_size = index.len() as i64;
    let blobs = [
        (digest('a'), index),
        (digest('b'), manifest),
        (digest('c'), config),
    ];

    let app = Router::new()
        .route(
            "/containerd.services.images.v1.Images/Get",
            post(move |headers: HeaderMap, body: Bytes| async move {
                check_scope(&headers);
                assert_eq!(GetImageRequest::decode(&body[5..]).unwrap().name, IMAGE);
                response(GetImageResponse {
                    image: Some(Image {
                        name: IMAGE.into(),
                        target: Some(Descriptor {
                            media_type: INDEX.into(),
                            digest: digest('a'),
                            size: index_size,
                            ..Descriptor::default()
                        }),
                        ..Image::default()
                    }),
                })
            }),
        )
        .route(
            "/containerd.services.content.v1.Content/Read",
            post(move |headers: HeaderMap, body: Bytes| {
                check_scope(&headers);
                let request = ReadContentRequest::decode(&body[5..]).unwrap();
                let (_, data) = blobs
                    .iter()
                    .find(|(digest, _)| *digest == request.digest)
                    .unwrap();
                assert_eq!(request.offset, 0);
                assert_eq!(request.size, data.len() as i64);
                let message = ReadContentResponse {
                    offset: 0,
                    data: data.clone(),
                };
                async move { response(message) }
            }),
        )
        .route(
            "/containerd.services.content.v1.Content/Info",
            post(|headers: HeaderMap, body: Bytes| async move {
                check_scope(&headers);
                assert_eq!(InfoRequest::decode(&body[5..]).unwrap().digest, digest('c'));
                response(InfoResponse {
                    info: Some(Info {
                        digest: digest('c'),
                        labels: [(
                            "containerd.io/gc.ref.snapshot.overlayfs".into(),
                            digest('e'),
                        )]
                        .into(),
                        ..Info::default()
                    }),
                })
            }),
        );

    let path = std::env::temp_dir().join(format!("nanofaas-image-{}.sock", std::process::id()));
    let listener = UnixListener::bind(&path).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = Client::from_path(&path).await.unwrap();
    let platform = Platform {
        os: "linux".into(),
        architecture: "amd64".into(),
        ..Platform::default()
    };
    let timeout = Duration::from_secs(2);
    let loaded = load_image(&client, "edge", IMAGE, &platform, 4096, timeout).await;
    let unsupported = Platform {
        architecture: "s390x".into(),
        ..platform
    };
    let missing = load_image(&client, "edge", IMAGE, &unsupported, 4096, timeout).await;
    server.abort();
    let _ = server.await;
    std::fs::remove_file(path).unwrap();

    let loaded = loaded.unwrap();
    assert_eq!(loaded.config_digest, digest('c'));
    assert_eq!(loaded.snapshot_parent, digest('e'));
    assert_eq!(loaded.process.entrypoint, ["/workload"]);
    assert!(loaded.process.command.is_empty());
    assert_eq!(loaded.process.environment, ["MODE=edge"]);
    assert_eq!(loaded.process.working_dir.as_deref(), Some("/app"));
    assert!(loaded.process.user.is_none());
    assert!(matches!(
        missing,
        Err(ImageConfigError::Invalid(
            "no OCI manifest for the selected platform"
        ))
    ));
}
