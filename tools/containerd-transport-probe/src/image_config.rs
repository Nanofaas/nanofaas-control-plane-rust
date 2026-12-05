//! Resolve runnable image metadata from the namespace's local content store.

use std::{fmt, time::Duration};

use containerd_client::{Client, services::v1::GetImageRequest, tonic::Code, types::Platform};
use serde::{Deserialize, Deserializer};

use crate::{ContentError, SnapshotError, read_image_blob, unpacked_overlayfs_parent};

const OCI_INDEX: &str = "application/vnd.oci.image.index.v1+json";
const DOCKER_INDEX: &str = "application/vnd.docker.distribution.manifest.list.v2+json";
const OCI_MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
const DOCKER_MANIFEST: &str = "application/vnd.docker.distribution.manifest.v2+json";
const OCI_CONFIG: &str = "application/vnd.oci.image.config.v1+json";
const DOCKER_CONFIG: &str = "application/vnd.docker.container.image.v1+json";

#[derive(Debug)]
pub struct LoadedImage {
    pub config_digest: String,
    pub snapshot_parent: String,
    pub process: ImageProcess,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct ImageProcess {
    #[serde(rename = "Entrypoint", deserialize_with = "null_as_default")]
    pub entrypoint: Vec<String>,
    #[serde(rename = "Cmd", deserialize_with = "null_as_default")]
    pub command: Vec<String>,
    #[serde(rename = "Env", deserialize_with = "null_as_default")]
    pub environment: Vec<String>,
    #[serde(rename = "WorkingDir")]
    pub working_dir: Option<String>,
    #[serde(rename = "User")]
    pub user: Option<String>,
}

fn null_as_default<'de, D, T>(input: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(input)?.unwrap_or_default())
}

#[derive(Debug)]
pub enum ImageConfigError {
    Invalid(&'static str),
    Rpc(Code),
    Content(ContentError),
    Snapshot(SnapshotError),
}

impl fmt::Display for ImageConfigError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => out.write_str(reason),
            Self::Rpc(code) => write!(out, "containerd image lookup failed ({code})"),
            Self::Content(error) => error.fmt(out),
            Self::Snapshot(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for ImageConfigError {}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Descriptor {
    media_type: String,
    digest: String,
    size: i64,
    platform: Option<DescriptorPlatform>,
}

#[derive(Deserialize)]
struct DescriptorPlatform {
    os: String,
    architecture: String,
    #[serde(default)]
    variant: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Index {
    schema_version: u32,
    media_type: Option<String>,
    manifests: Vec<Descriptor>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    schema_version: u32,
    media_type: Option<String>,
    config: Descriptor,
}

#[derive(Deserialize)]
struct Config {
    config: Option<ImageProcess>,
}

pub async fn load_image(
    client: &Client,
    namespace: &str,
    name: &str,
    platform: &Platform,
    max_blob_bytes: usize,
    timeout: Duration,
) -> Result<LoadedImage, ImageConfigError> {
    if namespace.trim().is_empty()
        || name.trim().is_empty()
        || platform.os != "linux"
        || platform.architecture.is_empty()
    {
        return Err(ImageConfigError::Invalid("invalid containerd image lookup"));
    }
    let metadata = namespace
        .parse()
        .map_err(|_| ImageConfigError::Invalid("invalid containerd image namespace"))?;
    let request = crate::request(
        &metadata,
        GetImageRequest {
            name: name.to_owned(),
        },
        timeout,
    )
    .ok_or(ImageConfigError::Invalid(
        "invalid containerd image lookup timeout",
    ))?;
    let target = crate::receive(client.images().get(request), timeout)
        .await
        .map_err(|status| ImageConfigError::Rpc(status.code()))?
        .image
        .filter(|image| image.name == name)
        .and_then(|image| image.target)
        .ok_or(ImageConfigError::Invalid("missing containerd image target"))?;
    let read = async |digest: &str, size| {
        read_image_blob(client, &metadata, digest, size, max_blob_bytes, timeout)
            .await
            .map_err(ImageConfigError::Content)
    };
    let mut media_type = target.media_type;
    let mut body = read(&target.digest, target.size).await?;
    if matches!(media_type.as_str(), OCI_INDEX | DOCKER_INDEX) {
        let index: Index = parse(&body)?;
        verify_document(
            index.schema_version,
            index.media_type.as_deref(),
            &media_type,
        )?;
        let manifest = index
            .manifests
            .into_iter()
            .find(|entry| {
                matches!(entry.media_type.as_str(), OCI_MANIFEST | DOCKER_MANIFEST)
                    && entry
                        .platform
                        .as_ref()
                        .is_some_and(|p| matches_platform(p, platform))
            })
            .ok_or(ImageConfigError::Invalid(
                "no OCI manifest for the selected platform",
            ))?;
        media_type = manifest.media_type;
        body = read(&manifest.digest, manifest.size).await?;
    }
    if !matches!(media_type.as_str(), OCI_MANIFEST | DOCKER_MANIFEST) {
        return Err(ImageConfigError::Invalid(
            "unsupported image manifest descriptor type",
        ));
    }
    let manifest: Manifest = parse(&body)?;
    verify_document(
        manifest.schema_version,
        manifest.media_type.as_deref(),
        &media_type,
    )?;
    let config = manifest.config;
    if !matches!(config.media_type.as_str(), OCI_CONFIG | DOCKER_CONFIG) {
        return Err(ImageConfigError::Invalid(
            "unsupported image configuration descriptor type",
        ));
    }
    let body = read(&config.digest, config.size).await?;
    let decoded: Config = parse(&body)?;
    let snapshot_parent = unpacked_overlayfs_parent(client, namespace, &config.digest, timeout)
        .await
        .map_err(ImageConfigError::Snapshot)?;
    Ok(LoadedImage {
        config_digest: config.digest,
        snapshot_parent,
        process: decoded.config.unwrap_or_default(),
    })
}

fn parse<'de, T: Deserialize<'de>>(bytes: &'de [u8]) -> Result<T, ImageConfigError> {
    serde_json::from_slice(bytes).map_err(|_| ImageConfigError::Invalid("invalid OCI image JSON"))
}

fn verify_document(
    schema: u32,
    body_type: Option<&str>,
    descriptor_type: &str,
) -> Result<(), ImageConfigError> {
    if schema != 2 || body_type.is_some_and(|media_type| media_type != descriptor_type) {
        return Err(ImageConfigError::Invalid(
            "OCI document disagrees with its descriptor",
        ));
    }
    Ok(())
}

fn matches_platform(entry: &DescriptorPlatform, requested: &Platform) -> bool {
    fn normalized_variant<'a>(architecture: &str, variant: &'a str) -> &'a str {
        match (architecture, variant) {
            ("amd64", "v1") | ("arm64", "v8") => "",
            _ => variant,
        }
    }
    entry.os == requested.os
        && entry.architecture == requested.architecture
        && normalized_variant(&entry.architecture, &entry.variant)
            == normalized_variant(&requested.architecture, &requested.variant)
}
