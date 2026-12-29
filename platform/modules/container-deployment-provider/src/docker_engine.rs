//! Docker Engine HTTP adapter for the local container provider.
//!
//! This module uses the already locked Reqwest
//! Unix-socket transport and the Docker Engine HTTP API directly; it does not
//! depend on a Docker crate, a CLI, containerd, or catalog state. The caller
//! supplies the complete container name, addressing mode and ownership labels;
//! hashed prefix policy stays in the lifecycle provider. The adapter owns
//! request construction, bounded response parsing and the Java-compatible
//! resource conversion only.
//!
//! Docker deprecates operation calls without a version prefix. The client
//! negotiates the daemon's `ApiVersion` once from `/version` and uses that
//! single prefix for every operation. The bootstrap endpoints `/_ping` and
//! `/version` stay unversioned.

use std::collections::BTreeMap;
use std::fmt;
use std::net::IpAddr;
use std::path::Path;
use std::time::{Duration, SystemTime};

use nanofaas_execution_runtime::usage::ReplicaUsage;
use nanofaas_protocol::ResourceSpec;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::container_names::InspectedConfig;
use super::container_names::{
    ContainerHandle, FUNCTION_LABEL, MANAGED_LABEL, OwnedReplica, replica_index,
};
use nanofaas_execution_runtime::container_ports::{FUNCTION_PORT, host_url, parse_bind_ip};
use nanofaas_execution_runtime::cpu_quantity::cpu_limit;

const DOCKER_BASE_URL: &str = "http://localhost";
const FUNCTION_PORT_KEY: &str = "8080/tcp";
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_PULL_STREAM_BYTES: usize = 16 * 1024 * 1024;
const MAX_PULL_LINE_BYTES: usize = 64 * 1024;
/// Java `ContainerDeploymentProviderConfiguration` configures the
/// ZerodepDockerHttpClient connection timeout as 5 s and response timeout as
/// 30 s. Reqwest's read timeout is an idle-read bound, not a total operation
/// bound, so a progressing image pull may exceed 30 s.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Tested Engine API range. The ceiling matches Docker 29.0's minimum API
/// version; the floor is the oldest daemon fixture this adapter exercises.
const MIN_API_VERSION: ApiVersion = ApiVersion {
    major: 1,
    minor: 41,
};
const MAX_API_VERSION: ApiVersion = ApiVersion {
    major: 1,
    minor: 44,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ApiVersion {
    major: u32,
    minor: u32,
}

impl ApiVersion {
    fn parse(value: &str) -> Option<Self> {
        let (major, minor) = value.split_once('.')?;
        let valid_part = |part: &str| {
            !part.is_empty() && part.len() <= 3 && part.bytes().all(|byte| byte.is_ascii_digit())
        };
        if !valid_part(major) || !valid_part(minor) {
            return None;
        }
        Some(Self {
            major: major.parse().ok()?,
            minor: minor.parse().ok()?,
        })
    }

    fn label(self) -> String {
        format!("{}.{}", self.major, self.minor)
    }
}

/// Encode a Docker image reference or container name as one path segment while
/// preserving the characters Docker uses inside image names (`:` and `@`).
const PATH_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b':')
    .remove(b'@');

#[derive(Debug)]
pub enum DockerEngineError {
    Transport(reqwest::Error),
    Status {
        status: u16,
        body: String,
    },
    /// Create succeeded and returned an ID before start failed.
    StartFailed {
        id: String,
        source: Box<DockerEngineError>,
    },
    Conflict,
    NotFound,
    ResponseTooLarge,
    Json(serde_json::Error),
    ImageMismatch {
        requested: String,
        actual: String,
    },
    InvalidImageReference(String),
    InvalidContainerName(String),
    InvalidSpec(String),
    InvalidEngineId(String),
    InvalidApiVersion(String),
    #[cfg(any(test, feature = "test-support"))]
    UnexpectedPing(String),
    PullFailed(String),
}

impl fmt::Display for DockerEngineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(error) => write!(formatter, "container engine transport: {error}"),
            Self::Status { status, body } => {
                write!(
                    formatter,
                    "container engine returned status {status}: {body}"
                )
            }
            Self::StartFailed { id, source } => {
                write!(
                    formatter,
                    "container engine could not start container {id}: {source}"
                )
            }
            Self::Conflict => formatter.write_str("container name conflict"),
            Self::NotFound => formatter.write_str("container engine resource not found"),
            Self::ResponseTooLarge => {
                formatter.write_str("container engine response exceeded its bound")
            }
            Self::Json(error) => write!(formatter, "container engine JSON: {error}"),
            Self::ImageMismatch { requested, actual } => {
                write!(formatter, "image {requested} resolved to {actual}")
            }
            Self::InvalidImageReference(image) => {
                write!(formatter, "invalid image reference {image}")
            }
            Self::InvalidContainerName(name) => {
                write!(formatter, "container name {name} has no replica index")
            }
            Self::InvalidSpec(reason) => {
                write!(formatter, "invalid container specification: {reason}")
            }
            Self::InvalidEngineId(source) => {
                write!(formatter, "missing Engine ID in {source}")
            }
            Self::InvalidApiVersion(version) => {
                write!(formatter, "unsupported Docker API version {version}")
            }
            #[cfg(any(test, feature = "test-support"))]
            Self::UnexpectedPing(body) => write!(formatter, "unexpected ping response {body}"),
            Self::PullFailed(message) => write!(formatter, "image pull failed: {message}"),
        }
    }
}

impl std::error::Error for DockerEngineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(error) => Some(error),
            Self::Json(error) => Some(error),
            Self::StartFailed { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

/// Complete caller-owned container identity and runtime arguments. Names and
/// labels are not derived here: hashed prefix policy belongs to the
/// lifecycle provider.
#[derive(Debug, Clone)]
pub struct RunContainerSpec {
    /// Provider-verified saved prefix. The adapter does not derive identity
    /// policy; it only validates the caller-supplied complete name.
    pub saved_prefix: String,
    pub name: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub labels: BTreeMap<String, String>,
    pub resources: Option<ResourceSpec>,
    pub bind_host: Option<String>,
    pub host_port: Option<u16>,
    pub network: Option<String>,
    pub cpuset: Option<String>,
    /// Java's strict memory mode requires a positive memory limit and pins the
    /// swap limit to the same value.
    pub strict_memory: bool,
}

/// Explicit addressing mode for listing. Host mode must find a published port
/// before producing a URL; named-network mode uses container DNS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicaAddressing {
    Host { bind_host: Option<String> },
    Network { name: String },
}

#[derive(Debug, Deserialize)]
struct CreateResponse {
    #[serde(default, rename = "Id")]
    id: String,
}

#[derive(Debug, Deserialize)]
struct InspectImageResponse {
    #[serde(rename = "Id")]
    id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct InspectContainerResponse {
    config: InspectedConfig,
}

#[derive(Debug, Deserialize)]
struct ContainerSummary {
    #[serde(default, rename = "Id")]
    id: String,
    #[serde(default, rename = "Names")]
    names: Vec<String>,
    #[serde(rename = "State")]
    state: String,
    #[serde(default, rename = "Ports")]
    ports: Vec<PublishedPort>,
}

#[derive(Debug, Deserialize)]
struct PublishedPort {
    /// The host address the Engine actually bound. Missing or malformed values
    /// never authorize a dispatch URL.
    #[serde(rename = "IP")]
    ip: Option<String>,
    #[serde(rename = "PrivatePort")]
    private_port: u16,
    #[serde(default, rename = "PublicPort")]
    public_port: Option<u16>,
    #[serde(rename = "Type")]
    kind: String,
}

#[derive(Debug, Serialize)]
struct CreateContainerBody {
    #[serde(rename = "Image")]
    image: String,
    #[serde(rename = "Env", skip_serializing_if = "Vec::is_empty")]
    env: Vec<String>,
    #[serde(rename = "Cmd", skip_serializing_if = "Vec::is_empty")]
    cmd: Vec<String>,
    #[serde(rename = "Labels", skip_serializing_if = "BTreeMap::is_empty")]
    labels: BTreeMap<String, String>,
    #[serde(rename = "ExposedPorts", skip_serializing_if = "BTreeMap::is_empty")]
    exposed_ports: BTreeMap<String, EmptyObject>,
    #[serde(rename = "HostConfig")]
    host_config: HostConfig,
}

#[derive(Debug, Serialize)]
struct EmptyObject {}

#[derive(Debug, Serialize)]
struct HostConfig {
    #[serde(rename = "PortBindings", skip_serializing_if = "BTreeMap::is_empty")]
    port_bindings: BTreeMap<String, Vec<PortBinding>>,
    #[serde(rename = "NetworkMode", skip_serializing_if = "Option::is_none")]
    network_mode: Option<String>,
    #[serde(flatten)]
    cpu: CpuSettings,
    #[serde(rename = "MemoryReservation", skip_serializing_if = "Option::is_none")]
    memory_reservation: Option<i64>,
    #[serde(rename = "Memory", skip_serializing_if = "Option::is_none")]
    memory: Option<i64>,
    #[serde(rename = "MemorySwap", skip_serializing_if = "Option::is_none")]
    memory_swap: Option<i64>,
    #[serde(rename = "CpusetCpus", skip_serializing_if = "Option::is_none")]
    cpuset_cpus: Option<String>,
}

/// The CPU part of a container's settings, for a new one and for a running one.
#[derive(Debug, Serialize)]
struct CpuSettings {
    #[serde(rename = "CpuShares", skip_serializing_if = "Option::is_none")]
    shares: Option<i32>,
    #[serde(rename = "NanoCpus", skip_serializing_if = "Option::is_none")]
    nano_cpus: Option<i64>,
}

/// The lifecycle-supplied address is written explicitly as `HostIp`. Java issue
/// #309: docker-java's empty `HostIp` publishes on all interfaces while the
/// dispatch URL names one address. Wildcard addresses stay wildcard in the
/// Engine binding and become the matching loopback only in the dispatch URL.
#[derive(Debug, Serialize)]
struct PortBinding {
    #[serde(rename = "HostIp")]
    host_ip: String,
    #[serde(rename = "HostPort")]
    host_port: String,
}

#[derive(Debug, Clone)]
pub struct DockerEngineClient {
    client: reqwest::Client,
    api_prefix: String,
}

impl DockerEngineClient {
    /// Builds the Unix-socket transport and negotiates one API version from
    /// the daemon's `/version` response. Every later operation uses that prefix.
    pub async fn connect(socket_path: impl AsRef<Path>) -> Result<Self, DockerEngineError> {
        Self::connect_with_timeouts(socket_path, CONNECT_TIMEOUT, READ_TIMEOUT).await
    }

    /// Test seam for the Java-derived timeouts. No public configuration is
    /// exposed in this increment.
    pub async fn connect_with_timeouts(
        socket_path: impl AsRef<Path>,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> Result<Self, DockerEngineError> {
        // Docker's Unix socket is local; redirects are never valid. Reqwest's
        // default retry policy retries protocol NACKs, so opt out explicitly
        // for lifecycle mutations.
        let client = reqwest::Client::builder()
            .unix_socket(socket_path.as_ref())
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(connect_timeout)
            .read_timeout(read_timeout)
            .retry(reqwest::retry::never())
            .build()
            .map_err(DockerEngineError::Transport)?;
        let version = negotiate_api_version(&client).await?;
        Ok(Self {
            client,
            api_prefix: format!("/v{version}"),
        })
    }

    fn operation_path(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.api_prefix)
    }

    pub async fn image_inventory(
        &self,
        timeout: Duration,
        max_entries: usize,
    ) -> Result<
        Vec<nanofaas_execution_runtime::deployment::NodeImage>,
        nanofaas_execution_runtime::deployment::ImageInventoryError,
    > {
        use nanofaas_execution_runtime::deployment::{ImageInventoryError, NodeImage};

        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct ImageSummary {
            id: Option<String>,
            repo_tags: Option<Vec<String>>,
            repo_digests: Option<Vec<String>>,
        }

        if timeout.is_zero() {
            return Err(ImageInventoryError::Timeout);
        }
        let path = self.operation_path("/images/json?all=1");
        let (status, body) = tokio::time::timeout(
            timeout,
            self.send(
                reqwest::Method::GET,
                &path,
                None,
                super::docker_runtime::DOCKER_IMAGE_INVENTORY_BYTES,
            ),
        )
        .await
        .map_err(|_| ImageInventoryError::Timeout)?
        .map_err(|error| match error {
            DockerEngineError::ResponseTooLarge => ImageInventoryError::LimitExceeded,
            DockerEngineError::Transport(error) if error.is_timeout() => {
                ImageInventoryError::Timeout
            }
            _ => ImageInventoryError::Backend,
        })?;
        if !status.is_success() {
            return Err(ImageInventoryError::Backend);
        }
        let images: Vec<ImageSummary> =
            serde_json::from_slice(&body).map_err(|_| ImageInventoryError::Backend)?;
        if images.len() > max_entries {
            return Err(ImageInventoryError::LimitExceeded);
        }
        images
            .into_iter()
            .map(|image| {
                let references = image
                    .repo_tags
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|tag| tag != "<none>:<none>")
                    .collect();
                let digest = image
                    .repo_digests
                    .and_then(|values| values.into_iter().next());
                NodeImage::local(references, digest, image.id)
            })
            .collect()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn ping(&self) -> Result<(), DockerEngineError> {
        let (status, body) = self
            .send(reqwest::Method::GET, "/_ping", None, MAX_RESPONSE_BYTES)
            .await?;
        if status != 200 {
            return Err(status_error(status, body));
        }
        let text = String::from_utf8_lossy(&body);
        if text.trim() != "OK" {
            return Err(DockerEngineError::UnexpectedPing(text.into_owned()));
        }
        Ok(())
    }

    /// Creates and starts one container. If start fails after acknowledged
    /// creation, the caller receives the ID needed for exact rollback.
    pub async fn run_container(
        &self,
        spec: &RunContainerSpec,
    ) -> Result<ContainerHandle, DockerEngineError> {
        let handle = self.create_container(spec).await?;
        self.start_container(&handle).await?;
        Ok(handle)
    }

    /// Creates one container. An image that somebody deleted meanwhile is
    /// downloaded again, like the CLI does by itself.
    pub async fn create_container(
        &self,
        spec: &RunContainerSpec,
    ) -> Result<ContainerHandle, DockerEngineError> {
        let replica_index = replica_index(&spec.saved_prefix, &spec.name)
            .ok_or_else(|| DockerEngineError::InvalidContainerName(spec.name.clone()))?;
        let base_url = base_url(spec)?;
        let body = create_body(spec)?;
        let body = serde_json::to_vec(&body).map_err(DockerEngineError::Json)?;

        let path = self.operation_path(&format!(
            "/containers/create?{}",
            encode_query(&[("name", spec.name.clone())])
        ));
        let create = |body| self.send(reqwest::Method::POST, &path, Some(body), MAX_RESPONSE_BYTES);
        let (mut status, mut response) = create(body.clone()).await?;
        if status == 404 {
            self.ensure_image(&spec.image).await?;
            (status, response) = create(body).await?;
        }
        if status == 409 {
            return Err(DockerEngineError::Conflict);
        }
        if status != 201 {
            return Err(status_error(status, response));
        }
        let created: CreateResponse =
            serde_json::from_slice(&response).map_err(DockerEngineError::Json)?;
        if created.id.is_empty() {
            return Err(DockerEngineError::InvalidEngineId(
                "create response".to_string(),
            ));
        }

        Ok(ContainerHandle {
            id: created.id,
            name: spec.name.clone(),
            replica_index,
            base_url,
        })
    }

    pub async fn start_container(&self, handle: &ContainerHandle) -> Result<(), DockerEngineError> {
        let start_path = self.operation_path(&format!(
            "/containers/{}/start",
            utf8_percent_encode(&handle.id, PATH_SEGMENT)
        ));
        // Docker reports 304 when the container was already started.
        let start = match self
            .send(reqwest::Method::POST, &start_path, None, MAX_RESPONSE_BYTES)
            .await
        {
            Ok((status, _)) if status == 204 || status == 304 => Ok(()),
            Ok((status, response)) => Err(status_error(status, response)),
            Err(error) => Err(error),
        };
        if let Err(source) = start {
            return Err(DockerEngineError::StartFailed {
                id: handle.id.clone(),
                source: Box::new(source),
            });
        }

        Ok(())
    }

    /// Lists owned containers including stopped ones. The Engine applies the
    /// ownership label filters, so no second label store or re-verification is
    /// kept here. A labelled entry with no replica name suffix or Engine ID is
    /// an error rather than a silently dropped cleanup target.
    pub async fn list_owned(
        &self,
        function_label: &str,
        saved_prefix: &str,
        addressing: &ReplicaAddressing,
    ) -> Result<Vec<OwnedReplica>, DockerEngineError> {
        let filters = serde_json::json!({
            "label": [
                format!("{MANAGED_LABEL}=true"),
                format!("{FUNCTION_LABEL}={function_label}"),
            ],
        });
        let filters = serde_json::to_string(&filters).map_err(DockerEngineError::Json)?;
        let path = self.operation_path(&format!(
            "/containers/json?{}",
            encode_query(&[("all", "1".to_string()), ("filters", filters)])
        ));
        let (status, body) = self
            .send(reqwest::Method::GET, &path, None, MAX_RESPONSE_BYTES)
            .await?;
        if status != 200 {
            return Err(status_error(status, body));
        }
        let summaries: Vec<ContainerSummary> =
            serde_json::from_slice(&body).map_err(DockerEngineError::Json)?;

        // Resolve once for the whole inventory. A malformed caller address is
        // rejected before any replica is reported, never silently widened.
        let host_ip = match addressing {
            ReplicaAddressing::Host { bind_host } => Some(bind_ip(bind_host.as_deref())?),
            ReplicaAddressing::Network { .. } => None,
        };

        let mut replicas = Vec::new();
        for summary in summaries {
            let raw_name = summary
                .names
                .first()
                .ok_or_else(|| DockerEngineError::InvalidContainerName("<unnamed>".to_string()))?;
            let name = raw_name.trim_start_matches('/');
            let index = replica_index(saved_prefix, name)
                .ok_or_else(|| DockerEngineError::InvalidContainerName(name.to_string()))?;
            if summary.id.is_empty() {
                return Err(DockerEngineError::InvalidEngineId(name.to_string()));
            }
            let running = summary.state == "running";
            let base_url = if running {
                match addressing {
                    ReplicaAddressing::Host { .. } => host_ip.and_then(|ip| {
                        published_host_port(&summary.ports, ip).map(|port| host_url(ip, port))
                    }),
                    ReplicaAddressing::Network { .. } => {
                        Some(format!("http://{name}:{FUNCTION_PORT}"))
                    }
                }
            } else {
                None
            };
            replicas.push(OwnedReplica {
                id: summary.id,
                name: name.to_string(),
                replica_index: index,
                base_url,
                running,
            });
        }
        Ok(replicas)
    }

    /// Reads the applied NanoFaaS timeout by immutable Engine ID. Never include
    /// the inspection body in an error because it may contain credentials.
    pub async fn container_timeout_ms(
        &self,
        engine_id: &str,
    ) -> Result<Option<i32>, DockerEngineError> {
        Ok(self.inspect_config(engine_id).await?.timeout_ms)
    }

    pub(crate) async fn inspect_config(
        &self,
        engine_id: &str,
    ) -> Result<InspectedConfig, DockerEngineError> {
        let path = self.operation_path(&format!(
            "/containers/{}/json",
            utf8_percent_encode(engine_id, PATH_SEGMENT)
        ));
        let (status, body) = self
            .send(reqwest::Method::GET, &path, None, MAX_RESPONSE_BYTES)
            .await?;
        if status != 200 {
            return Err(status_error(status, Vec::new()));
        }
        let invalid =
            || DockerEngineError::InvalidSpec("invalid inspected container timeout".into());
        let config: InspectContainerResponse =
            serde_json::from_slice(&body).map_err(|_| invalid())?;
        Ok(config.config)
    }

    /// The memory limit of a running container, in bytes. Not from inspect:
    /// Podman answers this API too, there with the limit the container was
    /// created with.
    pub async fn memory_limit(&self, engine_id: &str) -> Result<i64, DockerEngineError> {
        self.memory_statistic(engine_id, "limit").await
    }

    /// The bytes a running container holds, page cache included.
    pub async fn memory_usage(&self, engine_id: &str) -> Result<i64, DockerEngineError> {
        self.memory_statistic(engine_id, "usage").await
    }

    /// What a running container has used so far. Its memory leaves out the file
    /// cache the kernel can drop at once, unlike [`Self::memory_usage`], which
    /// decides whether a limit is safe.
    pub async fn usage(&self, engine_id: &str) -> Result<ReplicaUsage, String> {
        let stats = self.statistics(engine_id).await;
        let stats = stats.map_err(|error| error.to_string())?;
        let memory = &stats["memory_stats"];
        let detail = &memory["stats"];
        // Version 1 of cgroups also has an inactive_file, without the children
        // of the container.
        let cache = detail
            .get("total_inactive_file")
            .unwrap_or(&detail["inactive_file"]);
        let (Some(cpu), Some(used), Some(cache)) = (
            stats["cpu_stats"]["cpu_usage"]["total_usage"].as_u64(),
            memory["usage"].as_u64(),
            cache.as_u64(),
        ) else {
            return Err("it is not running, or its API gives no memory statistics".to_owned());
        };
        Ok(ReplicaUsage {
            replica_id: engine_id.to_owned(),
            at: SystemTime::now(),
            cpu_seconds: cpu as f64 / 1e9,
            memory_bytes: used.saturating_sub(cache),
        })
    }

    async fn memory_statistic(
        &self,
        engine_id: &str,
        name: &str,
    ) -> Result<i64, DockerEngineError> {
        self.statistics(engine_id).await?["memory_stats"][name]
            .as_i64()
            .ok_or_else(|| {
                DockerEngineError::InvalidSpec(
                    "Docker does not report the memory of the container: it is not running"
                        .to_owned(),
                )
            })
    }

    /// `one-shot` spares the second the daemon spends comparing two samples of
    /// the CPU.
    async fn statistics(&self, engine_id: &str) -> Result<serde_json::Value, DockerEngineError> {
        let path = self.operation_path(&format!(
            "/containers/{}/stats?stream=false&one-shot=true",
            utf8_percent_encode(engine_id, PATH_SEGMENT)
        ));
        let (status, body) = self
            .send(reqwest::Method::GET, &path, None, MAX_RESPONSE_BYTES)
            .await?;
        if status != 200 {
            return Err(status_error(status, body));
        }
        serde_json::from_slice(&body).map_err(DockerEngineError::Json)
    }

    /// Moves a running container to the limits of `resources` without restarting it.
    pub async fn update_resources(
        &self,
        engine_id: &str,
        resources: &ResourceSpec,
        strict_memory: bool,
    ) -> Result<(), DockerEngineError> {
        #[derive(Serialize)]
        struct UpdateBody {
            #[serde(flatten)]
            cpu: CpuSettings,
            #[serde(rename = "Memory", skip_serializing_if = "Option::is_none")]
            memory: Option<i64>,
            #[serde(rename = "MemorySwap", skip_serializing_if = "Option::is_none")]
            memory_swap: Option<i64>,
        }
        let limits = resources.limits.as_ref();
        // The reservation never changes: a request that is not the limit stays
        // as declared.
        let memory = limits
            .and_then(|limits| limits.memory_mib)
            .map(memory_bytes)
            .transpose()?;
        let body = UpdateBody {
            cpu: cpu_settings(Some(resources))?,
            memory,
            // Docker refuses a memory limit above the swap limit, so both
            // move. Twice the memory is what it gives a container created
            // without one.
            memory_swap: memory.map(|memory| if strict_memory { memory } else { 2 * memory }),
        };
        let path = self.operation_path(&format!(
            "/containers/{}/update",
            utf8_percent_encode(engine_id, PATH_SEGMENT)
        ));
        let body = serde_json::to_vec(&body).map_err(DockerEngineError::Json)?;
        let (status, response) = self
            .send(reqwest::Method::POST, &path, Some(body), MAX_RESPONSE_BYTES)
            .await?;
        if status == 200 {
            return Ok(());
        }
        Err(status_error(status, response))
    }

    /// The CPUs of the Engine's host, or `None` when it does not say.
    pub async fn host_cpus(&self) -> Option<u32> {
        #[derive(Deserialize)]
        struct Info {
            #[serde(rename = "NCPU")]
            cpus: u32,
        }
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &self.operation_path("/info"),
                None,
                MAX_RESPONSE_BYTES,
            )
            .await
            .ok()?;
        let info: Info = serde_json::from_slice(&body).ok()?;
        (status == 200 && info.cpus > 0).then_some(info.cpus)
    }

    /// Force-removes a container by its immutable Engine ID. An already absent
    /// container is success.
    pub async fn remove_container(&self, engine_id: &str) -> Result<(), DockerEngineError> {
        let path = self.operation_path(&format!(
            "/containers/{}?force=1",
            utf8_percent_encode(engine_id, PATH_SEGMENT)
        ));
        let (status, body) = self
            .send(reqwest::Method::DELETE, &path, None, MAX_RESPONSE_BYTES)
            .await?;
        if status == 204 || status == 404 {
            return Ok(());
        }
        Err(status_error(status, body))
    }

    /// A bare lowercase `sha256:` digest is inspected exactly and never
    /// pulled. Every other reference, including `repository@sha256:...`, is
    /// pulled.
    pub async fn ensure_image(&self, image: &str) -> Result<(), DockerEngineError> {
        if is_immutable(image) {
            self.inspect_immutable(image).await
        } else {
            self.pull_image(image).await
        }
    }

    async fn inspect_immutable(&self, image: &str) -> Result<(), DockerEngineError> {
        let path = self.operation_path(&format!(
            "/images/{}/json",
            utf8_percent_encode(image, PATH_SEGMENT)
        ));
        let (status, body) = self
            .send(reqwest::Method::GET, &path, None, MAX_RESPONSE_BYTES)
            .await?;
        if status == 404 {
            return Err(DockerEngineError::NotFound);
        }
        if status != 200 {
            return Err(status_error(status, body));
        }
        let inspected: InspectImageResponse =
            serde_json::from_slice(&body).map_err(DockerEngineError::Json)?;
        if inspected.id != image {
            return Err(DockerEngineError::ImageMismatch {
                requested: image.to_string(),
                actual: inspected.id,
            });
        }
        Ok(())
    }

    async fn pull_image(&self, image: &str) -> Result<(), DockerEngineError> {
        let (repository, tag) = split_image(image)?;
        let path = self.operation_path(&format!(
            "/images/create?{}",
            encode_query(&[
                ("fromImage", repository.to_string()),
                ("tag", tag.to_string()),
            ])
        ));
        let response = self.send_streaming(reqwest::Method::POST, &path).await?;
        let status = response.status();
        if status != 200 {
            let body = read_bounded(response, MAX_RESPONSE_BYTES).await?;
            return Err(DockerEngineError::PullFailed(
                status_error(status, body).to_string(),
            ));
        }
        consume_pull_progress(response).await
    }

    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<(reqwest::StatusCode, Vec<u8>), DockerEngineError> {
        let mut request = self
            .client
            .request(method, format!("{DOCKER_BASE_URL}{path}"));
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        let response = request.send().await.map_err(DockerEngineError::Transport)?;
        let status = response.status();
        let body = read_bounded(response, limit).await?;
        Ok((status, body))
    }

    async fn send_streaming(
        &self,
        method: reqwest::Method,
        path: &str,
    ) -> Result<reqwest::Response, DockerEngineError> {
        self.client
            .request(method, format!("{DOCKER_BASE_URL}{path}"))
            .send()
            .await
            .map_err(DockerEngineError::Transport)
    }
}

/// One startup negotiation. The `/version` bootstrap endpoint is deliberately
/// unversioned. The selected version is the highest common version inside the
/// tested range, never the daemon's arbitrary future schema.
async fn negotiate_api_version(client: &reqwest::Client) -> Result<String, DockerEngineError> {
    let response = client
        .get(format!("{DOCKER_BASE_URL}/version"))
        .send()
        .await
        .map_err(DockerEngineError::Transport)?;
    let status = response.status();
    let body = read_bounded(response, MAX_RESPONSE_BYTES).await?;
    if status != 200 {
        return Err(status_error(status, body));
    }
    #[derive(Deserialize)]
    struct VersionInfo {
        #[serde(rename = "ApiVersion")]
        api_version: String,
        #[serde(default, rename = "MinAPIVersion")]
        min_api_version: Option<String>,
    }
    let info: VersionInfo = serde_json::from_slice(&body).map_err(DockerEngineError::Json)?;
    select_api_version(&info.api_version, info.min_api_version.as_deref())
}

fn select_api_version(
    daemon_api: &str,
    daemon_minimum: Option<&str>,
) -> Result<String, DockerEngineError> {
    let daemon = ApiVersion::parse(daemon_api)
        .ok_or_else(|| DockerEngineError::InvalidApiVersion(daemon_api.to_string()))?;
    let daemon_minimum = match daemon_minimum {
        Some(value) => ApiVersion::parse(value)
            .ok_or_else(|| DockerEngineError::InvalidApiVersion(value.to_string()))?,
        None => MIN_API_VERSION,
    };
    let selected = daemon.min(MAX_API_VERSION);
    let lowest_common = daemon_minimum.max(MIN_API_VERSION);
    // The tested range is entirely 1.x; a future major schema has no overlap.
    if daemon.major != MAX_API_VERSION.major || selected < lowest_common {
        return Err(DockerEngineError::InvalidApiVersion(format!(
            "daemon ApiVersion {daemon_api}, MinAPIVersion {}",
            daemon_minimum.label()
        )));
    }
    Ok(selected.label())
}

async fn read_bounded(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, DockerEngineError> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(DockerEngineError::ResponseTooLarge);
    }
    let mut collected = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(DockerEngineError::Transport)?
    {
        let required = collected.len().saturating_add(chunk.len());
        if required > limit {
            return Err(DockerEngineError::ResponseTooLarge);
        }
        nanofaas_execution_runtime::body_buffer::append_within_limit(&mut collected, &chunk, limit);
    }
    Ok(collected)
}

/// Consumes the pull progress stream line by line. Only one bounded line is
/// retained; the total stream is counted but never buffered.
async fn consume_pull_progress(mut response: reqwest::Response) -> Result<(), DockerEngineError> {
    let mut line = Vec::new();
    let mut total = 0usize;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(DockerEngineError::Transport)?
    {
        total = total.saturating_add(chunk.len());
        if total > MAX_PULL_STREAM_BYTES {
            return Err(DockerEngineError::ResponseTooLarge);
        }
        for &byte in chunk.as_ref() {
            if byte == b'\n' {
                check_progress_line(&line)?;
                line.clear();
            } else {
                if line.len() >= MAX_PULL_LINE_BYTES {
                    return Err(DockerEngineError::ResponseTooLarge);
                }
                line.push(byte);
            }
        }
    }
    if !line.is_empty() {
        check_progress_line(&line)?;
    }
    Ok(())
}

/// The Engine can report a failed pull inside a 200 progress stream.
fn check_progress_line(line: &[u8]) -> Result<(), DockerEngineError> {
    let trimmed = line.trim_ascii();
    if trimmed.is_empty() {
        return Ok(());
    }
    let value: Value = serde_json::from_slice(trimmed).map_err(DockerEngineError::Json)?;
    let detail = value
        .get("errorDetail")
        .and_then(|detail| detail.get("message"))
        .and_then(Value::as_str);
    let error = value.get("error").and_then(Value::as_str);
    if let Some(message) = detail.or(error) {
        return Err(DockerEngineError::PullFailed(message.to_string()));
    }
    Ok(())
}

fn status_error(status: reqwest::StatusCode, body: Vec<u8>) -> DockerEngineError {
    DockerEngineError::Status {
        status: status.as_u16(),
        body: String::from_utf8_lossy(&body).into_owned(),
    }
}

fn encode_query(pairs: &[(&str, String)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        serializer.append_pair(key, value);
    }
    serializer.finish()
}

fn is_immutable(image: &str) -> bool {
    let Some(hex) = image.strip_prefix("sha256:") else {
        return false;
    };
    hex.len() == 64
        && hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn split_image(image: &str) -> Result<(&str, &str), DockerEngineError> {
    if let Some((repository, digest)) = image.split_once('@') {
        if repository.is_empty() || digest.is_empty() {
            return Err(DockerEngineError::InvalidImageReference(image.to_string()));
        }
        return Ok((repository, digest));
    }
    let last_slash = image.rfind('/');
    let last_colon = image.rfind(':');
    let (repository, tag) = match last_colon {
        Some(colon) if last_slash.is_none_or(|slash| colon > slash) => {
            (&image[..colon], &image[colon + 1..])
        }
        _ => (image, "latest"),
    };
    if repository.is_empty() || tag.is_empty() {
        return Err(DockerEngineError::InvalidImageReference(image.to_string()));
    }
    Ok((repository, tag))
}

/// Resolves the lifecycle-supplied bind address. `None` and the empty string
/// mean IPv4 loopback. Lifecycle passes canonical IP strings; any other
/// nonempty value is rejected instead of being published on all interfaces.
fn bind_ip(bind_host: Option<&str>) -> Result<IpAddr, DockerEngineError> {
    parse_bind_ip(bind_host).map_err(|_| {
        DockerEngineError::InvalidSpec("configured bind host is not an IP address".to_owned())
    })
}

fn base_url(spec: &RunContainerSpec) -> Result<String, DockerEngineError> {
    if let Some(network) = &spec.network {
        if network.is_empty() {
            return Err(DockerEngineError::InvalidSpec(
                "named network must not be empty".to_string(),
            ));
        }
        return Ok(format!("http://{}:{FUNCTION_PORT}", spec.name));
    }
    let (ip, port) = host_binding(spec)?;
    Ok(host_url(ip, port))
}

fn host_binding(spec: &RunContainerSpec) -> Result<(IpAddr, u16), DockerEngineError> {
    let port = spec.host_port.filter(|port| *port != 0).ok_or_else(|| {
        DockerEngineError::InvalidSpec("host binding requires a nonzero host port".to_string())
    })?;
    Ok((bind_ip(spec.bind_host.as_deref())?, port))
}

/// Authorize dispatch only when the function port has one distinct binding at
/// the configured address. A second publication can broaden its exposure.
fn published_host_port(ports: &[PublishedPort], bind_ip: IpAddr) -> Option<u16> {
    let mut confirmed = None;
    for port in ports
        .iter()
        .filter(|port| port.kind == "tcp" && port.private_port == FUNCTION_PORT)
    {
        let Some(public_port) = port.public_port.filter(|port| *port != 0) else {
            continue;
        };
        let reported_ip = port.ip.as_deref()?.parse::<IpAddr>().ok()?;
        if reported_ip != bind_ip || confirmed.is_some_and(|first| first != public_port) {
            return None;
        }
        confirmed = Some(public_port);
    }
    confirmed
}

fn create_body(spec: &RunContainerSpec) -> Result<CreateContainerBody, DockerEngineError> {
    let mut port_bindings = BTreeMap::new();
    // DockerJava always exposes the function port; only host binding adds a
    // published port.
    let mut exposed_ports = BTreeMap::new();
    exposed_ports.insert(FUNCTION_PORT_KEY.to_string(), EmptyObject {});
    if spec.network.is_none() {
        let (host_ip, host_port) = host_binding(spec)?;
        port_bindings.insert(
            FUNCTION_PORT_KEY.to_string(),
            vec![PortBinding {
                host_ip: host_ip.to_string(),
                host_port: host_port.to_string(),
            }],
        );
    }

    let requests = spec
        .resources
        .as_ref()
        .and_then(|spec| spec.requests.as_ref());
    let limits = spec
        .resources
        .as_ref()
        .and_then(|spec| spec.limits.as_ref());
    let memory_limit = limits.and_then(|quantity| quantity.memory_mib);
    let (memory, memory_swap) = if spec.strict_memory {
        let limit = memory_limit.filter(|limit| *limit > 0).ok_or_else(|| {
            DockerEngineError::InvalidSpec(
                "strict memory requires a positive memory limit".to_string(),
            )
        })?;
        let bytes = memory_bytes(limit)?;
        (Some(bytes), Some(bytes))
    } else {
        (memory_limit.map(memory_bytes).transpose()?, None)
    };
    let memory_reservation = match (
        requests.and_then(|quantity| quantity.memory_mib),
        memory_limit,
    ) {
        (Some(request), Some(limit)) if request == limit => None,
        (Some(request), _) => Some(memory_bytes(request)?),
        (None, _) => None,
    };

    Ok(CreateContainerBody {
        image: spec.image.clone(),
        env: spec
            .env
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect(),
        cmd: spec.command.clone(),
        labels: spec.labels.clone(),
        exposed_ports,
        host_config: HostConfig {
            port_bindings,
            network_mode: spec.network.clone(),
            cpu: cpu_settings(spec.resources.as_ref())?,
            memory_reservation,
            memory,
            memory_swap,
            cpuset_cpus: spec.cpuset.clone().filter(|cpuset| !cpuset.is_empty()),
        },
    })
}

/// Shared exact millicore conversion. Docker keeps only the nonnegative
/// requirement; decimal parsing and the bounded exponent domain live in
/// `cpu_quantity` and are shared without a provider dependency.
fn millicores(cpu: &serde_json::Number) -> Result<i64, DockerEngineError> {
    let milli = nanofaas_execution_runtime::cpu_quantity::millicores(cpu).map_err(|error| {
        DockerEngineError::InvalidSpec(format!("CPU {cpu} is invalid: {error:?}"))
    })?;
    if milli < 0 {
        return Err(DockerEngineError::InvalidSpec(format!(
            "CPU {cpu} must be nonnegative"
        )));
    }
    Ok(milli)
}

fn cpu_settings(resources: Option<&ResourceSpec>) -> Result<CpuSettings, DockerEngineError> {
    let request = resources
        .and_then(|resources| resources.requests.as_ref())
        .and_then(|quantity| quantity.cpu.as_ref());
    Ok(CpuSettings {
        shares: request
            .map(|cpu| millicores(cpu).and_then(cpu_shares))
            .transpose()?,
        nano_cpus: cpu_limit(resources)
            .map(|cpu| millicores(cpu).and_then(nano_cpus))
            .transpose()?,
    })
}

fn cpu_shares(milli: i64) -> Result<i32, DockerEngineError> {
    let shares = milli
        .checked_mul(1024)
        .and_then(|value| value.checked_add(500))
        .ok_or_else(|| DockerEngineError::InvalidSpec("CPU shares overflow".to_string()))?
        / 1000;
    let shares = shares.max(2);
    i32::try_from(shares)
        .map_err(|_| DockerEngineError::InvalidSpec("CPU shares exceed a Java int".to_string()))
}

fn nano_cpus(milli: i64) -> Result<i64, DockerEngineError> {
    milli
        .checked_mul(1_000_000)
        .ok_or_else(|| DockerEngineError::InvalidSpec("NanoCPUs overflow".to_string()))
}

fn memory_bytes(mib: i32) -> Result<i64, DockerEngineError> {
    i64::from(mib)
        .checked_mul(1024 * 1024)
        .ok_or_else(|| DockerEngineError::InvalidSpec("memory size overflow".to_string()))
}
