//! Compose one containerd attempt. The caller owns catalog commits and readiness.

use std::{
    collections::BTreeMap,
    fmt,
    path::{Path, PathBuf},
    time::Duration,
};

use nanofaas_containerd_transport_probe::{
    Client, ImageConfigError, ImageProcess, OciProcessOverrides, Platform, RuntimeOptions,
    TransferError, connect_version, load_image, pull_overlayfs,
};
use nanofaas_protocol::{FunctionSpec, ResourceSpec};

use crate::container_env::runtime_environment;
use crate::container_ports::{FUNCTION_PORT, host_url};
use crate::container_readiness::ReadinessProbe;

use crate::containerd_cni_lifecycle::NetworkRequest;
use crate::containerd_recovery::{
    AttemptIdentity, AttemptPhase, AttemptRecord, RecordError, RecoveryLocation,
};
use crate::containerd_replica::{
    AttemptError, CleanupRequest, LaunchRequest, StartedAttempt, begin_attempt, cleanup_attempt,
};

pub(crate) struct ContainerdConfig {
    pub(crate) location: RecoveryLocation,
    pub(crate) plugin_directory: PathBuf,
    pub(crate) config_directory: PathBuf,
    pub(crate) network_name: String,
    pub(crate) timeout: Duration,
    pub(crate) max_conflist_bytes: usize,
    pub(crate) max_receipt_bytes: usize,
    pub(crate) max_account_bytes: usize,
    pub(crate) max_blob_bytes: usize,
    pub(crate) registry_hosts: Option<PathBuf>,
    pub(crate) platform: Platform,
    pub(crate) runtime: RuntimeOptions,
    pub(crate) cgroups_path: Option<String>,
}

impl ContainerdConfig {
    fn network<'a>(&'a self, identity: &'a AttemptIdentity) -> NetworkRequest<'a> {
        NetworkRequest {
            namespace: &self.location.namespace,
            container_id: &identity.container_id,
            token: identity.token,
            state_directory: Path::new(&self.location.state_directory),
            receipt_directory: Path::new(&self.location.receipt_directory),
            plugin_directory: &self.plugin_directory,
            config_directory: &self.config_directory,
            network_name: &self.network_name,
            interface: "eth0",
            timeout: self.timeout,
            max_conflist_bytes: self.max_conflist_bytes,
            max_receipt_bytes: self.max_receipt_bytes,
        }
    }

    async fn recovery_client(&self, record: &AttemptRecord) -> Result<Client, LifecycleError> {
        record.validate().map_err(LifecycleError::Record)?;
        record
            .verify_location(&self.location)
            .map_err(LifecycleError::Record)?;
        let namespace = self
            .location
            .namespace
            .parse()
            .map_err(|_| LifecycleError::Namespace)?;
        connect_version(
            Path::new(&self.location.socket_path),
            &namespace,
            self.timeout,
        )
        .await
        .map(|(client, _)| client)
        .map_err(|error| LifecycleError::Connect(error.to_string()))
    }
}

#[derive(Debug)]
pub(crate) enum LifecycleError {
    Record(RecordError),
    Namespace,
    Connect(String),
    Transfer(TransferError),
    Image(ImageConfigError),
    Attempt(AttemptError),
    Unready,
}

impl fmt::Display for LifecycleError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Record(error) => error.fmt(out),
            Self::Namespace => out.write_str("invalid containerd namespace"),
            Self::Connect(error) => write!(out, "cannot connect to containerd ({error})"),
            Self::Transfer(error) => error.fmt(out),
            Self::Image(error) => error.fmt(out),
            Self::Attempt(error) => error.fmt(out),
            Self::Unready => out.write_str("containerd function did not become ready"),
        }
    }
}

impl std::error::Error for LifecycleError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Record(error) => Some(error),
            Self::Transfer(error) => Some(error),
            Self::Image(error) => Some(error),
            Self::Attempt(error) => Some(error),
            Self::Namespace | Self::Connect(_) | Self::Unready => None,
        }
    }
}

pub(crate) struct PreparedAttempt {
    record: AttemptRecord,
    image_reference: String,
    image_process: ImageProcess,
}

/// Pull and unpack into the shared image cache, without creating any
/// per-attempt resources. Save the returned record before calling launch.
pub(crate) async fn prepare(
    config: &ContainerdConfig,
    image_reference: &str,
) -> Result<PreparedAttempt, LifecycleError> {
    config.location.validate().map_err(LifecycleError::Record)?;
    let namespace = config
        .location
        .namespace
        .parse()
        .map_err(|_| LifecycleError::Namespace)?;
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .map_err(|error| LifecycleError::Connect(error.to_string()))?;
    pull_overlayfs(
        &client,
        &namespace,
        image_reference,
        config.registry_hosts.as_deref(),
        config.platform.clone(),
        config.timeout,
    )
    .await
    .map_err(LifecycleError::Transfer)?;
    let image = load_image(
        &client,
        &config.location.namespace,
        image_reference,
        &config.platform,
        config.max_blob_bytes,
        config.timeout,
    )
    .await
    .map_err(LifecycleError::Image)?;

    let token: [u8; 16] = rand::random();
    let key = format!("nanofaas-{:032x}", u128::from_be_bytes(token));
    let identity = AttemptIdentity {
        container_id: key.clone(),
        snapshot_key: key.clone(),
        lease_id: key,
        parent_chain_id: image.snapshot_parent,
        token,
    };
    let record = AttemptRecord::pending(config.location.clone(), identity);
    record.validate().map_err(LifecycleError::Record)?;
    Ok(PreparedAttempt {
        record,
        image_reference: image_reference.to_owned(),
        image_process: image.process,
    })
}

impl PreparedAttempt {
    pub(crate) fn record(&self) -> &AttemptRecord {
        &self.record
    }

    /// Encode the PENDING attempt into the catalog's deployment objects map.
    /// This is the narrow facade the coordinator uses; it never imports the
    /// private recovery codec directly.
    pub(crate) fn store_attempt(
        &self,
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(), LifecycleError> {
        crate::containerd_recovery::store(objects, &self.record, max_bytes)
            .map_err(LifecycleError::Record)
    }

    /// Encode the same attempt identity with the PUBLISHED phase. The identity
    /// fields are retained unchanged so recovery observes one owner.
    pub(crate) fn published_objects(
        &self,
        max_bytes: usize,
    ) -> Result<BTreeMap<String, String>, LifecycleError> {
        let mut record = self.record.clone();
        record.phase = AttemptPhase::Published;
        let mut objects = BTreeMap::new();
        crate::containerd_recovery::store(&mut objects, &record, max_bytes)
            .map_err(LifecycleError::Record)?;
        Ok(objects)
    }

    /// Starts one task and returns its invocation endpoint after HTTP readiness.
    pub(crate) async fn launch_ready(
        &self,
        config: &ContainerdConfig,
        spec: &FunctionSpec,
    ) -> Result<String, LifecycleError> {
        let probe = ReadinessProbe::new().map_err(|_| LifecycleError::Unready)?;
        let environment: Vec<_> = runtime_environment(spec, None)
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        let started = self
            .launch(
                config,
                OciProcessOverrides {
                    command: spec
                        .command
                        .as_deref()
                        .filter(|command| !command.is_empty()),
                    environment: &environment,
                    cgroups_path: config.cgroups_path.as_deref(),
                    ..OciProcessOverrides::default()
                },
                spec.resources.as_ref(),
            )
            .await?;
        if started.address.is_unspecified() || started.address.is_loopback() {
            return Err(LifecycleError::Unready);
        }
        let base = host_url(started.address, FUNCTION_PORT);
        if !probe
            .wait_ready(&base, config.timeout, Duration::from_millis(250))
            .await
        {
            return Err(LifecycleError::Unready);
        }
        Ok(format!("{base}/invoke"))
    }

    pub(crate) async fn launch(
        &self,
        config: &ContainerdConfig,
        overrides: OciProcessOverrides<'_>,
        resources: Option<&ResourceSpec>,
    ) -> Result<StartedAttempt, LifecycleError> {
        let client = config.recovery_client(&self.record).await?;
        let identity = &self.record.identity;
        let network = config.network(identity);
        let request = LaunchRequest {
            namespace: &self.record.location.namespace,
            container_id: &identity.container_id,
            owner: identity.token,
            snapshot_id: &identity.snapshot_key,
            lease_id: &identity.lease_id,
            image_reference: &self.image_reference,
            image_process: &self.image_process,
            snapshot_parent: &identity.parent_chain_id,
            max_account_bytes: config.max_account_bytes,
            overrides,
            resources,
            runtime: &config.runtime,
            timeout: config.timeout,
        };
        begin_attempt(&client, &network, request)
            .await
            .map_err(LifecycleError::Attempt)
    }
}

/// Retry cleanup from the persisted identity after checking the exact location.
pub(crate) async fn cleanup(
    config: &ContainerdConfig,
    record: &AttemptRecord,
) -> Result<(), LifecycleError> {
    let client = config.recovery_client(record).await?;
    let identity = &record.identity;
    let network = config.network(identity);
    let request = CleanupRequest {
        namespace: &record.location.namespace,
        container_id: &identity.container_id,
        snapshot_id: &identity.snapshot_key,
        owner: identity.token,
        timeout: config.timeout,
    };
    cleanup_attempt(
        &client,
        &network,
        request,
        &identity.parent_chain_id,
        &identity.lease_id,
    )
    .await
    .map_err(LifecycleError::Attempt)
}
