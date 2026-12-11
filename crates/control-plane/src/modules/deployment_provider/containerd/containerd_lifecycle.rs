//! Compose one containerd attempt. The caller owns catalog commits and readiness.

use std::{
    collections::BTreeMap,
    fmt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::{Mutex as TokioMutex, Notify};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::{Instant, sleep, timeout_at};

use nanofaas_containerd_transport_probe::{
    Client, ImageConfigError, ImageProcess, OciProcessOverrides, Platform, RuntimeOptions,
    TransferError, connect_version, load_image, pull_overlayfs,
};
use nanofaas_protocol::{FunctionSpec, ResourceSpec};

use crate::container_env::runtime_environment;
use crate::container_one_shot::{OneShotLease, OneShotReplica};
use crate::container_ports::{FUNCTION_PORT, host_url};
use crate::container_readiness::ReadinessProbe;
use crate::deployment_result::{CONTAINERD_ATTEMPT_RECORD_KEY, ReplicaStatus};

use crate::containerd_cni_lifecycle::NetworkRequest;
use crate::containerd_recovery::{
    AttemptIdentity, AttemptIntent, AttemptPhase, AttemptRecord, AttemptsRecord, RecordError,
    RecoveryLocation,
};
use crate::containerd_replica::{
    AttemptError, CleanupRequest, LaunchRequest, StartedAttempt, begin_attempt, cleanup_attempt,
    observe_running_attempt,
};
use crate::managed_replica_pool::{
    ManagedReplicaLease, ManagedReplicaPool, per_replica_concurrency, pool_global_limit,
};

/// One-shot deployments use physical SDK receipts instead of ordinary leases.
pub(crate) fn supports_ordinary_dispatch(spec: &FunctionSpec) -> bool {
    !crate::container_one_shot::enabled_for(spec)
}

#[cfg_attr(test, derive(Clone))]
pub(crate) struct ContainerdConfig {
    pub(crate) location: RecoveryLocation,
    pub(crate) plugin_directory: PathBuf,
    pub(crate) config_directory: PathBuf,
    pub(crate) network_name: String,
    pub(crate) callback_url: Option<String>,
    pub(crate) cpuset: Option<String>,
    /// Bounded RPC and management observation timeout.
    pub(crate) timeout: Duration,
    /// Java provider selection probes availability before registration.
    pub(crate) availability_timeout: Option<Duration>,
    pub(crate) stop_timeout: Duration,
    pub(crate) cni_plugin_timeout: Duration,
    pub(crate) readiness_timeout: Duration,
    pub(crate) readiness_poll_interval: Duration,
    pub(crate) max_conflist_bytes: usize,
    pub(crate) max_receipt_bytes: usize,
    pub(crate) max_account_bytes: usize,
    pub(crate) max_blob_bytes: usize,
    pub(crate) registry_hosts: Option<PathBuf>,
    pub(crate) platform: Platform,
    pub(crate) runtime: RuntimeOptions,
    /// Configured cgroupfs parent or systemd slice. Each attempt owns a distinct child.
    pub(crate) cgroups_path: Option<String>,
}

pub(crate) fn from_settings(
    settings: crate::config::ContainerdDeploymentConfig,
) -> Result<ContainerdConfig, String> {
    settings.validate().map_err(|error| error.to_string())?;
    let namespace = settings.namespace;
    if !namespace.bytes().all(|byte| matches!(byte, 0x20..=0x7e)) {
        return Err("nanofaas.containerd.namespace requires an ASCII metadata value".to_owned());
    }
    let (architecture, variant) = match std::env::consts::ARCH {
        "x86_64" => ("amd64", ""),
        "aarch64" => ("arm64", "v8"),
        architecture => {
            return Err(format!(
                "unsupported containerd target architecture {architecture}"
            ));
        }
    };
    for (setting, path) in [
        ("cni-plugin-directory", &settings.cni_plugin_directory),
        ("cni-config-directory", &settings.cni_config_directory),
    ] {
        if !path.is_dir() {
            return Err(format!(
                "nanofaas.containerd.{setting} must point to an existing directory"
            ));
        }
    }
    for path in [&settings.state_directory, &settings.cni_cache_directory] {
        std::fs::create_dir_all(path)
            .map_err(|error| format!("containerd cannot create {}: {error}", path.display()))?;
    }
    let path_text = |path: &Path| path.to_str().expect("validated UTF-8 path").to_owned();
    let location = RecoveryLocation {
        socket_path: path_text(&settings.socket_path),
        namespace,
        state_directory: path_text(&settings.state_directory),
        receipt_directory: path_text(&settings.cni_cache_directory),
    };
    location.validate().map_err(|error| error.to_string())?;
    let runtime = RuntimeOptions {
        no_new_keyring: true,
        binary_name: settings.runtime_binary,
        root: path_text(&settings.state_directory.join("crun")),
        systemd_cgroup: settings.systemd_cgroup,
        ..RuntimeOptions::default()
    };
    Ok(ContainerdConfig {
        location,
        plugin_directory: settings.cni_plugin_directory,
        config_directory: settings.cni_config_directory,
        network_name: settings.network_name,
        callback_url: settings.callback_url,
        cpuset: settings.cpuset,
        timeout: Duration::from_secs(8),
        availability_timeout: Some(settings.availability_timeout),
        stop_timeout: settings.stop_timeout,
        cni_plugin_timeout: settings.cni_plugin_timeout,
        readiness_timeout: settings.readiness_timeout,
        readiness_poll_interval: settings.readiness_poll_interval,
        max_conflist_bytes: 4096,
        max_receipt_bytes: 4096,
        max_account_bytes: 65_536,
        max_blob_bytes: 1_048_576,
        registry_hosts: settings.registry_hosts_directory,
        platform: Platform {
            os: "linux".to_owned(),
            architecture: architecture.to_owned(),
            variant: variant.to_owned(),
            ..Platform::default()
        },
        runtime,
        cgroups_path: Some(settings.cgroups_path),
    })
}

impl ContainerdConfig {
    pub(crate) async fn probe_availability(&self) -> Result<(), LifecycleError> {
        let Some(timeout) = self.availability_timeout else {
            return Ok(());
        };
        let namespace = self
            .location
            .namespace
            .parse()
            .map_err(|_| LifecycleError::Namespace)?;
        connect_version(Path::new(&self.location.socket_path), &namespace, timeout)
            .await
            .map(|_| ())
            .map_err(|error| LifecycleError::Connect(error.to_string()))
    }

    fn attempt_request<'a>(&self, record: &'a AttemptRecord) -> CleanupRequest<'a> {
        CleanupRequest {
            namespace: &record.location.namespace,
            container_id: &record.identity.container_id,
            snapshot_id: &record.identity.snapshot_key,
            owner: record.identity.token,
            timeout: self.timeout,
            stop_timeout: self.stop_timeout,
        }
    }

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
            timeout: self.cni_plugin_timeout,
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
    MissingRecord,
    PendingRecord,
    CleanupIntentRequired,
    DrainPending,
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
            Self::MissingRecord => out.write_str("containerd catalog entry has no owned attempt"),
            Self::PendingRecord => out.write_str("containerd attempt is pending publication"),
            Self::CleanupIntentRequired => {
                out.write_str("containerd removal requires a durable cleanup intent")
            }
            Self::DrainPending => out.write_str("containerd one-shot drain is pending"),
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
            Self::DrainPending => None,
            Self::MissingRecord
            | Self::PendingRecord
            | Self::CleanupIntentRequired
            | Self::Namespace
            | Self::Connect(_)
            | Self::Unready => None,
        }
    }
}

impl LifecycleError {
    pub(crate) fn is_connection_failure(&self) -> bool {
        matches!(self, Self::Connect(_))
    }

    /// A failed Transfer RPC, after local request construction succeeded.
    pub(crate) fn is_image_pull_failure(&self) -> bool {
        matches!(self, Self::Transfer(TransferError::Rpc(_)))
    }

    /// A catalog byte-budget rejection must be reported as a save failure, not
    /// as a runtime/provider failure. Other record errors still fence the
    /// registration before any per-attempt RPC.
    pub(crate) fn is_catalog_size_limit(&self) -> bool {
        matches!(self, Self::Record(RecordError::TooLarge))
    }
}

pub(crate) struct PreparedAttempt {
    record: AttemptRecord,
    image_reference: String,
    image_process: Arc<ImageProcess>,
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

    let record = new_attempt(&config.location, image.snapshot_parent);
    record.validate().map_err(LifecycleError::Record)?;
    Ok(PreparedAttempt {
        record,
        image_reference: image_reference.to_owned(),
        image_process: Arc::new(image.process),
    })
}

/// Generate one exact attempt identity. The token, container id, snapshot key
/// and lease id share the same random value, matching the original single
/// attempt. Callers persist the record before any per-attempt RPC.
fn new_attempt(location: &RecoveryLocation, parent_chain_id: String) -> AttemptRecord {
    let token: [u8; 16] = rand::random();
    let key = format!("nanofaas-{:032x}", u128::from_be_bytes(token));
    AttemptRecord::pending(
        location.clone(),
        AttemptIdentity {
            container_id: key.clone(),
            snapshot_key: key.clone(),
            lease_id: key,
            parent_chain_id,
            token,
        },
    )
}

#[path = "containerd_scale.rs"]
mod scale;

pub(crate) struct ContainerdDriver<'a> {
    pub(crate) config: &'a ContainerdConfig,
    pub(crate) admission: Option<&'a Arc<ContainerdAdmission>>,
}

impl crate::deployment_result::JournaledLifecycle for ContainerdDriver<'_> {
    type Prepared = PreparedDeployment;
    type Ready = ReadyMembership;

    async fn prepare(
        &self,
        image: &str,
        desired: std::num::NonZeroU32,
        max_bytes: usize,
    ) -> Result<
        crate::deployment_result::PreparedJournal<Self::Prepared>,
        crate::deployment_result::JournalPreparationFailure,
    > {
        use crate::deployment_result::{JournalPreparationFailure, PreparedJournal};

        let deployment = prepare_many(self.config, image, desired.get(), max_bytes)
            .await
            .map_err(|error| {
                if error.is_image_pull_failure() {
                    JournalPreparationFailure::ImagePull(error.to_string())
                } else if error.is_catalog_size_limit() {
                    JournalPreparationFailure::Catalog(error.to_string())
                } else {
                    JournalPreparationFailure::Provider
                }
            })?;
        let mut pending = BTreeMap::new();
        deployment
            .store_pending(&mut pending, max_bytes)
            .map_err(|error| JournalPreparationFailure::Catalog(error.to_string()))?;
        let published = deployment
            .published_objects(max_bytes)
            .map_err(|error| JournalPreparationFailure::Catalog(error.to_string()))?;
        Ok(PreparedJournal {
            deployment,
            pending,
            published,
        })
    }

    async fn launch(
        &self,
        deployment: &Self::Prepared,
        spec: &FunctionSpec,
    ) -> Result<(Self::Ready, String), crate::deployment_result::LifecycleOperationFailed> {
        let membership = deployment
            .launch_for_registration(self.config, spec, self.admission)
            .await
            .map_err(|_| crate::deployment_result::LifecycleOperationFailed)?;
        let endpoint = membership
            .endpoint()
            .expect("positive desired count")
            .to_owned();
        Ok((membership, endpoint))
    }

    fn publish(&self, membership: Self::Ready, name: &str, concurrency: i32) -> bool {
        membership.publish(self.admission, name, Some(concurrency), self.config)
    }

    async fn prepare_removal(
        &self,
        function: &str,
        spec: &FunctionSpec,
        existing: &[BTreeMap<String, String>],
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<Vec<String>, String> {
        classify_startup(self.config, existing.iter(), max_bytes)
            .map_err(|error| error.to_string())?;
        if !supports_ordinary_dispatch(spec) {
            drain_one_shot_before_removal(
                self.config,
                objects,
                max_bytes,
                function,
                self.admission.map(Arc::as_ref),
            )
            .await
            .map_err(|error| error.to_string())?;
        }
        prepare_catalog_cleanup(self.config, objects, max_bytes).map_err(|error| error.to_string())
    }

    async fn stop_admission(&self, function: &str, deadline: tokio::time::Instant) {
        if let Some(admission) = self.admission
            && let Some(drain) = admission.close_and_take(function)
        {
            drain.wait(deadline).await;
        }
    }

    async fn cleanup_saved_removal(
        &self,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<Vec<String>, crate::deployment_result::LifecycleOperationFailed> {
        cleanup_catalog_removal(self.config, objects, max_bytes)
            .await
            .map_err(|_| crate::deployment_result::LifecycleOperationFailed)
    }

    async fn scale<F, E>(
        &self,
        request: crate::deployment_result::JournaledScale<'_>,
        persist: impl FnMut(BTreeMap<String, String>, Option<String>) -> F + Send,
    ) -> Result<(), crate::deployment_result::JournaledScaleFailure<E>>
    where
        F: std::future::Future<Output = Result<(), E>> + Send,
        E: Send,
    {
        scale::run(self, request, persist).await
    }
}

/// Shared image metadata and the exact indexed attempts for one desired
/// deployment. `prepare_many` resolves and unpacks the image once, then builds
/// attempts one at a time so an untrusted desired count is bounded by the
/// catalog byte budget rather than preallocated.
pub(crate) struct PreparedDeployment {
    image_reference: String,
    image_process: Arc<ImageProcess>,
    record: AttemptsRecord,
}

/// Admission prepared outside locks and published only after the Desired save.
pub(crate) enum ReadyMembership {
    Ordinary(Vec<RecoveredReplica>),
    OneShot {
        endpoint: String,
        slots: Vec<Arc<OneShotReplica>>,
        probe: ReadinessProbe,
    },
}

impl From<Vec<RecoveredReplica>> for ReadyMembership {
    fn from(members: Vec<RecoveredReplica>) -> Self {
        Self::Ordinary(members)
    }
}

impl ReadyMembership {
    pub(crate) fn endpoint(&self) -> Option<&str> {
        match self {
            Self::Ordinary(members) => members.first().map(|member| member.endpoint.as_str()),
            Self::OneShot { endpoint, .. } => Some(endpoint),
        }
    }

    pub(crate) fn publish(
        self,
        admission: Option<&Arc<ContainerdAdmission>>,
        function: &str,
        concurrency: Option<i32>,
        config: &ContainerdConfig,
    ) -> bool {
        match self {
            Self::Ordinary(members) => {
                if let Some(admission) = admission {
                    admission.replace(function, members, concurrency);
                }
                true
            }
            Self::OneShot { slots, probe, .. } => admission.is_some_and(|admission| {
                admission.install_one_shot(function, slots, &probe, config.readiness_poll_interval)
            }),
        }
    }

    /// Publish growth after the new exact attempts have been saved.
    pub(crate) fn add(
        self,
        admission: Option<&Arc<ContainerdAdmission>>,
        function: &str,
        concurrency: Option<i32>,
    ) -> bool {
        match self {
            Self::Ordinary(members) => {
                if let Some(admission) = admission {
                    admission.add_members(function, members, concurrency);
                }
                true
            }
            Self::OneShot { slots, .. } => {
                admission.is_some_and(|admission| admission.extend_one_shot(function, slots))
            }
        }
    }
}

pub(crate) async fn prove_one_shot_membership(
    members: Vec<RecoveredReplica>,
    admission: &ContainerdAdmission,
) -> Result<ReadyMembership, LifecycleError> {
    let probe = ReadinessProbe::new().map_err(|_| LifecycleError::Unready)?;
    let endpoint = members
        .first()
        .ok_or(LifecycleError::Unready)?
        .endpoint
        .clone();
    let mut slots = Vec::with_capacity(members.len());
    for member in members {
        let base_url = member
            .endpoint
            .strip_suffix("/invoke")
            .ok_or(LifecycleError::Unready)?;
        let incarnation = probe
            .idle_incarnation(base_url)
            .await
            .ok_or(LifecycleError::Unready)?;
        let slot = OneShotReplica::adopt_with_incarnation_and_wake(
            member.attempt_id,
            base_url.to_owned(),
            incarnation,
            admission.one_shot_wake(),
        )
        .ok_or(LifecycleError::Unready)?;
        slots.push(Arc::new(slot));
    }
    Ok(ReadyMembership::OneShot {
        endpoint,
        slots,
        probe,
    })
}

impl PreparedDeployment {
    pub(crate) async fn launch_for_registration(
        &self,
        config: &ContainerdConfig,
        spec: &FunctionSpec,
        admission: Option<&Arc<ContainerdAdmission>>,
    ) -> Result<ReadyMembership, LifecycleError> {
        let members = self.launch_ready(config, spec).await?;
        if crate::container_one_shot::enabled_for(spec) {
            let admission = admission.ok_or(LifecycleError::Unready)?;
            return prove_one_shot_membership(members, admission).await;
        }
        Ok(members.into())
    }

    /// Launch each saved identity using the image metadata shared by the batch.
    pub(crate) async fn launch_ready(
        &self,
        config: &ContainerdConfig,
        spec: &FunctionSpec,
    ) -> Result<Vec<RecoveredReplica>, LifecycleError> {
        let mut members = Vec::new();
        for attempt in self.record.attempts.values() {
            let prepared = PreparedAttempt {
                record: attempt.clone(),
                image_reference: self.image_reference.clone(),
                image_process: Arc::clone(&self.image_process),
            };
            let endpoint = prepared.launch_ready(config, spec).await?;
            members.push(prepared.ready_member(endpoint));
        }
        Ok(members)
    }

    /// Encode every exact attempt under the function-level Cleanup intent. This
    /// is the durable identity that must precede any CNI, lease, snapshot or
    /// task RPC.
    pub(crate) fn store_pending(
        &self,
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(), LifecycleError> {
        crate::containerd_recovery::store(objects, &self.record, max_bytes)
            .map_err(LifecycleError::Record)
    }

    /// Publish one Desired entry with every requested replica marked Published.
    /// The caller saves this only after all launches and readiness checks pass.
    pub(crate) fn published_objects(
        &self,
        max_bytes: usize,
    ) -> Result<BTreeMap<String, String>, LifecycleError> {
        let mut record = self.record.clone();
        record.intent = AttemptIntent::Desired;
        for attempt in record.attempts.values_mut() {
            attempt.phase = AttemptPhase::Published;
        }
        let mut objects = BTreeMap::new();
        crate::containerd_recovery::store(&mut objects, &record, max_bytes)
            .map_err(LifecycleError::Record)?;
        Ok(objects)
    }

    /// Launch only the exact attempt at a fixed index, sharing the batch's
    /// resolved image metadata, and return its ready membership.
    async fn launch_ready_index(
        &self,
        config: &ContainerdConfig,
        spec: &FunctionSpec,
        index: u32,
    ) -> Result<RecoveredReplica, LifecycleError> {
        let attempt = self
            .record
            .attempts
            .get(&index)
            .ok_or(LifecycleError::Unready)?;
        let prepared = PreparedAttempt {
            record: attempt.clone(),
            image_reference: self.image_reference.clone(),
            image_process: Arc::clone(&self.image_process),
        };
        let endpoint = prepared.launch_ready(config, spec).await?;
        Ok(prepared.ready_member(endpoint))
    }

    /// Remove only the exact new attempt at a fixed index after a failed
    /// launch. Its saved Replacing identity remains durable.
    async fn cleanup_index(
        &self,
        config: &ContainerdConfig,
        index: u32,
    ) -> Result<(), LifecycleError> {
        let attempt = self
            .record
            .attempts
            .get(&index)
            .ok_or(LifecycleError::Unready)?;
        cleanup(config, attempt).await
    }
}

/// Measure how many generated attempts fit the catalog byte budget from one
/// resolved attempt. The estimate uses the index-1 encoding; longer indices and
/// separators only add bytes, and the final store enforces the exact budget.
fn attempt_entry_budget(
    first: &PreparedAttempt,
    max_bytes: usize,
) -> Result<usize, LifecycleError> {
    let mut objects = BTreeMap::new();
    let envelope = AttemptsRecord::new(AttemptIntent::Cleanup, BTreeMap::new());
    crate::containerd_recovery::store(&mut objects, &envelope, max_bytes)
        .map_err(LifecycleError::Record)?;
    let envelope_bytes = objects[CONTAINERD_ATTEMPT_RECORD_KEY].len();
    first.store_attempt(&mut objects, max_bytes)?;
    let entry_bytes = objects[CONTAINERD_ATTEMPT_RECORD_KEY].len() - envelope_bytes;
    if entry_bytes == 0 {
        return Err(LifecycleError::Record(RecordError::TooLarge));
    }
    Ok(max_bytes.saturating_sub(envelope_bytes) / entry_bytes)
}

/// Resolve the image once. Bound the number of identities by the catalog
/// byte budget before building the map. All generated attempt payloads here
/// have the same encoded length. Longer indices and commas only add bytes,
/// and the final serialization still enforces the complete catalog budget.
pub(crate) async fn prepare_many(
    config: &ContainerdConfig,
    image_reference: &str,
    desired: u32,
    max_bytes: usize,
) -> Result<PreparedDeployment, LifecycleError> {
    debug_assert!(desired > 0);
    let first = prepare(config, image_reference).await?;
    let entry_budget = attempt_entry_budget(&first, max_bytes)?;
    if desired as usize > entry_budget {
        return Err(LifecycleError::Record(RecordError::TooLarge));
    }
    let parent_chain_id = first.record.identity.parent_chain_id.clone();
    let mut record = AttemptsRecord::new(AttemptIntent::Cleanup, BTreeMap::new());
    record.attempts.insert(1, first.record);
    for index in 2..=desired {
        record.attempts.insert(
            index,
            new_attempt(&config.location, parent_chain_id.clone()),
        );
    }
    Ok(PreparedDeployment {
        image_reference: first.image_reference,
        image_process: first.image_process,
        record,
    })
}

/// The durable final state for a deployment whose resolved desired count is
/// zero. It has no attempts and therefore needs no daemon or image call.
pub(crate) fn empty_desired_objects(
    max_bytes: usize,
) -> Result<BTreeMap<String, String>, LifecycleError> {
    let mut objects = BTreeMap::new();
    crate::containerd_recovery::store(
        &mut objects,
        &AttemptsRecord::new(AttemptIntent::Desired, BTreeMap::new()),
        max_bytes,
    )
    .map_err(LifecycleError::Record)?;
    Ok(objects)
}

/// A validated attempt collection interpreted for one live scale. The catalog
/// owns the durable record; this value never becomes a second desired-count or
/// ownership authority.
pub(crate) struct ScaleAttempts {
    record: AttemptsRecord,
    image: Option<PreparedAttempt>,
}

/// Read and validate the target function's durable record. A Cleanup
/// intent, a Pending attempt or a mismatched recovery location fences the
/// operation before any runtime call.
pub(crate) fn load_scale_attempts(
    config: &ContainerdConfig,
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<ScaleAttempts, LifecycleError> {
    let record = catalog_record(objects, max_bytes)?;
    if record.intent != AttemptIntent::Desired {
        return Err(LifecycleError::PendingRecord);
    }
    record.validate().map_err(LifecycleError::Record)?;
    for attempt in record.attempts.values() {
        attempt
            .verify_location(&config.location)
            .map_err(LifecycleError::Record)?;
        if attempt.phase == AttemptPhase::Pending {
            return Err(LifecycleError::PendingRecord);
        }
    }
    Ok(ScaleAttempts {
        record,
        image: None,
    })
}

impl ScaleAttempts {
    /// True only when the record contains exactly indexes 1..=desired, each
    /// Published. A missing, Replacing or excess index is never converged.
    pub(crate) fn is_converged(&self, desired: u32) -> bool {
        self.record.attempts.len() == desired as usize
            && (1..=desired).all(|index| {
                self.record
                    .attempts
                    .get(&index)
                    .is_some_and(|attempt| attempt.phase == AttemptPhase::Published)
            })
    }

    pub(crate) async fn drain_one_shot_departures(
        &self,
        config: &ContainerdConfig,
        function: &str,
        desired: u32,
        admission: &ContainerdAdmission,
    ) -> Result<(), LifecycleError> {
        if self
            .record
            .attempts
            .range(..=desired)
            .filter(|(_, attempt)| attempt.phase == AttemptPhase::Published)
            .count()
            != desired as usize
        {
            return Err(LifecycleError::DrainPending);
        }
        drain_one_shot_attempts(config, &self.record, function, Some(admission), desired).await
    }

    /// Exact departing indexes, highest first, as the original local provider
    /// removes them.
    pub(crate) fn departing_indices(&self, desired: u32) -> Vec<u32> {
        self.record
            .attempts
            .keys()
            .copied()
            .filter(|index| *index > desired)
            .rev()
            .collect()
    }

    /// Replacing indexes within the desired range that still need a launch. A
    /// missing index was reserved by `prepare_growth`; an existing Replacing
    /// index is the retry of an interrupted launch.
    pub(crate) fn launch_indices(&self, desired: u32) -> Vec<u32> {
        self.record
            .attempts
            .iter()
            .filter(|(index, attempt)| {
                **index <= desired && attempt.phase == AttemptPhase::Replacing
            })
            .map(|(index, _)| *index)
            .collect()
    }

    pub(crate) fn published_indices(&self) -> Vec<u32> {
        self.record
            .attempts
            .iter()
            .filter(|(_, attempt)| attempt.phase == AttemptPhase::Published)
            .map(|(index, _)| *index)
            .collect()
    }

    pub(crate) fn attempt_id(&self, index: u32) -> Option<&str> {
        self.record
            .attempts
            .get(&index)
            .map(|attempt| attempt.identity.container_id.as_str())
    }

    pub(crate) fn mark_published(&mut self, index: u32) -> Result<(), LifecycleError> {
        let attempt = self
            .record
            .attempts
            .get_mut(&index)
            .ok_or(LifecycleError::MissingRecord)?;
        attempt.phase = AttemptPhase::Published;
        Ok(())
    }

    pub(crate) fn mark_retiring(&mut self, index: u32) -> Result<bool, LifecycleError> {
        let attempt = self
            .record
            .attempts
            .get_mut(&index)
            .ok_or(LifecycleError::MissingRecord)?;
        let changed = attempt.phase != AttemptPhase::Replacing;
        attempt.phase = AttemptPhase::Replacing;
        Ok(changed)
    }

    pub(crate) fn remove(&mut self, index: u32) {
        self.record.attempts.remove(&index);
    }

    /// Persist this exact collection under the function-level Desired intent.
    pub(crate) fn store(
        &self,
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(), LifecycleError> {
        crate::containerd_recovery::store(objects, &self.record, max_bytes)
            .map_err(LifecycleError::Record)
    }

    /// Launch one saved attempt using the image metadata resolved by
    /// `prepare_growth`. The exact identity comes from the durable record.
    pub(crate) async fn launch(
        &self,
        config: &ContainerdConfig,
        spec: &FunctionSpec,
        index: u32,
    ) -> Result<RecoveredReplica, LifecycleError> {
        let image = self.image.as_ref().ok_or(LifecycleError::Unready)?;
        let attempt = self
            .record
            .attempts
            .get(&index)
            .ok_or(LifecycleError::MissingRecord)?;
        if let Some(ready) = observe_ready_member(config, attempt).await? {
            return Ok(ready);
        }
        cleanup(config, attempt).await?;
        let prepared = PreparedAttempt {
            record: attempt.clone(),
            image_reference: image.image_reference.clone(),
            image_process: Arc::clone(&image.image_process),
        };
        let endpoint = prepared.launch_ready(config, spec).await?;
        Ok(prepared.ready_member(endpoint))
    }

    /// Retry cleanup against the exact saved identity. This is safe on an
    /// attempt that never reached the daemon because cleanup confirms each
    /// stage before removing an ownership record.
    pub(crate) async fn cleanup_index(
        &self,
        config: &ContainerdConfig,
        index: u32,
    ) -> Result<(), LifecycleError> {
        let attempt = self
            .record
            .attempts
            .get(&index)
            .ok_or(LifecycleError::MissingRecord)?;
        cleanup(config, attempt).await
    }
}

/// Resolve the image once and reserve exact Replacing identities for every
/// missing index within `desired`. Existing Published and Replacing attempts are
/// preserved unchanged. The caller persists the returned collection before
/// calling `launch`; the identity map is bounded by the entry byte budget
/// before it is built, so an untrusted desired count cannot allocate an
/// unbounded map.
pub(crate) async fn prepare_growth(
    config: &ContainerdConfig,
    image_reference: &str,
    objects: &BTreeMap<String, String>,
    desired: u32,
    max_bytes: usize,
) -> Result<ScaleAttempts, LifecycleError> {
    let mut attempts = load_scale_attempts(config, objects, max_bytes)?;
    let needs_launch = (1..=desired).any(|index| {
        attempts
            .record
            .attempts
            .get(&index)
            .is_none_or(|attempt| attempt.phase == AttemptPhase::Replacing)
    });
    if !needs_launch {
        return Ok(attempts);
    }

    let prepared = prepare(config, image_reference).await?;
    let parent_chain_id = prepared.record.identity.parent_chain_id.clone();
    if desired as usize > prepared.entry_budget(max_bytes)? {
        return Err(LifecycleError::Record(RecordError::TooLarge));
    }

    for index in 1..=desired {
        attempts.record.attempts.entry(index).or_insert_with(|| {
            let mut attempt = new_attempt(&config.location, parent_chain_id.clone());
            attempt.phase = AttemptPhase::Replacing;
            attempt
        });
    }
    attempts.image = Some(prepared);
    Ok(attempts)
}

/// Mark exact fixed indices Published in the saved Desired record. Returns
/// whether the encoded record changed; the caller owns the durable save.
fn promote_catalog_attempts(
    objects: &mut BTreeMap<String, String>,
    indices: impl IntoIterator<Item = u32>,
    max_bytes: usize,
) -> Result<bool, LifecycleError> {
    let mut record = catalog_record(objects, max_bytes)?;
    if record.intent != AttemptIntent::Desired {
        return Err(LifecycleError::PendingRecord);
    }
    let mut changed = false;
    for index in indices {
        let attempt = record
            .attempts
            .get_mut(&index)
            .ok_or(LifecycleError::Record(RecordError::InvalidIndex))?;
        if attempt.phase != AttemptPhase::Published {
            attempt.phase = AttemptPhase::Published;
            changed = true;
        }
    }
    if changed {
        crate::containerd_recovery::store(objects, &record, max_bytes)
            .map_err(LifecycleError::Record)?;
    }
    Ok(changed)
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
        crate::containerd_recovery::store_single(
            objects,
            AttemptIntent::Cleanup,
            &self.record,
            max_bytes,
        )
        .map_err(LifecycleError::Record)
    }

    /// How many generated attempts fit the catalog byte budget, measured from
    /// this resolved attempt's encoded size. The caller checks this before
    /// materializing identities for an untrusted desired count.
    fn entry_budget(&self, max_bytes: usize) -> Result<usize, LifecycleError> {
        attempt_entry_budget(self, max_bytes)
    }

    /// Build a batch of fresh identities at the exact fixed indices, reusing
    /// this attempt's resolved image metadata. This has no catalog or daemon
    /// effect; the caller saves the Replacing identities before any launch.
    fn repair_attempts(&self, indices: impl IntoIterator<Item = u32>) -> PreparedDeployment {
        let parent_chain_id = self.record.identity.parent_chain_id.clone();
        let mut attempts = BTreeMap::new();
        for index in indices {
            let attempt = if index == 1 {
                self.record.clone()
            } else {
                new_attempt(&self.record.location, parent_chain_id.clone())
            };
            attempts.insert(index, attempt);
        }
        PreparedDeployment {
            image_reference: self.image_reference.clone(),
            image_process: Arc::clone(&self.image_process),
            record: AttemptsRecord::new(AttemptIntent::Desired, attempts),
        }
    }

    pub(crate) fn ready_member(&self, endpoint: String) -> RecoveredReplica {
        RecoveredReplica {
            attempt_id: self.record.identity.container_id.clone(),
            endpoint,
        }
    }

    /// Starts one task and returns its invocation endpoint after HTTP readiness.
    pub(crate) async fn launch_ready(
        &self,
        config: &ContainerdConfig,
        spec: &FunctionSpec,
    ) -> Result<String, LifecycleError> {
        let environment: Vec<_> = runtime_environment(spec, config.callback_url.as_deref())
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
                    ..OciProcessOverrides::default()
                },
                spec.resources.as_ref(),
            )
            .await?;
        ready_endpoint(config, started).await
    }

    pub(crate) async fn launch(
        &self,
        config: &ContainerdConfig,
        overrides: OciProcessOverrides<'_>,
        resources: Option<&ResourceSpec>,
    ) -> Result<StartedAttempt, LifecycleError> {
        let client = config.recovery_client(&self.record).await?;
        let identity = &self.record.identity;
        let cgroups_path = config.cgroups_path.as_deref().map(|parent| {
            replica_cgroups_path(
                parent,
                &identity.container_id,
                config.runtime.systemd_cgroup,
            )
        });
        let overrides =
            owned_process_overrides(overrides, cgroups_path.as_deref(), config.cpuset.as_deref());
        let network = config.network(identity);
        let request = LaunchRequest {
            namespace: &self.record.location.namespace,
            container_id: &identity.container_id,
            owner: identity.token,
            snapshot_id: &identity.snapshot_key,
            lease_id: &identity.lease_id,
            image_reference: &self.image_reference,
            image_process: self.image_process.as_ref(),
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

fn owned_process_overrides<'a>(
    mut overrides: OciProcessOverrides<'a>,
    cgroups_path: Option<&'a str>,
    configured_cpuset: Option<&'a str>,
) -> OciProcessOverrides<'a> {
    overrides.cgroups_path = cgroups_path;
    if let Some(cpuset) = configured_cpuset.filter(|value| !crate::java_text::java_is_blank(value))
    {
        overrides.cpuset_cpus = Some(cpuset);
    }
    overrides
}

#[cfg(test)]
#[test]
fn configured_cpuset_reaches_the_oci_cpu_resources() {
    use nanofaas_containerd_transport_probe::{ImageUser, compose_oci_spec_any};

    let placement = "user.slice:nanofaas:nanofaas-test";
    for (cpuset, per_attempt, expected) in [
        (Some("2,4-5"), None, Some("2,4-5")),
        (Some("3"), Some("1"), Some("3")),
        (Some("  "), Some("1"), Some("1")),
        (None, None, None),
    ] {
        let overrides = owned_process_overrides(
            OciProcessOverrides {
                cpuset_cpus: per_attempt,
                ..OciProcessOverrides::default()
            },
            Some(placement),
            cpuset,
        );
        let spec = compose_oci_spec_any(&ImageProcess::default(), &ImageUser::default(), overrides)
            .unwrap();
        let spec: serde_json::Value = serde_json::from_slice(&spec.value).unwrap();
        assert_eq!(spec["linux"]["cgroupsPath"], placement);
        assert_eq!(spec["linux"]["resources"]["cpu"]["cpus"].as_str(), expected);
    }
}

fn replica_cgroups_path(parent: &str, attempt: &str, systemd: bool) -> String {
    if systemd {
        format!("{parent}:nanofaas:{attempt}")
    } else {
        format!("{}/{attempt}", parent.trim_end_matches('/'))
    }
}

#[cfg(test)]
#[test]
fn replica_cgroups_path_distinguishes_systemd_and_cgroupfs() {
    assert_eq!(
        replica_cgroups_path("user.slice", "nanofaas-replica1", true),
        "user.slice:nanofaas:nanofaas-replica1"
    );
    assert_eq!(
        replica_cgroups_path("user.slice", "nanofaas-replica2", true),
        "user.slice:nanofaas:nanofaas-replica2"
    );
    assert_eq!(
        replica_cgroups_path("/delegated/", "nanofaas-replica1", false),
        "/delegated/nanofaas-replica1"
    );
}

#[cfg(test)]
#[test]
fn containerd_systemd_scopes_are_distinct_and_survive_catalog_reload() {
    use nanofaas_containerd_transport_probe::{ImageUser, compose_oci_spec_any};
    use std::collections::BTreeSet;

    let location = RecoveryLocation {
        socket_path: "/run/containerd/containerd.sock".into(),
        namespace: "nanofaas".into(),
        state_directory: "/var/lib/nanofaas/state".into(),
        receipt_directory: "/var/lib/nanofaas/cni".into(),
    };
    let other_namespace = RecoveryLocation {
        namespace: "other".into(),
        ..location.clone()
    };
    let other_socket = RecoveryLocation {
        socket_path: "/run/other/containerd.sock".into(),
        ..location.clone()
    };
    let oci_scope = |attempt: &AttemptRecord| {
        let path = replica_cgroups_path("user.slice", &attempt.identity.container_id, true);
        let overrides = owned_process_overrides(OciProcessOverrides::default(), Some(&path), None);
        let spec = compose_oci_spec_any(&ImageProcess::default(), &ImageUser::default(), overrides)
            .unwrap();
        serde_json::from_slice::<serde_json::Value>(&spec.value).unwrap()["linux"]["cgroupsPath"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let mut scopes = BTreeSet::new();
    for configured in [&location, &location, &other_namespace, &other_socket] {
        let mut attempt = new_attempt(configured, "parent-snapshot".into());
        attempt.phase = AttemptPhase::Published;
        let scope = oci_scope(&attempt);
        assert_eq!(
            scope,
            format!("user.slice:nanofaas:{}", attempt.identity.container_id)
        );
        assert!(scopes.insert(scope.clone()));

        let mut objects = BTreeMap::new();
        crate::containerd_recovery::store_single(
            &mut objects,
            AttemptIntent::Desired,
            &attempt,
            4096,
        )
        .unwrap();
        let recovered = crate::containerd_recovery::read_single(&objects, 4096)
            .unwrap()
            .unwrap();
        assert_eq!(recovered.verify_location(configured), Ok(()));
        assert_eq!(oci_scope(&recovered), scope);
    }
}

/// One exact owned replica recovered for ordinary admission. The immutable
/// attempt ID, never the address, is the pool key.
pub(crate) struct RecoveredReplica {
    attempt_id: String,
    pub(crate) endpoint: String,
}

impl RecoveredReplica {
    pub(crate) fn attempt_id(&self) -> &str {
        &self.attempt_id
    }
}

/// Observe every attempt of a desired multi-replica deployment. A failed or
/// unknown observation fails the whole membership; it never authorizes a
/// replacement or cleanup. Observations run before any admission lock.
pub(crate) async fn recover_desired_membership(
    config: &ContainerdConfig,
    objects: &BTreeMap<String, String>,
    desired: u32,
    max_bytes: usize,
) -> Result<Vec<RecoveredReplica>, LifecycleError> {
    let record = catalog_record(objects, max_bytes)?;
    if record.intent != AttemptIntent::Desired {
        return Err(LifecycleError::PendingRecord);
    }
    if record.attempts.len() != desired as usize {
        return Err(LifecycleError::Unready);
    }
    let mut members = Vec::with_capacity(record.attempts.len());
    for (index, (stored_index, attempt)) in (1..=desired).zip(&record.attempts) {
        if index != *stored_index || attempt.phase != AttemptPhase::Published {
            return Err(LifecycleError::Unready);
        }
        let member = observe_ready_member(config, attempt)
            .await?
            .ok_or(LifecycleError::Unready)?;
        members.push(member);
    }
    Ok(members)
}

/// One bounded receipt observer for the private containerd one-shot
/// membership. The task owns a weak edge to the admission, so dropping the
/// composition ends the loop without a task per attempt. It waits on the
/// membership's buffered send wake: an idle or ordinary composition performs
/// no receipt probe, and each pass scans only slots currently in Sent state.
struct ReleaseObserver {
    abort: AbortHandle,
    handle: TokioMutex<Option<JoinHandle<()>>>,
}

#[derive(Default)]
enum ObserverLifecycle {
    #[default]
    Idle,
    Running(Arc<ReleaseObserver>),
    Closed(Option<Arc<ReleaseObserver>>),
}

/// Derived membership for the private containerd composition. The catalog
/// owns durable attempts. One-shot slots share the observer's buffered wake.
#[derive(Default)]
pub(crate) struct ContainerdAdmission {
    functions: Mutex<BTreeMap<String, FunctionMembership>>,
    wake: Arc<Notify>,
    slot_changed: Arc<Notify>,
    observer: Mutex<ObserverLifecycle>,
}

impl Drop for ContainerdAdmission {
    fn drop(&mut self) {
        self.begin_shutdown();
    }
}

enum FunctionMembership {
    Ordinary(OrdinaryMembership),
    /// Admission for replicas that prove physical handler release.
    OneShot(Vec<Arc<OneShotReplica>>),
}

struct OrdinaryMembership {
    pool: Arc<ManagedReplicaPool>,
    endpoints: BTreeMap<String, String>,
}

impl FunctionMembership {
    fn ordinary() -> Self {
        Self::Ordinary(OrdinaryMembership {
            pool: Arc::new(ManagedReplicaPool::new()),
            endpoints: BTreeMap::new(),
        })
    }
}

impl crate::deployment_result::ReplicaAdmission for ContainerdAdmission {
    type Lease = ContainerdLease;

    fn try_acquire_replica(
        &self,
        attempt: crate::deployment_result::ReplicaAttempt<'_>,
    ) -> Option<Self::Lease> {
        self.acquire(attempt.function, attempt.execution_id, attempt.attempt)
    }
}

impl crate::deployment_result::ReplicaReleaseWait for ContainerdAdmission {
    async fn wait_for_releasing_replica(
        &self,
        attempt: crate::deployment_result::ReplicaAttempt<'_>,
        deadline: tokio::time::Instant,
    ) -> Option<Self::Lease> {
        self.acquire_releasing_one_shot(
            attempt.function,
            attempt.execution_id,
            attempt.attempt,
            deadline,
        )
        .await
    }
}

impl ContainerdAdmission {
    /// The single buffered wake shared by this composition's one-shot slots.
    /// A slot built for this admission uses this handle so
    /// a sent dispatch wakes the bounded observer.
    pub(crate) fn one_shot_wake(&self) -> Arc<Notify> {
        Arc::clone(&self.wake)
    }

    fn spawn_release_observer(
        self: &Arc<Self>,
        readiness: &ReadinessProbe,
        poll_interval: Duration,
    ) -> Arc<ReleaseObserver> {
        let wake = Arc::clone(&self.wake);
        let slot_changed = Arc::clone(&self.slot_changed);
        let weak = Arc::downgrade(self);
        let readiness = readiness.clone();
        let interval = poll_interval.max(Duration::from_millis(1));
        let handle = tokio::spawn(async move {
            loop {
                wake.notified().await;
                loop {
                    let Some(admission) = weak.upgrade() else {
                        return;
                    };
                    let slots = admission.sent_slots();
                    if slots.is_empty() {
                        break;
                    }
                    // Receipt I/O owns only the exact slot snapshot.
                    drop(admission);
                    for slot in slots {
                        if slot.observe_release(&readiness).await {
                            slot_changed.notify_waiters();
                        }
                    }
                    sleep(interval).await;
                }
            }
        });
        Arc::new(ReleaseObserver {
            abort: handle.abort_handle(),
            handle: TokioMutex::new(Some(handle)),
        })
    }

    /// Clone only sent slots. Reserved and idle slots never allocate or probe.
    fn sent_slots(&self) -> Vec<Arc<OneShotReplica>> {
        let functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut slots = Vec::new();
        for membership in functions.values() {
            if let FunctionMembership::OneShot(one_shot) = membership {
                slots.extend(one_shot.iter().filter(|slot| slot.is_sent()).cloned());
            }
        }
        slots
    }

    /// Fence one-shot slots and abort receipt I/O. Installation and shutdown
    /// take the observer mutex before the membership mutex.
    pub(crate) fn begin_shutdown(&self) {
        let mut lifecycle = self
            .observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if matches!(*lifecycle, ObserverLifecycle::Closed(_)) {
            return;
        }
        let functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for membership in functions.values() {
            if let FunctionMembership::OneShot(slots) = membership {
                for slot in slots {
                    slot.begin_drain();
                }
            }
        }
        let observer = match &*lifecycle {
            ObserverLifecycle::Running(observer) => {
                observer.abort.abort();
                Some(Arc::clone(observer))
            }
            _ => None,
        };
        *lifecycle = ObserverLifecycle::Closed(observer);
        self.slot_changed.notify_waiters();
    }

    /// Keep the join handle owned by the admission if awaiting it is cancelled.
    pub(crate) async fn join_shutdown(&self) -> Result<(), String> {
        self.begin_shutdown();
        let observer = {
            let lifecycle = self
                .observer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match &*lifecycle {
                ObserverLifecycle::Closed(Some(observer)) => Arc::clone(observer),
                _ => return Ok(()),
            }
        };
        let mut handle = observer.handle.lock().await;
        let Some(join) = handle.as_mut() else {
            return Ok(());
        };
        let result = (&mut *join).await;
        handle.take();
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(format!("one-shot release observer failed: {error}")),
        }
    }

    pub(crate) fn can_grow_one_shot(
        &self,
        function: &str,
        attempts: &ScaleAttempts,
        starting_empty: bool,
    ) -> bool {
        let functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let published = attempts.published_indices();
        if starting_empty != published.is_empty() {
            return false;
        }
        let slots = match functions.get(function) {
            Some(FunctionMembership::OneShot(slots)) => slots,
            Some(FunctionMembership::Ordinary(_)) => return false,
            None => return starting_empty,
        };
        slots.len() == published.len()
            && published.into_iter().all(|index| {
                attempts.attempt_id(index).is_some_and(|id| {
                    slots
                        .iter()
                        .any(|slot| slot.engine_id() == id && slot.routable())
                })
            })
    }

    fn extend_one_shot(&self, function: &str, new_slots: Vec<Arc<OneShotReplica>>) -> bool {
        let observer = self
            .observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !matches!(*observer, ObserverLifecycle::Running(_)) {
            return false;
        }
        let mut functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(FunctionMembership::OneShot(slots)) = functions.get_mut(function) else {
            return false;
        };
        if new_slots
            .iter()
            .any(|new| slots.iter().any(|old| old.engine_id() == new.engine_id()))
        {
            return false;
        }
        slots.extend(new_slots);
        true
    }

    fn fence_one_shot(
        &self,
        function: &str,
        record: &AttemptsRecord,
        keep: u32,
    ) -> Result<Option<Vec<Arc<OneShotReplica>>>, LifecycleError> {
        let functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let slots = match functions.get(function) {
            Some(FunctionMembership::OneShot(slots)) => slots,
            Some(FunctionMembership::Ordinary(_)) => return Err(LifecycleError::DrainPending),
            None => return Ok(None),
        };
        let mut departing = Vec::new();
        let mut survivors = 0;
        for slot in slots {
            let Some((&index, attempt)) = record
                .attempts
                .iter()
                .find(|(_, attempt)| slot.engine_id() == attempt.identity.container_id)
            else {
                return Err(LifecycleError::DrainPending);
            };
            if index <= keep {
                if attempt.phase != AttemptPhase::Published || !slot.routable() {
                    return Err(LifecycleError::DrainPending);
                }
                survivors += 1;
            } else {
                if attempt.phase != AttemptPhase::Published && slot.routable() {
                    return Err(LifecycleError::DrainPending);
                }
                departing.push(Arc::clone(slot));
            }
        }
        if survivors != keep {
            return Err(LifecycleError::DrainPending);
        }
        for slot in &departing {
            slot.begin_drain();
        }
        if !departing.is_empty() {
            self.slot_changed.notify_waiters();
        }
        Ok(Some(departing))
    }

    /// The one-shot drain precedes the durable cleanup intent; the ordinary
    /// drain remains after the save. Both memberships leave admission here.
    pub(crate) fn close_and_take(&self, function: &str) -> Option<ContainerdDrain> {
        let membership = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(function)?;
        match membership {
            FunctionMembership::Ordinary(membership) => {
                membership.pool.close();
                Some(ContainerdDrain(membership))
            }
            FunctionMembership::OneShot(_) => {
                self.slot_changed.notify_waiters();
                None
            }
        }
    }

    /// Replace one function's derived membership. Callers observe first and
    /// hold no catalog, registry or admission lock across runtime I/O.
    pub(crate) fn replace(
        &self,
        function: &str,
        members: Vec<RecoveredReplica>,
        configured_concurrency: Option<i32>,
    ) {
        let mut functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let membership = match functions
            .entry(function.to_owned())
            .or_insert_with(FunctionMembership::ordinary)
        {
            FunctionMembership::Ordinary(membership) => membership,
            FunctionMembership::OneShot(_) => return,
        };
        let ids = members
            .iter()
            .map(|member| member.attempt_id.clone())
            .collect::<Vec<_>>();
        membership.endpoints = members
            .into_iter()
            .map(|member| (member.attempt_id, member.endpoint))
            .collect();
        let per_replica = per_replica_concurrency(configured_concurrency);
        membership
            .pool
            .update_limits(
                pool_global_limit(ids.len(), per_replica),
                per_replica as usize,
            )
            .expect("ordinary pool limits are positive");
        membership.pool.update_backends(ids);
    }

    /// Publish newly ready members while preserving every surviving slot. The
    /// caller persists Published identities first; this only mirrors derived
    /// membership and performs no I/O.
    pub(crate) fn add_members(
        &self,
        function: &str,
        members: Vec<RecoveredReplica>,
        configured_concurrency: Option<i32>,
    ) {
        let mut functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let membership = match functions
            .entry(function.to_owned())
            .or_insert_with(FunctionMembership::ordinary)
        {
            FunctionMembership::Ordinary(membership) => membership,
            FunctionMembership::OneShot(_) => return,
        };
        for member in members {
            membership
                .endpoints
                .insert(member.attempt_id, member.endpoint);
        }
        let per_replica = per_replica_concurrency(configured_concurrency);
        let ids = membership.endpoints.keys().cloned().collect::<Vec<_>>();
        membership
            .pool
            .update_limits(
                pool_global_limit(ids.len(), per_replica),
                per_replica as usize,
            )
            .expect("ordinary pool limits are positive");
        membership.pool.update_backends(ids);
    }

    /// Withdraw exactly the departing attempt identities after their durable
    /// cleanup was saved. Surviving slots keep their admission state.
    pub(crate) fn remove_members(
        &self,
        function: &str,
        attempt_ids: &[String],
        configured_concurrency: Option<i32>,
    ) {
        let mut functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let membership = match functions.get_mut(function) {
            Some(FunctionMembership::Ordinary(membership)) => membership,
            Some(FunctionMembership::OneShot(slots)) => {
                slots.retain(|slot| {
                    let Some(id) = attempt_ids
                        .iter()
                        .find(|id| id.as_str() == slot.engine_id())
                    else {
                        return true;
                    };
                    !slot.confirm_removed(id)
                });
                self.slot_changed.notify_waiters();
                return;
            }
            None => return,
        };
        for attempt_id in attempt_ids {
            membership.endpoints.remove(attempt_id);
        }
        let per_replica = per_replica_concurrency(configured_concurrency);
        let ids = membership.endpoints.keys().cloned().collect::<Vec<_>>();
        membership
            .pool
            .update_limits(
                pool_global_limit(ids.len(), per_replica),
                per_replica as usize,
            )
            .expect("ordinary pool limits are positive");
        membership.pool.update_backends(ids);
    }

    /// Fence the exact slot and wait for its physical leases through the
    /// existing pool drain, with no membership mutex held across the wait.
    pub(crate) async fn drain(&self, function: &str, attempt_id: &str, budget: Duration) -> bool {
        let pool = {
            let functions = self
                .functions
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let membership = match functions.get(function) {
                Some(FunctionMembership::Ordinary(membership)) => membership,
                Some(FunctionMembership::OneShot(_)) => return false,
                None => return true,
            };
            membership.pool.begin_drain(attempt_id);
            Arc::clone(&membership.pool)
        };
        let drained = pool
            .wait_drained(attempt_id, tokio::time::Instant::now() + budget)
            .await;
        if !drained {
            pool.cancel_drain(attempt_id);
        }
        drained
    }

    /// Observed endpoint for one exact attempt ID, never inferred from a
    /// runtime prefix.
    pub(crate) fn endpoint_for(&self, function: &str, attempt_id: &str) -> Option<String> {
        let functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match functions.get(function)? {
            FunctionMembership::Ordinary(membership) => {
                membership.endpoints.get(attempt_id).cloned()
            }
            FunctionMembership::OneShot(_) => None,
        }
    }

    pub(crate) fn tracked_attempts(&self, function: &str) -> Vec<String> {
        self.functions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(function)
            .map(|membership| match membership {
                FunctionMembership::Ordinary(membership) => {
                    membership.endpoints.keys().cloned().collect()
                }
                FunctionMembership::OneShot(slots) => {
                    let mut attempts: Vec<_> = slots
                        .iter()
                        .map(|slot| slot.engine_id().to_owned())
                        .collect();
                    attempts.sort_unstable();
                    attempts
                }
            })
            .unwrap_or_default()
    }

    /// Reserve one exact physical slot. The admission mutex serializes the
    /// function-wide duplicate-execution check with the reservation, so an
    /// execution that already owns a slot cannot claim another attempt or
    /// replica before its receipt releases the original slot.
    pub(crate) fn acquire(
        &self,
        function: &str,
        execution_id: &str,
        attempt: i32,
    ) -> Option<ContainerdLease> {
        let functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match functions.get(function)? {
            FunctionMembership::Ordinary(membership) => {
                let lease = membership.pool.acquire()?;
                let endpoint = membership.endpoints.get(lease.backend()).cloned()?;
                Some(ContainerdLease::Ordinary { lease, endpoint })
            }
            FunctionMembership::OneShot(slots) => {
                if slots.iter().any(|slot| slot.owns_execution(execution_id)) {
                    return None;
                }
                slots
                    .iter()
                    .find_map(|slot| slot.acquire(execution_id, attempt))
                    .map(ContainerdLease::OneShot)
            }
        }
    }

    /// Wait only for slots in the original membership. Holding an Arc keeps
    /// identity stable, but reservation still requires membership under lock.
    pub(crate) async fn acquire_releasing_one_shot(
        &self,
        function: &str,
        execution_id: &str,
        attempt: i32,
        mut deadline: Instant,
    ) -> Option<ContainerdLease> {
        let mut original: Option<Vec<Arc<OneShotReplica>>> = None;
        loop {
            let changed = self.slot_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let functions = self
                    .functions
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let FunctionMembership::OneShot(slots) = functions.get(function)? else {
                    return None;
                };
                let now = Instant::now();
                if now >= deadline || slots.iter().any(|slot| slot.owns_execution(execution_id)) {
                    return None;
                }
                let mut candidates = slots.iter().filter(|slot| {
                    original
                        .as_ref()
                        .is_none_or(|old| old.iter().any(|previous| Arc::ptr_eq(previous, slot)))
                });
                // Snapshot the pending releases before trying the slots: the
                // observer can clear occupancy without the membership lock.
                let until = candidates
                    .clone()
                    .filter_map(|slot| slot.release_wait_until(now))
                    .max();
                if let Some(lease) = candidates.find_map(|slot| slot.acquire(execution_id, attempt))
                {
                    return (Instant::now() < deadline).then_some(ContainerdLease::OneShot(lease));
                }
                deadline = deadline.min(until?);
                original.get_or_insert_with(|| slots.clone());
            }
            timeout_at(deadline, changed).await.ok()?;
        }
    }

    /// Install verified one-shot slots after the catalog has saved ownership.
    /// Slots share the admission's wake and the single receipt observer.
    pub(crate) fn install_one_shot(
        self: &Arc<Self>,
        function: &str,
        slots: Vec<Arc<OneShotReplica>>,
        readiness: &ReadinessProbe,
        poll_interval: Duration,
    ) -> bool {
        let mut lifecycle = self
            .observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if matches!(*lifecycle, ObserverLifecycle::Closed(_)) {
            return false;
        }
        let mut functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let vacant = match functions.get(function) {
            None => true,
            Some(FunctionMembership::Ordinary(membership)) => membership.endpoints.is_empty(),
            Some(FunctionMembership::OneShot(slots)) => slots.is_empty(),
        };
        if !vacant {
            return false;
        }
        functions.insert(function.to_owned(), FunctionMembership::OneShot(slots));
        drop(functions);
        if matches!(*lifecycle, ObserverLifecycle::Idle) {
            *lifecycle =
                ObserverLifecycle::Running(self.spawn_release_observer(readiness, poll_interval));
        }
        true
    }
}

#[cfg(test)]
#[path = "../../../../tests/support/containerd_one_shot_observer.rs"]
mod one_shot_observer_tests;

/// Membership detached from the admission lock for an explicit drain.
pub(crate) struct ContainerdDrain(OrdinaryMembership);

impl ContainerdDrain {
    /// A timeout ends draining and leaves the caller free to remove resources.
    pub(crate) async fn wait(&self, deadline: tokio::time::Instant) {
        for backend in self.0.endpoints.keys() {
            if !self.0.pool.wait_drained(backend, deadline).await {
                break;
            }
        }
    }
}

pub(crate) enum ContainerdLease {
    Ordinary {
        lease: ManagedReplicaLease,
        endpoint: String,
    },
    OneShot(OneShotLease),
}

impl crate::deployment_result::DispatchReplica for ContainerdLease {
    fn endpoint_url(&self) -> String {
        Self::endpoint_url(self)
    }

    fn mark_dispatched(&mut self) -> bool {
        Self::mark_dispatched(self)
    }
}

impl ContainerdLease {
    pub(crate) fn endpoint_url(&self) -> String {
        match self {
            Self::Ordinary { endpoint, .. } => endpoint.clone(),
            Self::OneShot(lease) => lease.endpoint_url(),
        }
    }

    pub(crate) fn mark_dispatched(&mut self) -> bool {
        match self {
            Self::Ordinary { lease, .. } => lease.mark_dispatched(),
            Self::OneShot(lease) => lease.mark_dispatched(),
        }
    }
}

#[cfg(test)]
pub(crate) async fn recover_ready_endpoint(
    config: &ContainerdConfig,
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<Option<String>, LifecycleError> {
    Ok(recover_single_member(config, objects, max_bytes)
        .await?
        .map(|member| member.endpoint))
}

/// Observe a published or replacing attempt without mutating runtime state.
/// A verified absent, created or stopped task returns `None`.
pub(crate) async fn recover_single_member(
    config: &ContainerdConfig,
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<Option<RecoveredReplica>, LifecycleError> {
    let record = catalog_record(objects, max_bytes)?;
    if record.intent == AttemptIntent::Cleanup {
        return Err(LifecycleError::PendingRecord);
    }
    let attempt = record.single_attempt().map_err(LifecycleError::Record)?;
    if attempt.phase == AttemptPhase::Pending {
        return Err(LifecycleError::PendingRecord);
    }
    observe_ready_member(config, attempt).await
}

/// Count healthy, exact tracked attempts without extending startup readiness
/// waits to a management read. Reserved but unpublished attempts are excluded.
pub(crate) async fn observe_tracked_replicas(
    config: &ContainerdConfig,
    objects: &BTreeMap<String, String>,
    tracked: &[String],
    max_bytes: usize,
) -> Result<ReplicaStatus, LifecycleError> {
    let record = catalog_record(objects, max_bytes)?;
    if record.intent != AttemptIntent::Desired {
        return Err(LifecycleError::PendingRecord);
    }
    let attempts = record
        .attempts
        .values()
        .filter(|attempt| {
            tracked
                .binary_search(&attempt.identity.container_id)
                .is_ok()
        })
        .collect::<Vec<_>>();
    if attempts.len() != tracked.len() {
        return Err(LifecycleError::Unready);
    }
    if attempts.is_empty() {
        return Ok(ReplicaStatus {
            desired_replicas: 0,
            ready_replicas: 0,
        });
    }
    let probe = ReadinessProbe::new().map_err(|_| LifecycleError::Unready)?;
    let ready_replicas = tokio::time::timeout(config.timeout, async {
        let mut ready = 0;
        for attempt in attempts {
            if let Ok(Some(task)) = observe_owned_attempt(config, attempt).await {
                let address = task.address.to_canonical();
                if !address.is_unspecified()
                    && !address.is_loopback()
                    && probe.ready_now(&host_url(address, FUNCTION_PORT)).await
                {
                    ready += 1;
                }
            }
        }
        ready
    })
    .await
    .map_err(|_| LifecycleError::Unready)?;
    let desired_replicas = i32::try_from(tracked.len()).map_err(|_| LifecycleError::Unready)?;
    Ok(ReplicaStatus {
        desired_replicas,
        ready_replicas,
    })
}

async fn observe_owned_attempt(
    config: &ContainerdConfig,
    attempt: &AttemptRecord,
) -> Result<Option<StartedAttempt>, LifecycleError> {
    let client = config.recovery_client(attempt).await?;
    let network = config.network(&attempt.identity);
    observe_running_attempt(&client, &network, config.attempt_request(attempt))
        .await
        .map_err(LifecycleError::Attempt)
}

async fn observe_idle_owned_attempt(
    config: &ContainerdConfig,
    attempt: &AttemptRecord,
    probe: &ReadinessProbe,
) -> Result<Option<StartedAttempt>, LifecycleError> {
    let owned = observe_owned_attempt(config, attempt).await?;
    if let Some(task) = &owned {
        let address = task.address.to_canonical();
        if address.is_unspecified()
            || address.is_loopback()
            || probe
                .idle_incarnation(&host_url(address, FUNCTION_PORT))
                .await
                .is_none()
        {
            return Err(LifecycleError::DrainPending);
        }
    }
    Ok(owned)
}

async fn observe_ready_member(
    config: &ContainerdConfig,
    attempt: &AttemptRecord,
) -> Result<Option<RecoveredReplica>, LifecycleError> {
    let observed = observe_owned_attempt(config, attempt).await?;
    let Some(started) = observed else {
        return Ok(None);
    };
    Ok(Some(RecoveredReplica {
        attempt_id: attempt.identity.container_id.clone(),
        endpoint: ready_endpoint(config, started).await?,
    }))
}

/// Verified readiness plus the optional batch whose identities must be saved
/// before launch. The catalog remains the owner of the saved count and phases.
pub(crate) struct StartupRestore {
    members: BTreeMap<u32, RecoveredReplica>,
    replacement: Option<PreparedDeployment>,
    changed: bool,
}

impl StartupRestore {
    pub(crate) fn must_save_before_launch(&self) -> bool {
        self.replacement.is_some()
    }

    pub(crate) async fn finish(
        mut self,
        config: &ContainerdConfig,
        spec: &FunctionSpec,
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(Vec<RecoveredReplica>, bool), String> {
        if let Some(batch) = self.replacement {
            for index in batch.record.attempts.keys().copied() {
                match batch.launch_ready_index(config, spec, index).await {
                    Ok(member) => {
                        self.members.insert(index, member);
                    }
                    Err(launch) => {
                        return Err(match batch.cleanup_index(config, index).await {
                            Ok(()) => launch.to_string(),
                            Err(cleanup) => format!("{launch} (cleanup failed: {cleanup})"),
                        });
                    }
                }
            }
        }
        let promoted = promote_catalog_attempts(objects, self.members.keys().copied(), max_bytes)
            .map_err(|error| error.to_string())?;
        Ok((
            self.members.into_values().collect(),
            self.changed || promoted,
        ))
    }
}

/// Observe each retained attempt before authorizing any cleanup. The caller
/// preflights duplicate claims across functions before calling this function.
/// Failed cleanup leaves the caller's original durable snapshot authoritative.
pub(crate) async fn plan_startup_restore(
    config: &ContainerdConfig,
    spec: &FunctionSpec,
    objects: &mut BTreeMap<String, String>,
    desired: u32,
    max_bytes: usize,
) -> Result<StartupRestore, String> {
    let mut record = catalog_record(objects, max_bytes).map_err(|error| error.to_string())?;
    if record.intent != AttemptIntent::Desired {
        return Err(LifecycleError::PendingRecord.to_string());
    }
    for attempt in record.attempts.values() {
        if attempt.phase == AttemptPhase::Pending {
            return Err(LifecycleError::PendingRecord.to_string());
        }
        attempt
            .verify_location(&config.location)
            .map_err(|error| error.to_string())?;
    }

    let one_shot_probe = if supports_ordinary_dispatch(spec) || record.attempts.is_empty() {
        None
    } else {
        Some(ReadinessProbe::new().map_err(|error| error.to_string())?)
    };
    let mut members = BTreeMap::new();
    for (&index, attempt) in &record.attempts {
        // Read all live one-shot attempts, including retiring indexes, before
        // either reserving a replacement or cleaning up an old identity.
        if let Some(probe) = &one_shot_probe {
            let owned = observe_idle_owned_attempt(config, attempt, probe)
                .await
                .map_err(|error| error.to_string())?;
            if index <= desired
                && let Some(started) = owned
            {
                let endpoint = ready_endpoint(config, started)
                    .await
                    .map_err(|error| error.to_string())?;
                members.insert(
                    index,
                    RecoveredReplica {
                        attempt_id: attempt.identity.container_id.clone(),
                        endpoint,
                    },
                );
            }
            continue;
        }
        if index <= desired
            && let Some(member) = observe_ready_member(config, attempt)
                .await
                .map_err(|error| error.to_string())?
        {
            members.insert(index, member);
        }
    }

    let replacement = if members.len() == desired as usize {
        None
    } else {
        let image = spec
            .image
            .as_deref()
            .filter(|image| !image.trim().is_empty())
            .ok_or("containerd repair has no image")?;
        let prepared = prepare(config, image)
            .await
            .map_err(|error| error.to_string())?;
        if desired as usize
            > prepared
                .entry_budget(max_bytes)
                .map_err(|error| error.to_string())?
        {
            return Err(LifecycleError::Record(RecordError::TooLarge).to_string());
        }
        Some(prepared.repair_attempts((1..=desired).filter(|index| !members.contains_key(index))))
    };

    let departing: Vec<_> = record
        .attempts
        .keys()
        .copied()
        .rev()
        .filter(|index| !members.contains_key(index))
        .collect();
    let mut retired = Vec::with_capacity(departing.len());
    for index in departing {
        retired.push(
            record
                .attempts
                .remove(&index)
                .expect("known departing index"),
        );
    }
    if let Some(batch) = &replacement {
        for (&index, attempt) in &batch.record.attempts {
            let mut reserved = attempt.clone();
            reserved.phase = AttemptPhase::Replacing;
            record.attempts.insert(index, reserved);
        }
    }
    let changed = !retired.is_empty() || replacement.is_some();
    if changed {
        // Check the complete record before destroying old identities.
        crate::containerd_recovery::store(objects, &record, max_bytes)
            .map_err(|error| error.to_string())?;
    }
    for attempt in retired {
        cleanup(config, &attempt)
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(StartupRestore {
        members,
        replacement,
        changed,
    })
}

/// Remove the exact single attempt owned by a replacement record.
pub(crate) async fn cleanup_catalog_attempt(
    config: &ContainerdConfig,
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<(), LifecycleError> {
    let record = catalog_record(objects, max_bytes)?;
    let attempt = record.single_attempt().map_err(LifecycleError::Record)?;
    cleanup(config, attempt).await
}

/// A saved Cleanup intent can be replayed as soon as the process restarts.
/// Establish drain evidence before writing it for a live one-shot deployment.
pub(crate) async fn drain_one_shot_before_removal(
    config: &ContainerdConfig,
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
    function: &str,
    admission: Option<&ContainerdAdmission>,
) -> Result<(), LifecycleError> {
    let record = catalog_record(objects, max_bytes)?;
    for attempt in record.attempts.values() {
        attempt
            .verify_location(&config.location)
            .map_err(LifecycleError::Record)?;
    }
    if record.intent == AttemptIntent::Cleanup || record.attempts.is_empty() {
        return Ok(());
    }

    drain_one_shot_attempts(config, &record, function, admission, 0).await
}

async fn drain_one_shot_attempts(
    config: &ContainerdConfig,
    record: &AttemptsRecord,
    function: &str,
    admission: Option<&ContainerdAdmission>,
    keep: u32,
) -> Result<(), LifecycleError> {
    let probe = ReadinessProbe::new().map_err(|_| LifecycleError::DrainPending)?;
    let deadline = tokio::time::Instant::now() + config.readiness_timeout;
    let slots = admission
        .map(|admission| admission.fence_one_shot(function, record, keep))
        .transpose()?
        .flatten();
    if keep != 0 && slots.is_none() {
        return Err(LifecycleError::DrainPending);
    }
    let slots = slots.unwrap_or_default();
    for slot in &slots {
        if !slot.wait_drained(&probe, deadline).await {
            return Err(LifecycleError::DrainPending);
        }
    }

    // Startup can leave a function unavailable without local slots. A live
    // owned task still needs positive SDK proof, even when nobody can route to it.
    tokio::time::timeout_at(deadline, async {
        use std::ops::Bound::{Excluded, Unbounded};
        for (_, attempt) in record.attempts.range((Excluded(keep), Unbounded)) {
            if slots
                .iter()
                .any(|slot| slot.engine_id() == attempt.identity.container_id)
            {
                continue;
            }
            observe_idle_owned_attempt(config, attempt, &probe).await?;
        }
        Ok(())
    })
    .await
    .map_err(|_| LifecycleError::DrainPending)?
}

/// Remove all owned attempts of a saved cleanup intent. Validate all locations
/// before any RPC, then report only the identities still needing cleanup.
pub(crate) async fn cleanup_catalog_removal(
    config: &ContainerdConfig,
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<Vec<String>, LifecycleError> {
    let record = catalog_record(objects, max_bytes)?;
    if record.intent != AttemptIntent::Cleanup {
        return Err(LifecycleError::CleanupIntentRequired);
    }
    for attempt in record.attempts.values() {
        attempt
            .verify_location(&config.location)
            .map_err(LifecycleError::Record)?;
    }
    let mut remaining = Vec::new();
    for (_, attempt) in record.attempts.into_iter().rev() {
        if cleanup(config, &attempt).await.is_err() {
            remaining.push(attempt.identity.container_id);
        }
    }
    Ok(remaining)
}

/// Startup classification for one recognized containerd catalog entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartupAttempt {
    /// No owned attempt record. Legacy records remain unavailable pending the
    /// migration decision and never authorize cleanup.
    Unowned,
    /// A cleanup intent with one exact index-1 attempt may be cleaned by its
    /// durable identity and must not be readopted.
    Cleanup,
    /// A desired deployment with no attempts keeps the function registered.
    DesiredEmpty,
    /// A desired deployment with more than one indexed attempt. Startup must
    /// observe every exact identity before deriving ordinary membership.
    DesiredMulti,
    /// A structurally valid REPLACING attempt belongs to a function that is
    /// still desired. Its exact identity may be published when ready or
    /// cleaned and replaced when absent.
    Replacing,
    /// A structurally valid PUBLISHED attempt may be resumed after runtime
    /// readiness.
    Published,
    /// A structurally valid multi-attempt or non-index-1 record that the
    /// current single-replica startup paths must not mutate.
    Unsupported,
    /// Malformed or locator-mismatched ownership cannot authorize cleanup or adoption.
    Invalid,
}

/// Classify recognized records before runtime calls. A duplicated owned handle
/// fences startup so no later DELETE can act on its ambiguous identity.
pub(crate) fn classify_startup<'a>(
    config: &ContainerdConfig,
    entries: impl IntoIterator<Item = &'a BTreeMap<String, String>>,
    max_bytes: usize,
) -> Result<Vec<StartupAttempt>, LifecycleError> {
    let mut classified = Vec::new();
    let mut owned = Vec::new();
    for objects in entries {
        let state = match crate::containerd_recovery::decode_for_startup(objects, max_bytes) {
            Ok(Some(record)) => {
                let state = if record.validate().is_err()
                    || record
                        .attempts
                        .values()
                        .any(|attempt| attempt.verify_location(&config.location).is_err())
                {
                    StartupAttempt::Invalid
                } else if record.intent == AttemptIntent::Cleanup {
                    StartupAttempt::Cleanup
                } else if record.attempts.is_empty() {
                    StartupAttempt::DesiredEmpty
                } else {
                    match record.single_attempt() {
                        Ok(attempt) => match attempt.phase {
                            AttemptPhase::Replacing => StartupAttempt::Replacing,
                            AttemptPhase::Published => StartupAttempt::Published,
                            AttemptPhase::Pending => StartupAttempt::Unsupported,
                        },
                        Err(_) => StartupAttempt::DesiredMulti,
                    }
                };
                owned.extend(record.attempts.into_values());
                state
            }
            Ok(None) => StartupAttempt::Unowned,
            Err(error @ (RecordError::DuplicateIndex | RecordError::InvalidIndex)) => {
                return Err(LifecycleError::Record(error));
            }
            Err(_) => StartupAttempt::Invalid,
        };
        classified.push(state);
    }
    crate::containerd_recovery::validate_unique(&owned).map_err(LifecycleError::Record)?;
    Ok(classified)
}

/// Prepare the durable cleanup intent before retiring any live resources.
/// A pending record is reserved for cleanup at startup, even if its task is healthy.
pub(crate) fn prepare_catalog_cleanup(
    config: &ContainerdConfig,
    objects: &mut BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<Vec<String>, LifecycleError> {
    let mut record = catalog_record(objects, max_bytes)?;
    for attempt in record.attempts.values() {
        attempt
            .verify_location(&config.location)
            .map_err(LifecycleError::Record)?;
    }
    let ids = record
        .attempts
        .values()
        .rev()
        .map(|attempt| attempt.identity.container_id.clone())
        .collect();
    record.intent = AttemptIntent::Cleanup;
    for attempt in record.attempts.values_mut() {
        attempt.phase = AttemptPhase::Pending;
    }
    crate::containerd_recovery::store(objects, &record, max_bytes)
        .map_err(LifecycleError::Record)?;
    Ok(ids)
}

fn catalog_record(
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<AttemptsRecord, LifecycleError> {
    crate::containerd_recovery::read(objects, max_bytes)
        .map_err(LifecycleError::Record)?
        .ok_or(LifecycleError::MissingRecord)
}

async fn ready_endpoint(
    config: &ContainerdConfig,
    started: StartedAttempt,
) -> Result<String, LifecycleError> {
    let address = started.address.to_canonical();
    if address.is_unspecified() || address.is_loopback() {
        return Err(LifecycleError::Unready);
    }
    let base = host_url(address, FUNCTION_PORT);
    let probe = ReadinessProbe::new().map_err(|_| LifecycleError::Unready)?;
    if !probe
        .wait_ready(
            &base,
            config.readiness_timeout,
            config.readiness_poll_interval,
        )
        .await
    {
        return Err(LifecycleError::Unready);
    }
    Ok(format!("{base}/invoke"))
}

#[cfg(test)]
#[test]
fn containerd_brackets_ipv6_endpoint_from_a_cni_result() {
    let result = serde_json::json!({"ips": [{"address": "fd00::2/64"}]});
    let address = nanofaas_containerd_transport_probe::first_task_address(
        &result,
        Path::new("/run/netns/replica"),
        "eth0",
    )
    .unwrap()
    .expect("CNI result must yield a replica address");
    assert_eq!(
        host_url(address.to_canonical(), FUNCTION_PORT),
        "http://[fd00::2]:8080"
    );
}

/// Retry cleanup from the persisted identity after checking the exact location.
pub(crate) async fn cleanup(
    config: &ContainerdConfig,
    record: &AttemptRecord,
) -> Result<(), LifecycleError> {
    let client = config.recovery_client(record).await?;
    let identity = &record.identity;
    let network = config.network(identity);
    cleanup_attempt(
        &client,
        &network,
        config.attempt_request(record),
        &identity.parent_chain_id,
        &identity.lease_id,
    )
    .await
    .map_err(LifecycleError::Attempt)
}
