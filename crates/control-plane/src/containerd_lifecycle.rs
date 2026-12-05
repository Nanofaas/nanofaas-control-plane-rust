//! Compose one containerd attempt. The caller owns catalog commits and readiness.

use std::{
    collections::BTreeMap,
    fmt,
    path::{Path, PathBuf},
    sync::Mutex,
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
    fn attempt_request<'a>(&self, record: &'a AttemptRecord) -> CleanupRequest<'a> {
        CleanupRequest {
            namespace: &record.location.namespace,
            container_id: &record.identity.container_id,
            snapshot_id: &record.identity.snapshot_key,
            owner: record.identity.token,
            timeout: self.timeout,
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
    MissingRecord,
    PendingRecord,
    CleanupIntentRequired,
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
            Self::MissingRecord
            | Self::PendingRecord
            | Self::CleanupIntentRequired
            | Self::Namespace
            | Self::Connect(_)
            | Self::Unready => None,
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
        crate::containerd_recovery::store_single(
            objects,
            AttemptIntent::Cleanup,
            &self.record,
            max_bytes,
        )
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
        crate::containerd_recovery::store_single(
            &mut objects,
            AttemptIntent::Desired,
            &record,
            max_bytes,
        )
        .map_err(LifecycleError::Record)?;
        Ok(objects)
    }

    /// Encode the new identity while preserving other deployment objects.
    /// A scalar replacement may only replace an existing single index-1
    /// attempt; empty and multi-attempt records are left untouched.
    pub(crate) fn store_replacing(
        &self,
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(), LifecycleError> {
        let existing = catalog_record(objects, max_bytes)?;
        if existing.intent != AttemptIntent::Desired {
            return Err(LifecycleError::PendingRecord);
        }
        existing.single_attempt().map_err(LifecycleError::Record)?;
        let mut record = self.record.clone();
        record.phase = AttemptPhase::Replacing;
        crate::containerd_recovery::store_single(
            objects,
            AttemptIntent::Desired,
            &record,
            max_bytes,
        )
        .map_err(LifecycleError::Record)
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

/// One exact owned replica recovered for ordinary admission. The immutable
/// attempt ID, never the address, is the pool key.
pub(crate) struct RecoveredReplica {
    attempt_id: String,
    pub(crate) endpoint: String,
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

/// Derived ordinary membership for the private containerd composition. The
/// catalog owns durable attempts; this type only mirrors verified ready
/// membership and resolves an immutable attempt ID to its observed endpoint.
#[derive(Default)]
pub(crate) struct ContainerdAdmission {
    functions: Mutex<BTreeMap<String, FunctionMembership>>,
}

struct FunctionMembership {
    pool: ManagedReplicaPool,
    endpoints: BTreeMap<String, String>,
}

impl ContainerdAdmission {
    /// Close admission and move this function's membership outside the lock
    /// so the caller can wait for already dispatched leases.
    pub(crate) fn close_and_take(&self, function: &str) -> Option<ContainerdDrain> {
        let membership = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(function)?;
        membership.pool.close();
        Some(ContainerdDrain(membership))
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
        let membership =
            functions
                .entry(function.to_owned())
                .or_insert_with(|| FunctionMembership {
                    pool: ManagedReplicaPool::new(),
                    endpoints: BTreeMap::new(),
                });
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

    pub(crate) fn acquire(&self, function: &str) -> Option<ContainerdLease> {
        let functions = self
            .functions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let membership = functions.get(function)?;
        let lease = membership.pool.acquire()?;
        let endpoint = membership.endpoints.get(lease.backend()).cloned()?;
        Some(ContainerdLease { lease, endpoint })
    }
}

/// Membership detached from the admission lock for an explicit drain.
pub(crate) struct ContainerdDrain(FunctionMembership);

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

pub(crate) struct ContainerdLease {
    lease: ManagedReplicaLease,
    endpoint: String,
}

impl ContainerdLease {
    pub(crate) fn endpoint_url(&self) -> String {
        self.endpoint.clone()
    }

    pub(crate) fn mark_dispatched(&mut self) -> bool {
        self.lease.mark_dispatched()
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

async fn observe_ready_member(
    config: &ContainerdConfig,
    attempt: &AttemptRecord,
) -> Result<Option<RecoveredReplica>, LifecycleError> {
    let client = config.recovery_client(attempt).await?;
    let network = config.network(&attempt.identity);
    let observed = observe_running_attempt(&client, &network, config.attempt_request(attempt))
        .await
        .map_err(LifecycleError::Attempt)?;
    let Some(started) = observed else {
        return Ok(None);
    };
    Ok(Some(RecoveredReplica {
        attempt_id: attempt.identity.container_id.clone(),
        endpoint: ready_endpoint(config, started).await?,
    }))
}

/// Encode publication of an already ready replacement using the same identity.
pub(crate) fn publish_catalog_replacement(
    objects: &mut BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<(), LifecycleError> {
    let mut record = catalog_record(objects, max_bytes)?;
    if record.intent != AttemptIntent::Desired {
        return Err(LifecycleError::PendingRecord);
    }
    {
        let attempt = record
            .single_attempt_mut()
            .map_err(LifecycleError::Record)?;
        if attempt.phase != AttemptPhase::Replacing {
            return Err(LifecycleError::PendingRecord);
        }
        attempt.phase = AttemptPhase::Published;
    }
    crate::containerd_recovery::store(objects, &record, max_bytes).map_err(LifecycleError::Record)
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
        .wait_ready(&base, config.timeout, Duration::from_millis(250))
        .await
    {
        return Err(LifecycleError::Unready);
    }
    Ok(format!("{base}/invoke"))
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
