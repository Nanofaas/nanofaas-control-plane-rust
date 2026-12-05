//! Compose one containerd attempt. The caller owns catalog commits and readiness.

use std::{
    collections::BTreeMap,
    fmt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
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
use crate::deployment_result::CONTAINERD_ATTEMPT_RECORD_KEY;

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
    /// Configured cgroupfs parent. Each attempt owns a distinct child.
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

impl LifecycleError {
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

/// Shared image metadata and the exact indexed attempts for one desired
/// deployment. `prepare_many` resolves and unpacks the image once, then builds
/// attempts one at a time so an untrusted desired count is bounded by the
/// catalog byte budget rather than preallocated.
pub(crate) struct PreparedDeployment {
    image_reference: String,
    image_process: Arc<ImageProcess>,
    record: AttemptsRecord,
}

impl PreparedDeployment {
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
        let cgroups_path = config
            .cgroups_path
            .as_deref()
            .map(|parent| format!("{}/{}", parent.trim_end_matches('/'), identity.container_id));
        let overrides = OciProcessOverrides {
            cgroups_path: cgroups_path.as_deref(),
            ..overrides
        };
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

    let mut members = BTreeMap::new();
    for (&index, attempt) in &record.attempts {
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
