//! Concrete private Docker Engine named-network provider lifecycle.
//!
//! The provider owns observed replica identity, readiness and drain sequencing.
//! The catalog coordinator remains the sole owner of durable desired state and
//! lifecycle mutation ordering; every operation takes the desired replica count
//! from the caller. One observed-state owner holds one replica map and one
//! lifecycle phase; there is no generic trait or global worker.
//!
//! Named-network addressing is the only mode here. Host publication remains
//! undecided under Java issue #309. Provision is idempotent on published ready
//! state (including zero replicas) and refuses while removal is pending.
//! Candidate state is published only after the whole create/readiness batch
//! succeeds; failed cleanup leaves non-routable residual ownership and reports
//! residual IDs. Reconcile never publishes before all actions succeed and
//! drops stale observations after verified discovery.
//!
//! One-shot restart reconcile rejects every stopped discovery before mutation,
//! requires idle-incarnation proof for running replicas, and also requires
//! health for retained replicas. Ordinary HTTP replicas use health readiness.
//! Physical slots and live scale/drain remain caller integration work.
//!
//! The API result uses Java's `container-local` backend id, a null endpoint,
//! `containerNamePrefix`, and a fresh deployment-generation
//! `invocationTargetInstance`.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use nanofaas_protocol::{ExecutionMode, FunctionSpec};

use crate::container_cleanup::{CleanupFailure, cleanup_owned};
use crate::container_env::runtime_environment;
use crate::container_names::{
    ContainerHandle, ContainerIdentity, FUNCTION_LABEL, MANAGED_LABEL, OwnedReplica,
};
use crate::container_readiness::ReadinessProbe;
use crate::deployment_result::{ProvisionResult, ReplicaStatus};
use crate::docker_engine::{
    DockerEngineClient, DockerEngineError, ReplicaAddressing, RunContainerSpec,
};

const REPLICA_LABEL: &str = "io.nanofaas.replica";
const BACKEND_ID: &str = "container-local";
const DEPLOYMENT_PREFIX_KEY: &str = "containerNamePrefix";
const INVOCATION_TARGET_KEY: &str = "invocationTargetInstance";
const READINESS_DEADLINE: Duration = Duration::from_secs(20);
const READINESS_POLL: Duration = Duration::from_millis(250);

pub(crate) enum DockerProviderError {
    Engine(DockerEngineError),
    Identity(&'static str),
    InvalidSpec(String),
    AdoptionProofMissing(String),
    ReadinessFailed(String),
    Rollback {
        cause: Box<DockerProviderError>,
        residual_ids: Vec<String>,
    },
    Cleanup(Vec<CleanupFailure>),
}

impl fmt::Display for DockerProviderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Engine(error) => write!(formatter, "Docker Engine: {error}"),
            Self::Identity(reason) => write!(formatter, "container identity: {reason}"),
            Self::InvalidSpec(reason) => write!(formatter, "invalid specification: {reason}"),
            Self::AdoptionProofMissing(name) => {
                write!(
                    formatter,
                    "replica {name} has no positive idle-incarnation proof"
                )
            }
            Self::ReadinessFailed(name) => write!(formatter, "replica {name} did not become ready"),
            Self::Rollback {
                cause,
                residual_ids,
            } => write!(
                formatter,
                "{cause}; rollback left {} container(s) pending: {}",
                residual_ids.len(),
                residual_ids.join(",")
            ),
            Self::Cleanup(failures) => write!(
                formatter,
                "container cleanup failed for {} resource(s)",
                failures.len()
            ),
        }
    }
}

impl fmt::Debug for DockerProviderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self}")
    }
}

impl std::error::Error for DockerProviderError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Engine(error) => Some(error),
            Self::Rollback { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}

impl From<DockerEngineError> for DockerProviderError {
    fn from(error: DockerEngineError) -> Self {
        Self::Engine(error)
    }
}

#[derive(Debug, Clone)]
struct ObservedReplica {
    id: String,
    name: String,
    base_url: String,
    ready: bool,
}

#[derive(Debug, Clone)]
enum ObservedPhase {
    Vacant,
    Ready {
        invocation_target: String,
    },
    /// Cleanup-only survivors keyed by immutable Engine ID. Replica indexes are
    /// not identity here: a replacement may legitimately reuse an index.
    RemovalPending(Vec<OwnedReplica>),
}

#[derive(Debug)]
struct ObservedState {
    replicas: BTreeMap<i32, ObservedReplica>,
    phase: ObservedPhase,
}

impl Default for ObservedState {
    fn default() -> Self {
        Self {
            replicas: BTreeMap::new(),
            phase: ObservedPhase::Vacant,
        }
    }
}

pub(crate) struct DockerProvider {
    engine: DockerEngineClient,
    function: String,
    identity: ContainerIdentity,
    network: String,
    readiness: ReadinessProbe,
    one_shot: bool,
    pub(crate) readiness_deadline: Duration,
    pub(crate) readiness_poll: Duration,
    state: Mutex<ObservedState>,
}

impl DockerProvider {
    pub(crate) fn new(
        engine: DockerEngineClient,
        function: &str,
        namespace: Option<&str>,
        saved_prefix: &str,
        network: impl Into<String>,
        readiness: ReadinessProbe,
        one_shot: bool,
    ) -> Result<Self, DockerProviderError> {
        let identity = ContainerIdentity::for_saved(function, namespace, saved_prefix)
            .map_err(DockerProviderError::Identity)?;
        let network = network.into();
        if network.is_empty() {
            return Err(DockerProviderError::InvalidSpec(
                "named network must not be empty".to_owned(),
            ));
        }
        Ok(Self {
            engine,
            function: function.to_owned(),
            identity,
            network,
            readiness,
            one_shot,
            readiness_deadline: READINESS_DEADLINE,
            readiness_poll: READINESS_POLL,
            state: Mutex::new(ObservedState::default()),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, ObservedState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn addressing(&self) -> ReplicaAddressing {
        ReplicaAddressing::Network {
            name: self.network.clone(),
        }
    }

    /// Idempotent on published ready state. A fresh target is allocated only
    /// for a new deployment generation; the published target is reused.
    pub(crate) async fn provision(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        callback_url: Option<&str>,
    ) -> Result<ProvisionResult, DockerProviderError> {
        validate_spec(spec, &self.function)?;
        validate_desired(desired_replicas)?;

        let published_target = {
            let state = self.state();
            match &state.phase {
                ObservedPhase::RemovalPending(_) => {
                    return Err(DockerProviderError::InvalidSpec(
                        "provision refused while removal is pending".to_owned(),
                    ));
                }
                ObservedPhase::Ready { invocation_target } => Some(invocation_target.clone()),
                ObservedPhase::Vacant => None,
            }
        };
        if let Some(target) = published_target {
            return Ok(self.result(spec, &target));
        }

        let candidates = self
            .create_replicas(spec, callback_url, 1..=desired_replicas)
            .await?;
        let target = fresh_target();
        {
            let mut state = self.state();
            state.replicas = candidates.into_iter().collect();
            state.phase = ObservedPhase::Ready {
                invocation_target: target.clone(),
            };
        }
        Ok(self.result(spec, &target))
    }

    /// Restart reconcile. Discovery and every proof complete before mutation.
    /// Candidates are built directly by index from verified discovery and new
    /// ready handles; stale observations never suppress replacement. State is
    /// published only after all actions succeed.
    pub(crate) async fn reconcile(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        callback_url: Option<&str>,
    ) -> Result<ProvisionResult, DockerProviderError> {
        validate_spec(spec, &self.function)?;
        validate_desired(desired_replicas)?;
        if matches!(self.state().phase, ObservedPhase::RemovalPending(_)) {
            return Err(DockerProviderError::InvalidSpec(
                "reconcile refused while removal is pending".to_owned(),
            ));
        }
        let discovered = self
            .engine
            .list_owned(
                self.identity.label(),
                self.identity.prefix(),
                &self.addressing(),
            )
            .await?;
        validate_discovery(&discovered)?;

        let mut candidates: BTreeMap<i32, ObservedReplica> = BTreeMap::new();
        let mut remove: Vec<OwnedReplica> = Vec::new();
        for replica in discovered {
            if self.one_shot && !replica.running {
                return Err(DockerProviderError::InvalidSpec(format!(
                    "stopped one-shot replica {} is not eligible for restart reconcile",
                    replica.name
                )));
            }
            if self.one_shot {
                let Some(base_url) = replica.base_url.as_deref() else {
                    return Err(DockerProviderError::AdoptionProofMissing(replica.name));
                };
                if self.readiness.idle_incarnation(base_url).await.is_none() {
                    return Err(DockerProviderError::AdoptionProofMissing(replica.name));
                }
            }
            if !replica.running || replica.replica_index > desired_replicas {
                remove.push(replica);
                continue;
            }
            let Some(base_url) = replica.base_url else {
                return Err(DockerProviderError::ReadinessFailed(replica.name));
            };
            if !self
                .readiness
                .wait_ready(&base_url, self.readiness_deadline, self.readiness_poll)
                .await
            {
                return Err(DockerProviderError::ReadinessFailed(replica.name));
            }
            candidates.insert(
                replica.replica_index,
                ObservedReplica {
                    id: replica.id,
                    name: replica.name,
                    base_url,
                    ready: true,
                },
            );
        }

        remove.sort_by_key(|replica| std::cmp::Reverse(replica.replica_index));
        for replica in &remove {
            if let Some(tracked) = self.state().replicas.get_mut(&replica.replica_index) {
                tracked.ready = false;
            }
        }
        for replica in remove {
            self.engine.remove_container(&replica.id).await?;
        }

        // Lazy, proportional to actual candidates. Do not allocate a
        // 1..=desired vector; the API can carry i32::MAX.
        let missing = (1..=desired_replicas).filter(|index| !candidates.contains_key(index));
        let started = self.create_replicas(spec, callback_url, missing).await?;
        candidates.extend(started);

        // Restart success allocates one fresh target.
        let target = fresh_target();
        {
            let mut state = self.state();
            state.replicas = candidates;
            state.phase = ObservedPhase::Ready {
                invocation_target: target.clone(),
            };
        }
        Ok(self.result(spec, &target))
    }

    pub(crate) fn replica_status(&self, desired_replicas: i32) -> ReplicaStatus {
        let ready = self
            .state()
            .replicas
            .values()
            .filter(|replica| replica.ready)
            .count() as i32;
        ReplicaStatus {
            desired_replicas,
            ready_replicas: ready,
        }
    }

    /// Fences observed admission and removes every tracked replica through the
    /// shared cleanup path. Failed discovery keeps the Java deprovision
    /// contract: known immutable IDs are still attempted and failures remain
    /// pending. A successful cleanup resets the phase to vacant.
    pub(crate) async fn deprovision(&self) -> Result<(), DockerProviderError> {
        let mut tracked: Vec<OwnedReplica> = {
            let mut state = self.state();
            let tracked = match &state.phase {
                ObservedPhase::RemovalPending(survivors) => survivors.clone(),
                ObservedPhase::Ready { .. } | ObservedPhase::Vacant => state
                    .replicas
                    .iter()
                    .map(|(index, replica)| OwnedReplica {
                        id: replica.id.clone(),
                        name: replica.name.clone(),
                        replica_index: *index,
                        base_url: Some(replica.base_url.clone()),
                        running: true,
                    })
                    .collect(),
            };
            state.replicas.clear();
            state.phase = ObservedPhase::RemovalPending(tracked.clone());
            tracked
        };
        let failures = cleanup_owned(
            &self.engine,
            &self.identity,
            &self.addressing(),
            &mut tracked,
        )
        .await;
        {
            let mut state = self.state();
            // Cleanup-only survivors are keyed by immutable ID in the phase;
            // never invent ready state or index-keyed replacements.
            state.phase = if failures.is_empty() {
                ObservedPhase::Vacant
            } else {
                ObservedPhase::RemovalPending(tracked)
            };
        }
        if !failures.is_empty() {
            return Err(DockerProviderError::Cleanup(failures));
        }
        Ok(())
    }

    async fn create_replicas(
        &self,
        spec: &FunctionSpec,
        callback_url: Option<&str>,
        indices: impl Iterator<Item = i32>,
    ) -> Result<Vec<(i32, ObservedReplica)>, DockerProviderError> {
        let mut indices = indices.peekable();
        if indices.peek().is_none() {
            return Ok(Vec::new());
        }
        let image = image(spec)?;
        self.engine.ensure_image(image).await?;
        let mut created = Vec::new();
        for index in indices {
            match self
                .engine
                .run_container(&self.run_spec(spec, image, index, callback_url))
                .await
            {
                Ok(handle) => created.push(handle),
                Err(error) => {
                    let failed = match &error {
                        DockerEngineError::StartFailed { id, .. } => {
                            Some(failed_handle(&self.identity, index, id))
                        }
                        _ => None,
                    };
                    return Err(self.rollback_error(error.into(), &created, failed).await);
                }
            }
        }
        self.await_readiness(&created).await
    }

    /// Waits for the whole batch without publishing state. A failure rolls back
    /// every known ID; residual IDs remain non-routable and pending.
    async fn await_readiness(
        &self,
        handles: &[ContainerHandle],
    ) -> Result<Vec<(i32, ObservedReplica)>, DockerProviderError> {
        let mut candidates = Vec::new();
        for handle in handles {
            if !self
                .readiness
                .wait_ready(
                    &handle.base_url,
                    self.readiness_deadline,
                    self.readiness_poll,
                )
                .await
            {
                return Err(self
                    .rollback_error(
                        DockerProviderError::ReadinessFailed(handle.name.clone()),
                        handles,
                        None,
                    )
                    .await);
            }
            if self.one_shot
                && self
                    .readiness
                    .idle_incarnation(&handle.base_url)
                    .await
                    .is_none()
            {
                return Err(self
                    .rollback_error(
                        DockerProviderError::AdoptionProofMissing(handle.name.clone()),
                        handles,
                        None,
                    )
                    .await);
            }
            candidates.push((
                handle.replica_index,
                ObservedReplica {
                    id: handle.id.clone(),
                    name: handle.name.clone(),
                    base_url: handle.base_url.clone(),
                    ready: true,
                },
            ));
        }
        Ok(candidates)
    }

    async fn rollback_error(
        &self,
        cause: DockerProviderError,
        handles: &[ContainerHandle],
        failed: Option<ContainerHandle>,
    ) -> DockerProviderError {
        let mut survivors = Vec::new();
        for handle in handles.iter().chain(&failed).rev() {
            if self.engine.remove_container(&handle.id).await.is_err() {
                survivors.push(OwnedReplica {
                    id: handle.id.clone(),
                    name: handle.name.clone(),
                    replica_index: handle.replica_index,
                    base_url: None,
                    running: false,
                });
            }
        }
        let mut state = self.state();
        state.replicas.clear();
        if survivors.is_empty() {
            state.phase = ObservedPhase::Vacant;
            return cause;
        }
        let residual_ids = survivors.iter().map(|replica| replica.id.clone()).collect();
        state.phase = ObservedPhase::RemovalPending(survivors);
        DockerProviderError::Rollback {
            cause: Box::new(cause),
            residual_ids,
        }
    }

    fn run_spec(
        &self,
        spec: &FunctionSpec,
        image: &str,
        index: i32,
        callback_url: Option<&str>,
    ) -> RunContainerSpec {
        RunContainerSpec {
            saved_prefix: self.identity.prefix().to_owned(),
            name: format!("{}-r{index}", self.identity.prefix()),
            image: image.to_owned(),
            command: spec.command.clone().unwrap_or_default(),
            env: runtime_environment(spec, callback_url)
                .into_iter()
                .collect(),
            labels: labels(&self.identity, index),
            resources: spec.resources.clone(),
            bind_host: None,
            host_port: None,
            network: Some(self.network.clone()),
            cpuset: None,
            strict_memory: false,
        }
    }

    fn result(&self, spec: &FunctionSpec, invocation_target: &str) -> ProvisionResult {
        ProvisionResult {
            endpoint_url: None,
            backend_id: BACKEND_ID.to_owned(),
            effective_execution_mode: spec.execution_mode.unwrap_or(ExecutionMode::Deployment),
            degradation_reason: None,
            deployment_objects: BTreeMap::from([
                (
                    DEPLOYMENT_PREFIX_KEY.to_owned(),
                    self.identity.prefix().to_owned(),
                ),
                (
                    INVOCATION_TARGET_KEY.to_owned(),
                    invocation_target.to_owned(),
                ),
            ]),
        }
    }
}

fn fresh_target() -> String {
    crate::generation::format_uuid_v4(rand::random())
}

fn failed_handle(identity: &ContainerIdentity, index: i32, id: &str) -> ContainerHandle {
    let name = format!("{}-r{index}", identity.prefix());
    ContainerHandle {
        id: id.to_owned(),
        name: name.clone(),
        replica_index: index,
        base_url: format!("http://{name}:8080"),
    }
}

fn validate_spec(spec: &FunctionSpec, function: &str) -> Result<(), DockerProviderError> {
    if spec.name.as_deref() != Some(function) {
        return Err(DockerProviderError::InvalidSpec(
            "function metadata does not match the provider function".to_owned(),
        ));
    }
    Ok(())
}

fn validate_desired(desired_replicas: i32) -> Result<(), DockerProviderError> {
    if desired_replicas < 0 {
        return Err(DockerProviderError::InvalidSpec(
            "desired replicas must be nonnegative".to_owned(),
        ));
    }
    Ok(())
}

fn validate_discovery(replicas: &[OwnedReplica]) -> Result<(), DockerProviderError> {
    let mut indexes = std::collections::HashSet::new();
    let mut ids = std::collections::HashSet::new();
    if replicas
        .iter()
        .any(|replica| !indexes.insert(replica.replica_index) || !ids.insert(&replica.id))
    {
        return Err(DockerProviderError::InvalidSpec(
            "discovery returned a duplicate replica index or Engine ID".to_owned(),
        ));
    }
    Ok(())
}

fn image(spec: &FunctionSpec) -> Result<&str, DockerProviderError> {
    spec.image
        .as_deref()
        .filter(|image| !image.is_empty())
        .ok_or_else(|| DockerProviderError::InvalidSpec("image is required".to_owned()))
}

fn labels(identity: &ContainerIdentity, index: i32) -> BTreeMap<String, String> {
    BTreeMap::from([
        (MANAGED_LABEL.to_owned(), "true".to_owned()),
        (FUNCTION_LABEL.to_owned(), identity.label().to_owned()),
        (REPLICA_LABEL.to_owned(), index.to_string()),
    ])
}
