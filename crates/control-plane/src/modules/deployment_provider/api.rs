//! Shared deployment observations, inventory and provisioning results.

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use nanofaas_protocol::ExecutionMode;
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use std::collections::BTreeMap;

/// Containerd ownership state stored in the catalog and excluded from public responses.
pub(crate) const CONTAINERD_ATTEMPT_RECORD_KEY: &str = "containerdAttemptRecord";
pub(crate) const CONTAINERD_BACKEND_ID: &str = "containerd";

/// Provider outcome copied into the catalog by the mutation coordinator.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProvisionResult {
    pub(crate) endpoint_url: Option<String>,
    pub(crate) backend_id: String,
    pub(crate) effective_execution_mode: ExecutionMode,
    pub(crate) degradation_reason: Option<String>,
    pub(crate) deployment_objects: BTreeMap<String, String>,
}

/// Observed replica counts returned by a provider.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReplicaStatus {
    pub(crate) desired_replicas: i32,
    pub(crate) ready_replicas: i32,
}

/// A live observation. The caller still validates catalog generation and
/// commit state after the provider read.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    all(feature = "containerd-backend", target_os = "linux")
))]
pub(crate) trait ReplicaObserver {
    type Target<'a>;
    type Snapshot;

    fn observe_replicas(
        &self,
        target: Self::Target<'_>,
    ) -> impl std::future::Future<Output = Result<Self::Snapshot, LifecycleOperationFailed>> + Send;
}

/// Registration outcome independent of the provider's transport and wire DTOs.
#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[derive(Debug)]
pub(crate) enum ImageValidationError {
    Backend,
    InvalidIdentity,
    NotFound,
    AuthRequired,
    RegistryUnavailable(String),
}

/// A provider observation detached from the runtime client.
#[cfg(any(
    test,
    all(
        feature = "p2p-membership-preview",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
#[derive(Debug)]
pub(crate) struct ImageInventorySnapshot {
    pub(crate) collected_at: std::time::SystemTime,
    pub(crate) kind: ImageInventoryKind,
    pub(crate) entries: Vec<NodeImage>,
}

#[cfg(any(
    test,
    all(
        feature = "p2p-membership-preview",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
#[derive(Debug)]
pub(crate) enum ImageInventoryKind {
    #[cfg(any(test, feature = "k8s-deployment-provider"))]
    KubernetesNodeStatus,
    #[cfg(all(unix, any(test, feature = "container-deployment-provider")))]
    LocalEngine,
}

#[cfg(all(
    unix,
    any(
        test,
        all(
            feature = "p2p-membership-preview",
            feature = "container-deployment-provider"
        )
    )
))]
pub(crate) const DOCKER_IMAGE_INVENTORY_BYTES: usize = 300 * 1024;

#[cfg(any(
    test,
    all(
        feature = "p2p-membership-preview",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
#[derive(Debug)]
pub(crate) struct NodeImage {
    pub(crate) node_id: Option<String>,
    pub(crate) references: Vec<String>,
    pub(crate) digest: Option<String>,
    pub(crate) image_id: Option<String>,
}

#[cfg(all(
    unix,
    any(
        test,
        all(
            feature = "p2p-membership-preview",
            feature = "container-deployment-provider"
        )
    )
))]
impl NodeImage {
    pub(crate) fn local(
        references: Vec<String>,
        digest: Option<String>,
        image_id: Option<String>,
    ) -> Result<Self, ImageInventoryError> {
        if references.is_empty()
            && digest
                .as_deref()
                .is_none_or(crate::java_text::java_is_blank)
            && image_id
                .as_deref()
                .is_none_or(crate::java_text::java_is_blank)
        {
            return Err(ImageInventoryError::Backend);
        }
        Ok(Self {
            node_id: None,
            references,
            digest,
            image_id,
        })
    }
}

#[cfg(any(
    test,
    all(
        feature = "p2p-membership-preview",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
#[derive(Debug)]
pub(crate) enum ImageInventoryError {
    Timeout,
    LimitExceeded,
    Backend,
}

/// A provider that can report its node image inventory for peer discovery.
#[cfg(any(
    test,
    all(
        feature = "p2p-membership-preview",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
pub(crate) trait ImageInventorySource {
    fn inventory_backend(&self) -> &'static str;

    async fn node_image_inventory(
        &self,
        timeout: std::time::Duration,
        limit: usize,
    ) -> Result<ImageInventorySnapshot, ImageInventoryError>;
}

/// An owned deployment lease stays live through the HTTP exchange. Each
/// backend revalidates its own reservation when the connection can send it.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
pub(crate) trait DispatchReplica {
    fn endpoint_url(&self) -> String;
    fn mark_dispatched(&mut self) -> bool;
}

/// Provider-side provisioning failure and any exact objects still owned.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) enum ProvisionFailure {
    #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
    ImagePull,
    Provider(Option<Vec<String>>),
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) struct DeploymentTarget<'a> {
    pub(crate) spec: &'a nanofaas_protocol::FunctionSpec,
    pub(crate) desired_replicas: i32,
    pub(crate) objects: &'a BTreeMap<String, String>,
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) enum RegistrationFailure {
    #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
    Unsupported(&'static str),
    #[cfg(any(test, feature = "k8s-deployment-provider"))]
    Image(ImageValidationError),
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    all(feature = "containerd-backend", target_os = "linux")
))]
pub(crate) struct LifecycleOperationFailed;

/// Lifecycle with compensating cleanup. The caller still owns serialization,
/// durable catalog writes, and publication of the active generation.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) trait ManagedLifecycle {
    fn backend_id(&self) -> &str;

    fn validate_registration(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
    ) -> impl std::future::Future<Output = Result<(), RegistrationFailure>> + Send;

    fn set_replicas(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
        replicas: i32,
    ) -> impl std::future::Future<Output = Result<(), LifecycleOperationFailed>> + Send;

    fn update_spec(
        &self,
        target: DeploymentTarget<'_>,
        rollout: bool,
    ) -> impl std::future::Future<Output = Result<(), LifecycleOperationFailed>> + Send;

    fn recovery_result(&self, spec: &nanofaas_protocol::FunctionSpec) -> ProvisionResult;

    fn provision(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
        desired_replicas: i32,
    ) -> impl std::future::Future<Output = Result<ProvisionResult, ProvisionFailure>> + Send;

    fn validate_deprovision_target(&self, target: DeploymentTarget<'_>) -> Result<(), String>;

    fn deprovision(
        &self,
        target: DeploymentTarget<'_>,
    ) -> impl std::future::Future<Output = Result<(), Option<Vec<String>>>> + Send;

    fn reconcile(
        &self,
        target: DeploymentTarget<'_>,
    ) -> impl std::future::Future<Output = Result<ProvisionResult, String>> + Send;
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[derive(Clone, Copy)]
pub(crate) struct ReplicaAttempt<'a> {
    pub(crate) function: &'a str,
    pub(crate) execution_id: &'a str,
    pub(crate) attempt: i32,
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
pub(crate) trait ReplicaAdmission {
    type Lease: DispatchReplica;

    fn try_acquire_replica(&self, attempt: ReplicaAttempt<'_>) -> Option<Self::Lease>;
}

#[cfg(any(
    all(test, unix),
    feature = "container-deployment-provider",
    all(feature = "containerd-backend", target_os = "linux")
))]
pub(crate) trait ReplicaReleaseWait: ReplicaAdmission {
    fn wait_for_releasing_replica(
        &self,
        attempt: ReplicaAttempt<'_>,
        deadline: tokio::time::Instant,
    ) -> impl std::future::Future<Output = Option<Self::Lease>> + Send;
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) enum JournalPreparationFailure {
    ImagePull(String),
    Catalog(String),
    Provider,
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) struct PreparedJournal<P> {
    pub(crate) deployment: P,
    pub(crate) pending: BTreeMap<String, String>,
    pub(crate) published: BTreeMap<String, String>,
}

/// A provider whose exact attempt identities must be saved before launch.
/// The coordinator saves the pending journal before launch and the published
/// journal before making the ready membership available to dispatch.
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) trait JournaledLifecycle: ReplicaObserver {
    type Prepared: Send + Sync;
    type Ready: Send;
    type Recovery: Send;

    fn prepare(
        &self,
        image: &str,
        desired: std::num::NonZeroU32,
        max_bytes: usize,
    ) -> impl std::future::Future<
        Output = Result<PreparedJournal<Self::Prepared>, JournalPreparationFailure>,
    > + Send;

    fn launch(
        &self,
        deployment: &Self::Prepared,
        spec: &nanofaas_protocol::FunctionSpec,
    ) -> impl std::future::Future<Output = Result<(Self::Ready, String), LifecycleOperationFailed>> + Send;

    fn publish(&self, membership: Self::Ready, name: &str, concurrency: Option<i32>) -> bool;

    fn prepare_removal(
        &self,
        function: &str,
        spec: &nanofaas_protocol::FunctionSpec,
        existing: &[BTreeMap<String, String>],
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<Vec<String>, String>> + Send;

    fn stop_admission(
        &self,
        function: &str,
        deadline: tokio::time::Instant,
    ) -> impl std::future::Future<Output = ()> + Send;

    fn cleanup_saved_removal(
        &self,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<Vec<String>, String>> + Send;

    /// Inspect all owned records before any destructive cleanup or adoption.
    fn recovery_actions<'a>(
        &self,
        objects: impl Iterator<Item = &'a BTreeMap<String, String>>,
        max_bytes: usize,
    ) -> Result<Vec<RecoveryAction>, String>;

    fn prepare_recovery(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
        objects: &mut BTreeMap<String, String>,
        desired: u32,
        max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<(Self::Recovery, bool), String>> + Send;

    fn finish_recovery(
        &self,
        prepared: Self::Recovery,
        spec: &nanofaas_protocol::FunctionSpec,
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<RecoveredJournal<Self::Ready>, String>> + Send;

    /// Recheck live membership only after the caller validates the same
    /// catalog snapshot. The returned status can then be exposed publicly.
    fn confirm_replica_status(
        &self,
        function: &str,
        observed: Self::Snapshot,
    ) -> Option<ReplicaStatus>;

    fn scale<F, E>(
        &self,
        request: JournaledScale<'_>,
        persist: impl FnMut(BTreeMap<String, String>, Option<String>) -> F + Send,
    ) -> impl std::future::Future<Output = Result<(), JournaledScaleFailure<E>>> + Send
    where
        F: std::future::Future<Output = Result<(), E>> + Send,
        E: Send;
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) enum RecoveryAction {
    Cleanup,
    Restore,
    Unavailable(&'static str),
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) struct RecoveredJournal<R> {
    pub(crate) membership: R,
    pub(crate) endpoint: Option<String>,
    pub(crate) changed: bool,
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) struct JournaledReplicaTarget<'a> {
    pub(crate) function: &'a str,
    pub(crate) objects: &'a BTreeMap<String, String>,
    pub(crate) max_bytes: usize,
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) struct JournaledScale<'a> {
    pub(crate) name: &'a str,
    pub(crate) spec: &'a nanofaas_protocol::FunctionSpec,
    pub(crate) desired: u32,
    pub(crate) concurrency: i32,
    pub(crate) durable_objects: BTreeMap<String, String>,
    pub(crate) current_endpoint: Option<String>,
    pub(crate) saved_desired: Option<u32>,
    pub(crate) ownership_objects: &'a [BTreeMap<String, String>],
    pub(crate) max_bytes: usize,
}

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
pub(crate) enum JournaledScaleFailure<E> {
    Persistence(E),
    Catalog(String),
    Unavailable(String),
    Provider,
    Closed,
}
