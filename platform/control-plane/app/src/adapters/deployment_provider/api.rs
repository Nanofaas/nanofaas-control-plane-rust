//! Shared deployment observations, inventory and provisioning results.

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use std::collections::BTreeMap;

/// Containerd ownership state stored in the catalog and excluded from public responses.
pub(crate) use nanofaas_core_api::CONTAINERD_ATTEMPT_RECORD_KEY;
pub(crate) const CONTAINERD_BACKEND_ID: &str = "containerd";

/// Provider outcome copied into the catalog by the mutation coordinator.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
pub(crate) use nanofaas_execution_runtime::deployment::ProvisionResult;

/// Observed replica counts returned by a provider.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
pub(crate) use nanofaas_execution_runtime::deployment::ReplicaStatus;

/// Replicas of a function, and how many already run with all its limits.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
pub(crate) use nanofaas_execution_runtime::deployment::ResourceStatus;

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
pub(crate) use nanofaas_execution_runtime::deployment::ImageValidationError;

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
pub(crate) use nanofaas_execution_runtime::deployment::ImageInventorySnapshot;

#[cfg(any(
    all(test, unix, feature = "container-deployment-provider"),
    all(
        feature = "p2p-membership-preview",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
pub(crate) use nanofaas_execution_runtime::deployment::ImageInventoryKind;

#[cfg(all(
    unix,
    feature = "container-deployment-provider",
    any(test, feature = "p2p-membership-preview")
))]
pub(crate) use nanofaas_execution_runtime::deployment::NodeImage;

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
pub(crate) use nanofaas_execution_runtime::deployment::ImageInventoryError;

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
    #[cfg(all(unix, feature = "container-deployment-provider"))]
    ImagePull,
    Provider(Option<Vec<String>>),
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) struct DeploymentTarget<'a> {
    /// The effective spec: what the backend must enforce.
    pub(crate) spec: std::borrow::Cow<'a, nanofaas_protocol::FunctionSpec>,
    /// The limits were changed after the registration, so a running replica
    /// may still have others.
    pub(crate) limits_changed: bool,
    pub(crate) desired_replicas: i32,
    pub(crate) objects: &'a BTreeMap<String, String>,
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) enum RegistrationFailure {
    #[cfg(all(unix, feature = "container-deployment-provider"))]
    Unsupported(&'static str),
    #[cfg(feature = "k8s-deployment-provider")]
    Image(ImageValidationError),
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    all(feature = "containerd-backend", target_os = "linux")
))]
pub(crate) struct LifecycleOperationFailed;

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeploymentUpdate {
    Tuning,
    Timeout,
    ConfirmRollout,
}

/// Why limits were refused before they were saved.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
#[cfg_attr(not(feature = "k8s-deployment-provider"), allow(dead_code))]
pub(crate) enum LimitsRefused {
    Invalid(String),
    /// The backend could not tell.
    Unavailable(String),
}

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

    /// Refuse limits the backend can never apply, before they are saved.
    /// `spec` already has them.
    fn validate_limits(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
        limits: &nanofaas_protocol::ResourceQuantity,
    ) -> impl std::future::Future<Output = Result<(), LimitsRefused>> + Send;

    /// Move the running replicas to the limits of `spec` without restarting them.
    fn set_resources(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;

    fn resource_status(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
    ) -> impl std::future::Future<Output = Result<ResourceStatus, String>> + Send;

    /// What the replicas of a function use, answered by `deadline` with what is known by
    /// then. `None` when the backend does not measure them.
    fn usage(
        &self,
        function: &str,
        deadline: tokio::time::Instant,
    ) -> impl std::future::Future<Output = Option<nanofaas_execution_runtime::usage::FunctionUsage>> + Send;

    fn update_spec(
        &self,
        target: DeploymentTarget<'_>,
        update: DeploymentUpdate,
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
pub(crate) use nanofaas_execution_runtime::deployment::journal::{
    JournalPreparationFailure, JournaledReplicaTarget, JournaledScale, JournaledScaleFailure,
    PreparedJournal, RecoveredJournal, RecoveryAction,
};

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

    /// Refuse limits the backend can never apply, before they are saved.
    fn validate_limits(&self, limits: &nanofaas_protocol::ResourceQuantity) -> Result<(), String>;

    /// Move the replicas in `objects` to the limits of `spec` without
    /// restarting them.
    fn set_resources(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;

    fn resource_status(
        &self,
        spec: &nanofaas_protocol::FunctionSpec,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<ResourceStatus, String>> + Send;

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
