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
