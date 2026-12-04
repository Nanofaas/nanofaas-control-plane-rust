use nanofaas_protocol::ExecutionMode;
use std::collections::BTreeMap;

/// Provider outcome copied into the catalog by the mutation coordinator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProvisionResult {
    pub(crate) endpoint_url: Option<String>,
    pub(crate) backend_id: String,
    pub(crate) effective_execution_mode: ExecutionMode,
    pub(crate) degradation_reason: Option<String>,
    pub(crate) deployment_objects: BTreeMap<String, String>,
}

/// Observed replica counts returned by a provider.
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

/// Kubernetes only reports the node cache and does not provide its freshness.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct PartialImageInventory {
    pub(crate) collected_at: std::time::SystemTime,
    pub(crate) entries: Vec<NodeImage>,
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct NodeImage {
    pub(crate) node_id: Option<String>,
    pub(crate) references: Vec<String>,
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) enum ImageInventoryError {
    Timeout,
    LimitExceeded,
    Backend,
}
