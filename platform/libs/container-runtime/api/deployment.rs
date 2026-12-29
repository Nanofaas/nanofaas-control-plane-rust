//! Provider outcomes exchanged with the control plane.

use nanofaas_core_api::java_text::java_is_blank;
use nanofaas_protocol::ExecutionMode;
use std::collections::BTreeMap;

#[cfg(feature = "journaled-deployment")]
#[path = "../src/deployment_journal.rs"]
pub mod journal;

/// Provider outcome copied into the catalog by the mutation coordinator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionResult {
    pub endpoint_url: Option<String>,
    pub backend_id: String,
    pub effective_execution_mode: ExecutionMode,
    pub degradation_reason: Option<String>,
    pub deployment_objects: BTreeMap<String, String>,
}

/// Observed replica counts returned by a provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaStatus {
    pub desired_replicas: i32,
    pub ready_replicas: i32,
}

/// Replicas of a function, and how many already run with all its limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceStatus {
    pub replicas: i32,
    pub applied_replicas: i32,
}

/// Registration outcome independent of the provider transport and wire format.
#[derive(Debug)]
pub enum ImageValidationError {
    Backend,
    InvalidIdentity,
    NotFound,
    AuthRequired,
    RegistryUnavailable(String),
}

/// A provider observation detached from the runtime client.
#[derive(Debug)]
pub struct ImageInventorySnapshot {
    pub collected_at: std::time::SystemTime,
    pub kind: ImageInventoryKind,
    pub entries: Vec<NodeImage>,
}

#[derive(Debug)]
pub enum ImageInventoryKind {
    KubernetesNodeStatus,
    LocalEngine,
}

#[derive(Debug)]
pub struct NodeImage {
    pub node_id: Option<String>,
    pub references: Vec<String>,
    pub digest: Option<String>,
    pub image_id: Option<String>,
}

#[derive(Debug)]
pub enum ImageInventoryError {
    Timeout,
    LimitExceeded,
    Backend,
}

impl NodeImage {
    pub fn local(
        references: Vec<String>,
        digest: Option<String>,
        image_id: Option<String>,
    ) -> Result<Self, ImageInventoryError> {
        if references.is_empty()
            && digest.as_deref().is_none_or(java_is_blank)
            && image_id.as_deref().is_none_or(java_is_blank)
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
