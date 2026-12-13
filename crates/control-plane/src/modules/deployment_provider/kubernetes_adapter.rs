//! Connects the Kubernetes provider to the control-plane deployment contracts.

#[cfg(any(test, feature = "p2p-membership-preview"))]
use crate::deployment_result::{ImageInventoryError, ImageInventorySnapshot, ImageInventorySource};
use crate::deployment_result::{
    LifecycleOperationFailed, ReplicaAdmission, ReplicaAttempt, ReplicaObserver, ReplicaStatus,
};
use crate::kubernetes_provider::KubernetesProvider;
use nanofaas_execution_runtime::managed_replica_pool::ManagedReplicaLease;

impl ReplicaObserver for KubernetesProvider {
    type Target<'a> = &'a str;
    type Snapshot = ReplicaStatus;

    async fn observe_replicas(
        &self,
        target: Self::Target<'_>,
    ) -> Result<Self::Snapshot, LifecycleOperationFailed> {
        self.replica_status(target)
            .await
            .map_err(|_| LifecycleOperationFailed)
    }
}

impl ReplicaAdmission for KubernetesProvider {
    type Lease = ManagedReplicaLease;

    fn try_acquire_replica(&self, attempt: ReplicaAttempt<'_>) -> Option<ManagedReplicaLease> {
        self.acquire(attempt.function)
    }
}

#[cfg(any(test, feature = "p2p-membership-preview"))]
impl ImageInventorySource for KubernetesProvider {
    fn inventory_backend(&self) -> &'static str {
        self.backend_id()
    }

    async fn node_image_inventory(
        &self,
        timeout: std::time::Duration,
        limit: usize,
    ) -> Result<ImageInventorySnapshot, ImageInventoryError> {
        self.image_inventory(timeout, limit).await
    }
}
