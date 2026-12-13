//! Translate host settings and bind the Docker provider to host dispatch.
use crate::config::ContainerLocalConfig;
use crate::container_module::docker_lifecycle::{DockerLease, DockerSettings};
pub(crate) use crate::container_module::docker_lifecycle::{DockerLifecycle, DockerLifecycleError};
use crate::deployment_result::{
    DispatchReplica, LifecycleOperationFailed, ReplicaAdmission, ReplicaAttempt, ReplicaObserver,
    ReplicaReleaseWait, ReplicaStatus,
};
#[cfg(any(test, feature = "p2p-membership-preview"))]
use crate::deployment_result::{ImageInventoryError, ImageInventorySnapshot, ImageInventorySource};
use std::ffi::OsStr;

pub(crate) async fn from_config(
    settings: &ContainerLocalConfig,
    docker_host: Option<&OsStr>,
) -> Result<DockerLifecycle, DockerLifecycleError> {
    DockerLifecycle::from_settings(
        DockerSettings {
            runtime_adapter: &settings.runtime_adapter,
            namespace: settings.namespace.as_deref(),
            network_name: settings.network_name.as_deref(),
            bind_host: &settings.bind_host,
            readiness_timeout: settings.readiness_timeout,
            readiness_poll_interval: settings.readiness_poll_interval,
            cpuset: settings.cpuset.as_deref(),
            strict_memory: settings.strict_memory,
        },
        docker_host,
    )
    .await
}

impl DispatchReplica for DockerLease {
    fn endpoint_url(&self) -> String {
        Self::endpoint_url(self)
    }

    fn mark_dispatched(&mut self) -> bool {
        Self::mark_dispatched(self)
    }
}

#[cfg(any(test, feature = "p2p-membership-preview"))]
impl ImageInventorySource for DockerLifecycle {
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

impl ReplicaObserver for DockerLifecycle {
    type Target<'a> = (&'a str, i32);
    type Snapshot = ReplicaStatus;

    async fn observe_replicas(
        &self,
        target: Self::Target<'_>,
    ) -> Result<Self::Snapshot, LifecycleOperationFailed> {
        self.replica_status(target.0, target.1)
            .await
            .ok_or(LifecycleOperationFailed)
    }
}

impl ReplicaAdmission for DockerLifecycle {
    type Lease = DockerLease;

    fn try_acquire_replica(&self, attempt: ReplicaAttempt<'_>) -> Option<Self::Lease> {
        self.acquire(attempt.function, attempt.execution_id, attempt.attempt)
    }
}

impl ReplicaReleaseWait for DockerLifecycle {
    async fn wait_for_releasing_replica(
        &self,
        attempt: ReplicaAttempt<'_>,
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
