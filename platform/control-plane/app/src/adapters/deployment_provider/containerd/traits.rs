//! Adapt the containerd lifecycle to the host's scheduling and catalog traits.

use std::{collections::BTreeMap, future::Future, num::NonZeroU32};

use nanofaas_protocol::FunctionSpec;
use tokio::time::Instant;

use crate::containerd_lifecycle::{
    ContainerdAdmission, ContainerdDriver, ContainerdLease, ObservedReplicaStatus,
    PreparedDeployment, ReadyMembership, StartupRestore,
};
use crate::deployment_result::{
    DispatchReplica, JournalPreparationFailure, JournaledLifecycle, JournaledReplicaTarget,
    JournaledScale, JournaledScaleFailure, LifecycleOperationFailed, PreparedJournal,
    RecoveredJournal, RecoveryAction, ReplicaAdmission, ReplicaAttempt, ReplicaObserver,
    ReplicaReleaseWait, ReplicaStatus, ResourceStatus,
};

impl ReplicaObserver for ContainerdDriver<'_> {
    type Target<'a> = JournaledReplicaTarget<'a>;
    type Snapshot = ObservedReplicaStatus;

    async fn observe_replicas(
        &self,
        target: Self::Target<'_>,
    ) -> Result<Self::Snapshot, LifecycleOperationFailed> {
        ContainerdDriver::observe_status(self, target)
            .await
            .ok_or(LifecycleOperationFailed)
    }
}

impl JournaledLifecycle for ContainerdDriver<'_> {
    type Prepared = PreparedDeployment;
    type Ready = ReadyMembership;
    type Recovery = StartupRestore;

    async fn prepare(
        &self,
        image: &str,
        desired: NonZeroU32,
        max_bytes: usize,
    ) -> Result<PreparedJournal<Self::Prepared>, JournalPreparationFailure> {
        ContainerdDriver::prepare_journal(self, image, desired, max_bytes).await
    }

    async fn launch(
        &self,
        deployment: &Self::Prepared,
        spec: &FunctionSpec,
    ) -> Result<(Self::Ready, String), LifecycleOperationFailed> {
        ContainerdDriver::launch_prepared(self, deployment, spec)
            .await
            .map_err(|_| LifecycleOperationFailed)
    }

    fn publish(&self, membership: Self::Ready, name: &str, concurrency: Option<i32>) -> bool {
        ContainerdDriver::publish_ready(self, membership, name, concurrency)
    }

    async fn prepare_removal(
        &self,
        function: &str,
        spec: &FunctionSpec,
        existing: &[BTreeMap<String, String>],
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<Vec<String>, String> {
        ContainerdDriver::prepare_retirement(self, function, spec, existing, objects, max_bytes)
            .await
    }

    async fn stop_admission(&self, function: &str, deadline: Instant) {
        ContainerdDriver::close_admission(self, function, deadline).await;
    }

    async fn cleanup_saved_removal(
        &self,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<Vec<String>, String> {
        ContainerdDriver::cleanup_retirement(self, objects, max_bytes).await
    }

    fn recovery_actions<'a>(
        &self,
        objects: impl Iterator<Item = &'a BTreeMap<String, String>>,
        max_bytes: usize,
    ) -> Result<Vec<RecoveryAction>, String> {
        ContainerdDriver::classify_recovery(self, objects, max_bytes)
    }

    async fn prepare_recovery(
        &self,
        spec: &FunctionSpec,
        objects: &mut BTreeMap<String, String>,
        desired: u32,
        max_bytes: usize,
    ) -> Result<(Self::Recovery, bool), String> {
        ContainerdDriver::plan_recovery(self, spec, objects, desired, max_bytes).await
    }

    async fn finish_recovery(
        &self,
        prepared: Self::Recovery,
        spec: &FunctionSpec,
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<RecoveredJournal<Self::Ready>, String> {
        ContainerdDriver::complete_recovery(self, prepared, spec, objects, max_bytes).await
    }

    fn validate_limits(&self, limits: &nanofaas_protocol::ResourceQuantity) -> Result<(), String> {
        ContainerdDriver::validate_limits(self, limits)
    }

    async fn set_resources(
        &self,
        spec: &FunctionSpec,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(), String> {
        ContainerdDriver::set_resources(self, spec, objects, max_bytes).await
    }

    async fn resource_status(
        &self,
        spec: &FunctionSpec,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<ResourceStatus, String> {
        ContainerdDriver::resource_status(self, spec, objects, max_bytes).await
    }

    fn confirm_replica_status(
        &self,
        function: &str,
        observed: Self::Snapshot,
    ) -> Option<ReplicaStatus> {
        ContainerdDriver::confirm_observation(self, function, observed)
    }

    async fn scale<F, E>(
        &self,
        request: JournaledScale<'_>,
        persist: impl FnMut(BTreeMap<String, String>, Option<String>) -> F + Send,
    ) -> Result<(), JournaledScaleFailure<E>>
    where
        F: Future<Output = Result<(), E>> + Send,
        E: Send,
    {
        ContainerdDriver::scale_journaled(self, request, persist).await
    }
}

impl ReplicaAdmission for ContainerdAdmission {
    type Lease = ContainerdLease;

    fn try_acquire_replica(&self, attempt: ReplicaAttempt<'_>) -> Option<Self::Lease> {
        self.acquire(attempt.function, attempt.execution_id, attempt.attempt)
    }
}

impl ReplicaReleaseWait for ContainerdAdmission {
    async fn wait_for_releasing_replica(
        &self,
        attempt: ReplicaAttempt<'_>,
        deadline: Instant,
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

impl DispatchReplica for ContainerdLease {
    fn endpoint_url(&self) -> String {
        Self::endpoint_url(self)
    }

    fn mark_dispatched(&mut self) -> bool {
        Self::mark_dispatched(self)
    }
}
