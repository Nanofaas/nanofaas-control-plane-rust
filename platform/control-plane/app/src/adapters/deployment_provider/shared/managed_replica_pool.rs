//! Shared admission state used by the deployment providers.

pub(crate) use nanofaas_execution_runtime::managed_replica_pool::*;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
impl crate::deployment_result::DispatchReplica for ManagedReplicaLease {
    fn endpoint_url(&self) -> String {
        Self::endpoint_url(self)
    }

    fn mark_dispatched(&mut self) -> bool {
        Self::mark_dispatched(self)
    }
}
