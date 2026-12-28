//! What the replicas of one function have used, from the tasks that run them.

use super::{AttemptPhase, ContainerdDriver, catalog_record};
use crate::containerd_recovery::AttemptRecord;
use nanofaas_containerd::Task;
use nanofaas_execution_runtime::usage::{FunctionUsage, ReplicaUsage};
use std::{collections::BTreeMap, sync::Arc};
use tokio::time::{Instant, timeout_at};

impl ContainerdDriver<'_> {
    /// Reads the replicas that run and returns at `deadline`, with what is known by then.
    pub async fn usage(
        &self,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
        deadline: Instant,
    ) -> FunctionUsage {
        let record = match catalog_record(objects, max_bytes) {
            Ok(record) => record,
            Err(error) => return FunctionUsage::unavailable(error.to_string()),
        };
        let attempts = |phase| record.attempts.values().filter(move |it| it.phase == phase);
        // One of these may be closing, back in service because it could not be closed, or not
        // there at all.
        let uncertain = attempts(AttemptPhase::Replacing);
        let published = attempts(AttemptPhase::Published);
        let Some(first) = published.clone().chain(uncertain.clone()).next() else {
            return FunctionUsage::default();
        };
        let client = match timeout_at(deadline, self.config.recovery_client(first)).await {
            Ok(Ok(client)) => Arc::new(client),
            Ok(Err(error)) => return FunctionUsage::unavailable(error.to_string()),
            Err(_) => return FunctionUsage::unavailable("containerd does not answer in time"),
        };
        let reading = |attempt: &AttemptRecord| {
            let client = Arc::clone(&client);
            let (namespace, timeout) = (attempt.location.namespace.clone(), self.config.timeout);
            let id = attempt.identity.container_id.clone();
            (id.clone(), async move {
                let namespace = namespace.parse().map_err(|_| "invalid namespace")?;
                let task = Task::new(&namespace, &id).map_err(|error| error.to_string())?;
                let used = task.usage(&client, timeout).await;
                let used = used.map_err(|error| error.to_string())?;
                Ok(ReplicaUsage {
                    replica_id: id,
                    at: used.measured_at,
                    cpu_seconds: used.cpu_time.as_secs_f64(),
                    memory_bytes: used.memory.saturating_sub(used.inactive_file),
                })
            })
        };
        let (mut usage, others) = tokio::join!(
            FunctionUsage::read("containerd", published.map(reading), deadline),
            FunctionUsage::read("containerd", uncertain.map(reading), deadline)
        );
        usage.replicas.extend(others.replicas);
        usage
    }
}
