//! CPU changes on the exact attempts of one function. The catalog supplies the
//! saved record and serializes these changes with every other mutation.

use super::{AttemptPhase, ContainerdDriver, catalog_record};
use crate::containerd_replica::{stored_quota, update_cpu};
use crate::containerd_resources::oci_resource_settings;
use nanofaas_containerd_transport_probe::OciResourceSettings;
use nanofaas_execution_runtime::cpu_quantity::check_container_limit;
use nanofaas_execution_runtime::deployment::CpuStatus;
use nanofaas_protocol::FunctionSpec;
use std::collections::BTreeMap;

impl ContainerdDriver<'_> {
    /// The kernel takes a quota above the host's CPUs, so only the minimum counts.
    pub fn validate_cpu(&self, limit: &serde_json::Number) -> Result<(), String> {
        check_container_limit(limit, None)
    }

    /// Moves every replica to the CPU of `spec` without restarting it. Every
    /// one is tried before a failure is reported.
    pub async fn set_cpu(
        &self,
        spec: &FunctionSpec,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(), String> {
        let resources = cpu_settings(spec)?;
        let record = catalog_record(objects, max_bytes).map_err(|error| error.to_string())?;
        let mut replicas = 0;
        let mut failures = Vec::new();
        for attempt in record.attempts.values() {
            let updated = match self.config.recovery_client(attempt).await {
                Ok(client) => update_cpu(&client, self.config.attempt_request(attempt), resources)
                    .await
                    .map_err(|error| error.to_string()),
                Err(error) => Err(error.to_string()),
            };
            match updated {
                Ok(true) => {}
                // Reserved for a launch still to come, which uses the new limit.
                Ok(false) if attempt.phase != AttemptPhase::Published => continue,
                Ok(false) => failures.push("its container is missing".to_owned()),
                Err(reason) => failures.push(reason),
            }
            replicas += 1;
        }
        match failures.first() {
            None => Ok(()),
            Some(first) => Err(format!(
                "The CPU limit of {} of {replicas} replicas of function '{}' was not changed: {first}",
                failures.len(),
                spec.name.as_deref().unwrap_or_default(),
            )),
        }
    }

    /// The stored spec follows the running task, so it tells what each has.
    pub async fn cpu_status(
        &self,
        spec: &FunctionSpec,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<CpuStatus, String> {
        let quota = cpu_settings(spec)?.cpu_quota;
        let record = catalog_record(objects, max_bytes).map_err(|error| error.to_string())?;
        let mut status = CpuStatus {
            replicas: 0,
            applied_replicas: 0,
        };
        for attempt in record.attempts.values() {
            if attempt.phase != AttemptPhase::Published {
                continue;
            }
            let client = self
                .config
                .recovery_client(attempt)
                .await
                .map_err(|error| error.to_string())?;
            let stored = stored_quota(&client, self.config.attempt_request(attempt))
                .await
                .map_err(|error| error.to_string())?;
            status.replicas += 1;
            status.applied_replicas += i32::from(stored.is_some() && stored == quota);
        }
        Ok(status)
    }
}

fn cpu_settings(spec: &FunctionSpec) -> Result<OciResourceSettings, String> {
    oci_resource_settings(spec.resources.as_ref())
        .map_err(|error| format!("invalid resource request ({error:?})"))
}
