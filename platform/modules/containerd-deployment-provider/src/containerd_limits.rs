//! Limit changes on the exact attempts of one function. The catalog supplies the
//! saved record and serializes these changes with every other mutation.

use super::{AttemptPhase, ContainerdDriver, catalog_record};
use crate::containerd_replica::{stored_settings, update_resources};
use crate::containerd_resources::oci_resource_settings;
use nanofaas_containerd::OciResourceSettings;
use nanofaas_execution_runtime::deployment::ResourceStatus;
use nanofaas_execution_runtime::resource_limits::check_container_limits;
use nanofaas_protocol::{FunctionSpec, ResourceQuantity};
use std::collections::BTreeMap;

impl ContainerdDriver<'_> {
    /// The kernel takes a quota above the host's CPUs, so only the minimum counts.
    pub fn validate_limits(&self, limits: &ResourceQuantity) -> Result<(), String> {
        check_container_limits(limits, None)
    }

    /// Moves every replica to the limits of `spec` without restarting it. Every
    /// one is tried before a failure is reported.
    pub async fn set_resources(
        &self,
        spec: &FunctionSpec,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(), String> {
        let resources = resource_settings(spec)?;
        let record = catalog_record(objects, max_bytes).map_err(|error| error.to_string())?;
        let mut replicas = 0;
        let mut failures = Vec::new();
        for attempt in record.attempts.values() {
            let updated = match self.config.recovery_client(attempt).await {
                Ok(client) => {
                    update_resources(&client, self.config.attempt_request(attempt), resources)
                        .await
                        .map_err(|error| error.to_string())
                }
                Err(error) => Err(error.to_string()),
            };
            match updated {
                Ok(true) => {}
                // Reserved for a launch still to come, which uses the new limits.
                Ok(false) if attempt.phase != AttemptPhase::Published => continue,
                Ok(false) => failures.push("its container is missing".to_owned()),
                Err(reason) => failures.push(reason),
            }
            replicas += 1;
        }
        match failures.first() {
            None => Ok(()),
            Some(first) => Err(format!(
                "The limits of {} of {replicas} replicas of function '{}' were not changed: {first}",
                failures.len(),
                spec.name.as_deref().unwrap_or_default(),
            )),
        }
    }

    /// The stored spec follows the running task, so it tells what each has.
    pub async fn resource_status(
        &self,
        spec: &FunctionSpec,
        objects: &BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<ResourceStatus, String> {
        let wanted = resource_settings(spec)?;
        let record = catalog_record(objects, max_bytes).map_err(|error| error.to_string())?;
        let mut status = ResourceStatus {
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
            let stored = stored_settings(&client, self.config.attempt_request(attempt))
                .await
                .map_err(|error| error.to_string())?;
            status.replicas += 1;
            status.applied_replicas += i32::from(stored.is_some_and(|stored| {
                stored.cpu_quota == wanted.cpu_quota && stored.memory_limit == wanted.memory_limit
            }));
        }
        Ok(status)
    }
}

fn resource_settings(spec: &FunctionSpec) -> Result<OciResourceSettings, String> {
    oci_resource_settings(spec.resources.as_ref())
        .map_err(|error| format!("invalid resource request ({error:?})"))
}
