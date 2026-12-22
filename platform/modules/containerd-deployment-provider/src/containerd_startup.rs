//! Plan exact-attempt recovery before the catalog opens admission.

use super::{
    AttemptIntent, AttemptPhase, ContainerdConfig, LifecycleError, ReadinessProbe, RecordError,
    RecoveredReplica, StartupRestore, catalog_record, cleanup, observe_idle_owned_attempt,
    observe_ready_member, prepare, ready_endpoint, supports_ordinary_dispatch,
};
use nanofaas_execution_runtime::deployment::journal::RecoveryAction;
use nanofaas_protocol::FunctionSpec;
use std::collections::BTreeMap;

/// Mark exact fixed indices Published in the saved Desired record. Returns
/// whether the encoded record changed; the caller owns the durable save.
fn promote_catalog_attempts(
    objects: &mut BTreeMap<String, String>,
    indices: impl IntoIterator<Item = u32>,
    max_bytes: usize,
) -> Result<bool, LifecycleError> {
    let mut record = catalog_record(objects, max_bytes)?;
    if record.intent != AttemptIntent::Desired {
        return Err(LifecycleError::PendingRecord);
    }
    let mut changed = false;
    for index in indices {
        let attempt = record
            .attempts
            .get_mut(&index)
            .ok_or(LifecycleError::Record(RecordError::InvalidIndex))?;
        if attempt.phase != AttemptPhase::Published {
            attempt.phase = AttemptPhase::Published;
            changed = true;
        }
    }
    if changed {
        crate::containerd_recovery::store(objects, &record, max_bytes)
            .map_err(LifecycleError::Record)?;
    }
    Ok(changed)
}

impl StartupRestore {
    pub(super) fn must_save_before_launch(&self) -> bool {
        self.replacement.is_some()
    }

    pub(super) async fn finish(
        mut self,
        config: &ContainerdConfig,
        spec: &FunctionSpec,
        objects: &mut BTreeMap<String, String>,
        max_bytes: usize,
    ) -> Result<(Vec<RecoveredReplica>, bool), String> {
        if let Some(batch) = self.replacement {
            for index in batch.record.attempts.keys().copied() {
                match batch.launch_ready_index(config, spec, index).await {
                    Ok(member) => {
                        self.members.insert(index, member);
                    }
                    Err(launch) => {
                        return Err(match batch.cleanup_index(config, index).await {
                            Ok(()) => launch.to_string(),
                            Err(cleanup) => format!("{launch} (cleanup failed: {cleanup})"),
                        });
                    }
                }
            }
        }
        let promoted = promote_catalog_attempts(objects, self.members.keys().copied(), max_bytes)
            .map_err(|error| error.to_string())?;
        Ok((
            self.members.into_values().collect(),
            self.changed || promoted,
        ))
    }
}

/// Observe each retained attempt before authorizing any cleanup. The caller
/// preflights duplicate claims across functions before calling this function.
/// Failed cleanup leaves the caller's original durable snapshot authoritative.
pub(super) async fn plan_startup_restore(
    config: &ContainerdConfig,
    spec: &FunctionSpec,
    objects: &mut BTreeMap<String, String>,
    desired: u32,
    max_bytes: usize,
) -> Result<StartupRestore, String> {
    let mut record = catalog_record(objects, max_bytes).map_err(|error| error.to_string())?;
    if record.intent != AttemptIntent::Desired {
        return Err(LifecycleError::PendingRecord.to_string());
    }
    for attempt in record.attempts.values() {
        if attempt.phase == AttemptPhase::Pending {
            return Err(LifecycleError::PendingRecord.to_string());
        }
        attempt
            .verify_location(&config.location)
            .map_err(|error| error.to_string())?;
    }

    // A restart between the template save and drain must never readopt old processes.
    let stale = match objects.get(nanofaas_core_api::CONTAINERD_TEMPLATE_UPDATE) {
        Some(phase) => {
            super::scale::stale_through(phase).ok_or("invalid containerd template update phase")?
        }
        None => 0,
    };
    let one_shot_probe = if supports_ordinary_dispatch(spec) || record.attempts.is_empty() {
        None
    } else {
        Some(ReadinessProbe::new().map_err(|error| error.to_string())?)
    };
    let mut members = BTreeMap::new();
    for (&index, attempt) in &record.attempts {
        // Read all live one-shot attempts, including retiring indexes, before
        // either reserving a replacement or cleaning up an old identity.
        if let Some(probe) = &one_shot_probe {
            let owned = observe_idle_owned_attempt(config, attempt, probe)
                .await
                .map_err(|error| error.to_string())?;
            if index > stale
                && index <= desired
                && let Some(started) = owned
            {
                let endpoint = ready_endpoint(config, started)
                    .await
                    .map_err(|error| error.to_string())?;
                members.insert(
                    index,
                    RecoveredReplica {
                        attempt_id: attempt.identity.container_id.clone(),
                        endpoint,
                    },
                );
            }
            continue;
        }
        if index > stale
            && index <= desired
            && let Some(member) = observe_ready_member(config, attempt)
                .await
                .map_err(|error| error.to_string())?
        {
            members.insert(index, member);
        }
    }

    let replacement = if members.len() == desired as usize {
        None
    } else {
        let image = spec
            .image
            .as_deref()
            .filter(|image| !image.trim().is_empty())
            .ok_or("containerd repair has no image")?;
        let prepared = prepare(config, image)
            .await
            .map_err(|error| error.to_string())?;
        if desired as usize
            > prepared
                .entry_budget(max_bytes)
                .map_err(|error| error.to_string())?
        {
            return Err(LifecycleError::Record(RecordError::TooLarge).to_string());
        }
        Some(prepared.repair_attempts((1..=desired).filter(|index| !members.contains_key(index))))
    };

    let departing: Vec<_> = record
        .attempts
        .keys()
        .copied()
        .rev()
        .filter(|index| !members.contains_key(index))
        .collect();
    let mut retired = Vec::with_capacity(departing.len());
    for index in departing {
        retired.push(
            record
                .attempts
                .remove(&index)
                .expect("known departing index"),
        );
    }
    if let Some(batch) = &replacement {
        for (&index, attempt) in &batch.record.attempts {
            let mut reserved = attempt.clone();
            reserved.phase = AttemptPhase::Replacing;
            record.attempts.insert(index, reserved);
        }
    }
    let updating = objects
        .remove(nanofaas_core_api::CONTAINERD_TEMPLATE_UPDATE)
        .is_some();
    let changed = updating || !retired.is_empty() || replacement.is_some();
    if changed {
        // Check the complete record before destroying old identities.
        crate::containerd_recovery::store(objects, &record, max_bytes)
            .map_err(|error| error.to_string())?;
    }
    for attempt in retired {
        cleanup(config, &attempt)
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(StartupRestore {
        members,
        replacement,
        changed,
    })
}

/// Classify recognized records before runtime calls. A duplicated owned handle
/// fences startup so no later DELETE can act on its ambiguous identity.
pub(super) fn classify_startup<'a>(
    config: &ContainerdConfig,
    entries: impl IntoIterator<Item = &'a BTreeMap<String, String>>,
    max_bytes: usize,
) -> Result<Vec<RecoveryAction>, LifecycleError> {
    let mut classified = Vec::new();
    let mut owned = Vec::new();
    for objects in entries {
        let state = match crate::containerd_recovery::decode_for_startup(objects, max_bytes) {
            Ok(Some(record)) => {
                let state = if record.validate().is_err()
                    || record
                        .attempts
                        .values()
                        .any(|attempt| attempt.verify_location(&config.location).is_err())
                {
                    RecoveryAction::Unavailable("invalid containerd attempt or recovery location")
                } else if record.intent == AttemptIntent::Cleanup {
                    RecoveryAction::Cleanup
                } else if record
                    .single_attempt()
                    .is_ok_and(|attempt| attempt.phase == AttemptPhase::Pending)
                {
                    RecoveryAction::Unavailable(
                        "containerd multi-attempt deployment is not supported by startup",
                    )
                } else {
                    RecoveryAction::Restore
                };
                owned.extend(record.attempts.into_values());
                state
            }
            Ok(None) => RecoveryAction::Unavailable("containerd record has no owned attempt"),
            Err(error @ (RecordError::DuplicateIndex | RecordError::InvalidIndex)) => {
                return Err(LifecycleError::Record(error));
            }
            Err(_) => {
                RecoveryAction::Unavailable("invalid containerd attempt or recovery location")
            }
        };
        classified.push(state);
    }
    crate::containerd_recovery::validate_unique(&owned).map_err(LifecycleError::Record)?;
    Ok(classified)
}
