use crate::container_names::{ContainerIdentity, OwnedReplica, replica_index};
use crate::docker_engine::ReplicaAddressing;
use crate::docker_runtime::DockerRuntime;
use std::cmp::Reverse;
use std::collections::HashSet;

pub(crate) struct CleanupFailure {
    pub(crate) resource: String,
    pub(crate) cause: String,
}

/// Clean up after the caller has fenced admission and applied its drain policy.
/// The caller owns tracked replicas and serializes lifecycle operations.
/// Discovery fills in missing state after restart. A failed discovery never
/// establishes absence, even when every previously tracked container is gone.
pub(crate) async fn cleanup_owned(
    runtime: &DockerRuntime,
    identity: &ContainerIdentity,
    addressing: &ReplicaAddressing,
    tracked: &mut Vec<OwnedReplica>,
) -> Vec<CleanupFailure> {
    let mut failures = Vec::new();
    if let Some(invalid) = tracked.iter().find(|replica| {
        replica.id.is_empty()
            || replica_index(identity.prefix(), &replica.name) != Some(replica.replica_index)
    }) {
        return vec![CleanupFailure {
            resource: invalid.name.clone(),
            cause: "tracked container does not match deployment identity".to_owned(),
        }];
    }

    let discovered = runtime
        .list_owned(identity.label(), identity.prefix(), addressing)
        .await;
    let discovery = match discovered {
        Ok(replicas) if !has_duplicate_replica(&replicas) => Ok(replicas),
        Ok(_) => Err("discovery returned a duplicate replica index or Engine ID".to_owned()),
        Err(error) => Err(error.to_string()),
    };
    match discovery {
        Ok(replicas) => {
            let mut ids: HashSet<_> = tracked.iter().map(|replica| replica.id.clone()).collect();
            tracked.extend(
                replicas
                    .into_iter()
                    .filter(|replica| ids.insert(replica.id.clone())),
            );
        }
        Err(cause) => failures.push(CleanupFailure {
            resource: format!(
                "managed containers of '{}' (could not be listed)",
                identity.label()
            ),
            cause,
        }),
    }

    tracked.sort_by_key(|replica| Reverse(replica.replica_index));
    let mut removed = HashSet::new();
    for replica in tracked.iter() {
        match runtime.remove_container(&replica.id).await {
            Ok(()) => {
                removed.insert(replica.id.clone());
            }
            Err(error) => failures.push(CleanupFailure {
                resource: replica.name.clone(),
                cause: error.to_string(),
            }),
        }
    }
    tracked.retain(|replica| !removed.contains(&replica.id));
    failures
}

fn has_duplicate_replica(replicas: &[OwnedReplica]) -> bool {
    let mut indexes = HashSet::new();
    let mut ids = HashSet::new();
    replicas
        .iter()
        .any(|replica| !indexes.insert(replica.replica_index) || !ids.insert(&replica.id))
}
