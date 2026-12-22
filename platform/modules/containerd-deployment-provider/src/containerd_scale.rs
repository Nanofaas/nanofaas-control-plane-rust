//! Containerd replica changes and exact-attempt lifecycle. The catalog supplies
//! the persistence callback and retains serialization and generation ownership.

use super::{
    ContainerdAdmission, ContainerdDriver, LifecycleError, ReadyMembership, ScaleAttempts,
    classify_startup, load_scale_attempts, prepare_growth, prove_one_shot_membership,
    supports_ordinary_dispatch,
};
use nanofaas_execution_runtime::deployment::journal::{JournaledScale, JournaledScaleFailure};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(super) async fn run<F, E>(
    provider: &ContainerdDriver<'_>,
    request: JournaledScale<'_>,
    mut persist: impl FnMut(BTreeMap<String, String>, Option<String>) -> F + Send,
) -> Result<(), JournaledScaleFailure<E>>
where
    F: std::future::Future<Output = Result<(), E>> + Send,
    E: Send,
{
    use nanofaas_core_api::CONTAINERD_TEMPLATE_UPDATE as UPDATE;
    let Some(phase) = request.durable_objects.get(UPDATE) else {
        return apply_scale(provider, request, None, persist).await;
    };
    // Persist the highest index still on the old template. After a crash
    // refill any empty slot before retiring another healthy replica.
    let mut remaining = stale_through(phase)
        .ok_or(JournaledScaleFailure::Provider)?
        .min(request.desired);
    let mut objects = request.durable_objects.clone();
    let mut endpoint = request.current_endpoint.clone();
    let mut refill = phase != "drain";
    loop {
        let attempts = load_scale_attempts(provider.config, &objects, request.max_bytes)
            .map_err(map_scale_error)?;
        let replace = if refill {
            None
        } else {
            attempts
                .departing_indices(0)
                .into_iter()
                .find(|&index| index <= remaining)
        };
        if !refill && replace.is_none() {
            remaining = 0;
            objects.insert(UPDATE.into(), "start".into());
            persist(objects.clone(), endpoint.clone())
                .await
                .map_err(JournaledScaleFailure::Persistence)?;
        }
        let step = JournaledScale {
            durable_objects: objects.clone(),
            current_endpoint: endpoint.clone(),
            ..request
        };
        apply_scale(provider, step, replace, |next, address| {
            objects.clone_from(&next);
            endpoint.clone_from(&address);
            persist(next, address)
        })
        .await?;
        if let Some(index) = replace {
            remaining = index - 1;
            refill = true;
        } else if remaining == 0 {
            break;
        } else {
            refill = false;
        }
    }
    objects.remove(UPDATE);
    persist(objects, endpoint)
        .await
        .map_err(JournaledScaleFailure::Persistence)
}

pub(super) fn stale_through(phase: &str) -> Option<u32> {
    match phase {
        "drain" => Some(u32::MAX),
        "start" => Some(0),
        value => value.parse().ok(),
    }
}

async fn apply_scale<F, E>(
    provider: &ContainerdDriver<'_>,
    request: JournaledScale<'_>,
    replace: Option<u32>,
    mut persist: impl FnMut(BTreeMap<String, String>, Option<String>) -> F + Send,
) -> Result<(), JournaledScaleFailure<E>>
where
    F: std::future::Future<Output = Result<(), E>> + Send,
    E: Send,
{
    let JournaledScale {
        name,
        spec,
        desired,
        concurrency,
        durable_objects,
        current_endpoint,
        saved_desired,
        ownership_objects,
        max_bytes,
    } = request;
    let config = provider.config;
    let one_shot = !supports_ordinary_dispatch(spec);
    let image_reference = spec.image.clone().ok_or(JournaledScaleFailure::Provider)?;

    classify_startup(config, ownership_objects.iter(), max_bytes)
        .map_err(|_| JournaledScaleFailure::Provider)?;

    let mut attempts =
        load_scale_attempts(config, &durable_objects, max_bytes).map_err(map_scale_error)?;

    let admission = provider.admission;
    let starting_empty = one_shot && current_endpoint.is_none();
    if one_shot {
        if let Some(index) = replace {
            super::drain_one_shot_attempts(
                config,
                &attempts.record,
                name,
                admission.map(Arc::as_ref),
                desired - 1,
                Some(index),
            )
            .await
            .map_err(|error| JournaledScaleFailure::Unavailable(error.to_string()))?;
        } else if !attempts.departing_indices(desired).is_empty() {
            attempts
                .drain_one_shot_departures(
                    config,
                    name,
                    desired,
                    admission.ok_or(JournaledScaleFailure::Provider)?,
                )
                .await
                .map_err(|error| JournaledScaleFailure::Unavailable(error.to_string()))?;
        } else if !(desired == 0 && attempts.is_converged(0))
            && !admission.is_some_and(|admission| {
                admission.can_grow_one_shot(name, &attempts, starting_empty)
            })
        {
            return Err(JournaledScaleFailure::Provider);
        }
    }

    // A converged record needs no runtime call; replaying the same desired
    // count must not reserve or launch anything new.
    if replace.is_none() && attempts.is_converged(desired) {
        let endpoint = if desired == 0 {
            None
        } else {
            current_endpoint.clone()
        };
        if saved_desired != Some(desired) {
            persist(durable_objects, endpoint)
                .await
                .map_err(JournaledScaleFailure::Persistence)?;
        }
        return Ok(());
    }

    // Persist the desired count before any runtime side effect. Departing
    // attempts remain in the record until their exact cleanup is durable.
    let initial_endpoint = if desired == 0 {
        None
    } else {
        current_endpoint.clone()
    };
    persist(durable_objects.clone(), initial_endpoint)
        .await
        .map_err(JournaledScaleFailure::Persistence)?;

    let mut durable_objects = durable_objects;
    let mut ready_endpoints = BTreeMap::new();

    let launch_indices = if replace.is_some() {
        Vec::new()
    } else {
        attempts = prepare_growth(
            config,
            &image_reference,
            &durable_objects,
            desired,
            max_bytes,
        )
        .await
        .map_err(map_scale_error)?;

        attempts.launch_indices(desired)
    };
    if !launch_indices.is_empty() {
        // Reserve every exact new identity durably before the first
        // per-attempt RPC.
        let mut staged = durable_objects.clone();
        attempts
            .store(&mut staged, max_bytes)
            .map_err(map_scale_error)?;
        let staged_endpoint = if desired == 0 {
            None
        } else {
            current_endpoint.clone()
        };
        persist(staged.clone(), staged_endpoint)
            .await
            .map_err(JournaledScaleFailure::Persistence)?;
        durable_objects = staged;

        let mut ready = Vec::new();
        let mut failure = None;
        for index in launch_indices {
            match attempts.launch(config, spec, index).await {
                Ok(member) => {
                    if !one_shot {
                        attempts.mark_published(index).map_err(map_scale_error)?;
                    }
                    ready.push((index, member));
                }
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        ready_endpoints = ready
            .iter()
            .map(|(_, member)| (member.attempt_id().to_owned(), member.endpoint.clone()))
            .collect();

        let indices: Vec<_> = ready.iter().map(|(index, _)| *index).collect();
        let members: Vec<_> = ready.into_iter().map(|(_, member)| member).collect();
        let membership: ReadyMembership;
        if one_shot {
            if let Some(error) = failure.take() {
                return Err(map_scale_error(error));
            }
            membership = prove_one_shot_membership(
                members,
                admission.ok_or(JournaledScaleFailure::Provider)?,
            )
            .await
            .map_err(map_scale_error)?;
            for index in indices {
                attempts.mark_published(index).map_err(map_scale_error)?;
            }
        } else {
            membership = members.into();
        }

        // Publish only the attempts that became ready, with their durable
        // Published phase saved first.
        let endpoint = if one_shot {
            current_endpoint
                .clone()
                .or_else(|| membership.endpoint().map(str::to_owned))
        } else {
            scale_endpoint(
                admission,
                name,
                &attempts,
                &ready_endpoints,
                desired,
                current_endpoint.as_deref(),
            )
        };
        let mut published = durable_objects.clone();
        attempts
            .store(&mut published, max_bytes)
            .map_err(map_scale_error)?;
        persist(published.clone(), endpoint)
            .await
            .map_err(JournaledScaleFailure::Persistence)?;
        durable_objects = published;
        let installed = if starting_empty {
            membership.publish(admission, name, Some(concurrency), config)
        } else {
            membership.add(admission, name, Some(concurrency))
        };
        if !installed {
            return Err(JournaledScaleFailure::Closed);
        }
        if let Some(error) = failure {
            return Err(map_scale_error(error));
        }
    }

    // Shrink exact departing indexes highest first. Each slot is fenced
    // individually so surviving replicas keep serving; the readiness
    // budget matches the original local provider's per-replica drain.
    let departing = replace.map_or_else(|| attempts.departing_indices(desired), |i| vec![i]);
    for index in departing {
        let attempt_id = attempts
            .attempt_id(index)
            .ok_or(JournaledScaleFailure::Provider)?
            .to_owned();
        // Save a repairable phase before cleanup can make this Published
        // attempt unavailable. A later request may raise the target again.
        if replace.is_none() && attempts.mark_retiring(index).map_err(map_scale_error)? {
            let mut retiring = durable_objects.clone();
            attempts
                .store(&mut retiring, max_bytes)
                .map_err(map_scale_error)?;
            let endpoint = scale_endpoint(
                admission,
                name,
                &attempts,
                &ready_endpoints,
                desired,
                current_endpoint.as_deref(),
            );
            persist(retiring.clone(), endpoint)
                .await
                .map_err(JournaledScaleFailure::Persistence)?;
            durable_objects = retiring;
        }
        if !one_shot
            && let Some(admission) = admission
            && !admission.drain(name, &attempt_id, config.timeout).await
        {
            return Err(JournaledScaleFailure::Provider);
        }
        attempts
            .cleanup_index(config, index)
            .await
            .map_err(map_scale_error)?;
        attempts.remove(index);
        if replace.is_some() {
            durable_objects.insert(
                nanofaas_core_api::CONTAINERD_TEMPLATE_UPDATE.into(),
                (index - 1).to_string(),
            );
        }
        let endpoint = scale_endpoint(
            admission,
            name,
            &attempts,
            &ready_endpoints,
            if replace.is_some() {
                desired - 1
            } else {
                desired
            },
            current_endpoint.as_deref(),
        );
        let mut objects = durable_objects.clone();
        attempts
            .store(&mut objects, max_bytes)
            .map_err(map_scale_error)?;
        persist(objects.clone(), endpoint)
            .await
            .map_err(JournaledScaleFailure::Persistence)?;
        durable_objects = objects;
        if let Some(admission) = admission {
            admission.remove_members(name, std::slice::from_ref(&attempt_id), Some(concurrency));
        }
    }

    Ok(())
}

fn scale_endpoint(
    admission: Option<&Arc<ContainerdAdmission>>,
    name: &str,
    attempts: &ScaleAttempts,
    ready: &BTreeMap<String, String>,
    desired: u32,
    fallback: Option<&str>,
) -> Option<String> {
    if desired == 0 {
        return None;
    }
    for index in attempts.published_indices() {
        let Some(attempt_id) = attempts.attempt_id(index) else {
            continue;
        };
        if let Some(endpoint) = ready.get(attempt_id).cloned() {
            return Some(endpoint);
        }
        if let Some(endpoint) =
            admission.and_then(|admission| admission.endpoint_for(name, attempt_id))
        {
            return Some(endpoint);
        }
    }
    fallback.map(str::to_owned)
}

fn map_scale_error<E>(error: LifecycleError) -> JournaledScaleFailure<E> {
    if error.is_catalog_size_limit() {
        JournaledScaleFailure::Catalog(error.to_string())
    } else {
        JournaledScaleFailure::Provider
    }
}
