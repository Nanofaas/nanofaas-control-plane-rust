//! Bridge calibrated local routing to a normal managed invocation attempt.

use std::{collections::BTreeMap, sync::Arc};

use axum::http::HeaderMap;
use serde_json::value::RawValue;

use crate::generation::FunctionGeneration;
use crate::offload_epoch_lifecycle::{InvocationRoute, RouteView};
use crate::offload_router::Origin;
use crate::offload_settings::Snapshot;

pub(crate) struct LocalIngress {
    snapshot: Arc<Snapshot>,
    routes: RouteView,
}

#[derive(Debug)]
pub(crate) enum RouteRefusal {
    Calibration,
    Unavailable,
}

#[derive(Clone)]
pub struct LocalFence {
    routes: RouteView,
    revision: i64,
    epoch: i64,
}

impl std::fmt::Debug for LocalFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalFence")
            .field("revision", &self.revision)
            .field("epoch", &self.epoch)
            .finish()
    }
}

impl LocalIngress {
    pub(crate) fn new(snapshot: Arc<Snapshot>, routes: RouteView) -> Self {
        Self { snapshot, routes }
    }

    pub(crate) fn select(
        &self,
        name: &str,
        generation: u64,
        input: &RawValue,
        headers: &HeaderMap,
    ) -> Result<Option<LocalFence>, RouteRefusal> {
        let Some(function) = self.snapshot.settings.functions.get(name) else {
            return Ok(None);
        };
        let generation = i64::try_from(generation).map_err(|_| RouteRefusal::Calibration)?;
        if generation != function.generation
            || !function.matches_calibrated_input(input).unwrap_or(false)
        {
            return Err(RouteRefusal::Calibration);
        }
        // Native peer ingress must first be authenticated by the transport.
        if headers
            .keys()
            .any(|name| name.as_str().starts_with("x-nanofaas-offload-"))
        {
            return Err(RouteRefusal::Unavailable);
        }
        let revision = self.snapshot.revision;
        let selected = self.routes.select(
            name,
            generation,
            Origin::Original,
            rand::random(),
            &BTreeMap::new(),
            Some(revision),
        );
        let Ok(Some(InvocationRoute::Local(epoch))) = selected else {
            return Err(RouteRefusal::Unavailable);
        };
        Ok(Some(LocalFence {
            routes: self.routes.clone(),
            revision,
            epoch,
        }))
    }
}

impl LocalFence {
    pub(crate) fn admit(&self, target: &FunctionGeneration, mark: impl FnOnce() -> bool) -> bool {
        i64::try_from(target.id).is_ok_and(|generation| {
            self.routes.admit_local(
                &target.function,
                generation,
                self.revision,
                self.epoch,
                mark,
            )
        })
    }
}
