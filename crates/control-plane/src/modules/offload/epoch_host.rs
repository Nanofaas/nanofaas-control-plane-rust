//! Adapt process-owned catalog mutations and forecast inputs to the epoch owner.
use crate::offload_actuation::{EpochHost, OneShotWindow, PreparedOneShot};
use crate::offload_epoch_input::{InputError, PreparedEpoch};
use crate::offload_settings::{OneShotConfigurationStore, OneShotSettings, Snapshot};
use crate::service_profiles::ServiceProfileStore;
use crate::{AppState, registry::DispatchLookup};
use futures_util::future::BoxFuture;
use nanofaas_core_api::scheduling::FunctionGeneration;
use std::{collections::BTreeMap, sync::Arc};

impl EpochHost for AppState {
    fn node_id(&self) -> &str {
        &self.config().forecasting.node_id
    }
    fn spring_long(&self, value: &str) -> Option<i64> {
        crate::spring_number::spring_long(value).ok().flatten()
    }
    fn offload_catalog_generations(&self) -> BTreeMap<String, u64> {
        self.offload_catalog_generations()
    }
    fn offload_profiles(&self) -> &Arc<ServiceProfileStore> {
        self.offload_profiles()
    }
    fn offload_inputs(&self) -> &Arc<OneShotConfigurationStore> {
        self.offload_inputs()
    }
    fn configure_one_shot_inputs(
        &self,
        expected: i64,
        settings: OneShotSettings,
        peers_available: bool,
    ) -> Result<Arc<Snapshot>, InputError> {
        self.configure_one_shot_inputs(expected, settings, peers_available)
    }
    fn freeze_one_shot_inputs(
        &self,
        snapshot: &Snapshot,
        peer: &str,
        start: i128,
        end: i128,
    ) -> Result<PreparedEpoch, InputError> {
        self.freeze_one_shot_inputs(snapshot, peer, start, end)
    }
    fn available_generation(&self, name: &str) -> Option<u64> {
        match self.dispatch_lookup(name) {
            DispatchLookup::Available(_, generation) => Some(generation),
            _ => None,
        }
    }
    fn one_shot_desired_replicas(&self, target: &FunctionGeneration) -> Result<i32, String> {
        self.one_shot_desired_replicas(target)
            .map_err(|error| format!("{error:?}"))
    }
    fn prepare_one_shot_replicas(
        &self,
        target: FunctionGeneration,
        epoch: i64,
        count: i32,
        window: OneShotWindow,
    ) -> BoxFuture<'_, Result<PreparedOneShot, String>> {
        Box::pin(async move {
            let window = crate::catalog_coordinator::OneShotWindow {
                prepare_until: window.prepare_until,
                route_until: window.route_until,
                hold_until: window.hold_until,
            };
            let change = self
                .prepare_one_shot_replicas(target, epoch, count, window)
                .await
                .map_err(|error| format!("{error:?}"))?;
            let state = self.clone();
            Ok(PreparedOneShot {
                ready_replicas: change.status.ready_replicas,
                publish: Box::new(move || {
                    let state = state.clone();
                    let change = change.clone();
                    Box::pin(async move {
                        state
                            .publish_one_shot_replicas(change)
                            .await
                            .map_err(|error| format!("{error:?}"))
                    })
                }),
            })
        })
    }
    fn release_one_shot_replicas(
        &self,
        target: FunctionGeneration,
        epoch: i64,
    ) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.release_one_shot_replicas(target, epoch)
                .await
                .map_err(|error| format!("{error:?}"))
        })
    }
}
