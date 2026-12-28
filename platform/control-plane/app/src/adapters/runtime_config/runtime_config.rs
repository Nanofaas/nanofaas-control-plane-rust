//! Translate module settings and apply validated updates to their process owners.
#[cfg(feature = "forecasting")]
use crate::forecasting::{Forecasting, api::ForecastSelection};
use crate::invocation::{InvocationLimits, InvocationShared};
use crate::prometheus::{Collecting, Exposition, MetricSource, collected};
#[cfg(feature = "sync-queue")]
use crate::runtime_config_api::SYNC_QUEUE;
use crate::runtime_config_api::{CONTROL_PLANE, METRIC_NAMESPACES, MetricsSnapshot};
use crate::runtime_config_module::{
    runtime_config::{self as service, Backend, Validation},
    server as runtime_config_server,
};
#[cfg(feature = "sync-queue")]
use crate::spring_number::positive_json_integer;
#[cfg(feature = "sync-queue")]
use crate::sync_queue_api::{SyncQueueConfiguration, SyncQueueRuntimeSettings};
use nanofaas_core_api::metrics::{Family, Level};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use std::time::SystemTime;

use crate::utc_time::format_rfc3339;
#[cfg(queue_runtime)]
use crate::{execution_runtime_api::StrategyKind, queue::QueueRuntime};

pub(crate) use service::routes;
pub(crate) type RuntimeConfig = service::RuntimeConfig<Host>;

pub(crate) struct Host {
    invocation: Arc<InvocationShared>,
    #[cfg(queue_runtime)]
    scheduler: Arc<QueueRuntime>,
    #[cfg(feature = "forecasting")]
    forecasting: Option<Arc<Forecasting>>,
}

pub(crate) fn start(
    invocation: Arc<InvocationShared>,
    #[cfg(queue_runtime)] scheduler: Arc<QueueRuntime>,
    #[cfg(feature = "forecasting")] forecasting: Option<Arc<Forecasting>>,
) -> Arc<RuntimeConfig> {
    RuntimeConfig::start(Host {
        invocation,
        #[cfg(queue_runtime)]
        scheduler,
        #[cfg(feature = "forecasting")]
        forecasting,
    })
}

/// Without the admin service the revision and the outcomes read as zero.
pub(crate) struct RuntimeConfigMetrics(pub(crate) Option<Arc<RuntimeConfig>>);

impl MetricSource for RuntimeConfigMetrics {
    fn families(&self) -> &'static [Family] {
        const {
            &[
                Family::gauge(
                    "controlplane_runtime_config_revision",
                    "Committed runtime configuration revision.",
                )
                .level(Level::Advanced),
                Family::counter(
                    "controlplane_runtime_config_updates_total",
                    "Runtime configuration apply outcomes.",
                )
                .level(Level::Advanced),
                Family::summary(
                    "controlplane_runtime_config_apply_duration_seconds",
                    "Runtime configuration apply duration in seconds.",
                )
                .level(Level::Advanced),
            ]
        }
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        let snapshot = self
            .0
            .as_ref()
            .map_or(MetricsSnapshot::EMPTY, |admin| admin.metrics());
        out.sample(
            "controlplane_runtime_config_revision",
            &[],
            snapshot.revision,
        );
        for (&namespace, counts) in METRIC_NAMESPACES.iter().zip(snapshot.updates) {
            for (status, count) in ["success", "failure"].into_iter().zip(counts) {
                if count > 0 {
                    let labels = [("namespace", namespace), ("status", status)];
                    out.sample("controlplane_runtime_config_updates_total", &labels, count);
                }
            }
        }
        let name = "controlplane_runtime_config_apply_duration_seconds";
        out.timer(name, &[], &snapshot.timer);
        collected()
    }
}

pub(crate) enum Update {
    Limits(InvocationLimits),
    #[cfg(feature = "sync-queue")]
    SyncQueue(SyncQueueRuntimeSettings),
    #[cfg(queue_runtime)]
    Scheduler(StrategyKind),
    #[cfg(feature = "forecasting")]
    Forecasting(ForecastSelection),
}

impl Backend for Host {
    type Update = Update;
    fn timestamp(&self) -> String {
        format_rfc3339(SystemTime::now())
    }
    fn change_id(&self) -> String {
        crate::generation::format_uuid_v4(rand::random())
    }
    fn namespace(&self, namespace: &str) -> Option<Value> {
        match namespace {
            CONTROL_PLANE => Some(service::limits_json(to_limits(
                self.invocation.admission_limits(),
            ))),
            #[cfg(feature = "sync-queue")]
            SYNC_QUEUE => self
                .scheduler
                .sync_configuration()
                .map(|module| service::sync_queue_json(to_settings(module.runtime_snapshot()))),
            #[cfg(queue_runtime)]
            "scheduler" => Some(json!({
                "strategy": self.scheduler.active_strategy_id(),
                "available": self.scheduler.registered_strategy_ids().iter().map(|strategy| strategy.id()).collect::<Vec<_>>(),
                "persistence": "restart",
            })),
            #[cfg(feature = "forecasting")]
            "forecasting" => self
                .forecasting
                .as_ref()
                .map(|forecast| forecast.selection_snapshot()),
            _ => None,
        }
    }

    fn validate(&self, namespace: &str, values: &Map<String, Value>) -> Result<Update, Validation> {
        match namespace {
            CONTROL_PLANE => validate_limits(self.invocation.admission_limits(), values)
                .map(Update::Limits)
                .map_err(Validation::Invalid),
            #[cfg(feature = "sync-queue")]
            SYNC_QUEUE => service::validate_sync_queue(
                to_settings(
                    self.scheduler
                        .sync_configuration()
                        .ok_or(Validation::Unknown)?
                        .runtime_snapshot(),
                ),
                values,
                positive_json_integer,
                nanofaas_protocol::java_duration::parse_nanos,
            )
            .map(|s| Update::SyncQueue(from_settings(s)))
            .map_err(|detail| {
                Validation::Invalid(vec![format!("Invalid sync-queue values: {detail}")])
            }),
            #[cfg(queue_runtime)]
            "scheduler" => {
                service::scheduler_target(values, self.scheduler.registered_strategy_ids())
                    .map(Update::Scheduler)
                    .map_err(|error| Validation::Invalid(vec![error.into()]))
            }
            #[cfg(feature = "forecasting")]
            "forecasting" => self
                .forecasting
                .as_ref()
                .ok_or(Validation::Unknown)?
                .validate_selection(values)
                .map(Update::Forecasting)
                .map_err(Validation::Invalid),
            _ => Err(Validation::Unknown),
        }
    }

    async fn apply(&self, update: Update) -> Result<(), String> {
        match update {
            Update::Limits(limits) => {
                self.invocation.replace_admission_limits(limits);
                Ok(())
            }
            #[cfg(feature = "sync-queue")]
            Update::SyncQueue(settings) => {
                self.scheduler
                    .sync_configuration()
                    .expect("validated sync-queue namespace has an owner")
                    .replace_runtime_settings(settings);
                Ok(())
            }
            #[cfg(queue_runtime)]
            Update::Scheduler(target) => {
                let queue = Arc::clone(&self.scheduler);
                tokio::task::spawn_blocking(move || queue.switch_strategy(target))
                    .await
                    .unwrap_or_else(|_| Err("scheduler switch task failed".to_owned()))
            }
            #[cfg(feature = "forecasting")]
            Update::Forecasting(selected) => {
                self.forecasting
                    .as_ref()
                    .expect("validated forecasting namespace has an owner")
                    .replace_selection(selected);
                Ok(())
            }
        }
    }
}
fn validate_limits(
    limits: InvocationLimits,
    values: &Map<String, Value>,
) -> Result<InvocationLimits, Vec<String>> {
    let reusable = to_limits(limits);
    let updated = runtime_config_server::apply_admission_patch(reusable, values)
        .map_err(|errors| errors.0)?;
    Ok(InvocationLimits {
        rate_max_per_second: updated.rate_max_per_second,
        executions_global: updated.executions_global as usize,
        executions_per_function: updated.executions_per_function as usize,
        input_bytes_global: updated.input_bytes_global as usize,
        input_bytes_per_function: updated.input_bytes_per_function as usize,
        waiters_global: updated.waiters_global as usize,
        waiters_per_function: updated.waiters_per_function as usize,
    })
}

fn to_limits(limits: InvocationLimits) -> runtime_config_server::AdmissionLimits {
    runtime_config_server::AdmissionLimits {
        rate_max_per_second: limits.rate_max_per_second,
        executions_global: limits.executions_global as u64,
        executions_per_function: limits.executions_per_function as u64,
        input_bytes_global: limits.input_bytes_global as u64,
        input_bytes_per_function: limits.input_bytes_per_function as u64,
        waiters_global: limits.waiters_global as u64,
        waiters_per_function: limits.waiters_per_function as u64,
    }
}

#[cfg(test)]
#[path = "../../../../../modules/runtime-config/tests/support/runtime_config.rs"]
mod tests;

#[cfg(feature = "sync-queue")]
fn to_settings(s: SyncQueueRuntimeSettings) -> service::SyncSettings {
    service::SyncSettings {
        enabled: s.enabled,
        admission_enabled: s.admission_enabled,
        max_estimated_wait_nanos: s.max_estimated_wait_nanos,
        max_queue_wait_nanos: s.max_queue_wait_nanos,
        retry_after_seconds: s.retry_after_seconds,
    }
}

#[cfg(feature = "sync-queue")]
fn from_settings(s: service::SyncSettings) -> SyncQueueRuntimeSettings {
    SyncQueueRuntimeSettings {
        enabled: s.enabled,
        admission_enabled: s.admission_enabled,
        max_estimated_wait_nanos: s.max_estimated_wait_nanos,
        max_queue_wait_nanos: s.max_queue_wait_nanos,
        retry_after_seconds: s.retry_after_seconds,
    }
}
