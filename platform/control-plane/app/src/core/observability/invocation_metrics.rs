//! Metrics of the core: executions, the outbound connection pool and wake-ups.

use crate::invocation::InvocationShared;
use crate::prometheus::{Collecting, Exposition, MetricSource, collected};
use nanofaas_core_api::metrics::Family;
use std::sync::Arc;

pub(crate) struct ExecutionMetrics(pub(crate) Arc<InvocationShared>);

const EXECUTIONS: &[Family] = &[
    Family::gauge(
        "execution_store_size",
        "Retained terminal execution outcomes.",
    ),
    Family::gauge("execution_in_flight_records", "Live execution records."),
    Family::gauge(
        "idempotency_keys_held",
        "Idempotency-key slots currently reserved.",
    ),
    Family::counter(
        "idempotency_key_budget_rejections_total",
        "Keyed admissions refused because the key budget was exhausted.",
    )
    .meter("idempotency_key_budget_rejections"),
    Family::gauge(
        "nanofaas_http_pool_destinations",
        "Current destination-pool population in the outbound pool map.",
    ),
    Family::gauge(
        "nanofaas_http_pool_connections",
        "Current allocated outbound connections, including connecting, closing and scan-owned entries; not a global physical cap.",
    ),
    Family::gauge(
        "nanofaas_http_pool_active_connections",
        "Current acquired outbound connections across destination pools.",
    ),
    Family::gauge(
        "nanofaas_http_pool_idle_connections",
        "Current idle outbound connections, including the owned idle scan.",
    ),
    Family::gauge(
        "nanofaas_http_pool_pending_acquisitions",
        "Current pending outbound connection acquisitions across destination pools.",
    ),
];

impl MetricSource for ExecutionMetrics {
    fn families(&self) -> &'static [Family] {
        EXECUTIONS
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        let executions = self.0.snapshot();
        let rejections = executions.idempotency_key_budget_rejections;
        out.sample("execution_store_size", &[], executions.outcomes);
        out.sample("execution_in_flight_records", &[], executions.live);
        out.sample(
            "idempotency_keys_held",
            &[],
            executions.idempotency_keys_held,
        );
        out.sample("idempotency_key_budget_rejections_total", &[], rejections);
        let pool = self.0.pool().gauge_snapshot();
        for (name, value) in [
            ("nanofaas_http_pool_destinations", pool.destinations),
            ("nanofaas_http_pool_connections", pool.connections),
            (
                "nanofaas_http_pool_active_connections",
                pool.active_connections,
            ),
            ("nanofaas_http_pool_idle_connections", pool.idle_connections),
            (
                "nanofaas_http_pool_pending_acquisitions",
                pool.pending_acquisitions,
            ),
        ] {
            out.sample(name, &[], value);
        }
        collected()
    }
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) struct WakeUpMetrics(pub(crate) Arc<crate::capacity::CapacityRegistry>);

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
impl MetricSource for WakeUpMetrics {
    fn families(&self) -> &'static [Family] {
        const {
            &[
                Family::gauge(
                    "deployment_wakeups_in_flight",
                    "Managed deployment generations with a wake-up in progress.",
                ),
                Family::gauge(
                    "deployment_wakeup_protected_functions",
                    "Function generations a wake-up protects from scale-down.",
                ),
                Family::gauge(
                    "deployment_wakeup_tracked_generations",
                    "Function generations with wake-up or scale-down state in progress.",
                ),
            ]
        }
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        let wake_ups = self.0.deployment_wake_up_metrics();
        out.sample("deployment_wakeups_in_flight", &[], wake_ups.waiting);
        out.sample(
            "deployment_wakeup_protected_functions",
            &[],
            wake_ups.waiting,
        );
        out.sample(
            "deployment_wakeup_tracked_generations",
            &[],
            wake_ups.tracked,
        );
        collected()
    }
}
