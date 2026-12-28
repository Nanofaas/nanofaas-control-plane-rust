//! Metrics of the core: executions, the outbound connection pool, the calls of each
//! function and wake-ups.

use crate::capacity::{CapacityRegistry, TimerDetail};
use crate::core_api::WorkloadMetricsSource;
use crate::invocation::InvocationShared;
use crate::prometheus::{Collecting, Exposition, MetricSource, Selection, collected};
use crate::timer::{TimerOutcome, TimerPath};
use nanofaas_core_api::metrics::{Family, Kind, Level};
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
    Family::gauge(
        "invocation_execution_reservations",
        "Execution admission reservations still owned.",
    )
    .level(Level::Soak),
    Family::gauge(
        "invocation_canonical_input_bytes",
        "Accounted retained input bytes, not total process memory.",
    )
    .level(Level::Soak),
    Family::gauge(
        "execution_waiters_retained",
        "Caller waiter reservations still owned.",
    )
    .level(Level::Soak),
    Family::gauge(
        "execution_expiry_queue_depth",
        "Pending expiry passes with retained records to examine.",
    )
    .level(Level::Soak),
    Family::gauge(
        "function_capacity_retired_generations",
        "Retired function generations still draining.",
    )
    .level(Level::Soak),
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
        // One maintenance pass examines every retained record. Java schedules
        // the same single pass, and none once nothing is retained.
        let retained = executions.outcomes + executions.live + executions.idempotency_keys_held;
        for (name, value) in [
            (
                "invocation_execution_reservations",
                executions.executions_global,
            ),
            (
                "invocation_canonical_input_bytes",
                executions.input_bytes_global,
            ),
            ("execution_waiters_retained", executions.waiters_global),
            ("execution_expiry_queue_depth", retained.min(1)),
            (
                "function_capacity_retired_generations",
                self.0.capacity().retired_generation_count(),
            ),
        ] {
            out.sample(name, &[], value);
        }
        collected()
    }
}

/// The calls of every active function. A removed function disappears at once.
pub(crate) struct FunctionMetrics(pub(crate) Arc<CapacityRegistry>);

const FUNCTIONS: &[Family] = &[
    Family::counter(
        "function_enqueue_total",
        "Successful queue publications, fresh and retry.",
    ),
    Family::counter(
        "function_queue_rejected_total",
        "Queue publication refusals, fresh and retry.",
    ),
    Family::counter(
        "function_dispatch_total",
        "Physical attempts submitted after a successful begin.",
    ),
    Family::counter(
        "function_retry_total",
        "Retries prepared for publication under the current generation.",
    ),
    Family::counter(
        "function_timeout_total",
        "Caller waiters whose own budget elapsed.",
    ),
    Family::counter(
        "function_success_total",
        "Active conclusions whose selected answer succeeded.",
    ),
    Family::counter(
        "function_error_total",
        "Active conclusions whose selected answer failed.",
    ),
    Family::counter(
        "function_cold_start_total",
        "Active attempt conclusions that reported a cold start.",
    ),
    Family::counter(
        "function_warm_start_total",
        "Active attempt conclusions that reported a warm start.",
    ),
    Family::counter(
        "function_admitted_total",
        "Fresh admissions, counted once per execution.",
    ),
    Family::counter(
        "function_refused_total",
        "Queue admission refusals, counted per refused request.",
    ),
    Family::counter(
        "function_replayed_total",
        "Keyed replay observations, counted once per request.",
    ),
    Family::counter(
        "nanofaas_offload_total",
        "Subscribed remote offload attempts.",
    )
    .meter("nanofaas.offload"),
    Family::counter(
        "nanofaas_offload_failure_total",
        "Remote offload gateway failures.",
    )
    .meter("nanofaas.offload.failure"),
    timer(
        "function_latency_ms",
        "function_latency_ms_seconds",
        "Final attempt service latency in seconds.",
    ),
    timer(
        "function_e2e_latency_ms",
        "function_e2e_latency_ms_seconds",
        "Admission to terminal outcome latency in seconds.",
    ),
    timer(
        "function_init_duration_ms",
        "function_init_duration_ms_seconds",
        "Cold-start initialization duration in seconds.",
    )
    .level(Level::Advanced),
    timer(
        "function_queue_wait_ms",
        "function_queue_wait_ms_seconds",
        "Attempt queue wait in seconds.",
    )
    .level(Level::Advanced),
    timer(
        "function_completion_latency_ms",
        "function_completion_latency_ms_seconds",
        "Terminal latency by path and outcome in seconds.",
    )
    .level(Level::Advanced),
];

const fn timer(meter: &'static str, name: &'static str, help: &'static str) -> Family {
    Family::summary(name, help)
        .meter(meter)
        .histogram_from(Level::Advanced)
}

/// What is worth keeping: a timer nobody is shown costs memory for each function.
pub(crate) fn function_timers(selection: Selection<'_>) -> TimerDetail {
    let timers = || {
        FUNCTIONS
            .iter()
            .filter(|family| family.kind == Kind::Summary)
    };
    TimerDetail {
        detailed: timers().any(|timer| {
            timer.level > Level::Basic && (selection.shows(timer) || selection.keeps(timer))
        }),
        histogram: timers().any(|timer| selection.histogram(timer)),
    }
}

impl MetricSource for FunctionMetrics {
    fn families(&self) -> &'static [Family] {
        FUNCTIONS
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        for (function, counters) in &self.0.application_metric_snapshot() {
            for (name, count) in [
                ("function_enqueue_total", counters.enqueue),
                ("function_queue_rejected_total", counters.queue_rejected),
                ("function_dispatch_total", counters.dispatch),
                ("function_retry_total", counters.retry),
                ("function_timeout_total", counters.timeout),
                ("function_success_total", counters.success),
                ("function_error_total", counters.error),
                ("function_cold_start_total", counters.cold_start),
                ("function_warm_start_total", counters.warm_start),
            ] {
                out.sample(name, &[("function", function)], count);
            }
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offloads(out, function, &counters.offload);
        }
        for (function, snapshot) in &self.0.queue_metric_snapshot() {
            if !snapshot.lifecycle_owned {
                continue;
            }
            let counters = snapshot.counters;
            for (path, index) in [("async", 1usize), ("sync", 0usize)] {
                let labels = [("function", function.as_str()), ("path", path)];
                out.sample("function_admitted_total", &labels, counters.admitted[index]);
                out.sample("function_refused_total", &labels, counters.refused[index]);
                out.sample("function_replayed_total", &labels, counters.replayed[index]);
            }
        }
        // Each function is copied under its own lock, never under the registry's.
        for function in &self.0.timer_function_names() {
            if let Some(timers) = self.0.function_timer_snapshot(function) {
                let labels = [("function", function.as_str())];
                out.timer("function_latency_ms_seconds", &labels, &timers.latency);
                out.timer("function_e2e_latency_ms_seconds", &labels, &timers.e2e);
                let Some(detailed) = &timers.detailed else {
                    continue;
                };
                out.timer("function_init_duration_ms_seconds", &labels, &detailed.init);
                out.timer(
                    "function_queue_wait_ms_seconds",
                    &labels,
                    &detailed.queue_wait,
                );
                for path in [TimerPath::Sync, TimerPath::Async] {
                    for outcome in [
                        TimerOutcome::Success,
                        TimerOutcome::Error,
                        TimerOutcome::Timeout,
                    ] {
                        out.timer(
                            "function_completion_latency_ms_seconds",
                            &[
                                ("function", function),
                                ("path", path.label()),
                                ("outcome", outcome.label()),
                            ],
                            &detailed.completion[path.index()][outcome.index()],
                        );
                    }
                }
            }
        }
        collected()
    }
}

/// Java creates each of these counters on its first event, so a zero is absent.
#[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
fn offloads(out: &mut Exposition, function: &str, offload: &crate::capacity::OffloadCounters) {
    for trigger in crate::offload_api::OffloadTrigger::ALL {
        let attempts = offload.attempts[trigger as usize];
        if attempts != 0 {
            let labels = [("function", function), ("trigger", trigger.label())];
            out.sample("nanofaas_offload_total", &labels, attempts);
        }
    }
    if offload.failures != 0 {
        let labels = [("function", function)];
        out.sample("nanofaas_offload_failure_total", &labels, offload.failures);
    }
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
pub(crate) struct WakeUpMetrics(pub(crate) Arc<CapacityRegistry>);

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
