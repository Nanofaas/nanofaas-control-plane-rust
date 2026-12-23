use crate::config::{MetricsExport, MetricsProfile};
use crate::core_api::WorkloadMetricsSource;
use crate::prometheus::{emit_timer_family, labeled_header, labeled_sample, render_timer_series};
use crate::state::AppState;
use crate::timer::{FunctionTimerSnapshot, TimerOutcome, TimerPath};
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
#[cfg(feature = "concurrency-control")]
use nanofaas_protocol::ConcurrencyControlMode;
use nanofaas_protocol::HealthResponse;
use std::collections::BTreeMap;
#[cfg(queue_runtime)]
use std::collections::BTreeSet;
use std::fmt::Write;
use std::future::{Future, ready};

pub fn management_router(state: AppState) -> Router {
    management_router_with_metrics(state, || ready(String::new()))
}

pub(crate) fn management_router_with_metrics<F, Fut>(state: AppState, metrics: F) -> Router
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = String> + Send + 'static,
{
    let export = &state.config().metrics_export;
    let mut router = Router::new();
    if export.exposes_health() {
        router = router
            .route("/actuator/health", get(readiness))
            .route("/actuator/health/liveness", get(liveness))
            .route("/actuator/health/readiness", get(readiness));
    }
    if export.exposes_prometheus() {
        router = router.route(
            "/actuator/prometheus",
            get(move |state| {
                let metrics = metrics();
                async move { prometheus(state, metrics.await) }
            }),
        );
    }
    router.with_state(state)
}

/// Drops the families switched off by `management.metrics.enable`. Timers write
/// all their headers before the samples of each function, so a sample is matched
/// by its own name and not by the header above it.
fn retain_enabled(text: String, export: &MetricsExport) -> String {
    if export.enable.is_empty() {
        return text;
    }
    let mut families = BTreeMap::new();
    let mut output = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let header = line
            .strip_prefix("# HELP ")
            .or_else(|| line.strip_prefix("# TYPE "));
        let keep = if let Some(name) = header.and_then(|rest| rest.split_whitespace().next()) {
            *families.entry(name).or_insert_with(|| export.allows(name))
        } else {
            let name = line.split(['{', ' ']).next().unwrap_or(line);
            ["", "_bucket", "_sum", "_count"]
                .iter()
                .filter_map(|suffix| name.strip_suffix(suffix))
                .find_map(|family| families.get(family))
                .copied()
                .unwrap_or(true)
        };
        if keep {
            output.push_str(line);
        }
    }
    output
}

fn prometheus(State(state): State<AppState>, mut output: String) -> impl IntoResponse {
    let snapshot = state.invocation_snapshot();
    let pool = state.invocation().pool().gauge_snapshot();
    gauge(
        &mut output,
        "execution_store_size",
        "Retained terminal execution outcomes.",
        snapshot.outcomes,
    );
    gauge(
        &mut output,
        "execution_in_flight_records",
        "Live execution records.",
        snapshot.live,
    );
    gauge(
        &mut output,
        "idempotency_keys_held",
        "Idempotency-key slots currently reserved.",
        snapshot.idempotency_keys_held,
    );
    counter(
        &mut output,
        "idempotency_key_budget_rejections_total",
        "Keyed admissions refused because the key budget was exhausted.",
        snapshot.idempotency_key_budget_rejections,
    );
    gauge(
        &mut output,
        "nanofaas_http_pool_destinations",
        "Current destination-pool population in the outbound pool map.",
        pool.destinations,
    );
    gauge(
        &mut output,
        "nanofaas_http_pool_connections",
        "Current allocated outbound connections, including connecting, closing and scan-owned entries; not a global physical cap.",
        pool.connections,
    );
    gauge(
        &mut output,
        "nanofaas_http_pool_active_connections",
        "Current acquired outbound connections across destination pools.",
        pool.active_connections,
    );
    gauge(
        &mut output,
        "nanofaas_http_pool_idle_connections",
        "Current idle outbound connections, including the owned idle scan.",
        pool.idle_connections,
    );
    gauge(
        &mut output,
        "nanofaas_http_pool_pending_acquisitions",
        "Current pending outbound connection acquisitions across destination pools.",
        pool.pending_acquisitions,
    );
    crate::process::render(&mut output);
    state.http_metrics().render(&mut output);
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    if state.has_managed_provider() {
        state.render_replica_reads(&mut output);
    }
    // Scalar application counters exist in every build, independent of queue
    // modules. Eager zero series are emitted only for lifecycle-owned active
    // registrations; removal hides them immediately.
    application_metrics(&state, &mut output);
    timer_metrics(&state, &mut output);
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    if state.has_managed_provider() {
        let wake_up = state.invocation().capacity().deployment_wake_up_metrics();
        gauge(
            &mut output,
            "deployment_wakeups_in_flight",
            "Managed deployment generations with a wake-up in progress.",
            wake_up.waiting,
        );
        gauge(
            &mut output,
            "deployment_wakeup_protected_functions",
            "Function generations a wake-up protects from scale-down.",
            wake_up.waiting,
        );
        gauge(
            &mut output,
            "deployment_wakeup_tracked_generations",
            "Function generations with wake-up or scale-down state in progress.",
            wake_up.tracked,
        );
    }
    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    scaling_metrics(&state, &mut output);
    #[cfg(feature = "autoscaler")]
    if state.config().metrics_profile.is_detailed() {
        target_load_metrics(&state.scaling_targets(), &mut output);
    }
    #[cfg(queue_runtime)]
    {
        let queue = state.queue().snapshot();
        gauge(
            &mut output,
            "scheduler_pending",
            "Engine tickets currently eligible or delayed and undispatched.",
            queue.pending,
        );
        gauge(
            &mut output,
            "scheduler_claimed",
            "Engine tickets provisionally claimed before a capacity lease.",
            queue.claimed,
        );
        gauge(
            &mut output,
            "scheduler_submitting",
            "Engine tickets committed to a submit in progress.",
            queue.submitting,
        );
        gauge(
            &mut output,
            "scheduler_delayed",
            "Engine tickets waiting for their retry not-before instant.",
            queue.delayed,
        );
        // Preserve the accepted export order and single capacity snapshot:
        // workload gauges then path counters, before scheduler_active/switch
        // and sync-module families.
        let capacity = state.workload_metrics().queue_metric_snapshot();
        workload_gauge_metrics(&state, &capacity, &mut output);
        #[cfg(feature = "concurrency-control")]
        controller_metrics(&state, &mut output);
        path_counter_metrics_from(&capacity, &mut output);
        engine_metrics(&state, &mut output);
    }
    // Generic path counters exist in every composition. Core has no workload
    // binder, engine or sync module, so no gauge/engine/sync family is emitted.
    #[cfg(not(queue_runtime))]
    path_counter_metrics(&state, &mut output);
    // Java denies the runtime-config meters under basic.
    #[cfg(feature = "runtime-config")]
    if state.config().metrics_profile.is_detailed() {
        runtime_config_metrics(
            &mut output,
            state
                .runtime_config()
                .map_or(crate::runtime_config_api::MetricsSnapshot::EMPTY, |admin| {
                    admin.metrics()
                }),
        );
    }
    if state.config().metrics_profile == MetricsProfile::Soak {
        gauge(
            &mut output,
            "invocation_execution_reservations",
            "Execution admission reservations still owned.",
            snapshot.executions_global,
        );
        gauge(
            &mut output,
            "invocation_canonical_input_bytes",
            "Accounted retained input bytes, not total process memory.",
            snapshot.input_bytes_global,
        );
        gauge(
            &mut output,
            "execution_waiters_retained",
            "Caller waiter reservations still owned.",
            snapshot.waiters_global,
        );
        // One maintenance pass examines every retained record. Java schedules
        // the same single pass, and none once nothing is retained.
        let retained = snapshot.outcomes + snapshot.live + snapshot.idempotency_keys_held;
        gauge(
            &mut output,
            "execution_expiry_queue_depth",
            "Pending expiry passes with retained records to examine.",
            retained.min(1),
        );
        gauge(
            &mut output,
            "function_capacity_retired_generations",
            "Retired function generations still draining.",
            state.invocation().capacity().retired_generation_count(),
        );
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        retain_enabled(output, &state.config().metrics_export),
    )
}

#[cfg(feature = "runtime-config")]
fn runtime_config_metrics(
    output: &mut String,
    snapshot: crate::runtime_config_api::MetricsSnapshot,
) {
    const REVISION: &str = "controlplane_runtime_config_revision";
    const UPDATES: &str = "controlplane_runtime_config_updates_total";
    const TIMER: &str = "controlplane_runtime_config_apply_duration_seconds";
    labeled_header(
        output,
        REVISION,
        "Committed runtime configuration revision.",
        "gauge",
    );
    labeled_sample(output, REVISION, &[], snapshot.revision);
    if snapshot.updates.iter().flatten().any(|count| *count > 0) {
        labeled_header(
            output,
            UPDATES,
            "Runtime configuration apply outcomes.",
            "counter",
        );
        for (&namespace, counts) in crate::runtime_config_api::METRIC_NAMESPACES
            .iter()
            .zip(snapshot.updates)
        {
            for (status, count) in ["success", "failure"].into_iter().zip(counts) {
                if count > 0 {
                    labeled_sample(
                        output,
                        UPDATES,
                        &[("namespace", namespace), ("status", status)],
                        count,
                    );
                }
            }
        }
    }
    emit_timer_family(
        output,
        TIMER,
        "Runtime configuration apply duration in seconds.",
        false,
    );
    render_timer_series(output, TIMER, &[], &snapshot.timer, false);
}

/// The nine application scalar counters, present in the core build too.
fn application_metrics(state: &AppState, output: &mut String) {
    let counters = state.invocation().capacity().application_metric_snapshot();
    if counters.is_empty() {
        return;
    }
    type CounterSelector = fn(crate::capacity::ApplicationCounters) -> u64;
    let families: [(&str, &str, CounterSelector); 9] = [
        (
            "function_enqueue_total",
            "Successful queue publications, fresh and retry.",
            |counters| counters.enqueue,
        ),
        (
            "function_queue_rejected_total",
            "Queue publication refusals, fresh and retry.",
            |counters| counters.queue_rejected,
        ),
        (
            "function_dispatch_total",
            "Physical attempts submitted after a successful begin.",
            |counters| counters.dispatch,
        ),
        (
            "function_retry_total",
            "Retries prepared for publication under the current generation.",
            |counters| counters.retry,
        ),
        (
            "function_timeout_total",
            "Caller waiters whose own budget elapsed.",
            |counters| counters.timeout,
        ),
        (
            "function_success_total",
            "Active conclusions whose selected answer succeeded.",
            |counters| counters.success,
        ),
        (
            "function_error_total",
            "Active conclusions whose selected answer failed.",
            |counters| counters.error,
        ),
        (
            "function_cold_start_total",
            "Active attempt conclusions that reported a cold start.",
            |counters| counters.cold_start,
        ),
        (
            "function_warm_start_total",
            "Active attempt conclusions that reported a warm start.",
            |counters| counters.warm_start,
        ),
    ];
    for (metric, help, pick) in families {
        labeled_header(output, metric, help, "counter");
        for (name, counters) in &counters {
            labeled_sample(output, metric, &[("function", name)], pick(*counters));
        }
    }
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    offload_metrics(output, &counters);
}

#[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
fn offload_metrics(
    output: &mut String,
    counters: &BTreeMap<String, crate::capacity::ApplicationCounters>,
) {
    use crate::offload_api::OffloadTrigger;

    let attempts = "nanofaas_offload_total";
    let failures = "nanofaas_offload_failure_total";
    if counters
        .values()
        .any(|entry| entry.offload.attempts != [0; 3])
    {
        labeled_header(
            output,
            attempts,
            "Subscribed remote offload attempts.",
            "counter",
        );
        for (function, entry) in counters {
            for trigger in OffloadTrigger::ALL {
                let count = entry.offload.attempts[trigger as usize];
                if count != 0 {
                    labeled_sample(
                        output,
                        attempts,
                        &[("function", function), ("trigger", trigger.label())],
                        count,
                    );
                }
            }
        }
    }
    if counters.values().any(|entry| entry.offload.failures != 0) {
        labeled_header(
            output,
            failures,
            "Remote offload gateway failures.",
            "counter",
        );
        for (function, entry) in counters {
            if entry.offload.failures != 0 {
                labeled_sample(
                    output,
                    failures,
                    &[("function", function)],
                    entry.offload.failures,
                );
            }
        }
    }
}

/// Original timer families and the profile gauge. Function timers are emitted
/// for every lifecycle-owned active registration; BASIC keeps summaries only,
/// while ADVANCED/SOAK add the fixed histogram form and the denied-only series.
/// Each family emits HELP/TYPE once, then one series per function/label set.
/// Per-function snapshots are detached under the function timer mutex and
/// rendered after every capacity/invocation lock is released.
fn timer_metrics(state: &AppState, output: &mut String) {
    let profile = state.config().metrics_profile;
    let detailed = profile.is_detailed();
    labeled_header(
        output,
        "nanofaas_metrics_profile",
        "Configured metrics profile.",
        "gauge",
    );
    let profile_label = match profile {
        MetricsProfile::Basic => "basic",
        MetricsProfile::Advanced => "advanced",
        MetricsProfile::Soak => "soak",
    };
    labeled_sample(
        output,
        "nanofaas_metrics_profile",
        &[("profile", profile_label)],
        1,
    );

    let names = state.invocation().capacity().timer_function_names();
    if !names.is_empty() {
        emit_timer_family(
            output,
            "function_latency_ms_seconds",
            "Final attempt service latency in seconds.",
            detailed,
        );
        emit_timer_family(
            output,
            "function_e2e_latency_ms_seconds",
            "Admission to terminal outcome latency in seconds.",
            detailed,
        );
        if detailed {
            emit_timer_family(
                output,
                "function_init_duration_ms_seconds",
                "Cold-start initialization duration in seconds.",
                true,
            );
            emit_timer_family(
                output,
                "function_queue_wait_ms_seconds",
                "Attempt queue wait in seconds.",
                true,
            );
            emit_timer_family(
                output,
                "function_completion_latency_ms_seconds",
                "Terminal latency by path and outcome in seconds.",
                true,
            );
        }
        for name in names {
            let Some(snapshot) = state.invocation().capacity().function_timer_snapshot(&name)
            else {
                continue;
            };
            function_timer_series(output, &name, &snapshot, detailed);
        }
    }

    #[cfg(queue_runtime)]
    {
        let switch = state.queue().switch_timer_snapshot();
        emit_timer_family(
            output,
            "scheduler_switch_duration_seconds",
            "Scheduler switch duration in seconds.",
            detailed,
        );
        render_timer_series(
            output,
            "scheduler_switch_duration_seconds",
            &[],
            &switch,
            detailed,
        );
    }
}

fn function_timer_series(
    output: &mut String,
    function: &str,
    snapshot: &FunctionTimerSnapshot,
    detailed: bool,
) {
    let labels = [("function", function)];
    render_timer_series(
        output,
        "function_latency_ms_seconds",
        &labels,
        &snapshot.latency,
        detailed,
    );
    render_timer_series(
        output,
        "function_e2e_latency_ms_seconds",
        &labels,
        &snapshot.e2e,
        detailed,
    );
    if !detailed {
        return;
    }
    let Some(detailed_timers) = &snapshot.detailed else {
        return;
    };
    render_timer_series(
        output,
        "function_init_duration_ms_seconds",
        &labels,
        &detailed_timers.init,
        true,
    );
    render_timer_series(
        output,
        "function_queue_wait_ms_seconds",
        &labels,
        &detailed_timers.queue_wait,
        true,
    );
    for path in [TimerPath::Sync, TimerPath::Async] {
        for outcome in [
            TimerOutcome::Success,
            TimerOutcome::Error,
            TimerOutcome::Timeout,
        ] {
            let completion_labels = [
                ("function", function),
                ("path", path.label()),
                ("outcome", outcome.label()),
            ];
            render_timer_series(
                output,
                "function_completion_latency_ms_seconds",
                &completion_labels,
                &detailed_timers.completion[path.index()][outcome.index()],
                true,
            );
        }
    }
}

type QueueCounterSelector = fn(crate::core_api::QueueCounters) -> [u64; 2];

type CapacitySnapshotMap = BTreeMap<String, crate::core_api::QueueFunctionSnapshot>;

/// The generic path counters exist in every build. Core emits zero async cells
/// even though its async route is unavailable; no workload gauge is implied.
#[cfg(not(queue_runtime))]
fn path_counter_metrics(state: &AppState, output: &mut String) {
    let capacity = state.workload_metrics().queue_metric_snapshot();
    path_counter_metrics_from(&capacity, output);
}

fn path_counter_metrics_from(capacity: &CapacitySnapshotMap, output: &mut String) {
    if !capacity.values().any(|snapshot| snapshot.lifecycle_owned) {
        return;
    }
    let counter_metrics: [(&str, &str, QueueCounterSelector); 3] = [
        (
            "function_admitted_total",
            "Fresh admissions, counted once per execution.",
            fn_admitted,
        ),
        (
            "function_refused_total",
            "Queue admission refusals, counted per refused request.",
            fn_refused,
        ),
        (
            "function_replayed_total",
            "Keyed replay observations, counted once per request.",
            fn_replayed,
        ),
    ];
    for (metric, help, pick) in counter_metrics {
        labeled_header(output, metric, help, "counter");
        for (name, snapshot) in capacity
            .iter()
            .filter(|(_, snapshot)| snapshot.lifecycle_owned)
        {
            let counters = snapshot.counters;
            for (path, index) in [("async", 1usize), ("sync", 0usize)] {
                labeled_sample(
                    output,
                    metric,
                    &[("function", name), ("path", path)],
                    pick(counters)[index],
                );
            }
        }
    }
}

/// Workload gauges come from the production `WorkloadMetricsBinder`, which the
/// original only constructs inside the strategy-conditional scheduler
/// configuration. They stay queue-feature-scoped; core has no binder.
#[cfg(queue_runtime)]
fn workload_gauge_metrics(state: &AppState, capacity: &CapacitySnapshotMap, output: &mut String) {
    let reserved = state.queue().reserved_counts();
    let mut gauge_names = BTreeSet::new();
    for (name, snapshot) in capacity {
        if snapshot.lifecycle_owned {
            gauge_names.insert(name.clone());
        }
    }
    // A deleted function keeps its gauge only while the engine still owns a
    // pending/claimed/submitting reservation. Physical HTTP ownership alone does
    // not preserve it.
    gauge_names.extend(reserved.keys().cloned());
    if gauge_names.is_empty() {
        return;
    }

    labeled_header(
        output,
        "function_queue_depth",
        "Engine reservations for this function (pending, claimed and submitting).",
        "gauge",
    );
    for name in &gauge_names {
        labeled_sample(
            output,
            "function_queue_depth",
            &[("function", name)],
            reserved.get(name).copied().unwrap_or(0),
        );
    }

    labeled_header(
        output,
        "function_inFlight",
        "Current in-flight slots of the active generation.",
        "gauge",
    );
    for name in &gauge_names {
        let in_flight = capacity.get(name).map_or(0, |snapshot| snapshot.in_flight);
        labeled_sample(
            output,
            "function_inFlight",
            &[("function", name)],
            in_flight,
        );
    }

    if state.config().metrics_profile.is_detailed() {
        labeled_header(
            output,
            "function_effective_concurrency",
            "Current effective concurrency of the active generation.",
            "gauge",
        );
        for name in &gauge_names {
            let effective = capacity
                .get(name)
                .map_or(0, |snapshot| snapshot.effective.max(0) as usize);
            labeled_sample(
                output,
                "function_effective_concurrency",
                &[("function", name)],
                effective,
            );
        }
    }

    labeled_header(
        output,
        "function_dispatchable_backlog",
        "Reservations when the active generation can dispatch, otherwise zero.",
        "gauge",
    );
    for name in &gauge_names {
        let backlog = capacity.get(name).map_or(0, |snapshot| {
            if snapshot.can_dispatch {
                reserved.get(name).copied().unwrap_or(0)
            } else {
                0
            }
        });
        labeled_sample(
            output,
            "function_dispatchable_backlog",
            &[("function", name)],
            backlog,
        );
    }
}

#[cfg(all(
    feature = "autoscaler",
    any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    )
))]
fn scaling_metrics(state: &AppState, output: &mut String) {
    use crate::autoscaler_api::ScalingDecision;

    let decisions = state.invocation().capacity().scaling_decision_snapshot();
    if decisions.is_empty() {
        return;
    }
    type Gauge = (&'static str, &'static str, fn(&ScalingDecision) -> i64);
    let gauges: [Gauge; 4] = [
        (
            "function_scaling_recommended_replicas",
            "Unclamped autoscaler recommendation.",
            |decision| i64::from(decision.recommended_replicas),
        ),
        (
            "function_scaling_desired_replicas",
            "Autoscaler recommendation after replica bounds.",
            |decision| i64::from(decision.desired_replicas),
        ),
        (
            "function_scaling_limited",
            "Whether replica bounds changed the recommendation.",
            |decision| i64::from(decision.limited()),
        ),
        (
            "function_scaling_ratio_milli",
            "Maximum observed-to-target scaling ratio multiplied by 1000.",
            |decision| {
                // Java #330: keep the rounded value wide instead of truncating to i32.
                (decision.max_ratio * 1000.0).round() as i64
            },
        ),
    ];
    for (name, help, value) in gauges {
        labeled_header(output, name, help, "gauge");
        for (function, decision) in &decisions {
            labeled_sample(output, name, &[("function", function)], value(decision));
        }
    }
}

/// Configured scaling targets. An unknown metric type has no series, and an
/// unparsable target reads as zero, as in Java.
#[cfg(feature = "autoscaler")]
fn target_load_metrics(
    targets: &[(String, Vec<nanofaas_protocol::ScalingMetric>)],
    output: &mut String,
) {
    let mut series = BTreeMap::new();
    for (function, metrics) in targets {
        for metric in metrics {
            let scaling_type = match metric.r#type.as_deref() {
                Some("queue_depth") => "queue",
                Some("in_flight") => "capacity",
                Some("rps") => "rps",
                Some("cpu") => "cpu",
                _ => continue,
            };
            let target = metric.target.as_deref().and_then(|text| text.parse().ok());
            series.insert((function, scaling_type), target.unwrap_or(0i32));
        }
    }
    if series.is_empty() {
        return;
    }
    let name = "gateway_service_target_load";
    labeled_header(output, name, "Configured scaling target.", "gauge");
    for ((function, scaling_type), target) in series {
        let labels = [
            ("function", function.as_str()),
            ("scaling_type", scaling_type),
        ];
        labeled_sample(output, name, &labels, target);
    }
}

/// Generation-owned concurrency decisions. Lazy: the families appear only after
/// the governor's first decision for an active function. BASIC excludes them.
#[cfg(feature = "concurrency-control")]
fn controller_metrics(state: &AppState, output: &mut String) {
    if !state.config().metrics_profile.is_detailed() {
        return;
    }
    let decisions = state.invocation().capacity().controller_decision_snapshot();
    if decisions.is_empty() {
        return;
    }
    labeled_header(
        output,
        "function_target_inflight_per_pod",
        "Per-replica target chosen by the concurrency controller.",
        "gauge",
    );
    for (name, decision) in &decisions {
        labeled_sample(
            output,
            "function_target_inflight_per_pod",
            &[("function", name)],
            decision.gauge_value() as usize,
        );
    }
    labeled_header(
        output,
        "function_concurrency_controller_mode",
        "Concurrency controller mode; one-hot across all five modes.",
        "gauge",
    );
    for (name, decision) in &decisions {
        for mode in [
            ConcurrencyControlMode::Fixed,
            ConcurrencyControlMode::StaticPerPod,
            ConcurrencyControlMode::AdaptivePerPod,
            ConcurrencyControlMode::Budgeted,
            ConcurrencyControlMode::Sojourn,
        ] {
            labeled_sample(
                output,
                "function_concurrency_controller_mode",
                &[("function", name), ("mode", controller_mode_label(mode))],
                if mode == decision.mode { 1 } else { 0 },
            );
        }
    }
}

#[cfg(feature = "concurrency-control")]
fn controller_mode_label(mode: ConcurrencyControlMode) -> &'static str {
    match mode {
        ConcurrencyControlMode::Fixed => "FIXED",
        ConcurrencyControlMode::StaticPerPod => "STATIC_PER_POD",
        ConcurrencyControlMode::AdaptivePerPod => "ADAPTIVE_PER_POD",
        ConcurrencyControlMode::Budgeted => "BUDGETED",
        ConcurrencyControlMode::Sojourn => "SOJOURN",
    }
}

/// Engine-owned families. These stay behind the real queue module features;
/// the core has no scheduler runtime to report.
#[cfg(queue_runtime)]
fn engine_metrics(state: &AppState, output: &mut String) {
    labeled_header(
        output,
        "scheduler_active",
        "Registered scheduling strategy; one for the active strategy.",
        "gauge",
    );
    let active = state.queue().active_strategy_id();
    for strategy in state.queue().registered_strategy_ids() {
        let id = strategy.id();
        labeled_sample(
            output,
            "scheduler_active",
            &[("strategy", id)],
            usize::from(id == active),
        );
    }

    switch_metrics(output, state.queue().switch_counts());

    #[cfg(feature = "sync-queue")]
    sync_queue_metrics(state, output);
}

/// Lazy switch-outcome series: Java creates an outcome's counter on its first
/// switch, so a zero cell has no exported series.
#[cfg(queue_runtime)]
fn switch_metrics(output: &mut String, counts: [u64; 3]) {
    if !counts.iter().any(|&count| count > 0) {
        return;
    }
    labeled_header(
        output,
        "scheduler_switch_total",
        "Scheduler switch outcomes.",
        "counter",
    );
    for (outcome, count) in ["committed", "noop", "refused"].into_iter().zip(counts) {
        if count > 0 {
            labeled_sample(
                output,
                "scheduler_switch_total",
                &[("outcome", outcome)],
                count,
            );
        }
    }
}

/// The sync module's six registry scrapes: global depth and configuration-owned
/// capacity (empty function tag), then the registered per-function depth,
/// capacity and four counters. Removed functions disappear immediately.
#[cfg(feature = "sync-queue")]
fn sync_queue_metrics(state: &AppState, output: &mut String) {
    use crate::config::AdmissionProfile;
    use crate::sync_queue_api::SyncQueueRejectReason;

    let profile = state.config().admission_profile;

    labeled_header(
        output,
        "sync_queue_depth",
        "Engine reservations for the sync queue; zero outside SYNC_QUEUE.",
        "gauge",
    );
    labeled_sample(
        output,
        "sync_queue_depth",
        &[("function", "")],
        state.queue().sync_depth(),
    );
    labeled_header(
        output,
        "sync_queue_capacity",
        "Configured sync queue max-depth.",
        "gauge",
    );
    labeled_sample(
        output,
        "sync_queue_capacity",
        &[("function", "")],
        state.config().sync_queue.max_depth,
    );
    // Java's BASIC profile keeps only the global (empty-function-tag) sync
    // gauges. Avoid constructing per-function snapshots when none are exported.
    if state.config().metrics_profile == MetricsProfile::Basic {
        return;
    }
    let sync = state.invocation().capacity().sync_metric_snapshot();
    let reserved = state.queue().reserved_counts();
    for (name, snapshot) in &sync {
        let depth = if profile == AdmissionProfile::SyncQueue {
            reserved.get(name).copied().unwrap_or(0)
        } else {
            0
        };
        labeled_sample(output, "sync_queue_depth", &[("function", name)], depth);
        labeled_sample(
            output,
            "sync_queue_capacity",
            &[("function", name)],
            snapshot.capacity,
        );
    }
    if sync.is_empty() {
        return;
    }
    labeled_header(
        output,
        "sync_queue_admitted_total",
        "Sync gateway admissions, including retry publications.",
        "counter",
    );
    labeled_header(
        output,
        "sync_queue_rejected_total",
        "Sync gateway refusals.",
        "counter",
    );
    labeled_header(
        output,
        "sync_queue_rejected_by_reason_total",
        "Sync gateway refusals by source reason.",
        "counter",
    );
    for (name, snapshot) in &sync {
        labeled_sample(
            output,
            "sync_queue_admitted_total",
            &[("function", name)],
            snapshot.counters.admitted,
        );
        labeled_sample(
            output,
            "sync_queue_rejected_total",
            &[("function", name)],
            snapshot.counters.rejected,
        );
        for reason in [
            SyncQueueRejectReason::Depth,
            SyncQueueRejectReason::EstWait,
            SyncQueueRejectReason::Timeout,
        ] {
            labeled_sample(
                output,
                "sync_queue_rejected_by_reason_total",
                &[("function", name), ("reason", reason.label())],
                snapshot.counters.rejected_by_reason[reason.index()],
            );
        }
    }
}

fn fn_admitted(counters: crate::core_api::QueueCounters) -> [u64; 2] {
    counters.admitted
}

fn fn_refused(counters: crate::core_api::QueueCounters) -> [u64; 2] {
    counters.refused
}

fn fn_replayed(counters: crate::core_api::QueueCounters) -> [u64; 2] {
    counters.replayed
}

fn gauge(output: &mut String, name: &str, help: &str, value: usize) {
    writeln!(
        output,
        "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}"
    )
    .expect("writing to a String cannot fail");
}

fn counter(output: &mut String, name: &str, help: &str, value: u64) {
    writeln!(
        output,
        "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}"
    )
    .expect("writing to a String cannot fail");
}

/// Readiness is DOWN after a post-rename catalog commit failure. The process
/// stops admitting mutations and invocations; restart is required.
async fn readiness(State(state): State<AppState>) -> (StatusCode, Json<HealthResponse>) {
    if state.is_ready() {
        (
            StatusCode::OK,
            Json(HealthResponse {
                status: "UP".to_string(),
            }),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(HealthResponse {
                status: "DOWN".to_string(),
            }),
        )
    }
}

async fn liveness() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "UP".to_string(),
    })
}

#[cfg(all(test, queue_runtime))]
mod tests {
    use super::*;

    #[test]
    fn switch_outcome_series_are_lazy_and_labeled() {
        let mut output = String::new();
        switch_metrics(&mut output, [0, 0, 0]);
        assert!(output.is_empty(), "no series before the first switch");

        switch_metrics(&mut output, [2, 1, 0]);
        assert!(output.contains("# TYPE scheduler_switch_total counter"));
        assert!(output.contains("scheduler_switch_total{outcome=\"committed\"} 2"));
        assert!(output.contains("scheduler_switch_total{outcome=\"noop\"} 1"));
        assert!(
            !output.contains("scheduler_switch_total{outcome=\"refused\"}"),
            "a zero outcome cell stays lazy"
        );
    }
}

#[cfg(all(test, feature = "autoscaler"))]
mod target_load_tests {
    use super::*;

    #[test]
    fn target_load_follows_the_java_type_and_parse_rules() {
        let metrics = serde_json::from_value(serde_json::json!([
            {"type": "queue_depth", "target": "7"},
            {"type": "in_flight", "target": "3"},
            {"type": "cpu", "target": "high"},
            {"type": "memory", "target": "9"},
        ]))
        .unwrap();
        let mut output = String::new();
        target_load_metrics(&[("echo".into(), metrics)], &mut output);
        let series: Vec<_> = output
            .lines()
            .filter(|line| !line.starts_with('#'))
            .collect();
        assert_eq!(
            series,
            [
                "gateway_service_target_load{function=\"echo\",scaling_type=\"capacity\"} 3",
                "gateway_service_target_load{function=\"echo\",scaling_type=\"cpu\"} 0",
                "gateway_service_target_load{function=\"echo\",scaling_type=\"queue\"} 7",
            ]
        );
        output.clear();
        target_load_metrics(&[], &mut output);
        assert!(output.is_empty());
    }
}
