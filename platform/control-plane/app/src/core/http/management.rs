use crate::config::{MetricsExport, MetricsProfile};
use crate::core_api::WorkloadMetricsSource;
use crate::prometheus::{
    emit_timer_family, expose, labeled_header, labeled_sample, render_timer_series,
};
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
                async move { prometheus(state, metrics.await).await }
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

async fn prometheus(State(state): State<AppState>, mut output: String) -> impl IntoResponse {
    let snapshot = state.invocation_snapshot();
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
    if state.config().metrics_profile > MetricsProfile::Basic {
        target_load_metrics(&state.scaling_targets(), &mut output);
    }
    #[cfg(all(queue_runtime, feature = "concurrency-control"))]
    controller_metrics(&state, &mut output);
    // Java denies the runtime-config meters under basic.
    #[cfg(feature = "runtime-config")]
    if state.config().metrics_profile > MetricsProfile::Basic {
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
    let mut text = retain_enabled(output, &state.config().metrics_export);
    text.push_str(&expose(state.metric_sources(), state.config().metric_selection()).await);
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        text,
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
    if state.config().metrics_profile == MetricsProfile::Basic {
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

fn gauge(output: &mut String, name: &str, help: &str, value: usize) {
    writeln!(
        output,
        "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}"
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
