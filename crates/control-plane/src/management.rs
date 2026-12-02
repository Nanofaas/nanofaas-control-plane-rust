use crate::config::MetricsProfile;
use crate::state::AppState;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use nanofaas_protocol::HealthResponse;
use std::fmt::Write;

pub fn management_router(state: AppState) -> Router {
    Router::new()
        .route("/actuator/health", get(readiness))
        .route("/actuator/health/liveness", get(liveness))
        .route("/actuator/health/readiness", get(readiness))
        .route("/actuator/prometheus", get(prometheus))
        .with_state(state)
}

async fn prometheus(State(state): State<AppState>) -> impl IntoResponse {
    let snapshot = state.invocation_snapshot();
    let pool = state.invocation().pool().gauge_snapshot();
    let mut output = String::new();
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
    #[cfg(feature = "async-queue")]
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
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        output,
    )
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
