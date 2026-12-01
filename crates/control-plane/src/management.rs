use crate::config::MetricsProfile;
use crate::state::AppState;
use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use nanofaas_protocol::HealthResponse;
use std::fmt::Write;

pub fn management_router(state: AppState) -> Router {
    Router::new()
        .route("/actuator/health", get(health))
        .route("/actuator/health/liveness", get(health))
        .route("/actuator/health/readiness", get(health))
        .route("/actuator/prometheus", get(prometheus))
        .with_state(state)
}

async fn prometheus(State(state): State<AppState>) -> impl IntoResponse {
    let snapshot = state.invocation_snapshot();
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

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "UP".to_string(),
    })
}
