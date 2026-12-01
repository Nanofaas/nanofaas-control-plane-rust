use crate::state::AppState;
use axum::routing::get;
use axum::{Json, Router};
use nanofaas_protocol::HealthResponse;

pub fn management_router(_state: AppState) -> Router {
    Router::new()
        .route("/actuator/health", get(health))
        .route("/actuator/health/liveness", get(health))
        .route("/actuator/health/readiness", get(health))
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "UP".to_string(),
    })
}
