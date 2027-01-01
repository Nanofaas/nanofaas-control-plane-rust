use super::{
    FUNCTION_SERVICE_LOGGER, catalog_fail_closed, internal_error, mutation_error_response,
    rejection_response,
};
use crate::config::LogLevel;
use crate::log_event::{LogEvent, single_line};
use crate::replica_reads::ReadPath;
use crate::state::AppState;
use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use nanofaas_protocol::ValidationError;
use std::time::Duration;

#[path = "../api/mod.rs"]
mod contract;
use contract::{ReplicaRequest, ResourcesRequest};

pub(super) fn routes(router: Router<AppState>, body_limit: usize) -> Router<AppState> {
    router
        .route(
            "/v1/functions/{name}/replicas",
            get(get_replica_status)
                .put(set_replicas)
                .layer(DefaultBodyLimit::max(body_limit)),
        )
        .route(
            "/v1/functions/{name}/resources",
            get(get_resources)
                .put(set_resources)
                .layer(DefaultBodyLimit::max(body_limit)),
        )
}

async fn get_replica_status(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    match tokio::time::timeout(
        Duration::from_secs(5),
        state.replica_counts(&name, ReadPath::Freshness),
    )
    .await
    {
        Ok(Ok((desired, ready))) => Json(serde_json::json!({
            "name": name,
            "desiredReplicas": desired,
            "readyReplicas": ready
        }))
        .into_response(),
        Ok(Err(error)) => mutation_error_response(error),
        Err(_) => internal_error(),
    }
}

async fn set_replicas(
    State(state): State<AppState>,
    Path(name): Path<String>,
    payload: Result<Json<ReplicaRequest>, JsonRejection>,
) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    let Json(request) = match payload {
        Ok(request) => request,
        Err(rejection) => return rejection_response(rejection),
    };
    let replicas = match request.replicas {
        Some(n) if n >= 0 => n,
        value => {
            let detail = if value.is_some() {
                "replicas: must be greater than or equal to 0"
            } else {
                "replicas: must not be null"
            };
            return (
                StatusCode::BAD_REQUEST,
                Json(ValidationError {
                    error: "VALIDATION_ERROR".into(),
                    message: "Request validation failed".into(),
                    details: vec![detail.into()],
                }),
            )
                .into_response();
        }
    };
    match state.scale_function(&name, replicas).await {
        Ok(()) => {
            let logging = &state.config().logging;
            if logging.level <= LogLevel::Info {
                let message = format!(
                    "Set replicas for function {} to {replicas}",
                    single_line(&name)
                );
                LogEvent::new(LogLevel::Info, FUNCTION_SERVICE_LOGGER, &message).emit(logging);
            }
            Json(serde_json::json!({"function": name, "replicas": replicas})).into_response()
        }
        Err(error) => mutation_error_response(error),
    }
}

async fn get_resources(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    match tokio::time::timeout(Duration::from_secs(5), state.resource_status(&name)).await {
        Ok(Ok((limits, status))) => Json(serde_json::json!({
            "function": name,
            "limits": limits,
            "replicas": status.replicas,
            "appliedReplicas": status.applied_replicas
        }))
        .into_response(),
        Ok(Err(error)) => mutation_error_response(error),
        Err(_) => internal_error(),
    }
}

async fn set_resources(
    State(state): State<AppState>,
    Path(name): Path<String>,
    payload: Result<Json<ResourcesRequest>, JsonRejection>,
) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    let Json(request) = match payload {
        Ok(request) => request,
        Err(rejection) => return rejection_response(rejection),
    };
    let Some(limits) = request.limits else {
        return (
            StatusCode::BAD_REQUEST,
            Json(ValidationError {
                error: "VALIDATION_ERROR".into(),
                message: "Request validation failed".into(),
                details: vec!["limits: must not be null".into()],
            }),
        )
            .into_response();
    };
    match state.set_function_resources(&name, limits).await {
        Ok(limits) => {
            let logging = &state.config().logging;
            if logging.level <= LogLevel::Info {
                let shown = |value: Option<String>| value.unwrap_or_else(|| "none".to_owned());
                let message = format!(
                    "Set the limits of function {} to cpu {}, memoryMiB {}",
                    single_line(&name),
                    shown(limits.cpu.as_ref().map(ToString::to_string)),
                    shown(limits.memory_mib.map(|memory| memory.to_string()))
                );
                LogEvent::new(LogLevel::Info, FUNCTION_SERVICE_LOGGER, &message).emit(logging);
            }
            Json(serde_json::json!({"function": name, "limits": limits})).into_response()
        }
        Err(error) => mutation_error_response(error),
    }
}

#[cfg(test)]
#[path = "../tests/api.rs"]
mod tests;
