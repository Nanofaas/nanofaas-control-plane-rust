use crate::registry::RegistryError;
use crate::resolve::{capability_refusal, resolve, validate_spec};
use crate::state::AppState;
use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use nanofaas_protocol::{ApiError, FunctionResponse, FunctionSpec, ValidationError};

pub fn router(state: AppState) -> Router {
    let body_limit = state.config().max_registration_body_bytes;
    Router::new()
        .route("/v1/functions", get(list_functions).post(register))
        .route(
            "/v1/functions/{name}",
            get(get_function).delete(delete_function),
        )
        .layer(DefaultBodyLimit::max(body_limit))
        .with_state(state)
}

async fn register(
    State(state): State<AppState>,
    payload: Result<Json<FunctionSpec>, JsonRejection>,
) -> Response {
    let Json(spec) = match payload {
        Ok(payload) => payload,
        Err(rejection) => return rejection_response(rejection),
    };

    let details = validate_spec(&spec);
    if !details.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ValidationError {
                error: "VALIDATION_ERROR".to_string(),
                message: "Request validation failed".to_string(),
                details,
            }),
        )
            .into_response();
    }

    let resolved = match resolve(spec) {
        Ok(resolved) => resolved,
        Err(error) => {
            return api_error(StatusCode::BAD_REQUEST, "BAD_REQUEST", &error.message);
        }
    };

    if let Some(refusal) = capability_refusal(&resolved) {
        return (StatusCode::NOT_IMPLEMENTED, Json(refusal)).into_response();
    }

    match state.register_function(resolved) {
        Ok(response) => (StatusCode::CREATED, Json(response)).into_response(),
        Err(RegistryError::Duplicate) => api_error(
            StatusCode::CONFLICT,
            "FUNCTION_ALREADY_EXISTS",
            "Function already exists",
        ),
        Err(RegistryError::CountCapacity) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "Function registry count capacity exceeded",
        ),
        Err(RegistryError::ByteCapacity) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "Function registry byte capacity exceeded",
        ),
    }
}

async fn list_functions(State(state): State<AppState>) -> Json<Vec<FunctionResponse>> {
    Json(state.list_functions())
}

async fn get_function(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    match state.get_function(&name) {
        Some(response) => (StatusCode::OK, Json(response)).into_response(),
        None => not_found(),
    }
}

async fn delete_function(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    match state.remove_function(&name) {
        Some(_) => StatusCode::NO_CONTENT.into_response(),
        None => not_found(),
    }
}

fn not_found() -> Response {
    api_error(
        StatusCode::NOT_FOUND,
        "FUNCTION_NOT_FOUND",
        "Function not found",
    )
}

fn api_error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(ApiError {
            error: code.to_string(),
            message: message.to_string(),
        }),
    )
        .into_response()
}

fn rejection_response(rejection: JsonRejection) -> Response {
    let status = rejection.status();
    if status == StatusCode::PAYLOAD_TOO_LARGE {
        return api_error(
            status,
            "PAYLOAD_TOO_LARGE",
            "Request body exceeds the configured limit",
        );
    }
    if status == StatusCode::UNSUPPORTED_MEDIA_TYPE {
        return api_error(
            status,
            "UNSUPPORTED_MEDIA_TYPE",
            "Content-Type must be application/json",
        );
    }
    api_error(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid request")
}
