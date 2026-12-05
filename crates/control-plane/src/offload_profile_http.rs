//! HTTP boundary for uploading immutable one-shot calibration profiles.

use std::{error::Error, sync::Arc};

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::put,
};
use serde::Serialize;

use crate::{
    service_profiles::{MAX_BYTES, ProfileError, ServiceProfileStore},
    spring_number::spring_long,
};

pub(crate) fn routes<S: Clone + Send + Sync + 'static>(
    store: Arc<ServiceProfileStore>,
) -> Router<S> {
    Router::new()
        .route("/v1/admin/offload/one-shot/profiles/{id}", put(upload))
        .with_state(store)
}

async fn upload(
    State(store): State<Arc<ServiceProfileStore>>,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    let headers = request.headers();
    let media = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next());
    if !media.is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json")) {
        return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
    }
    let Some(revision) = headers
        .get(header::IF_MATCH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| spring_long(value).ok().flatten())
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(hash) = headers
        .get("x-content-sha256")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let body = match to_bytes(request.into_body(), MAX_BYTES).await {
        Ok(body) => body,
        Err(error)
            if error
                .source()
                .is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>()) =>
        {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    if body.is_empty() {
        return invalid("body missing");
    }

    match tokio::task::spawn_blocking(move || store.replace(&id, revision, &hash, &body)).await {
        Ok(Ok(stored)) => Json(stored.as_ref()).into_response(),
        Ok(Err(ProfileError::RevisionConflict)) => (
            StatusCode::CONFLICT,
            Json(Conflict {
                error: "ONE_SHOT_CONFLICT",
            }),
        )
            .into_response(),
        Ok(Err(ProfileError::BadHashOrSize)) => {
            invalid("profile content hash mismatch or size limit")
        }
        Ok(Err(ProfileError::RetentionExhausted)) => invalid("profile retention exhausted"),
        Ok(Err(_)) => invalid("invalid service profile"),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[derive(Serialize)]
struct Conflict {
    error: &'static str,
}

#[derive(Serialize)]
struct Invalid {
    error: &'static str,
    message: &'static str,
}

fn invalid(message: &'static str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(Invalid {
            error: "INVALID_ONE_SHOT_INPUT",
            message,
        }),
    )
        .into_response()
}
