//! HTTP boundary for uploading immutable one-shot calibration profiles.

use std::{error::Error, sync::Arc};

use axum::{
    Json, Router,
    body::{Bytes, to_bytes},
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::put,
};
use serde::Serialize;

use super::service_profiles::{MAX_BYTES, ProfileError, ServiceProfileStore};

type ParseRevision = fn(&str) -> Option<i64>;

#[derive(Clone)]
struct ProfileUpload {
    store: Arc<ServiceProfileStore>,
    parse_revision: ParseRevision,
}

pub fn routes<S: Clone + Send + Sync + 'static>(
    store: Arc<ServiceProfileStore>,
    parse_revision: ParseRevision,
) -> Router<S> {
    Router::new()
        .route("/v1/admin/offload/one-shot/profiles/{id}", put(upload))
        .with_state(ProfileUpload {
            store,
            parse_revision,
        })
}

async fn upload(
    State(upload): State<ProfileUpload>,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    let headers = request.headers();
    let revision = match json_revision(headers, upload.parse_revision) {
        Ok(revision) => revision,
        Err(status) => return status.into_response(),
    };
    let Some(hash) = headers
        .get("x-content-sha256")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let body = match document(request, MAX_BYTES).await {
        Ok(body) => body,
        Err(status) => return status.into_response(),
    };
    if body.is_empty() {
        return invalid("body missing");
    }

    match tokio::task::spawn_blocking(move || upload.store.replace(&id, revision, &hash, &body))
        .await
    {
        Ok(Ok(stored)) => Json(stored.as_ref()).into_response(),
        Ok(Err(ProfileError::RevisionConflict)) => conflict(),
        Ok(Err(ProfileError::BadHashOrSize)) => {
            invalid("profile content hash mismatch or size limit")
        }
        Ok(Err(ProfileError::RetentionExhausted)) => invalid("profile retention exhausted"),
        Ok(Err(_)) => invalid("invalid service profile"),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub fn json_revision(
    headers: &HeaderMap,
    parse_revision: impl FnOnce(&str) -> Option<i64>,
) -> Result<i64, StatusCode> {
    require_json(headers)?;
    headers
        .get(header::IF_MATCH)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_revision)
        .ok_or(StatusCode::BAD_REQUEST)
}

pub fn require_json(headers: &HeaderMap) -> Result<(), StatusCode> {
    let media = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next());
    if !media.is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json")) {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    Ok(())
}

pub async fn document(request: Request, limit: usize) -> Result<Bytes, StatusCode> {
    match to_bytes(request.into_body(), limit).await {
        Ok(body) => Ok(body),
        Err(error)
            if error
                .source()
                .is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>()) =>
        {
            Err(StatusCode::PAYLOAD_TOO_LARGE)
        }
        Err(_) => Err(StatusCode::BAD_REQUEST),
    }
}

pub fn conflict() -> Response {
    (
        StatusCode::CONFLICT,
        Json(Conflict {
            error: "ONE_SHOT_CONFLICT",
        }),
    )
        .into_response()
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

pub fn invalid(message: &'static str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(Invalid {
            error: "INVALID_ONE_SHOT_INPUT",
            message,
        }),
    )
        .into_response()
}

#[test]
fn json_revision_preserves_the_host_parser_and_requires_json() {
    use axum::http::HeaderValue;

    let mut headers = HeaderMap::new();
    headers.insert(header::IF_MATCH, HeaderValue::from_static("0x2"));
    let parse = |value: &str| (value == "0x2").then_some(2);
    assert_eq!(
        json_revision(&headers, parse),
        Err(StatusCode::UNSUPPORTED_MEDIA_TYPE)
    );
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("Application/JSON; charset=utf-8"),
    );
    assert_eq!(json_revision(&headers, parse), Ok(2));
    headers.insert(header::IF_MATCH, HeaderValue::from_static("invalid"));
    assert_eq!(json_revision(&headers, parse), Err(StatusCode::BAD_REQUEST));
}
