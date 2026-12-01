use crate::invocation::{
    AdmissionError, IngressInvocation, TerminalAnswer, TerminalState, caller_timeout_ms,
    filtered_caller_headers, has_idempotency_key, header_name, header_value,
    parse_dispatch_attempt, trace_id, upstream_body, validate_input, waiter_timeout_response,
};
use crate::registry::RegistryError;
use crate::resolve::{capability_refusal, resolve, validate_spec};
use crate::state::AppState;
use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::{
    HeaderMap, HeaderValue, StatusCode, header::CONTENT_LENGTH, header::CONTENT_TYPE,
};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Router, routing::post};
use http_body_util::BodyExt;
use nanofaas_protocol::{
    ApiError, CapabilityUnavailable, ErrorInfo, FunctionResponse, FunctionSpec,
    InvocationQuotaError, OutputValue, ValidationError,
};
use serde_json::Value;
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::oneshot;

pub fn router(state: AppState) -> Router {
    let body_limit = state.config().max_registration_body_bytes;
    let router = Router::new()
        .route(
            "/v1/functions",
            get(list_functions)
                .post(register)
                .layer(DefaultBodyLimit::max(body_limit)),
        )
        .route(
            "/v1/functions/{name}",
            get(get_function)
                .delete(delete_function)
                .post(function_post),
        )
        .route("/v1/executions/{execution_id}", get(get_execution))
        .route(
            "/v1/internal/executions/{execution_id}",
            post(complete_execution),
        )
        .route("/openapi.yaml", get(crate::openapi::serve));
    #[cfg(feature = "build-metadata")]
    let router = router.route(
        "/modules/build-metadata",
        get(crate::build_metadata::describe),
    );
    router.with_state(state)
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

    let resolved = match resolve(spec, state.config().max_lifetime_ms) {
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

/// `POST /v1/functions/{name}:invoke` and `:enqueue` share the same path
/// segment as the management routes; the action suffix selects the handler.
async fn function_post(
    State(state): State<AppState>,
    Path(name): Path<String>,
    request: Request,
) -> Response {
    if let Some(function_name) = name.strip_suffix(":invoke") {
        return invoke(state, function_name.to_string(), request).await;
    }
    if let Some(function_name) = name.strip_suffix(":enqueue") {
        return enqueue(state, function_name.to_string(), request).await;
    }
    StatusCode::METHOD_NOT_ALLOWED.into_response()
}

async fn invoke(state: AppState, name: String, request: Request) -> Response {
    let headers = request.headers().clone();
    let config = state.config();
    let body = match read_limited_body(
        request,
        config.ingress_body_bytes,
        config.ingress_drain_bytes,
    )
    .await
    {
        Ok(body) => body,
        Err(BodyReadError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(BodyReadError::Malformed) => return bad_request(),
    };
    if !supported_json_content_type(&headers) {
        return unsupported_media_type();
    }
    let ingress: IngressInvocation<'_> = match serde_json::from_slice(&body) {
        Ok(ingress) => ingress,
        Err(_) => return bad_request(),
    };
    let Some(input) = ingress.input else {
        return input_required();
    };
    if input.get().trim() == "null" {
        return input_required();
    }
    let (metadata, _) = match ingress.string_maps() {
        Ok(maps) => maps,
        Err(_) => return bad_request(),
    };
    let timeout_override = match caller_timeout_ms(&headers) {
        Ok(value) => value,
        Err(message) => {
            return validation_error(vec![format!("timeoutMs: {message}")]);
        }
    };

    let Some((dispatch, generation)) = state.get_dispatch_with_generation(&name) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if has_idempotency_key(&headers) {
        return capability_unavailable("idempotency");
    }

    let input_bytes = match validate_input(input, config) {
        Ok(bytes) => bytes,
        Err(reason) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "BAD_REQUEST",
                &format!("Invocation input rejected: {reason}"),
            );
        }
    };
    let upstream_body = match upstream_body(input, metadata, filtered_caller_headers(&headers)) {
        Ok(body) => body,
        Err(_) => return bad_request(),
    };
    // The forwarded body owns its copy of the input lexeme. Release the parsed
    // ingress view and the original request buffer before the caller wait so
    // both are not retained while a detached execution is still running.
    drop(ingress);
    drop(body);

    let caller_timeout = timeout_override.unwrap_or(dispatch.timeout_ms.max(1) as u64);
    let execution_id = state.invocation().next_execution_id();
    let ownership = match state
        .invocation()
        .admit_execution(&name, generation, input_bytes)
    {
        Ok(ownership) => ownership,
        Err(error) => return admission_response(error),
    };
    let waiter_guard = match state.invocation().reserve_waiter(&name) {
        Ok(guard) => guard,
        Err(error) => {
            drop(ownership);
            return admission_response(error);
        }
    };

    let (sender, mut receiver) = oneshot::channel();
    let context = crate::invocation::ExecutionContext {
        execution_id: execution_id.clone(),
        dispatch,
        generation,
        body: upstream_body.into(),
        trace_id: trace_id(&headers),
        started_at: SystemTime::now(),
    };
    drop(headers);
    if let Err(error) = state
        .invocation()
        .spawn_execution(context, ownership, sender)
    {
        drop(waiter_guard);
        return admission_response(error);
    }

    let waited = tokio::time::timeout(Duration::from_millis(caller_timeout), &mut receiver).await;
    drop(waiter_guard);
    match waited {
        Ok(Ok(answer)) => invoke_response(&execution_id, &answer),
        Ok(Err(_)) => api_error(
            StatusCode::BAD_GATEWAY,
            "EXTERNAL_ERROR",
            "Execution failed before publishing a result",
        ),
        Err(_) => waiter_timeout(&execution_id),
    }
}

async fn enqueue(state: AppState, name: String, request: Request) -> Response {
    let headers = request.headers().clone();
    let config = state.config();
    let body = match read_limited_body(
        request,
        config.ingress_body_bytes,
        config.ingress_drain_bytes,
    )
    .await
    {
        Ok(body) => body,
        Err(BodyReadError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(BodyReadError::Malformed) => return bad_request(),
    };
    if !supported_json_content_type(&headers) {
        return unsupported_media_type();
    }
    let ingress: IngressInvocation<'_> = match serde_json::from_slice(&body) {
        Ok(ingress) => ingress,
        Err(_) => return bad_request(),
    };
    if ingress.input.is_none() {
        return input_required();
    }
    if ingress.string_maps().is_err() {
        return bad_request();
    }
    if state.get_function(&name).is_none() {
        return StatusCode::NOT_FOUND.into_response();
    }
    // No async-queue module is loaded in the core M1 build: the Java core answers
    // 501 with an empty body.
    StatusCode::NOT_IMPLEMENTED.into_response()
}

async fn get_execution(
    State(state): State<AppState>,
    Path(execution_id): Path<String>,
) -> Response {
    match state.invocation().status(&execution_id) {
        Some(status) => (StatusCode::OK, Json(status)).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// The Java callback route binds `@RequestBody @Valid InvocationResult`. The
/// output is kept as its raw JSON lexeme so large numbers reach the caller
/// without a floating-point round trip. Unknown fields are refused, matching
/// `spring.jackson.deserialization.fail-on-unknown-properties: true`.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct CallbackBody<'a> {
    #[serde(default)]
    success: bool,
    #[serde(borrow)]
    output: Option<&'a RawValue>,
    error: Option<CallbackError>,
    status_code: Option<i32>,
    headers: Option<BTreeMap<String, Value>>,
    encoding: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CallbackError {
    code: Option<String>,
    message: Option<String>,
}

/// Builds the logical answer from the bound `InvocationResult`.
///
/// Java's compact constructor gives a failure without error details the
/// `UNSPECIFIED_ERROR` code; the same normalization happens here before the
/// answer can be selected. Callback header keys are lowercased for the D10
/// envelope delta; values are unchanged. `Content-Type` is retained in the
/// envelope but never becomes this hop's header (see `invoke_response`).
fn callback_answer(callback: CallbackBody<'_>) -> Result<TerminalAnswer, ()> {
    let output = match callback.output {
        Some(raw) => Some(OutputValue::Raw(Arc::from(
            RawValue::from_string(raw.get().to_string()).map_err(|_| ())?,
        ))),
        None => None,
    };
    let headers = match callback.headers {
        Some(headers) => {
            let mut converted = BTreeMap::new();
            for (name, value) in headers {
                let Some(value) = value.as_str() else {
                    return Err(());
                };
                converted.insert(name.to_ascii_lowercase(), value.to_string());
            }
            Some(converted)
        }
        None => None,
    };
    if callback.success {
        Ok(TerminalAnswer {
            state: TerminalState::Success,
            output,
            error: None,
            status_code: callback.status_code,
            headers,
            encoding: callback.encoding,
            cold_start: false,
            init_duration_ms: None,
            // `ExecutionCompletionHandler` wraps callback results as
            // `DispatchResult.warm`: callback response headers are not the
            // transport's Retry-After hint.
            retry_hint: None,
        })
    } else {
        let error = match callback.error {
            // ErrorInfo is an unconstrained Java record: null code/message are
            // preserved, not replaced with empty strings.
            Some(error) => ErrorInfo {
                code: error.code,
                message: error.message,
            },
            None => ErrorInfo {
                code: Some("UNSPECIFIED_ERROR".to_string()),
                message: Some("The function reported a failure without error details".to_string()),
            },
        };
        Ok(TerminalAnswer {
            state: TerminalState::Error,
            output: None,
            error: Some(error),
            status_code: callback.status_code,
            headers,
            encoding: None,
            cold_start: false,
            init_duration_ms: None,
            retry_hint: None,
        })
    }
}

/// `POST /v1/internal/executions/{executionId}:complete`.
///
/// The route always answers 204 for a valid request, including an unknown,
/// stale or duplicate execution id. A positive `X-Dispatch-Attempt` fences the
/// completion against the current attempt; absent, invalid or non-positive
/// values use Java's unspecified legacy path. Selecting the outcome archives
/// the compact keyless result and wakes the caller, while the physical
/// transport keeps its ownership until it drains.
async fn complete_execution(
    State(state): State<AppState>,
    Path(execution_id): Path<String>,
    request: Request,
) -> Response {
    let Some(execution_id) = execution_id.strip_suffix(":complete") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let headers = request.headers().clone();
    let config = state.config();
    let body = match read_limited_body(
        request,
        config.max_registration_body_bytes,
        config.max_registration_body_bytes,
    )
    .await
    {
        Ok(body) => body,
        Err(BodyReadError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(BodyReadError::Malformed) => return bad_request(),
    };
    if !supported_json_content_type(&headers) {
        return unsupported_media_type();
    }
    let callback: CallbackBody<'_> = match serde_json::from_slice(&body) {
        Ok(callback) => callback,
        Err(_) => return bad_request(),
    };
    let answer = match callback_answer(callback) {
        Ok(answer) => answer,
        Err(()) => return bad_request(),
    };
    if execution_id.trim().is_empty() {
        // Java `@NotBlank` on the path variable maps to a 400 validation body.
        return validation_error(vec!["executionId: Execution ID is required".to_string()]);
    }
    let attempt = parse_dispatch_attempt(
        headers
            .get("x-dispatch-attempt")
            .and_then(|value| value.to_str().ok()),
    );
    let waiter = state
        .invocation()
        .complete_callback(execution_id, attempt, &answer);
    // Notify outside the invocation lock. The physical transport, if any, is
    // still owned by its task and releases capacity only when it drains.
    if let Some(waiter) = waiter {
        let _ = waiter.send(answer);
    }
    StatusCode::NO_CONTENT.into_response()
}

fn invoke_response(execution_id: &str, answer: &TerminalAnswer) -> Response {
    let payload = answer.invocation_response(execution_id);
    let mut response = Json(payload).into_response();
    *response.status_mut() =
        StatusCode::from_u16(answer.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if let (Some(name), Some(value)) = (header_name("x-execution-id"), header_value(execution_id)) {
        response.headers_mut().insert(name, value);
    }
    if answer.function_decided() {
        if let Some(name) = header_name("x-nanofaas-function-status") {
            response
                .headers_mut()
                .insert(name, HeaderValue::from_static("true"));
        }
        if let Some(encoding) = &answer.encoding
            && !encoding.trim().is_empty()
            && let (Some(name), Some(value)) =
                (header_name("x-nanofaas-encoding"), header_value(encoding))
        {
            response.headers_mut().insert(name, value);
        }
    }
    if let Some(headers) = &answer.headers {
        for (name, value) in headers {
            // The envelope's Content-Type describes the handler payload, not
            // this hop's body, which is the invocation envelope itself.
            if name.eq_ignore_ascii_case("content-type") {
                continue;
            }
            if let (Some(name), Some(value)) = (header_name(name), header_value(value)) {
                response.headers_mut().insert(name, value);
            }
        }
    }
    response
}

fn waiter_timeout(execution_id: &str) -> Response {
    let mut response = Json(waiter_timeout_response(execution_id)).into_response();
    *response.status_mut() = StatusCode::REQUEST_TIMEOUT;
    if let (Some(name), Some(value)) = (header_name("x-execution-id"), header_value(execution_id)) {
        response.headers_mut().insert(name, value);
    }
    response
}

fn admission_response(error: AdmissionError) -> Response {
    match error {
        AdmissionError::Execution | AdmissionError::Input | AdmissionError::Waiter => {
            let resource = error.quota_resource().unwrap_or("execution").to_string();
            let mut response = Json(InvocationQuotaError {
                error: "INVOCATION_QUOTA_EXCEEDED".to_string(),
                message: format!("Invocation {resource} quota exhausted"),
                resource,
            })
            .into_response();
            *response.status_mut() = StatusCode::TOO_MANY_REQUESTS;
            if let Some(name) = header_name("retry-after") {
                response
                    .headers_mut()
                    .insert(name, HeaderValue::from_static("1"));
            }
            response
        }
        AdmissionError::Saturated => StatusCode::TOO_MANY_REQUESTS.into_response(),
        AdmissionError::Closed => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyReadError {
    TooLarge,
    Malformed,
}

/// Reads an invocation body under the ingress byte limit. An oversized body is
/// drained (bounded by `drain_limit`) so a chunked HTTP/1.1 connection remains
/// reusable; past that ceiling the read stops and the connection is closed.
async fn read_limited_body(
    request: Request,
    limit: usize,
    drain_limit: usize,
) -> Result<Vec<u8>, BodyReadError> {
    let declared = request
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if declared.is_some_and(|length| length > limit as u64) {
        return Err(BodyReadError::TooLarge);
    }
    let mut body = request.into_body();
    let mut collected = Vec::new();
    let mut total = 0usize;
    let mut oversized = false;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| BodyReadError::Malformed)?;
        if let Some(chunk) = frame.data_ref() {
            total = total.saturating_add(chunk.len());
            if !oversized {
                if total > limit {
                    oversized = true;
                    collected.clear();
                } else {
                    collected.extend_from_slice(chunk);
                }
            }
            if total > drain_limit {
                return Err(BodyReadError::TooLarge);
            }
        }
    }
    if oversized {
        Err(BodyReadError::TooLarge)
    } else {
        Ok(collected)
    }
}

fn supported_json_content_type(headers: &HeaderMap) -> bool {
    let Some(content_type) = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let media_type = content_type
        .split(';')
        .next()
        .unwrap_or(content_type)
        .trim()
        .to_ascii_lowercase();
    let Some((kind, subtype)) = media_type.split_once('/') else {
        return false;
    };
    kind == "application" && (subtype == "json" || subtype.ends_with("+json"))
}

fn input_required() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(ValidationError {
            error: "VALIDATION_ERROR".to_string(),
            message: "Request validation failed".to_string(),
            details: vec!["input: Input payload is required".to_string()],
        }),
    )
        .into_response()
}

fn validation_error(details: Vec<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(ValidationError {
            error: "VALIDATION_ERROR".to_string(),
            message: "Request validation failed".to_string(),
            details,
        }),
    )
        .into_response()
}

fn bad_request() -> Response {
    api_error(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Invalid request")
}

fn unsupported_media_type() -> Response {
    api_error(
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "UNSUPPORTED_MEDIA_TYPE",
        "Content-Type must be application/json or application/*+json",
    )
}

fn capability_unavailable(capability: &str) -> Response {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(CapabilityUnavailable {
            error: "PORTING_CAPABILITY_UNAVAILABLE".to_string(),
            message: "Capability unavailable in experimental M1".to_string(),
            capability: capability.to_string(),
        }),
    )
        .into_response()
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
