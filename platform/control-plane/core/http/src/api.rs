use crate::body_buffer::append_within_limit;
use crate::catalog_coordinator::MutationError;
use crate::config::LogLevel;
use crate::delivery_body_cache::{DeliveryBodyKey, DeliveryViewKey};
#[cfg(any(test, feature = "k8s-deployment-provider"))]
use crate::deployment_result::ImageValidationError;
use crate::http_server::{RouteTemplate, tag_route};
use crate::invocation::{
    AdmissionError, DispatchInput, ExecutionStatusSnapshot, IngressInvocation, KeyedLookup,
    TerminalAnswer, TerminalState, TimeoutHeaderError, archived_status_code, caller_timeout_ms,
    filtered_caller_headers, header_name, header_value, parse_dispatch_attempt,
    spring_string_header, trace_id, upstream_body, validate_input, waiter_timeout_response,
};
use crate::java_text::{java_is_blank, java_is_whitespace};
use crate::log_event::{LogEvent, single_line};
use crate::registry::{
    DispatchLookup, DispatchSpec, FunctionUpdateRequest, RegistryError, removal_pending_message,
};
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use crate::replica_reads::ReadPath;
use crate::resolve::{resolve, validate_spec};
use crate::state::AppState;
use axum::Json;
use axum::body::Body;
use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::Uri;
use axum::http::{
    HeaderMap, HeaderValue, Method, StatusCode,
    header::{ALLOW, CONTENT_LENGTH, CONTENT_TYPE, HOST},
    uri::{Authority, PathAndQuery},
};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Router, routing::post};
use http_body_util::BodyExt;
use nanofaas_protocol::{
    ApiError, ErrorInfo, ExecutionMode, FunctionSpec, InvocationQuotaError, OutputValue,
    ValidationError,
};
use serde::Serialize;
use serde_json::Value;
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::oneshot;
use tower::ServiceExt;

const FUNCTION_SERVICE_LOGGER: &str =
    "it.unimib.datai.nanofaas.controlplane.registry.FunctionService";

/// The global JSON codec limit. Java `InvocationCapacityConfiguration` applies
/// the canonical ingress limit to every JSON reader, not only to invocation
/// bodies. The canonical startup layer maps the ingress limit onto the existing
/// Rust-only `max_registration_body_bytes` override, so a programmatic `Config`
/// keeps its historical registration bound while a canonical startup applies
/// the ingress limit to registration, PATCH and callback bodies too.
fn json_body_limit(config: &crate::config::Config) -> usize {
    config.max_registration_body_bytes
}

/// Match Java's disabled admin gate without starting membership or parsing request bodies.
#[cfg(feature = "p2p-discovery")]
pub(crate) fn disabled_admin_routes() -> axum::Router {
    axum::Router::new().nest_service(
        nanofaas_core_api::api::http::P2P_PREFIX,
        axum::routing::any(|| async { StatusCode::NOT_FOUND }),
    )
}

/// `api::router` tags its own routes; routers merged beside it need this.
pub(crate) fn tagged(router: Router) -> Router {
    router.layer(axum::middleware::from_fn(tag_route))
}

pub(crate) fn application_router(
    state: AppState,
    #[cfg(feature = "p2p-membership-preview")] p2p: Option<Router>,
    #[cfg(offload_one_shot)] offload: Option<Router>,
) -> Router {
    let application = router(state);
    #[cfg(feature = "p2p-membership-preview")]
    let application = match p2p {
        Some(admin) => application.merge(tagged(admin)),
        #[cfg(feature = "p2p-discovery")]
        None => application.merge(tagged(disabled_admin_routes())),
        #[cfg(not(feature = "p2p-discovery"))]
        None => application,
    };
    #[cfg(offload_one_shot)]
    let application = match offload {
        Some(admin) => application.merge(tagged(admin)),
        None => application,
    };
    application.method_not_allowed_fallback(router_method_not_allowed)
}

pub fn router(state: AppState) -> Router {
    let body_limit = json_body_limit(state.config());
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
                .patch(update_function)
                .post(function_post)
                .layer(DefaultBodyLimit::max(body_limit)),
        )
        .route("/v1/executions/{executionId}", get(get_execution))
        .route(
            "/v1/internal/executions/{executionId}",
            post(complete_execution),
        )
        .route("/openapi.yaml", get(crate::openapi::serve))
        .merge(crate::metric_rows::routes(Arc::clone(
            state.metric_history(),
        )));
    #[cfg(feature = "build-metadata")]
    let router = router.route(
        "/modules/build-metadata",
        get(crate::build_metadata::describe),
    );
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    let router = if state.has_managed_provider() {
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
    } else {
        router
    };
    #[cfg(feature = "runtime-config")]
    let router = if let Some(admin) = state.runtime_config() {
        router.merge(crate::runtime_config::routes(Arc::clone(admin), body_limit))
    } else {
        router
    };
    #[cfg(feature = "forecasting")]
    let router = if let Some(oracle_routes) = state.forecast_oracle_routes() {
        router.merge(oracle_routes)
    } else {
        router
    };
    #[cfg(offload_profiles)]
    let profiles_enabled = cfg!(feature = "offload-profile-api") && !cfg!(feature = "offload");
    #[cfg(offload_one_shot)]
    let profiles_enabled = profiles_enabled || state.config().offload_one_shot.enabled;
    #[cfg(offload_profiles)]
    let router = if profiles_enabled {
        router.merge(crate::offload_profile_http::routes(Arc::clone(
            state.offload_profiles(),
        )))
    } else {
        router
    };
    let router = router
        .fallback(router_not_found)
        .method_not_allowed_fallback(router_method_not_allowed)
        .layer(axum::middleware::from_fn(tag_route))
        .with_state(state);
    // Spring's `PathContainer` strips literal matrix parameters from every raw
    // path segment before percent-decoding and pattern matching. Axum routes on
    // the raw path, so normalize the URI before the inner router sees it. This
    // outer fallback preserves the public `Router` return type and lets Axum
    // perform its standard percent decoding and extraction.
    Router::new().fallback_service(router.map_request(normalize_matrix_parameters))
}

/// The request target before stripping matrix parameters for route matching.
#[derive(Clone)]
struct RawRoutingUri(Uri);

async fn router_not_found(request: Request) -> Response {
    let uri = request
        .extensions()
        .get::<RawRoutingUri>()
        .map_or_else(|| request.uri(), |original| &original.0);
    let path = static_resource_path(uri.path());
    let target = uri
        .path_and_query()
        .map_or_else(|| uri.path(), PathAndQuery::as_str);
    let host = uri.authority().cloned().or_else(|| {
        request
            .headers()
            .get(HOST)?
            .to_str()
            .ok()?
            .parse::<Authority>()
            .ok()
    });
    let url = host.map_or_else(
        || target.to_owned(),
        |host| format!("{}://{host}{target}", uri.scheme_str().unwrap_or("http")),
    );
    api_error(
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
        &format!("No static resource {path} for request '{url}'."),
    )
}

fn static_resource_path(path: &str) -> Cow<'_, str> {
    let path = path.trim_start_matches('/');
    if !path.contains("//") && !path.contains('\\') {
        return Cow::Borrowed(path);
    }
    let mut resource = String::with_capacity(path.len());
    for character in path.chars() {
        if matches!(character, '/' | '\\') {
            if !resource.is_empty() && !resource.ends_with('/') {
                resource.push('/');
            }
        } else {
            resource.push(character);
        }
    }
    Cow::Owned(resource)
}

pub(crate) async fn router_method_not_allowed(method: Method) -> Response {
    method_not_allowed(&method)
}

fn method_not_allowed(method: &Method) -> Response {
    api_error(
        StatusCode::METHOD_NOT_ALLOWED,
        "METHOD_NOT_ALLOWED",
        &format!("Request method '{method}' is not supported."),
    )
}

/// Spring's `PathContainer` splits each raw path segment at its first literal
/// `;` and discards the matrix parameters before percent-decoding. This keeps
/// `%3B` inside the segment value: `foo%3Bbar:invoke` retains `foo;bar` as the
/// captured name, while `foo:invoke;v=1` becomes `foo:invoke`. The path is only
/// rebuilt when a literal semicolon exists, so ordinary requests borrow the
/// original string.
fn strip_matrix_parameters(raw_path: &str) -> Cow<'_, str> {
    if !raw_path.contains(';') {
        return Cow::Borrowed(raw_path);
    }
    let mut normalized = String::with_capacity(raw_path.len());
    for (index, segment) in raw_path.split('/').enumerate() {
        if index > 0 {
            normalized.push('/');
        }
        match segment.split_once(';') {
            Some((value, _)) => normalized.push_str(value),
            None => normalized.push_str(segment),
        }
    }
    Cow::Owned(normalized)
}

/// Rewrites a request URI so the inner Axum router matches Spring's
/// matrix-parameter semantics. Only the raw path is normalized; the query is
/// appended unchanged. A URI that cannot be rebuilt is left untouched rather
/// than panicking on untrusted input.
fn normalize_matrix_parameters(request: Request) -> Request {
    let Some(path_and_query) = request.uri().path_and_query() else {
        return request;
    };
    let raw_path = path_and_query.path();
    if !raw_path.contains(';') {
        return request;
    }
    let normalized_path = strip_matrix_parameters(raw_path);
    let mut rebuilt = String::with_capacity(
        normalized_path.len() + path_and_query.query().map_or(0, |query| query.len() + 1),
    );
    rebuilt.push_str(&normalized_path);
    if let Some(query) = path_and_query.query() {
        rebuilt.push('?');
        rebuilt.push_str(query);
    }
    let Ok(new_path_and_query) = PathAndQuery::from_maybe_shared(rebuilt) else {
        // The normalized path is a prefix of an already-valid raw path, so a
        // parse failure is unexpected; leave the request unchanged.
        return request;
    };
    let mut parts = request.uri().clone().into_parts();
    parts.path_and_query = Some(new_path_and_query);
    let Ok(uri) = Uri::from_parts(parts) else {
        return request;
    };
    let (mut parts, body) = request.into_parts();
    parts.extensions.insert(RawRoutingUri(parts.uri.clone()));
    parts.uri = uri;
    Request::from_parts(parts, body)
}

async fn register(
    State(state): State<AppState>,
    payload: Result<Json<FunctionSpec>, JsonRejection>,
) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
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

    let resolved = match resolve(
        spec,
        state.config().function_defaults,
        state.config().max_lifetime,
    ) {
        Ok(resolved) => resolved,
        Err(error) => {
            return api_error(StatusCode::BAD_REQUEST, "BAD_REQUEST", &error.message);
        }
    };

    if resolved.execution_mode == ExecutionMode::Deployment && !state.has_managed_provider() {
        return mutation_error_response(MutationError::ProviderUnavailable {
            function: resolved.name,
        });
    }

    match state.register_function(resolved).await {
        Ok(response) => {
            state.warn_of_hidden_hpa_metrics(&response.name, response.scaling_config.as_ref());
            (StatusCode::CREATED, Json(response)).into_response()
        }
        Err(error) => mutation_error_response(error),
    }
}

async fn list_functions(State(state): State<AppState>) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    Json(state.list_functions()).into_response()
}

async fn get_function(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    match state.get_function_status(&name) {
        Some((response, pending)) => (
            [(
                "X-Nanofaas-Update-Pending",
                if pending { "true" } else { "false" },
            )],
            Json(response),
        )
            .into_response(),
        None => not_found(),
    }
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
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

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[derive(serde::Deserialize)]
struct ReplicaRequest {
    replicas: Option<i32>,
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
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

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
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

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ResourcesRequest {
    limits: Option<nanofaas_protocol::ResourceQuantity>,
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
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

async fn delete_function(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    match state.remove_function(&name).await {
        Ok(Some(_)) => StatusCode::NO_CONTENT.into_response(),
        Ok(None) => not_found(),
        Err(error) => mutation_error_response(error),
    }
}

/// `PATCH /v1/functions/{name}`: the Java `FunctionUpdateRequest` contract.
///
/// Unknown or immutable fields are rejected by deserialization. Bean
/// Validation bounds run before any mutation; a null field preserves the
/// current value and `concurrencyControl` replaces the whole block.
async fn update_function(
    State(state): State<AppState>,
    Path(name): Path<String>,
    payload: Result<Json<FunctionUpdateRequest>, JsonRejection>,
) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    let Json(request) = match payload {
        Ok(payload) => payload,
        Err(rejection) => return rejection_response(rejection),
    };
    let details = request.validation_details();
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
    match state.update_function(&name, request).await {
        Ok(update) => {
            let response = update.response;
            let logging = &state.config().logging;
            if update.changed && logging.level <= LogLevel::Info {
                let message = format!(
                    "Updated function {} (concurrency={}, timeoutMs={}, maxRetries={})",
                    single_line(&name),
                    response.concurrency,
                    response.timeout_ms,
                    response.max_retries,
                );
                LogEvent::new(LogLevel::Info, FUNCTION_SERVICE_LOGGER, &message).emit(logging);
            }
            if update.changed {
                state.warn_of_hidden_hpa_metrics(&response.name, response.scaling_config.as_ref());
            }
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(error) => mutation_error_response(error),
    }
}

/// `POST /v1/functions/{name}:invoke` and `:enqueue` share the same path
/// segment as the management routes; the action suffix selects the handler.
///
/// The ingress/rate gate runs here, outside the controller logic: the source's
/// `IngressBodyLimitWebFilter` has the highest precedence, and the rate filter
/// runs before catalog lookup and JSON parsing. Other methods and the
/// registration/list/get/delete/callback/management routes never reach it.
///
/// The pinned Spring matcher uses a mixed capture-plus-literal segment
/// (`{name}:invoke`) whose regex capture is `(.*)`, so an empty captured name
/// matches (`/v1/functions/:invoke`). The matrix-parameter normalization above
/// removes literal `;...` suffixes per raw segment before this handler runs;
/// encoded `%3B` stays part of the decoded name.
async fn function_post(
    State(state): State<AppState>,
    Path(name): Path<String>,
    request: Request,
) -> Response {
    let (function_name, invoke_request) = if let Some(function_name) = name.strip_suffix(":invoke")
    {
        (function_name, true)
    } else if let Some(function_name) = name.strip_suffix(":enqueue") {
        (function_name, false)
    } else {
        let mut response = method_not_allowed(&Method::POST);
        response
            .headers_mut()
            .insert(ALLOW, HeaderValue::from_static("GET, HEAD, PATCH, DELETE"));
        return response;
    };
    let request = match ingress_and_rate_gate(&state, request).await {
        Ok(request) => request,
        Err(mut response) => {
            // Java's filters refuse before a route is matched.
            response
                .extensions_mut()
                .insert(RouteTemplate::Named("UNKNOWN"));
            return *response;
        }
    };
    let (mut response, template) = if invoke_request {
        let response = invoke(state, function_name.to_string(), request).await;
        (response, "/v1/functions/{name}:invoke")
    } else {
        let response = enqueue(state, function_name.to_string(), request).await;
        (response, "/v1/functions/{name}:enqueue")
    };
    response
        .extensions_mut()
        .insert(RouteTemplate::Named(template));
    response
}

/// Applies the outer ingress/rate filters before body parsing or controller
/// lookup.
///
/// Ordering follows the pinned Java filters:
/// 1. `IngressBodyLimitWebFilter` (`HIGHEST_PRECEDENCE`) refuses a declared
///    oversized body with an empty 413 before the rate filter decides.
/// 2. `RateLimitWebFilter` makes one GLOBAL admission decision. An admitted
///    request proceeds even if its JSON or function is invalid: the decision is
///    already consumed.
/// 3. A refused request is drained under the ingress bound without collecting
///    or parsing its payload. A streamed body that crosses the bound while
///    draining is the outer filter's empty 413, not a 429. A transport error
///    follows the existing explicit 400 path; it never panics.
async fn ingress_and_rate_gate(
    state: &AppState,
    request: Request,
) -> Result<Request, Box<Response>> {
    let config = state.config();
    if let Some(length) = declared_content_length(&request)
        && length > config.ingress_body_bytes as u64
    {
        drain_declared_oversize(request, length, config.ingress_drain_bytes).await;
        return Err(Box::new(StatusCode::PAYLOAD_TOO_LARGE.into_response()));
    }

    // Read the effective limit once for this decision; `allow` reads the clock
    // once. Neither is re-read on contention.
    if state.allow_invocation_rate() {
        return Ok(request);
    }

    match drain_limited_body(request, config.ingress_body_bytes).await {
        Ok(()) => Err(Box::new(rate_limited())),
        Err(BodyReadError::TooLarge) => {
            Err(Box::new(StatusCode::PAYLOAD_TOO_LARGE.into_response()))
        }
        Err(BodyReadError::Malformed) => Err(Box::new(bad_request())),
    }
}

/// Empty 429 with `Retry-After: 1`, matching the Java rate filter.
fn rate_limited() -> Response {
    let mut response = StatusCode::TOO_MANY_REQUESTS.into_response();
    if let Some(name) = header_name("retry-after") {
        response
            .headers_mut()
            .insert(name, HeaderValue::from_static("1"));
    }
    response
}

async fn invoke(state: AppState, name: String, request: Request) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    let config = state.config();
    let (headers, body) = match read_limited_body(
        request,
        config.ingress_body_bytes,
        config.ingress_drain_bytes,
    )
    .await
    {
        Ok(request) => request,
        Err(BodyReadError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(BodyReadError::Malformed) => return bad_request(),
    };
    // The request may have started before a post-rename commit failure while it
    // was reading its body. Re-check the fail-closed gate before parsing or
    // admitting anything.
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    if !supported_json_content_type(&headers) {
        return unsupported_media_type();
    }
    // Spring resolves the raw `@RequestBody byte[]` before method validation:
    // an empty body is the framework's missing-body error, preserved below as
    // the existing BAD_REQUEST path. For a nonempty body, typed header
    // conversion and the `@Validated` constraints run before the controller's
    // manual JSON parse. A failed `X-Timeout-Ms` conversion is an
    // argument-resolution error and wins over constraints and JSON parsing.
    let mut timeout_override = None;
    if !body.is_empty() {
        let mut details = Vec::new();
        match caller_timeout_ms(&headers) {
            Ok(value) => timeout_override = value,
            Err(TimeoutHeaderError::Conversion) => {
                return api_error(StatusCode::BAD_REQUEST, "BAD_REQUEST", "Type mismatch.");
            }
            Err(error) => {
                let message = match error {
                    TimeoutHeaderError::BelowMinimum => "X-Timeout-Ms must be at least 1",
                    TimeoutHeaderError::AboveMaximum => "X-Timeout-Ms must be at most 300000",
                    TimeoutHeaderError::Conversion => unreachable!("handled above"),
                };
                details.push(format!("timeoutMs: {message}"));
            }
        }
        if java_is_blank(&name) {
            details.push("name: Function name is required".to_string());
        }
        // The source collects constraint violations in a Set; no ordering is
        // claimed for the combined details.
        if !details.is_empty() {
            return validation_error(details);
        }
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
    #[allow(
        unused_variables,
        reason = "Core-only invocations validate metadata without routing"
    )]
    let hop = match nanofaas_core_api::forwarding::InboundHop::parse(&headers) {
        Ok(hop) => hop,
        Err(()) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ONE_SHOT_METADATA",
                "Invalid one-shot metadata",
            );
        }
    };
    let (metadata, _) = match ingress.string_maps() {
        Ok(maps) => maps,
        Err(_) => return bad_request(),
    };

    let (dispatch, generation) = match state.dispatch_lookup(&name) {
        DispatchLookup::Available(dispatch, generation) => (dispatch, generation),
        DispatchLookup::Unavailable { name, reason } => {
            return function_application_pending(&name, &reason);
        }
        DispatchLookup::RemovalPending {
            name,
            remaining_resources,
        } => return function_removal_pending(&name, &remaining_resources),
        DispatchLookup::Missing => return StatusCode::NOT_FOUND.into_response(),
    };

    #[cfg(feature = "forecasting")]
    if matches!(hop, nanofaas_core_api::forwarding::InboundHop::Original) {
        state.record_forecast_arrival(&name, generation);
    }

    // Java `isBlank`: an absent or blank header follows the unkeyed path. The
    // nonblank contents are the key, byte for byte (D11 pair identity).
    let idempotency_key = idempotency_key(&headers);

    if let Some(key) = idempotency_key {
        let caller_timeout = timeout_override.unwrap_or(dispatch.timeout_ms.max(1) as u64);
        // Java's replayOf counts a Live/Settled/Gone lookup before the
        // coordinator reserves a waiter. The native lookup can loop when a
        // subscription loses a race, so this request-local flag counts only the
        // first replay observation.
        let mut replay_counted = false;
        loop {
            let lookup = resolve_keyed_lookup(&state, &name, &key, dispatch.timeout_ms).await;
            match lookup {
                KeyedLookup::Busy => return key_in_use(),
                KeyedLookup::Closed => return service_unavailable(),
                KeyedLookup::BudgetExhausted => {
                    drop(ingress);
                    drop(body);
                    drop(headers);
                    drop(metadata);
                    return StatusCode::TOO_MANY_REQUESTS.into_response();
                }
                KeyedLookup::Settled {
                    execution_id,
                    answer,
                } => {
                    record_replay_once(
                        state.invocation(),
                        &mut replay_counted,
                        &name,
                        crate::invocation::InvocationKind::Sync,
                    );
                    let waiter_guard = match state.invocation().reserve_waiter(&name) {
                        Ok(guard) => guard,
                        Err(error) => return admission_response(error),
                    };
                    // An existing key lookup precedes fresh input estimation:
                    // the replacement body is not retained while the archived
                    // result is served.
                    drop(ingress);
                    drop(body);
                    drop(headers);
                    drop(metadata);
                    let response = invoke_response(&state, &execution_id, &answer, true);
                    drop(waiter_guard);
                    return response;
                }
                KeyedLookup::Gone { execution_id } => {
                    record_replay_once(
                        state.invocation(),
                        &mut replay_counted,
                        &name,
                        crate::invocation::InvocationKind::Sync,
                    );
                    let waiter_guard = match state.invocation().reserve_waiter(&name) {
                        Ok(guard) => guard,
                        Err(error) => return admission_response(error),
                    };
                    drop(ingress);
                    drop(body);
                    drop(headers);
                    drop(metadata);
                    let response = outcome_gone(&execution_id);
                    drop(waiter_guard);
                    return response;
                }
                KeyedLookup::Live { execution_id } => {
                    record_replay_once(
                        state.invocation(),
                        &mut replay_counted,
                        &name,
                        crate::invocation::InvocationKind::Sync,
                    );
                    let waiter_guard = match state.invocation().reserve_waiter(&name) {
                        Ok(guard) => guard,
                        Err(error) => return admission_response(error),
                    };
                    let (sender, receiver) = oneshot::channel();
                    if !state.invocation().subscribe_live(&execution_id, sender) {
                        // The execution completed between lookup and
                        // registration; re-read the key without retaining the
                        // replacement body.
                        drop(waiter_guard);
                        continue;
                    }
                    drop(ingress);
                    drop(body);
                    drop(headers);
                    drop(metadata);
                    let waited =
                        tokio::time::timeout(Duration::from_millis(caller_timeout), receiver).await;
                    drop(waiter_guard);
                    return match waited {
                        Ok(Ok(answer)) => sync_waiter_response(&state, &execution_id, &answer),
                        Ok(Err(_)) => api_error(
                            StatusCode::BAD_GATEWAY,
                            "EXTERNAL_ERROR",
                            "Execution failed before publishing a result",
                        ),
                        Err(_) => caller_timeout_response(&state, &name, &execution_id),
                    };
                }
                KeyedLookup::Fresh { token } => {
                    // RAII: any failure or cancellation before publication
                    // abandons this fenced pending claim.
                    let mut claim = state.invocation().keyed_claim(&name, &key, token);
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
                    let dispatch_input = match fresh_sync_input(
                        &state,
                        &name,
                        generation,
                        &dispatch,
                        input,
                        metadata,
                        &headers,
                        #[cfg(any(offload_one_shot, feature = "ordinary-offload-preview"))]
                        hop,
                    ) {
                        Ok(input) => input,
                        Err(response) => return *response,
                    };
                    drop(ingress);
                    drop(body);

                    #[cfg(queue_runtime)]
                    if routes_fresh_through_queued_admission(config.admission_profile)
                        && !dispatch_input.bypasses_local_capacity()
                    {
                        let waiter_guard = match state.invocation().reserve_waiter(&name) {
                            Ok(guard) => guard,
                            Err(error) => return admission_response(error),
                        };
                        let (sender, mut receiver) = oneshot::channel();
                        let trace = trace_id(&headers);
                        drop(headers);
                        let result = admit_queued(
                            &state,
                            &name,
                            dispatch,
                            generation,
                            dispatch_input,
                            input_bytes,
                            true,
                            Some(sender),
                            Some(key),
                            Some(&mut claim),
                            trace,
                            crate::invocation::InvocationKind::Sync,
                        )
                        .await;
                        drop(claim);
                        let (execution_id, offloaded_to) = match result {
                            Ok(admission) => admission,
                            Err(error) => {
                                drop(waiter_guard);
                                return admission_response(error);
                            }
                        };
                        let waited = tokio::time::timeout(
                            Duration::from_millis(caller_timeout),
                            &mut receiver,
                        )
                        .await;
                        drop(waiter_guard);
                        return match waited {
                            Ok(Ok(answer)) => fresh_sync_waiter_response(
                                &state,
                                &execution_id,
                                &answer,
                                offloaded_to,
                            ),
                            Ok(Err(_)) => api_error(
                                StatusCode::BAD_GATEWAY,
                                "EXTERNAL_ERROR",
                                "Execution failed before publishing a result",
                            ),
                            Err(_) => caller_timeout_response(&state, &name, &execution_id),
                        };
                    }

                    let execution_id = state.invocation().next_execution_id();
                    let ownership =
                        match state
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
                    // Java's direct sync admission is counted after the
                    // execution/input quota and waiter reservation, before its
                    // initial capacity lease. A later capacity refusal still
                    // counts admitted, never refused.
                    state.invocation().record_queue_metric(
                        &name,
                        crate::capacity::QueueMetric::Admitted(
                            crate::invocation::InvocationKind::Sync,
                        ),
                    );

                    let (sender, mut receiver) = oneshot::channel();
                    let offloaded_to = dispatch_input
                        .ordinary_offloaded_target()
                        .and_then(header_value);
                    let context = crate::invocation::ExecutionContext {
                        execution_id: execution_id.clone(),
                        dispatch,
                        generation,
                        input: dispatch_input,
                        idempotency_header: header_value(&key),
                        trace_id: trace_id(&headers),
                        started_at: SystemTime::now(),
                        kind: crate::invocation::InvocationKind::Sync,
                    };
                    drop(headers);
                    if let Err(error) = state.invocation().spawn_execution(
                        context,
                        ownership,
                        sender,
                        Some(&mut claim),
                    ) {
                        drop(waiter_guard);
                        return admission_response(error);
                    }
                    drop(claim);

                    let waited =
                        tokio::time::timeout(Duration::from_millis(caller_timeout), &mut receiver)
                            .await;
                    drop(waiter_guard);
                    return match waited {
                        Ok(Ok(answer)) => {
                            fresh_sync_waiter_response(&state, &execution_id, &answer, offloaded_to)
                        }
                        Ok(Err(_)) => api_error(
                            StatusCode::BAD_GATEWAY,
                            "EXTERNAL_ERROR",
                            "Execution failed before publishing a result",
                        ),
                        Err(_) => caller_timeout_response(&state, &name, &execution_id),
                    };
                }
                KeyedLookup::Pending | KeyedLookup::Unresolved => {
                    unreachable!("resolve_keyed_lookup waits until a non-transient state")
                }
            }
        }
    }

    // Java `refuseEarlyIfQueueFull`: advisory, unkeyed, FUNCTION_QUEUE only,
    // before input estimation and quota reservation.
    #[cfg(queue_runtime)]
    let offload_managed = {
        #[cfg(offload_one_shot)]
        {
            state
                .offload_ingress()
                .is_some_and(|ingress| ingress.manages(&name))
        }
        #[cfg(not(offload_one_shot))]
        {
            false
        }
    };
    #[cfg(queue_runtime)]
    if !offload_managed
        && config.admission_profile == crate::config::AdmissionProfile::FunctionQueue
        && state.queue().is_queue_full(&name)
    {
        #[cfg(feature = "ordinary-offload-preview")]
        let offloads_eagerly = crate::offload_api::OrdinaryTarget::eager(
            (&config.ordinary_offload).into(),
            dispatch.offload.as_ref(),
            &headers,
        )
        .is_some();
        #[cfg(not(feature = "ordinary-offload-preview"))]
        let offloads_eagerly = false;
        if !offloads_eagerly {
            state.invocation().record_queue_metric(
                &name,
                crate::capacity::QueueMetric::Refused(crate::invocation::InvocationKind::Sync),
            );
            state.invocation().record_application_metric(
                &name,
                crate::capacity::ApplicationMetric::QueueRejected,
            );
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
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
    let dispatch_input = match fresh_sync_input(
        &state,
        &name,
        generation,
        &dispatch,
        input,
        metadata,
        &headers,
        #[cfg(any(offload_one_shot, feature = "ordinary-offload-preview"))]
        hop,
    ) {
        Ok(input) => input,
        Err(response) => return *response,
    };
    // The canonical input owns its copy of the raw lexeme (ECHO) or the
    // forwarded body (EXTERNAL). Release the parsed ingress view and the
    // original request buffer before the caller wait so both are not retained
    // while a detached execution is still running.
    drop(ingress);
    drop(body);

    let caller_timeout = timeout_override.unwrap_or(dispatch.timeout_ms.max(1) as u64);

    #[cfg(queue_runtime)]
    if routes_fresh_through_queued_admission(config.admission_profile)
        && !dispatch_input.bypasses_local_capacity()
    {
        let waiter_guard = match state.invocation().reserve_waiter(&name) {
            Ok(guard) => guard,
            Err(error) => return admission_response(error),
        };
        let (sender, mut receiver) = oneshot::channel();
        let trace = trace_id(&headers);
        drop(headers);
        let result = admit_queued(
            &state,
            &name,
            dispatch,
            generation,
            dispatch_input,
            input_bytes,
            false,
            Some(sender),
            None,
            None,
            trace,
            crate::invocation::InvocationKind::Sync,
        )
        .await;
        let (execution_id, offloaded_to) = match result {
            Ok(admission) => admission,
            Err(error) => {
                drop(waiter_guard);
                return admission_response(error);
            }
        };
        let waited =
            tokio::time::timeout(Duration::from_millis(caller_timeout), &mut receiver).await;
        drop(waiter_guard);
        return match waited {
            Ok(Ok(answer)) => {
                fresh_sync_waiter_response(&state, &execution_id, &answer, offloaded_to)
            }
            Ok(Err(_)) => api_error(
                StatusCode::BAD_GATEWAY,
                "EXTERNAL_ERROR",
                "Execution failed before publishing a result",
            ),
            Err(_) => caller_timeout_response(&state, &name, &execution_id),
        };
    }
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
    // Direct sync admission: counted after execution/input quota and waiter
    // reservation, before the initial capacity lease.
    state.invocation().record_queue_metric(
        &name,
        crate::capacity::QueueMetric::Admitted(crate::invocation::InvocationKind::Sync),
    );

    let (sender, mut receiver) = oneshot::channel();
    let offloaded_to = dispatch_input
        .ordinary_offloaded_target()
        .and_then(header_value);
    let context = crate::invocation::ExecutionContext {
        execution_id: execution_id.clone(),
        dispatch,
        generation,
        input: dispatch_input,
        idempotency_header: None,
        trace_id: trace_id(&headers),
        started_at: SystemTime::now(),
        kind: crate::invocation::InvocationKind::Sync,
    };
    drop(headers);
    if let Err(error) = state
        .invocation()
        .spawn_execution(context, ownership, sender, None)
    {
        drop(waiter_guard);
        return admission_response(error);
    }

    let waited = tokio::time::timeout(Duration::from_millis(caller_timeout), &mut receiver).await;
    drop(waiter_guard);
    match waited {
        Ok(Ok(answer)) => fresh_sync_waiter_response(&state, &execution_id, &answer, offloaded_to),
        Ok(Err(_)) => api_error(
            StatusCode::BAD_GATEWAY,
            "EXTERNAL_ERROR",
            "Execution failed before publishing a result",
        ),
        Err(_) => caller_timeout_response(&state, &name, &execution_id),
    }
}

/// Waits for a pending or unresolved keyed lookup, registering the wake future
/// before each recheck so a transition cannot be lost. The wait is bounded by
/// the function's own timeout, not the caller's later result budget. No reactor
/// thread is blocked: the future yields on `Notify` or the remaining deadline.
/// Counts the first Live/Settled/Gone replay observation for one request. The
/// sync lookup loop can re-read after a lost subscription race; the request-local
/// flag keeps the replay counter at one, matching Java's `replayOf`.
fn record_replay_once(
    shared: &crate::invocation::InvocationShared,
    counted: &mut bool,
    function: &str,
    kind: crate::invocation::InvocationKind,
) {
    if *counted {
        return;
    }
    shared.record_queue_metric(function, crate::capacity::QueueMetric::Replayed(kind));
    *counted = true;
}

async fn resolve_keyed_lookup(
    state: &AppState,
    name: &str,
    key: &str,
    function_timeout_ms: i32,
) -> KeyedLookup {
    let deadline = Instant::now() + Duration::from_millis(function_timeout_ms.max(1) as u64);
    loop {
        let wake = state.invocation().idempotency_wake();
        let notified = wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        match state.invocation().keyed_lookup(name, key, Instant::now()) {
            KeyedLookup::Pending | KeyedLookup::Unresolved => {
                let now = Instant::now();
                if now >= deadline {
                    return KeyedLookup::Busy;
                }
                let remaining = deadline - now;
                tokio::select! {
                    _ = &mut notified => {}
                    _ = tokio::time::sleep(remaining) => return KeyedLookup::Busy,
                }
            }
            other => return other,
        }
    }
}

/// Builds the canonical input owned by the execution coordinator.
///
/// ECHO retains the exact raw input lexeme as the identity output: it never
/// builds an upstream body, reads caller headers for forwarding, or touches the
/// registered endpoint. EXTERNAL keeps the accepted serialized upstream body.
/// Managed and external HTTP attempts use the same upstream request envelope.
fn dispatch_input(
    dispatch: &DispatchSpec,
    input: &RawValue,
    metadata: Option<BTreeMap<String, String>>,
    headers: &HeaderMap,
) -> Result<DispatchInput, ()> {
    match dispatch.execution_mode {
        #[cfg(feature = "test-echo")]
        ExecutionMode::Echo => {
            let owned = RawValue::from_string(input.get().to_string()).map_err(|_| ())?;
            Ok(DispatchInput::Echo(Arc::from(owned)))
        }
        ExecutionMode::External | ExecutionMode::Deployment => {
            upstream_body(input, metadata, filtered_caller_headers(headers))
                .map(|body| DispatchInput::External(body.into()))
                .map_err(|_| ())
        }
    }
}

fn fresh_sync_input(
    state: &AppState,
    name: &str,
    generation: u64,
    dispatch: &DispatchSpec,
    input: &RawValue,
    metadata: Option<BTreeMap<String, String>>,
    headers: &HeaderMap,
    #[cfg(any(offload_one_shot, feature = "ordinary-offload-preview"))]
    hop: crate::offload_api::InboundHop<'_>,
) -> Result<DispatchInput, Box<Response>> {
    let _ = (state, name, generation);

    #[cfg(offload_one_shot)]
    let one_shot_ingress = state.offload_ingress();
    #[cfg(offload_one_shot)]
    if let Some(ingress) = one_shot_ingress {
        use crate::offload_invocation::{IngressRoute, RouteRefusal};
        match ingress.select_validated(name, generation, input, headers, hop) {
            Ok(None) => {}
            Ok(Some(route)) => {
                #[cfg(feature = "test-echo")]
                if dispatch.execution_mode == ExecutionMode::Echo {
                    return Err(Box::new(service_unavailable()));
                }
                let body = upstream_body(input, metadata, filtered_caller_headers(headers))
                    .map_err(|_| Box::new(bad_request()))?
                    .into();
                return Ok(match route {
                    IngressRoute::Local(fence) => DispatchInput::PlannedLocal(body, fence),
                    IngressRoute::Remote(forward) => {
                        DispatchInput::PlannedRemote(body, Box::new(forward))
                    }
                    IngressRoute::LocalThenCloud(cloud) => {
                        DispatchInput::PlannedLocalThenCloud(body, Box::new(cloud))
                    }
                });
            }
            Err(RouteRefusal::Calibration) => {
                return Err(Box::new(api_error(
                    StatusCode::BAD_REQUEST,
                    "INVALID_ONE_SHOT_INPUT",
                    "Workload differs from calibration",
                )));
            }
            Err(RouteRefusal::Admission(reason)) => {
                return Err(Box::new(api_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "ONE_SHOT_ADMISSION_REJECTED",
                    reason,
                )));
            }
            Err(RouteRefusal::Unavailable) => return Err(Box::new(service_unavailable())),
        }
    }

    #[cfg(any(offload_one_shot, feature = "ordinary-offload-preview"))]
    {
        #[cfg(offload_one_shot)]
        let planner_active = one_shot_ingress.is_some();
        #[cfg(not(offload_one_shot))]
        let planner_active = false;

        if !planner_active {
            use crate::offload_api::InboundHop;
            match hop {
                InboundHop::Native {
                    assignment: "cloud",
                    ..
                } => {
                    let input = dispatch_input(dispatch, input, metadata, headers)
                        .map_err(|()| Box::new(bad_request()))?;
                    return Ok(match input {
                        DispatchInput::External(body) => DispatchInput::TerminalCloudHttp(body),
                        #[cfg(feature = "test-echo")]
                        DispatchInput::Echo(value) => DispatchInput::TerminalCloudEcho(value),
                        _ => unreachable!("ordinary input is always local or HTTP"),
                    });
                }
                InboundHop::Original | InboundHop::Legacy => {}
                InboundHop::Native { .. } => {
                    return Err(Box::new(api_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "ONE_SHOT_ADMISSION_REJECTED",
                        "native assignment gateway unavailable",
                    )));
                }
            }
        }
    }

    #[cfg(feature = "ordinary-offload-preview")]
    if let Some(target) = crate::offload_api::OrdinaryTarget::eager(
        (&state.config().ordinary_offload).into(),
        dispatch.offload.as_ref(),
        headers,
    ) {
        let forward = crate::invocation::ordinary_forward(target, name, headers);
        let body = upstream_body(input, metadata, filtered_caller_headers(headers))
            .map_err(|_| Box::new(bad_request()))?;
        return Ok(DispatchInput::PlannedOrdinaryCloud(
            body.into(),
            Box::new(forward),
        ));
    }

    // A fresh sync admission is local-first until the gateway actually refuses
    // for pressure. Only the mutable gateway flag and the immutable profile
    // select this route; disabled functions, DIRECT/FUNCTION_QUEUE saturation
    // and TIMEOUT refusals keep their existing behavior.
    #[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
    if state.config().admission_profile == crate::config::AdmissionProfile::SyncQueue
        && state.queue().sync_enabled()
        && let Some(target) = crate::offload_api::OrdinaryTarget::pressure(
            (&state.config().ordinary_offload).into(),
            dispatch.offload.as_ref(),
            headers,
        )
    {
        let forward = crate::invocation::ordinary_forward(target, name, headers);
        let pressure_input = ordinary_pressure_input(dispatch, input, metadata, headers)
            .map_err(|_| Box::new(bad_request()))?;
        return Ok(DispatchInput::PlannedOrdinaryPressure(Box::new(
            crate::invocation::OrdinaryPressure {
                input: pressure_input,
                forward,
            },
        )));
    }

    dispatch_input(dispatch, input, metadata, headers).map_err(|_| Box::new(bad_request()))
}

/// Builds the local-first payload for an ordinary pressure admission.
///
/// EXTERNAL/DEPLOYMENT serialize the upstream body once and reuse those exact
/// bytes for either path. ECHO retains only the raw lexeme plus the deferred
/// envelope parts; the serialized body is built only on an actual pressure
/// redirect, so live admission never stores two payload representations.
#[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
fn ordinary_pressure_input(
    dispatch: &DispatchSpec,
    input: &RawValue,
    metadata: Option<BTreeMap<String, String>>,
    headers: &HeaderMap,
) -> Result<crate::invocation::OrdinaryPressureInput, ()> {
    match dispatch.execution_mode {
        #[cfg(feature = "test-echo")]
        ExecutionMode::Echo => {
            let owned = RawValue::from_string(input.get().to_string()).map_err(|_| ())?;
            Ok(crate::invocation::OrdinaryPressureInput::Echo {
                input: Arc::from(owned),
                metadata,
                headers: filtered_caller_headers(headers),
            })
        }
        ExecutionMode::External | ExecutionMode::Deployment => {
            upstream_body(input, metadata, filtered_caller_headers(headers))
                .map(|body| crate::invocation::OrdinaryPressureInput::Forwarded(body.into()))
                .map_err(|_| ())
        }
    }
}

async fn enqueue(state: AppState, name: String, request: Request) -> Response {
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    let config = state.config();
    let (headers, body) = match read_limited_body(
        request,
        config.ingress_body_bytes,
        config.ingress_drain_bytes,
    )
    .await
    {
        Ok(request) => request,
        Err(BodyReadError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(BodyReadError::Malformed) => return bad_request(),
    };
    // The request may have started before a post-rename commit failure while it
    // was reading its body. Re-check the fail-closed gate before parsing or
    // admitting anything.
    if state.catalog_failed() {
        return catalog_fail_closed();
    }
    if !supported_json_content_type(&headers) {
        return unsupported_media_type();
    }
    // `invokeAsync` binds no typed timeout header, so `X-Timeout-Ms` is ignored
    // here. For a nonempty body the `@Validated` name constraint still runs
    // before the controller's manual JSON parse; an empty body remains the
    // framework's missing-body error.
    if !body.is_empty() && java_is_blank(&name) {
        return validation_error(vec!["name: Function name is required".to_string()]);
    }
    let ingress: IngressInvocation<'_> = match serde_json::from_slice(&body) {
        Ok(ingress) => ingress,
        Err(_) => return bad_request(),
    };
    if ingress.input.is_none() {
        return input_required();
    }
    let (metadata, _) = match ingress.string_maps() {
        Ok(maps) => maps,
        Err(_) => return bad_request(),
    };
    let (dispatch, generation) = match state.dispatch_lookup(&name) {
        DispatchLookup::Available(dispatch, generation) => (dispatch, generation),
        DispatchLookup::Unavailable { name, reason } => {
            return function_application_pending(&name, &reason);
        }
        DispatchLookup::RemovalPending {
            name,
            remaining_resources,
        } => return function_removal_pending(&name, &remaining_resources),
        DispatchLookup::Missing => return StatusCode::NOT_FOUND.into_response(),
    };
    #[cfg(feature = "forecasting")]
    if !headers.contains_key("x-nanofaas-offload-hop") {
        state.record_forecast_arrival(&name, generation);
    }

    #[cfg(not(queue_runtime))]
    {
        let _ = (metadata, dispatch, generation, headers);
        drop(ingress);
        // No async-queue module is loaded in the core M1 build: the Java core
        // answers 501 with an empty body.
        StatusCode::NOT_IMPLEMENTED.into_response()
    }
    #[cfg(queue_runtime)]
    {
        enqueue_async(
            state, name, headers, ingress, dispatch, generation, metadata,
        )
        .await
    }
}

/// Java `invokeAsync`: `supportsAsync` is checked first (501), then the
/// advisory queue-full refusal, then the key lookup/replay and fresh admission.
/// No response waiter is reserved and no `X-Execution-Id` header is emitted.
#[cfg(queue_runtime)]
async fn enqueue_async(
    state: AppState,
    name: String,
    headers: HeaderMap,
    ingress: IngressInvocation<'_>,
    dispatch: DispatchSpec,
    generation: u64,
    mut metadata: Option<BTreeMap<String, String>>,
) -> Response {
    let config = state.config();
    if !config.async_enabled {
        return StatusCode::NOT_IMPLEMENTED.into_response();
    }
    let idempotency_key = idempotency_key(&headers);
    let trace = trace_id(&headers);
    let Some(input) = ingress.input else {
        return input_required();
    };
    // Java `refuseEarlyIfQueueFull`: advisory, unkeyed, FUNCTION_QUEUE only.
    if idempotency_key.is_none()
        && config.admission_profile == crate::config::AdmissionProfile::FunctionQueue
        && state.queue().is_queue_full(&name)
    {
        state.invocation().record_queue_metric(
            &name,
            crate::capacity::QueueMetric::Refused(crate::invocation::InvocationKind::Async),
        );
        state
            .invocation()
            .record_application_metric(&name, crate::capacity::ApplicationMetric::QueueRejected);
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }

    if let Some(key) = idempotency_key {
        let lookup = resolve_keyed_lookup(&state, &name, &key, dispatch.timeout_ms).await;
        match lookup {
            KeyedLookup::Busy => return key_in_use(),
            KeyedLookup::Closed => return service_unavailable(),
            KeyedLookup::BudgetExhausted => {
                return StatusCode::TOO_MANY_REQUESTS.into_response();
            }
            KeyedLookup::Settled {
                execution_id,
                answer,
            } => {
                state.invocation().record_queue_metric(
                    &name,
                    crate::capacity::QueueMetric::Replayed(
                        crate::invocation::InvocationKind::Async,
                    ),
                );
                // An async replay is always 202, carrying the archived
                // terminal envelope without this hop's execution header.
                drop(ingress);
                drop(headers);
                return enqueue_response(&execution_id, Some(&answer));
            }
            KeyedLookup::Gone { execution_id } => {
                state.invocation().record_queue_metric(
                    &name,
                    crate::capacity::QueueMetric::Replayed(
                        crate::invocation::InvocationKind::Async,
                    ),
                );
                drop(ingress);
                drop(headers);
                return outcome_gone(&execution_id);
            }
            KeyedLookup::Live { execution_id } => {
                state.invocation().record_queue_metric(
                    &name,
                    crate::capacity::QueueMetric::Replayed(
                        crate::invocation::InvocationKind::Async,
                    ),
                );
                // The record has not selected an outcome; a queued async
                // caller does not wait, it receives the accepted envelope.
                drop(ingress);
                drop(headers);
                return enqueue_response(&execution_id, None);
            }
            KeyedLookup::Fresh { token } => {
                let mut claim = state.invocation().keyed_claim(&name, &key, token);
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
                let dispatch_input =
                    match dispatch_input(&dispatch, input, metadata.take(), &headers) {
                        Ok(input) => input,
                        Err(_) => return bad_request(),
                    };
                drop(ingress);
                let result = admit_queued(
                    &state,
                    &name,
                    dispatch,
                    generation,
                    dispatch_input,
                    input_bytes,
                    true,
                    None,
                    Some(key),
                    Some(&mut claim),
                    trace,
                    crate::invocation::InvocationKind::Async,
                )
                .await;
                drop(claim);
                return match result {
                    Ok((execution_id, _)) => enqueue_response(&execution_id, None),
                    Err(error) => admission_response(error),
                };
            }
            KeyedLookup::Pending | KeyedLookup::Unresolved => {
                unreachable!("resolve_keyed_lookup waits until a non-transient state")
            }
        }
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
    let dispatch_input = match dispatch_input(&dispatch, input, metadata.take(), &headers) {
        Ok(input) => input,
        Err(_) => return bad_request(),
    };
    drop(ingress);
    let result = admit_queued(
        &state,
        &name,
        dispatch,
        generation,
        dispatch_input,
        input_bytes,
        true,
        None,
        None,
        None,
        trace,
        crate::invocation::InvocationKind::Async,
    )
    .await;
    match result {
        Ok((execution_id, _)) => enqueue_response(&execution_id, None),
        Err(error) => admission_response(error),
    }
}

/// The async `InvocationResponse` envelope. A fresh or live admission reports
/// `queued`; an archived replay reports the terminal state. A timed-out replay
/// drops the error/headers exactly as Java's `timeoutResponse` does.
#[cfg(queue_runtime)]
fn enqueue_response(execution_id: &str, answer: Option<&TerminalAnswer>) -> Response {
    let payload = match answer {
        None => InvocationResponseRef {
            execution_id,
            status: "queued",
            output: None,
            error: None,
            status_code: None,
            headers: None,
            encoding: None,
        },
        Some(answer) if answer.state == TerminalState::Timeout => InvocationResponseRef {
            execution_id,
            status: "timeout",
            output: None,
            error: None,
            status_code: None,
            headers: None,
            encoding: None,
        },
        Some(answer) => InvocationResponseRef {
            execution_id,
            status: answer.state.as_str(),
            output: answer.output.as_ref(),
            error: answer.error.as_ref(),
            status_code: archived_status_code(answer.status_code),
            headers: answer.headers.as_ref(),
            encoding: answer.encoding.as_deref(),
        },
    };
    let mut response = Json(payload).into_response();
    *response.status_mut() = StatusCode::ACCEPTED;
    response
}

/// Whether a fresh HTTP admission uses the queued admission path. With the
/// sync module compiled, both FUNCTION_QUEUE and SYNC_QUEUE do; without it,
/// only FUNCTION_QUEUE has an engine front and SYNC_QUEUE stays direct.
#[cfg(queue_runtime)]
fn routes_fresh_through_queued_admission(profile: crate::config::AdmissionProfile) -> bool {
    #[cfg(feature = "sync-queue")]
    {
        profile != crate::config::AdmissionProfile::Direct
    }
    #[cfg(not(feature = "sync-queue"))]
    {
        profile == crate::config::AdmissionProfile::FunctionQueue
    }
}

/// Runs one queued admission. The queued reader is retained before the live
/// record is published; a cap refusal is the generic 500 `QueuedInput` path.
/// The initial ticket is enqueued before the claim is published; any refusal
/// rolls back the record, the queued reader and the ownership.
///
/// The record, channel, execution context and coordinator publication are
/// shared by all queued paths. Only the initial placement differs: a direct
/// lease for disabled fresh sync, the sync gateway under `SYNC_QUEUE`, or the
/// per-function engine under `FUNCTION_QUEUE`.
#[cfg(queue_runtime)]
#[allow(clippy::too_many_arguments)]
async fn admit_queued(
    state: &AppState,
    name: &str,
    dispatch: DispatchSpec,
    generation: u64,
    mut dispatch_input: DispatchInput,
    input_bytes: usize,
    readable: bool,
    waiter: Option<oneshot::Sender<Arc<TerminalAnswer>>>,
    idempotency_key: Option<String>,
    claim: Option<&mut crate::invocation::KeyedClaimGuard>,
    trace: Option<String>,
    kind: crate::invocation::InvocationKind,
) -> Result<(String, Option<HeaderValue>), AdmissionError> {
    let mut ownership = state
        .invocation()
        .admit_execution(name, generation, input_bytes)?;
    ownership.queue_trace = trace.map(Arc::from);
    let ownership = Arc::new(ownership);
    let profile = state.config().admission_profile;

    // DIRECT has no queue module resolved for admission; Java still runs the
    // profile-dependent refusal after the logical admission.
    if profile == crate::config::AdmissionProfile::Direct {
        state
            .invocation()
            .record_queue_metric(name, crate::capacity::QueueMetric::Refused(kind));
        drop(ownership);
        return Err(AdmissionError::Saturated);
    }

    // Disabled fresh sync is direct but keeps queued retry capability; every
    // other `SYNC_QUEUE` admission goes through the gateway.
    #[cfg(feature = "sync-queue")]
    let direct_initial = profile == crate::config::AdmissionProfile::SyncQueue
        && kind == crate::invocation::InvocationKind::Sync
        && !state.queue().sync_enabled();
    #[cfg(not(feature = "sync-queue"))]
    let direct_initial = false;

    #[cfg(feature = "sync-queue")]
    let gateway_initial = profile == crate::config::AdmissionProfile::SyncQueue && !direct_initial;
    #[cfg(not(feature = "sync-queue"))]
    let gateway_initial = false;

    #[cfg(not(feature = "sync-queue"))]
    if profile != crate::config::AdmissionProfile::FunctionQueue {
        // The async-only artifact has no sync gateway.
        state
            .invocation()
            .record_queue_metric(name, crate::capacity::QueueMetric::Refused(kind));
        drop(ownership);
        return Err(AdmissionError::Saturated);
    }

    // Direct placement counts admitted before acquiring its lease, matching
    // Java's ordering. Every queued placement retains the first attempt's
    // reader before the record is published.
    #[cfg(feature = "sync-queue")]
    let mut initial_lease = None;
    #[cfg(not(feature = "sync-queue"))]
    let initial_lease = None;
    let queued = if direct_initial {
        #[cfg(feature = "sync-queue")]
        {
            state
                .invocation()
                .record_queue_metric(name, crate::capacity::QueueMetric::Admitted(kind));
            initial_lease = match state
                .invocation()
                .try_concurrency_direct(name, dispatch.concurrency)
            {
                Ok(lease) => Some(lease),
                Err(AdmissionError::Saturated)
                    if dispatch_input
                        .resolve_local_first(Some(crate::offload_api::OffloadTrigger::Depth)) =>
                {
                    None
                }
                Err(error) => return Err(error),
            };
        }
        None
    } else {
        Some(
            ownership
                .retain_queued_input()
                .map_err(|_| AdmissionError::QueuedInput)?,
        )
    };

    let config = state.config();
    let started_at = SystemTime::now();
    let max_retries = dispatch.max_retries;
    let queue_size = dispatch.queue_size;
    let execution_id = state.invocation().next_execution_id();
    let claim_token = claim.as_ref().map(|claim| claim.token.clone());
    let (grant_tx, grant_rx) =
        tokio::sync::mpsc::channel::<crate::queue::QueuedGrant>(config.max_input_references);
    let wake = Arc::new(tokio::sync::Notify::new());
    state.invocation().insert_live_queued(
        &execution_id,
        name,
        generation,
        max_retries,
        started_at,
        ownership.logical_released(),
        ownership.input_references(),
        Arc::clone(&wake),
        waiter,
        readable,
        idempotency_key.as_deref(),
        claim_token.as_deref(),
        Arc::downgrade(&ownership),
        grant_tx.clone(),
        queue_size,
        kind,
    )?;

    if !direct_initial {
        #[cfg(test)]
        {
            let before_enqueue = state
                .invocation()
                .before_admission_enqueue
                .lock()
                .unwrap()
                .take();
            if let Some(before_enqueue) = before_enqueue {
                before_enqueue(&execution_id);
            }
        }
        let queued = queued.expect("queued placement retains its reader");
        if gateway_initial {
            #[cfg(feature = "sync-queue")]
            {
                let ticket = crate::queue::QueuedTicket::new(
                    queued,
                    Arc::clone(&ownership),
                    grant_tx.clone(),
                );
                match state
                    .queue()
                    .sync_enqueue_fresh(&execution_id, 1, name, queue_size, ticket)
                {
                    Ok(()) => {
                        state.invocation().record_queue_metric(
                            name,
                            crate::capacity::QueueMetric::Admitted(kind),
                        );
                        state.invocation().record_application_metric(
                            name,
                            crate::capacity::ApplicationMetric::Enqueue,
                        );
                    }
                    Err(error) => {
                        // A source rejection is a policy refusal and counts on
                        // the generic path; an arithmetic/identity failure is a
                        // generic internal error and counts nowhere, matching
                        // Java's separate exception branches.
                        if matches!(error, crate::queue::SyncEnqueueError::Rejected(_)) {
                            state.invocation().record_queue_metric(
                                name,
                                crate::capacity::QueueMetric::Refused(kind),
                            );
                            state.invocation().record_application_metric(
                                name,
                                crate::capacity::ApplicationMetric::QueueRejected,
                            );
                        }
                        use crate::offload_api::OffloadTrigger;
                        use crate::queue::SyncEnqueueError;
                        use crate::sync_queue_api::SyncQueueRejectReason;
                        let trigger = match &error {
                            SyncEnqueueError::Rejected(rejection) => match rejection.reason {
                                SyncQueueRejectReason::Depth => Some(OffloadTrigger::Depth),
                                SyncQueueRejectReason::EstWait => Some(OffloadTrigger::EstWait),
                                _ => None,
                            },
                            _ => None,
                        };
                        let redirected = trigger.is_some()
                            && (dispatch_input.resolve_local_first(trigger)
                                || dispatch_input.resolve_ordinary_pressure(trigger));
                        if !redirected {
                            state.invocation().cleanup_spawned_admission(
                                &execution_id,
                                name,
                                idempotency_key.as_deref(),
                            );
                            return Err(sync_gateway_error(error, kind));
                        }
                    }
                }
            }
            #[cfg(not(feature = "sync-queue"))]
            unreachable!("the async-only artifact has no sync gateway");
        } else {
            // Fresh ticket capacity is resolved by name at publication while
            // the record keeps its captured logical generation.
            let publication_generation = match state.invocation().capacity().active_generation(name)
            {
                Some(generation) => generation,
                None => {
                    state
                        .invocation()
                        .record_queue_metric(name, crate::capacity::QueueMetric::Refused(kind));
                    // The publication cannot resolve a current generation: a
                    // false publication, so the generic rejection counts.
                    state.invocation().record_application_metric(
                        name,
                        crate::capacity::ApplicationMetric::QueueRejected,
                    );
                    drop(queued);
                    state.invocation().cleanup_spawned_admission(
                        &execution_id,
                        name,
                        idempotency_key.as_deref(),
                    );
                    return Err(AdmissionError::Saturated);
                }
            };
            let ticket =
                crate::queue::QueuedTicket::new(queued, Arc::clone(&ownership), grant_tx.clone());
            if let Err(guard) = state.queue().enqueue(
                &execution_id,
                1,
                publication_generation,
                Instant::now(),
                ticket,
                queue_size.max(1) as usize,
            ) {
                state
                    .invocation()
                    .record_queue_metric(name, crate::capacity::QueueMetric::Refused(kind));
                state.invocation().record_application_metric(
                    name,
                    crate::capacity::ApplicationMetric::QueueRejected,
                );
                drop(guard);
                if !dispatch_input
                    .resolve_local_first(Some(crate::offload_api::OffloadTrigger::Depth))
                {
                    state.invocation().cleanup_spawned_admission(
                        &execution_id,
                        name,
                        idempotency_key.as_deref(),
                    );
                    return Err(AdmissionError::Saturated);
                }
            } else {
                state
                    .invocation()
                    .record_queue_metric(name, crate::capacity::QueueMetric::Admitted(kind));
                state
                    .invocation()
                    .record_application_metric(name, crate::capacity::ApplicationMetric::Enqueue);
            }
        }
    }

    dispatch_input.resolve_local_first(None);
    dispatch_input.resolve_ordinary_pressure(None);
    if dispatch_input.bypasses_local_capacity()
        && let Err(error) = state
            .invocation()
            .redirect_rejected_queue_to_cloud(&execution_id)
    {
        state.invocation().cleanup_spawned_admission(
            &execution_id,
            name,
            idempotency_key.as_deref(),
        );
        return Err(error);
    }
    let offloaded_to = dispatch_input
        .ordinary_offloaded_target()
        .and_then(header_value);
    let context = crate::invocation::ExecutionContext {
        execution_id: execution_id.clone(),
        dispatch,
        generation,
        input: dispatch_input,
        idempotency_header: idempotency_key.as_deref().and_then(header_value),
        trace_id: None,
        started_at,
        kind,
    };
    finish_queued_coordinator(
        state,
        &execution_id,
        name,
        context,
        &ownership,
        &wake,
        &grant_tx,
        grant_rx,
        initial_lease,
        idempotency_key.as_deref(),
        claim_token.as_deref(),
        claim,
    )
    .await?;
    Ok((execution_id, offloaded_to))
}

/// Spawns and starts the execution's one queued coordinator, attaches it to
/// the live record and publishes the key claim. Any failure rolls the record,
/// its engine tickets and ownership back.
#[cfg(queue_runtime)]
#[allow(clippy::too_many_arguments)]
async fn finish_queued_coordinator(
    state: &AppState,
    execution_id: &str,
    name: &str,
    context: crate::invocation::ExecutionContext,
    ownership: &Arc<crate::invocation::ExecutionOwnership>,
    wake: &Arc<tokio::sync::Notify>,
    grant_tx: &tokio::sync::mpsc::Sender<crate::queue::QueuedGrant>,
    grant_rx: tokio::sync::mpsc::Receiver<crate::queue::QueuedGrant>,
    initial_lease: Option<crate::capacity::DispatchLease>,
    idempotency_key: Option<&str>,
    claim_token: Option<&str>,
    mut claim: Option<&mut crate::invocation::KeyedClaimGuard>,
) -> Result<(), AdmissionError> {
    let shared = Arc::clone(state.invocation());
    let runtime = Arc::clone(state.queue());
    let (start_tx, start_rx) = oneshot::channel();
    // The coordinator keeps the execution's physical ownership alive across
    // the gap between a drained attempt and the publication of its retry.
    let coordinator_ownership = Arc::clone(ownership);
    let coordinator_wake = Arc::clone(wake);
    let coordinator_tx = grant_tx.clone();
    let cloud = context.input.bypasses_local_capacity();
    let task = tokio::spawn(async move {
        if start_rx.await.is_err() {
            return;
        }
        if cloud {
            crate::invocation::run_execution(
                shared,
                context,
                coordinator_ownership,
                None,
                coordinator_wake,
            )
            .await;
            return;
        }
        crate::invocation::run_queued_execution(
            shared,
            runtime,
            context,
            coordinator_ownership,
            coordinator_wake,
            coordinator_tx,
            grant_rx,
            initial_lease,
        )
        .await;
    });
    if !state.invocation().attach_task(execution_id, task) {
        state.queue().remove_execution(execution_id);
        state
            .invocation()
            .cleanup_spawned_admission(execution_id, name, idempotency_key);
        drop(start_tx);
        return Err(AdmissionError::Closed);
    }
    let start = |sender: oneshot::Sender<()>| {
        if sender.send(()).is_err() {
            state.queue().remove_execution(execution_id);
            state
                .invocation()
                .cleanup_spawned_admission(execution_id, name, idempotency_key);
            return Err(AdmissionError::Closed);
        }
        Ok(())
    };
    let cloud_start = if cloud {
        Some(start_tx)
    } else {
        start(start_tx)?;
        None
    };
    if let (Some(key), Some(token)) = (idempotency_key, claim_token) {
        if let Err(error) = state
            .invocation()
            .publish_queued_claim(execution_id, name, key, token)
        {
            state.queue().remove_execution(execution_id);
            state
                .invocation()
                .cleanup_spawned_admission(execution_id, name, idempotency_key);
            // The coordinator is waiting for a grant or a terminal wake; make
            // it observe the removed record and release ownership.
            wake.notify_one();
            return Err(error);
        }
        if let Some(claim) = claim.as_mut() {
            claim.mark_published();
        }
    }
    if let Some(sender) = cloud_start {
        start(sender)?;
    }
    Ok(())
}

/// Maps a gateway failure to the door-specific refusal. A sync door gets the
/// empty 429 with Retry-After and the lowercase reason; an explicit async door
/// gets the generic empty 429 without sync headers. Arithmetic/identity
/// failures are generic internal errors.
#[cfg(feature = "sync-queue")]
fn sync_gateway_error(
    error: crate::queue::SyncEnqueueError,
    kind: crate::invocation::InvocationKind,
) -> AdmissionError {
    match error {
        crate::queue::SyncEnqueueError::Rejected(rejection) => {
            if kind == crate::invocation::InvocationKind::Sync {
                AdmissionError::SyncQueue(rejection)
            } else {
                AdmissionError::Saturated
            }
        }
        crate::queue::SyncEnqueueError::Refused => AdmissionError::SyncInternal,
    }
}

async fn get_execution(
    State(state): State<AppState>,
    Path(execution_id): Path<String>,
) -> Response {
    // `InvocationController.getExecution` declares `@PathVariable @NotBlank`.
    // An empty path segment never reaches this handler (the route does not
    // match); an encoded blank segment does.
    if java_is_blank(&execution_id) {
        return validation_error(vec!["executionId: Execution ID is required".to_string()]);
    }
    // Every request consults the outcome store first. A cache hit can never
    // resurrect an expired/evicted outcome or a completed record whose outcome
    // was declined, because this lookup happens before the delivery cache.
    let Some(snapshot) = state.invocation().status_snapshot(&execution_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match &snapshot {
        ExecutionStatusSnapshot::Live { .. } => {
            // Live status mutates; only the terminal view may be shared.
            (StatusCode::OK, Json(snapshot.view())).into_response()
        }
        ExecutionStatusSnapshot::Terminal { .. } => {
            // The terminal answer is immutable, so one encoded status envelope
            // is shared while any delivery still holds its bytes. The view is
            // serialized outside the invocation lock and shares the retained
            // output/error/header/encoding values without cloning them.
            let encoded = state.encoded_delivery_body(
                DeliveryBodyKey {
                    execution_id: execution_id.clone(),
                    view: DeliveryViewKey::TerminalExecutionStatus,
                },
                || serde_json::to_vec(&snapshot.view()),
            );
            match encoded {
                Ok(bytes) => {
                    // Matches axum's `Json` response: the same serde bytes and
                    // the same `application/json` content type.
                    let mut response = Response::new(Body::from(bytes));
                    response
                        .headers_mut()
                        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                    response
                }
                // Preserve the old outer `(StatusCode::OK, Json(status))`
                // response: it overrides Json's status even on serialization
                // error. The current validated JSON/string fields do not
                // introduce a new fallible payload representation here.
                Err(error) => (
                    StatusCode::OK,
                    [(
                        CONTENT_TYPE,
                        HeaderValue::from_static("text/plain; charset=utf-8"),
                    )],
                    error.to_string(),
                )
                    .into_response(),
            }
        }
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
                if !name.eq_ignore_ascii_case(crate::invocation::EXECUTION_NODE_HEADER) {
                    converted.insert(name.to_ascii_lowercase(), value.to_string());
                }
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
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: None,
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
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: None,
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
    let config = state.config();
    let (headers, body) =
        match read_limited_body(request, json_body_limit(config), config.ingress_drain_bytes).await
        {
            Ok(request) => request,
            Err(BodyReadError::TooLarge) => return content_too_large(),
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
    if java_is_blank(execution_id) {
        // Java `@NotBlank` on the path variable maps to a 400 validation body.
        return validation_error(vec!["executionId: Execution ID is required".to_string()]);
    }
    // Spring binds `@RequestHeader String` by joining repeated values with a
    // comma before `Integer.parseInt` runs.
    let attempt =
        parse_dispatch_attempt(spring_string_header(&headers, "x-dispatch-attempt").as_deref());
    let answer = Arc::new(answer);
    let waiters = state
        .invocation()
        .complete_callback(execution_id, attempt, &answer);
    // Notify outside the invocation lock, sharing the same immutable answer.
    // The physical transport, if any, is still owned by its task and releases
    // capacity only when it drains.
    for waiter in waiters {
        let _ = waiter.send(Arc::clone(&answer));
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Borrowed serialization view for one invocation envelope. It shares the
/// stored `TerminalAnswer` without cloning its output, headers or encoding per
/// replay; the separately allocated response buffer is not claimed as a heap
/// bound (Task 5 budgets delivery bytes).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InvocationResponseRef<'a> {
    execution_id: &'a str,
    status: &'a str,
    output: Option<&'a OutputValue>,
    error: Option<&'a ErrorInfo>,
    status_code: Option<i32>,
    headers: Option<&'a BTreeMap<String, String>>,
    encoding: Option<&'a str>,
}

fn invoke_response(
    state: &AppState,
    execution_id: &str,
    answer: &TerminalAnswer,
    archived: bool,
) -> Response {
    // Java's archived keyed timeout replay is a 200 timeout envelope whose
    // error, output and headers are null. The canonical GET retains the
    // error/state, so this view has its own delivery-cache identity.
    let archived_timeout = archived && answer.state == TerminalState::Timeout;
    let status_code = if archived {
        archived_status_code(answer.status_code)
    } else {
        answer.status_code
    };
    let payload = if archived_timeout {
        InvocationResponseRef {
            execution_id,
            status: "timeout",
            output: None,
            error: None,
            status_code: None,
            headers: None,
            encoding: None,
        }
    } else {
        InvocationResponseRef {
            execution_id,
            status: answer.state.as_str(),
            output: answer.output.as_ref(),
            error: answer.error.as_ref(),
            status_code,
            headers: answer.headers.as_ref(),
            encoding: answer.encoding.as_deref(),
        }
    };
    // One serialization per cache miss; all initial waiters and archived
    // replays of the same immutable terminal selection share the owner while
    // at least one delivery holds its bytes. The key includes the effective
    // status, so a fresh callback status of 0 and the archived null never
    // share an envelope.
    let view = if archived_timeout {
        DeliveryViewKey::InvocationTimeout
    } else {
        DeliveryViewKey::Invocation(status_code)
    };
    let http_status = match status_code {
        Some(code) if (200..=599).contains(&code) => code as u16,
        _ => 200,
    };
    let status = StatusCode::from_u16(http_status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response = encoded_invocation_response(state, execution_id, view, status, &payload);
    if let (Some(name), Some(value)) = (header_name("x-execution-id"), header_value(execution_id)) {
        response.headers_mut().insert(name, value);
    }
    let function_decided = answer.state == TerminalState::Success
        && status_code.is_some_and(|code| (200..=599).contains(&code));
    if function_decided {
        if let Some(name) = header_name("x-nanofaas-function-status") {
            response
                .headers_mut()
                .insert(name, HeaderValue::from_static("true"));
        }
        if let Some(encoding) = &answer.encoding
            && !encoding.chars().all(java_is_whitespace)
            && let (Some(name), Some(value)) =
                (header_name("x-nanofaas-encoding"), header_value(encoding))
        {
            response.headers_mut().insert(name, value);
        }
    }
    if !archived_timeout && let Some(headers) = &answer.headers {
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
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    if !archived_timeout && let Some(node) = answer.execution_node().and_then(header_value) {
        response
            .headers_mut()
            .insert(crate::invocation::EXECUTION_NODE_HEADER, node);
    }
    response
}

fn encoded_invocation_response(
    state: &AppState,
    execution_id: &str,
    view: DeliveryViewKey,
    status: StatusCode,
    payload: &impl Serialize,
) -> Response {
    let encoded = state.encoded_delivery_body(
        DeliveryBodyKey {
            execution_id: execution_id.to_string(),
            view,
        },
        || serde_json::to_vec(payload),
    );
    let mut response = match encoded {
        Ok(bytes) => {
            // Matches axum's `Json` response: the same serde bytes and the
            // same `application/json` content type, without a second buffer.
            let mut response = Response::new(Body::from(bytes));
            response
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            response
        }
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(
                CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            )],
            error.to_string(),
        )
            .into_response(),
    };
    *response.status_mut() = status;
    response
}

fn outcome_gone(execution_id: &str) -> Response {
    let mut response = StatusCode::GONE.into_response();
    if let (Some(name), Some(value)) = (header_name("x-execution-id"), header_value(execution_id)) {
        response.headers_mut().insert(name, value);
    }
    response
}

fn key_in_use() -> Response {
    let mut response = Json(ApiError {
        error: "IDEMPOTENCY_KEY_IN_USE".to_string(),
        message: "Idempotency key is still claimed by another request".to_string(),
    })
    .into_response();
    *response.status_mut() = StatusCode::CONFLICT;
    response
}

fn service_unavailable() -> Response {
    StatusCode::SERVICE_UNAVAILABLE.into_response()
}

/// Java `String.isBlank`: true when every character is Java whitespace. Java
/// excludes the non-breaking spaces U+00A0/U+2007/U+202F and does not treat
/// U+0085 as whitespace; Rust's Unicode `is_whitespace` includes them, so they
/// are excluded explicitly. A blank header is unkeyed; every nonblank key is
/// preserved byte-for-byte (Latin-1 header decoding, as Spring binds a String).
fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    // Spring's String converter joins repeated @RequestHeader values with a
    // comma and no spaces; each occurrence is Latin-1 decoded.
    let key = spring_string_header(headers, "idempotency-key")?;
    if key.chars().all(java_is_whitespace) {
        None
    } else {
        Some(key)
    }
}

/// The one caller-budget expiry path: Java counts every caller waiter whose own
/// timeout elapses, independently of the execution's later outcome. Name-scoped,
/// matching `Metrics.timeout(function)`; a closed channel is not this path.
fn caller_timeout_response(state: &AppState, function: &str, execution_id: &str) -> Response {
    state
        .invocation()
        .record_application_metric(function, crate::capacity::ApplicationMetric::Timeout);
    let mut response = Json(waiter_timeout_response(execution_id)).into_response();
    *response.status_mut() = StatusCode::REQUEST_TIMEOUT;
    if let (Some(name), Some(value)) = (header_name("x-execution-id"), header_value(execution_id)) {
        response.headers_mut().insert(name, value);
    }
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    if let Some(node) = state.invocation().waiter_execution_node(execution_id)
        && let Some(value) = header_value(&node)
    {
        response
            .headers_mut()
            .insert(crate::invocation::EXECUTION_NODE_HEADER, value);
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
        AdmissionError::Closed | AdmissionError::ClaimLost => {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        AdmissionError::QueuedInput => internal_error(),
        #[cfg(feature = "sync-queue")]
        AdmissionError::SyncQueue(rejection) => {
            let mut response = StatusCode::TOO_MANY_REQUESTS.into_response();
            insert_sync_refusal_headers(
                &mut response,
                rejection.retry_after_seconds,
                rejection.reason.label(),
            );
            response
        }
        #[cfg(feature = "sync-queue")]
        AdmissionError::SyncInternal => internal_error(),
    }
}

/// Serves a synchronous waiter's answer. A live queue-expiry answer is the
/// empty 429 with current sync headers; every other answer uses the normal
/// invocation envelope.
fn sync_waiter_response(state: &AppState, execution_id: &str, answer: &TerminalAnswer) -> Response {
    #[cfg(feature = "sync-queue")]
    if is_queue_timeout(answer) {
        return sync_timeout_refusal(state.queue().sync_retry_after_seconds());
    }
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    if let Some(crate::invocation::OffloadMetadata::AdmissionRefusal(target)) =
        &answer.offload_metadata
        && let Some(message) = answer
            .error
            .as_ref()
            .and_then(|error| error.message.as_deref())
    {
        #[derive(Serialize)]
        struct NativeRefusalResponse<'a> {
            error: &'static str,
            message: &'a str,
        }
        let mut response = encoded_invocation_response(
            state,
            execution_id,
            DeliveryViewKey::NativeAdmissionRefusal,
            StatusCode::TOO_MANY_REQUESTS,
            &NativeRefusalResponse {
                error: "OFFLOAD_FAILED",
                message,
            },
        );
        if let Some(hint) = answer
            .headers
            .as_ref()
            .and_then(|headers| headers.get("retry-after"))
            .and_then(|value| header_value(value))
        {
            response.headers_mut().insert("retry-after", hint);
        }
        if let Some(target) = header_value(target) {
            response
                .headers_mut()
                .insert("x-nanofaas-offloaded", target);
        }
        return response;
    }
    invoke_response(state, execution_id, answer, false)
}

fn fresh_sync_waiter_response(
    state: &AppState,
    execution_id: &str,
    answer: &TerminalAnswer,
    offloaded_to: Option<HeaderValue>,
) -> Response {
    let mut response = sync_waiter_response(state, execution_id, answer);
    if let Some(target) = offloaded_to {
        response
            .headers_mut()
            .insert("x-nanofaas-offloaded", target);
    }
    response
}

/// Whether a live sync waiter received the canonical queue-expiry answer.
#[cfg(feature = "sync-queue")]
fn is_queue_timeout(answer: &TerminalAnswer) -> bool {
    answer.state == TerminalState::Timeout
        && answer
            .error
            .as_ref()
            .is_some_and(|error| error.code.as_deref() == Some("QUEUE_TIMEOUT"))
}

/// Empty 429 with the current runtime Retry-After seconds and the lowercase
/// reason header, without X-Execution-Id, matching Java's exception mapping.
#[cfg(feature = "sync-queue")]
fn sync_timeout_refusal(retry_after_seconds: i32) -> Response {
    let mut response = StatusCode::TOO_MANY_REQUESTS.into_response();
    insert_sync_refusal_headers(&mut response, retry_after_seconds, "timeout");
    response
}

#[cfg(feature = "sync-queue")]
fn insert_sync_refusal_headers(response: &mut Response, retry_after_seconds: i32, reason: &str) {
    if let Some(name) = header_name("retry-after") {
        let value = HeaderValue::from_str(&retry_after_seconds.to_string())
            .expect("an integer Retry-After is a valid header value");
        response.headers_mut().insert(name, value);
    }
    if let (Some(name), Some(value)) = (header_name("x-queue-reject-reason"), header_value(reason))
    {
        response.headers_mut().insert(name, value);
    }
}

/// Java `GlobalExceptionHandler` generic 500 body for an unexpected failure,
/// including the initial queued-input retain refusal.
fn internal_error() -> Response {
    let mut response = Json(ApiError {
        error: "INTERNAL_ERROR".to_string(),
        message: "An unexpected error occurred".to_string(),
    })
    .into_response();
    *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
    response
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyReadError {
    TooLarge,
    Malformed,
}

/// Parses a trustworthy declared `Content-Length`; an absent or malformed value
/// is treated as unknown, matching the existing bounded-read behavior.
fn declared_content_length(request: &Request) -> Option<u64> {
    request
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
}

/// Unread bytes can reset HTTP/1.1 connections and hide the 413 from the client.
/// Don't invite a body with 100 Continue or wait indefinitely on a stalled sender.
async fn drain_declared_oversize(request: Request, length: u64, drain_limit: usize) {
    if length > drain_limit as u64 || request.headers().contains_key(axum::http::header::EXPECT) {
        return;
    }
    // The declared length already determines the response, including on an aborted upload.
    let _ = tokio::time::timeout(
        Duration::from_secs(1),
        drain_limited_body(request, length as usize),
    )
    .await;
}

/// Drains a refused request body without collecting it. The ingress limit is
/// enforced as frames arrive; the first overflowing frame stops the drain and
/// yields the outer filter's 413, so an oversized chunked body cannot turn a
/// rate refusal into an unbounded read. The frame and body are dropped, so no
/// JSON or payload buffer is retained.
async fn drain_limited_body(request: Request, limit: usize) -> Result<(), BodyReadError> {
    let mut body = request.into_body();
    let mut total = 0usize;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| BodyReadError::Malformed)?;
        if let Some(chunk) = frame.data_ref() {
            total = total.saturating_add(chunk.len());
            if total > limit {
                return Err(BodyReadError::TooLarge);
            }
        }
    }
    Ok(())
}

/// Returns the request headers and body under the ingress byte limit.
/// An oversized body is drained (bounded by `drain_limit`) so a chunked HTTP/1.1 connection remains
/// reusable; past that ceiling the read stops and the connection is closed.
///
/// The collected buffer starts empty and is allocated only when a non-empty
/// frame arrives. Growth is geometric but the requested capacity is capped at
/// `limit`, so a non-power-of-two ingress bound cannot be overshot by `Vec`'s
/// amortized doubling. As soon as the body crosses `limit`, the partial buffer
/// is dropped before the next drain frame is awaited; only the byte counter is
/// kept while draining. This bounds the requested allocation, not allocator RSS
/// or total concurrent ingress memory.
async fn read_limited_body(
    request: Request,
    limit: usize,
    drain_limit: usize,
) -> Result<(HeaderMap, Vec<u8>), BodyReadError> {
    if let Some(length) = declared_content_length(&request)
        && length > limit as u64
    {
        drain_declared_oversize(request, length, drain_limit).await;
        return Err(BodyReadError::TooLarge);
    }
    let (axum::http::request::Parts { headers, .. }, mut body) = request.into_parts();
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
                    // Release the partial copy before awaiting the next drain
                    // frame; an oversized body must not retain it.
                    collected = Vec::new();
                } else {
                    append_within_limit(&mut collected, chunk, limit);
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
        Ok((headers, collected))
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
        .split_once(';')
        .map_or(content_type, |(media, _)| media)
        .trim();
    let Some((kind, subtype)) = media_type.split_once('/') else {
        return false;
    };
    kind.eq_ignore_ascii_case("application")
        && (subtype.eq_ignore_ascii_case("json")
            || subtype
                .rsplit_once('+')
                .is_some_and(|(_, suffix)| suffix.eq_ignore_ascii_case("json")))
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

fn not_found() -> Response {
    api_error(
        StatusCode::NOT_FOUND,
        "FUNCTION_NOT_FOUND",
        "Function not found",
    )
}

/// Java `GlobalExceptionHandler`: a durable record whose provider application
/// could not be verified is a 409 with `FUNCTION_APPLICATION_PENDING`.
fn function_application_pending(name: &str, reason: &str) -> Response {
    api_error(
        StatusCode::CONFLICT,
        "FUNCTION_APPLICATION_PENDING",
        &format!(
            "Function '{name}' is unavailable while provider application is pending: {reason}"
        ),
    )
}

fn function_removal_pending(name: &str, remaining_resources: &[String]) -> Response {
    api_error(
        StatusCode::CONFLICT,
        "FUNCTION_REMOVAL_PENDING",
        &removal_pending_message(name, remaining_resources),
    )
}

fn catalog_fail_closed() -> Response {
    api_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "SERVICE_UNAVAILABLE",
        "Function catalog commit state is uncertain; readiness is DOWN",
    )
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    all(feature = "containerd-backend", target_os = "linux")
))]
fn image_registry_unavailable(image: &str, details: &str) -> Response {
    api_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "IMAGE_REGISTRY_UNAVAILABLE",
        &format!("Unable to validate image in registry: {image} ({details})"),
    )
}

fn mutation_error_response(error: MutationError) -> Response {
    match error {
        MutationError::Registry(RegistryError::Duplicate) => api_error(
            StatusCode::CONFLICT,
            "FUNCTION_ALREADY_EXISTS",
            "Function already exists",
        ),
        MutationError::Registry(RegistryError::CountCapacity) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "Function registry count capacity exceeded",
        ),
        MutationError::Registry(RegistryError::ByteCapacity) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "Function registry byte capacity exceeded",
        ),
        MutationError::Registry(RegistryError::GenerationExhausted) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "Function generation identifiers exhausted",
        ),
        MutationError::Registry(RegistryError::NotFound) | MutationError::NotFound => not_found(),
        MutationError::Registry(RegistryError::Pending { name, reason }) => {
            function_application_pending(&name, &reason)
        }
        MutationError::Registry(RegistryError::RemovalPending {
            name,
            remaining_resources,
        }) => function_removal_pending(&name, &remaining_resources),
        #[cfg(offload_one_shot)]
        MutationError::ReplicaControlOwned { function } => api_error(
            StatusCode::CONFLICT,
            "REPLICA_CONTROL_OWNED",
            &format!("Replica control is exclusively owned for function '{function}'"),
        ),
        MutationError::Registry(RegistryError::ManagedUnavailable { reason, .. }) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            &reason,
        ),
        MutationError::Registry(RegistryError::InvalidUpdate { message }) => {
            api_error(StatusCode::BAD_REQUEST, "BAD_REQUEST", &message)
        }
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        ))]
        MutationError::Provider => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            "An unexpected error occurred",
        ),
        MutationError::ProviderUnavailable { function } => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            &format!("No managed deployment provider available for function '{function}'"),
        ),
        #[cfg(any(
            all(test, unix),
            feature = "container-deployment-provider",
            all(feature = "containerd-backend", target_os = "linux")
        ))]
        MutationError::ImageRegistryUnavailable { image, details } => {
            image_registry_unavailable(&image, &details)
        }
        #[cfg(any(test, feature = "k8s-deployment-provider"))]
        MutationError::ImageValidation { image, error } => match error {
            ImageValidationError::NotFound => api_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "IMAGE_NOT_FOUND",
                &format!("Image not found in registry: {image}"),
            ),
            ImageValidationError::AuthRequired => api_error(
                StatusCode::FAILED_DEPENDENCY,
                "IMAGE_PULL_AUTH_REQUIRED",
                &format!("Image pull authentication failed for: {image}"),
            ),
            ImageValidationError::RegistryUnavailable(details) => {
                image_registry_unavailable(&image, &details)
            }
            ImageValidationError::Backend | ImageValidationError::InvalidIdentity => {
                internal_error()
            }
        },
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        ))]
        MutationError::Unsupported(message) => {
            api_error(StatusCode::BAD_REQUEST, "BAD_REQUEST", &message)
        }
        MutationError::Busy => {
            let mut response = api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "SERVICE_UNAVAILABLE",
                "Function catalog mutation queue is saturated",
            );
            if let Some(name) = header_name("retry-after") {
                response
                    .headers_mut()
                    .insert(name, HeaderValue::from_static("1"));
            }
            response
        }
        MutationError::Closed => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "Control plane is shutting down",
        ),
        MutationError::SaveFailed(message) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            &format!("Function catalog could not be written: {message}"),
        ),
        MutationError::CommitUncertain(message) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            &format!("Function catalog commit state is uncertain; readiness is DOWN: {message}"),
        ),
    }
}

pub(crate) fn api_error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(ApiError {
            error: code.to_string(),
            message: message.to_string(),
        }),
    )
        .into_response()
}

/// Spring 7.1 `AbstractMessageReaderArgumentResolver.handleReadError` maps a
/// `DataBufferLimitException` to `ContentTooLargeException`, whose controller
/// advice body is this JSON. Invocation and enqueue keep their distinct empty
/// 413 from the invocation filter.
fn content_too_large() -> Response {
    api_error(
        StatusCode::PAYLOAD_TOO_LARGE,
        "CONTENT_TOO_LARGE",
        "Request error",
    )
}

fn rejection_response(rejection: JsonRejection) -> Response {
    let status = rejection.status();
    if status == StatusCode::PAYLOAD_TOO_LARGE {
        return content_too_large();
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, Bytes};
    use hyper::body::{Body as HttpBody, Frame};
    use std::fmt;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    #[tokio::test]
    async fn validation_and_bad_request_errors_keep_their_public_field_order() {
        for (response, expected) in [
            (
                validation_error(vec!["name is required".into()]),
                r#"{"error":"VALIDATION_ERROR","message":"Request validation failed","details":["name is required"]}"#,
            ),
            (
                bad_request(),
                r#"{"error":"BAD_REQUEST","message":"Invalid request"}"#,
            ),
        ] {
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            assert_eq!(body.as_ref(), expected.as_bytes());
        }
    }

    #[cfg(feature = "k8s-deployment-provider")]
    #[tokio::test]
    async fn provider_mutation_errors_keep_their_public_status_and_code() {
        let image = "example.invalid/echo:v1";
        for (failure, status, code, message_part) in [
            (
                MutationError::Provider,
                500,
                "INTERNAL_ERROR",
                "unexpected error",
            ),
            (
                MutationError::ImageValidation {
                    image: image.into(),
                    error: ImageValidationError::NotFound,
                },
                422,
                "IMAGE_NOT_FOUND",
                image,
            ),
            (
                MutationError::ImageValidation {
                    image: image.into(),
                    error: ImageValidationError::AuthRequired,
                },
                424,
                "IMAGE_PULL_AUTH_REQUIRED",
                image,
            ),
            (
                MutationError::Registry(RegistryError::RemovalPending {
                    name: "echo".into(),
                    remaining_resources: vec!["nanofaas-echo-r2".into()],
                }),
                409,
                "FUNCTION_REMOVAL_PENDING",
                "nanofaas-echo-r2",
            ),
        ] {
            let response = mutation_error_response(failure);
            assert_eq!(response.status().as_u16(), status);
            let body = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            let error: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(error["error"], code);
            assert!(
                error["message"].as_str().unwrap().contains(message_part),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn pending_application_conflict_names_the_function_and_reason() {
        let response = function_application_pending("echo", "reconcile failed");
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["error"], "FUNCTION_APPLICATION_PENDING");
        let message = error["message"].as_str().unwrap();
        assert!(message.contains("echo"), "{message}");
        assert!(message.contains("reconcile failed"), "{message}");
    }

    #[cfg(feature = "forecasting")]
    #[tokio::test(start_paused = true)]
    async fn forecasting_observes_only_external_valid_ingress_for_the_active_generation() {
        use crate::execution_runtime_api::FunctionGeneration;
        use crate::forecast_observations::{ForecastModel, ForecastObservations, ForecastSettings};
        use std::sync::atomic::AtomicU64;
        use std::time::Duration;
        use tower::ServiceExt;

        const WINDOW: u64 = 10_000_000_000;
        static NOW: AtomicU64 = AtomicU64::new(0);
        let observations = ForecastObservations::new(ForecastSettings {
            window: Duration::from_secs(10),
            max_age: Duration::from_secs(10),
            max_functions: 2,
            history: 8,
            alpha: 1.0,
        })
        .unwrap();
        let state = AppState::new(crate::config::Config {
            experimental_in_memory: true,
            ..crate::config::Config::default()
        })
        .await
        .unwrap()
        .with_forecasting(
            observations,
            Arc::new(
                crate::forecast_oracle::OracleForecastStore::new(Duration::from_secs(10)).unwrap(),
            ),
            || i128::from(NOW.load(Ordering::Relaxed)),
        );
        let app = router(state.clone());
        let register = || {
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"name":"echo","image":"unused","executionMode":"ECHO"}"#,
                ))
                .unwrap()
        };
        assert_eq!(
            app.clone().oneshot(register()).await.unwrap().status(),
            StatusCode::CREATED
        );
        state.start_background();
        tokio::task::yield_now().await;
        let generation = state
            .invocation()
            .capacity()
            .active_generation("echo")
            .unwrap();

        let send = |path, body: &'static str, forwarded| {
            let mut request = Request::post(path).header("content-type", "application/json");
            if forwarded {
                request = request.header("X-NanoFaaS-Offload-Hop", "1");
            }
            app.clone().oneshot(request.body(Body::from(body)).unwrap())
        };
        let snapshot = |generation: &FunctionGeneration| {
            let now = i128::from(NOW.load(Ordering::Relaxed));
            state
                .forecast_sample(generation, ForecastModel::Ewma, now)
                .unwrap()
                .estimate(now, now + i128::from(WINDOW), now)
        };
        let invoke = "/v1/functions/echo:invoke";
        let enqueue = "/v1/functions/echo:enqueue";
        let valid = r#"{"input":1}"#;

        for (path, body, status) in [
            (invoke, "invalid", StatusCode::BAD_REQUEST),
            (enqueue, r#"{"input":null}"#, StatusCode::BAD_REQUEST),
            ("/v1/functions/missing:invoke", valid, StatusCode::NOT_FOUND),
        ] {
            assert_eq!(send(path, body, false).await.unwrap().status(), status);
        }
        NOW.store(WINDOW, Ordering::Relaxed);
        assert_eq!(snapshot(&generation).rate, None);
        assert_eq!(snapshot(&generation).revision, 1);
        let missing = FunctionGeneration::new("missing", 1).unwrap();
        assert_eq!(snapshot(&missing).rate, None);

        for forwarded in [false, false, true] {
            assert_eq!(
                send(invoke, valid, forwarded).await.unwrap().status(),
                StatusCode::OK
            );
        }
        NOW.store(2 * WINDOW, Ordering::Relaxed);
        assert_eq!(snapshot(&generation).rate, Some(0.2));

        let enqueue_status = if cfg!(any(feature = "async-queue", external_queue)) {
            StatusCode::ACCEPTED
        } else {
            StatusCode::NOT_IMPLEMENTED
        };
        for forwarded in [false, true] {
            assert_eq!(
                send(enqueue, valid, forwarded).await.unwrap().status(),
                enqueue_status
            );
        }
        NOW.store(3 * WINDOW, Ordering::Relaxed);
        assert_eq!(snapshot(&generation).rate, Some(0.1));

        state.remove_function("echo").await.unwrap();
        assert_eq!(
            app.clone().oneshot(register()).await.unwrap().status(),
            StatusCode::CREATED
        );
        let replacement = state
            .invocation()
            .capacity()
            .active_generation("echo")
            .unwrap();
        assert!(replacement.id > generation.id);
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(snapshot(&generation).rate, None);
        assert_eq!(snapshot(&replacement).rate, None);
        assert_eq!(
            send(invoke, valid, false).await.unwrap().status(),
            StatusCode::OK
        );
        NOW.store(4 * WINDOW, Ordering::Relaxed);
        assert_eq!(snapshot(&replacement).rate, Some(0.1));
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }

    #[cfg(feature = "forecasting")]
    #[tokio::test]
    async fn forecasting_counts_one_arrival_for_a_retried_http_invocation() {
        #[cfg(queue_runtime)]
        use crate::config::AdmissionProfile;
        use crate::config::Config;
        use crate::forecast_observations::{ForecastModel, ForecastObservations, ForecastSettings};
        use std::sync::atomic::AtomicU64;
        use std::time::Duration;
        use tower::ServiceExt;

        const WINDOW_NANOS: u64 = 10_000_000_000;
        static NOW: AtomicU64 = AtomicU64::new(0);
        let window = Duration::from_secs(10);
        let observations = ForecastObservations::new(ForecastSettings {
            window,
            max_age: window,
            max_functions: 1,
            history: 8,
            alpha: 1.0,
        })
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/invoke", listener.local_addr().unwrap());
        let attempts = Arc::new(AtomicUsize::new(0));
        let upstream_attempts = Arc::clone(&attempts);
        let upstream = Router::new().route(
            "/invoke",
            axum::routing::post(move || {
                let attempt = upstream_attempts.fetch_add(1, Ordering::Relaxed);
                async move {
                    if attempt == 0 {
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(serde_json::json!("retry")),
                        )
                    } else {
                        (StatusCode::OK, Json(serde_json::json!("recovered")))
                    }
                }
            }),
        );
        let upstream = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });

        let state = AppState::new(Config {
            experimental_in_memory: true,
            // Queue builds must publish retries through the engine.
            #[cfg(queue_runtime)]
            admission_profile: AdmissionProfile::FunctionQueue,
            #[cfg(queue_runtime)]
            async_enabled: true,
            retry_initial_backoff: Duration::from_millis(5),
            retry_max_backoff: Duration::from_millis(5),
            ..Config::default()
        })
        .await
        .unwrap()
        .with_forecasting(
            observations,
            Arc::new(crate::forecast_oracle::OracleForecastStore::new(window).unwrap()),
            || i128::from(NOW.load(Ordering::Relaxed)),
        );
        let app = router(state.clone());
        let post = |path, body: Value| {
            Request::post(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let response = app
            .clone()
            .oneshot(post(
                "/v1/functions",
                serde_json::json!({
                    "name":"echo", "image":"unused", "executionMode":"EXTERNAL",
                    "endpointUrl":endpoint, "maxRetries":1,
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let generation = state
            .invocation()
            .capacity()
            .active_generation("echo")
            .unwrap();
        state.start_background();

        let response = tokio::time::timeout(
            Duration::from_secs(5),
            app.oneshot(post(
                "/v1/functions/echo:invoke",
                serde_json::json!({"input":"payload"}),
            )),
        )
        .await
        .expect("the retried invocation must complete")
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let answer: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(answer["status"], "success");
        assert_eq!(answer["output"], "recovered");
        assert_eq!(attempts.load(Ordering::Relaxed), 2);

        // Both attempts ran while the observation clock was in the same window.
        NOW.store(WINDOW_NANOS, Ordering::Relaxed);
        let now = i128::from(WINDOW_NANOS);
        let forecast = state
            .forecast_sample(&generation, ForecastModel::Ewma, now)
            .unwrap();
        assert_eq!(forecast.estimate(now, 2 * now, now).rate, Some(0.1));

        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
        upstream.abort();
        assert!(upstream.await.unwrap_err().is_cancelled());
    }

    #[derive(Debug)]
    struct TestBodyError;

    impl fmt::Display for TestBodyError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("test body error")
        }
    }

    impl std::error::Error for TestBodyError {}

    /// Test-only frame source. Each item becomes one data frame; `Err` makes the
    /// next poll fail. The poll counter proves how far the reader advanced.
    struct FrameBody {
        frames: std::vec::IntoIter<Result<Bytes, TestBodyError>>,
        polls: Arc<AtomicUsize>,
    }

    impl HttpBody for FrameBody {
        type Data = Bytes;
        type Error = TestBodyError;

        fn poll_frame(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            let this = self.get_mut();
            this.polls.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(this.frames.next().map(|item| item.map(Frame::data)))
        }
    }

    fn framed_body(frames: Vec<Result<Bytes, TestBodyError>>, polls: Arc<AtomicUsize>) -> Body {
        Body::new(FrameBody {
            frames: frames.into_iter(),
            polls,
        })
    }

    fn framed_request(
        frames: Vec<Result<Bytes, TestBodyError>>,
        polls: Arc<AtomicUsize>,
    ) -> Request {
        Request::builder()
            .uri("/test")
            .body(framed_body(frames, polls))
            .expect("valid test request")
    }

    #[test]
    fn literal_matrix_parameters_are_stripped_per_raw_segment() {
        for (raw, expected) in [
            ("/v1/functions/foo:invoke;v=1", "/v1/functions/foo:invoke"),
            ("/v1;v=1/functions/foo:invoke", "/v1/functions/foo:invoke"),
            ("/v1/functions/foo;bar:invoke", "/v1/functions/foo"),
            (
                "/v1/functions/foo:invoke;bar=%3Aenqueue",
                "/v1/functions/foo:invoke",
            ),
        ] {
            assert_eq!(strip_matrix_parameters(raw).as_ref(), expected, "{raw}");
        }
    }

    #[test]
    fn encoded_semicolon_is_preserved_as_part_of_the_segment_value() {
        for raw in [
            "/v1/functions/foo%3Bbar:invoke",
            "/v1/functions/foo%2Fbar:invoke",
        ] {
            assert!(
                matches!(strip_matrix_parameters(raw), Cow::Borrowed(_)),
                "{raw}"
            );
            assert_eq!(strip_matrix_parameters(raw).as_ref(), raw, "{raw}");
        }
    }

    #[test]
    fn normalization_preserves_the_query_and_encoded_semicolon() {
        let request = Request::builder()
            .uri("/v1/functions/foo:invoke;v=1?x=%3B;y=2")
            .body(Body::empty())
            .expect("valid test request");
        let normalized = normalize_matrix_parameters(request);
        assert_eq!(
            normalized
                .uri()
                .path_and_query()
                .expect("path and query")
                .as_str(),
            "/v1/functions/foo:invoke?x=%3B;y=2"
        );
    }

    #[test]
    fn normalization_leaves_a_uri_without_literal_semicolon_unchanged() {
        let request = Request::builder()
            .uri("/v1/functions/foo%3Bbar:invoke?x=1")
            .body(Body::empty())
            .expect("valid test request");
        let normalized = normalize_matrix_parameters(request);
        assert_eq!(
            normalized
                .uri()
                .path_and_query()
                .expect("path and query")
                .as_str(),
            "/v1/functions/foo%3Bbar:invoke?x=1"
        );
    }

    #[tokio::test]
    async fn read_limited_body_preserves_multiframe_content_and_length() {
        let polls = Arc::new(AtomicUsize::new(0));
        let frames = vec![
            Ok(Bytes::from_static(b"{\"input\":\"")),
            Ok(Bytes::from_static(b"multi")),
            Ok(Bytes::from_static(br#"frame"}"#)),
        ];
        let mut request = framed_request(frames, Arc::clone(&polls));
        request
            .headers_mut()
            .append("x-test", HeaderValue::from_static("first"));
        request
            .headers_mut()
            .append("x-test", HeaderValue::from_static("second"));
        let (headers, collected) = read_limited_body(request, 64, 4096)
            .await
            .expect("multiframe body within the limit");
        assert!(headers.get_all("x-test").iter().eq(["first", "second"]));
        assert_eq!(collected.as_slice(), br#"{"input":"multiframe"}"#);
        assert_eq!(collected.len(), 22);
        assert!(collected.capacity() <= 64, "{collected:?}");
        assert_eq!(polls.load(Ordering::SeqCst), 4, "three frames plus EOF");

        let polls = Arc::new(AtomicUsize::new(0));
        let frames = vec![
            Ok(Bytes::from(vec![b'a'; 32])),
            Ok(Bytes::from(vec![b'b'; 32])),
        ];
        let (_, collected) =
            read_limited_body(framed_request(frames, Arc::clone(&polls)), 64, 4096)
                .await
                .expect("exactly 64 bytes across frames");
        assert_eq!(collected.len(), 64);
        assert_eq!(&collected[..32], &[b'a'; 32]);
        assert_eq!(&collected[32..], &[b'b'; 32]);
        assert!(collected.capacity() <= 64, "{collected:?}");
    }

    #[tokio::test]
    async fn read_limited_body_allocates_nothing_before_data() {
        let polls = Arc::new(AtomicUsize::new(0));
        let (_, collected) =
            read_limited_body(framed_request(Vec::new(), Arc::clone(&polls)), 64, 4096)
                .await
                .expect("empty body");
        assert_eq!(collected.len(), 0);
        assert_eq!(collected.capacity(), 0, "no allocation before data");
        assert_eq!(polls.load(Ordering::SeqCst), 1, "one EOF poll");

        let polls = Arc::new(AtomicUsize::new(0));
        let frames = vec![Ok(Bytes::new()), Ok(Bytes::new())];
        let (_, collected) =
            read_limited_body(framed_request(frames, Arc::clone(&polls)), 64, 4096)
                .await
                .expect("zero-length frames");
        assert_eq!(collected.len(), 0);
        assert_eq!(collected.capacity(), 0, "empty frames allocate nothing");
    }

    #[tokio::test]
    async fn read_limited_body_caps_growth_at_a_non_power_of_two_limit() {
        // Amortized doubling would request 1_200 or 1_998 bytes here; the
        // requested capacity must never exceed the configured 1_000-byte limit.
        for sizes in [vec![600usize, 400], vec![999, 1]] {
            let polls = Arc::new(AtomicUsize::new(0));
            let frames = sizes
                .iter()
                .map(|size| Ok(Bytes::from(vec![b'x'; *size])))
                .collect();
            let (_, collected) = read_limited_body(framed_request(frames, polls), 1_000, 4096)
                .await
                .expect("body at the non-power-of-two limit");
            assert_eq!(collected.len(), 1_000, "{sizes:?}");
            assert!(
                collected.capacity() <= 1_000,
                "requested capacity {} exceeds the limit for {sizes:?}",
                collected.capacity()
            );
        }

        // Many one-byte frames would double 64 -> 128 on the final byte.
        let polls = Arc::new(AtomicUsize::new(0));
        let frames = (0..65).map(|_| Ok(Bytes::from_static(b"x"))).collect();
        let (_, collected) = read_limited_body(framed_request(frames, polls), 65, 4096)
            .await
            .expect("65 one-byte frames");
        assert_eq!(collected.len(), 65);
        assert!(
            collected.capacity() <= 65,
            "requested capacity {} exceeds the limit",
            collected.capacity()
        );
    }

    #[tokio::test]
    async fn read_limited_body_drains_after_oversize_and_stops_at_the_ceiling() {
        let polls = Arc::new(AtomicUsize::new(0));
        let frames = vec![
            Ok(Bytes::from(vec![b'a'; 40])),
            Ok(Bytes::from(vec![b'b'; 40])),
            Ok(Bytes::from(vec![b'c'; 10])),
        ];
        let error = read_limited_body(framed_request(frames, Arc::clone(&polls)), 64, 4096)
            .await
            .expect_err("80 bytes exceed the 64-byte limit");
        assert_eq!(error, BodyReadError::TooLarge);
        assert_eq!(
            polls.load(Ordering::SeqCst),
            4,
            "the drain must continue through EOF"
        );

        let polls = Arc::new(AtomicUsize::new(0));
        let frames = vec![
            Ok(Bytes::from(vec![b'a'; 100])),
            Ok(Bytes::from(vec![b'b'; 100])),
            Ok(Bytes::from(vec![b'c'; 10])),
        ];
        let error = read_limited_body(framed_request(frames, Arc::clone(&polls)), 64, 128)
            .await
            .expect_err("the drain ceiling must stop the read");
        assert_eq!(error, BodyReadError::TooLarge);
        assert_eq!(
            polls.load(Ordering::SeqCst),
            2,
            "the frame past the drain ceiling must not be polled"
        );
    }

    #[tokio::test]
    async fn declared_oversize_drains_only_within_the_byte_budget() {
        for (length, expected_polls) in [(65, 2), (128, 2), (129, 0)] {
            let polls = Arc::new(AtomicUsize::new(0));
            let request = Request::builder()
                .header(CONTENT_LENGTH, length.to_string())
                .body(framed_body(
                    vec![Ok(Bytes::from(vec![b'a'; length]))],
                    Arc::clone(&polls),
                ))
                .unwrap();
            let error = read_limited_body(request, 64, 128).await.unwrap_err();
            assert_eq!(error, BodyReadError::TooLarge);
            assert_eq!(
                polls.load(Ordering::SeqCst),
                expected_polls,
                "length {length}"
            );
        }
    }

    #[tokio::test]
    async fn read_limited_body_prechecks_declared_length_without_reading() {
        let polls = Arc::new(AtomicUsize::new(0));
        let request = Request::builder()
            .uri("/test")
            .header(CONTENT_LENGTH, "65")
            .header("expect", "100-continue")
            .body(framed_body(
                vec![Ok(Bytes::from(vec![b'a'; 65]))],
                Arc::clone(&polls),
            ))
            .expect("valid test request");
        let error = read_limited_body(request, 64, 4096)
            .await
            .expect_err("declared oversize is refused before reading");
        assert_eq!(error, BodyReadError::TooLarge);
        assert_eq!(polls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn read_limited_body_keeps_malformed_precedence_after_oversize() {
        let polls = Arc::new(AtomicUsize::new(0));
        let frames = vec![Ok(Bytes::from(vec![b'a'; 70])), Err(TestBodyError)];
        let error = read_limited_body(framed_request(frames, Arc::clone(&polls)), 64, 4096)
            .await
            .expect_err("transport failure wins over the collected oversize");
        assert_eq!(error, BodyReadError::Malformed);
        assert_eq!(polls.load(Ordering::SeqCst), 2);
    }

    #[cfg(queue_runtime)]
    #[test]
    fn replay_accounting_helper_counts_repeated_observations_once() {
        let shared = crate::invocation::InvocationShared::new(crate::Config {
            experimental_in_memory: true,
            ..crate::Config::default()
        })
        .unwrap();
        shared.capacity().register("fn", 1).unwrap();
        let mut counted = false;
        record_replay_once(
            &shared,
            &mut counted,
            "fn",
            crate::invocation::InvocationKind::Sync,
        );
        // Repeated helper observations must count once. This unit test does
        // not force an actual lookup/subscription interleaving.
        record_replay_once(
            &shared,
            &mut counted,
            "fn",
            crate::invocation::InvocationKind::Sync,
        );
        assert_eq!(
            crate::core_api::WorkloadMetricsSource::queue_metric_snapshot(
                shared.capacity().as_ref()
            )["fn"]
                .counters
                .replayed,
            [1, 0]
        );
    }

    #[tokio::test]
    async fn generation_exhaustion_maps_to_service_unavailable() {
        let response =
            mutation_error_response(MutationError::Registry(RegistryError::GenerationExhausted));
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("JSON body");
        assert_eq!(
            value,
            serde_json::json!({
                "error": "SERVICE_UNAVAILABLE",
                "message": "Function generation identifiers exhausted",
            })
        );
    }
}

#[cfg(all(test, queue_runtime))]
#[path = "../../../app/tests/support/queued_initial_generation_root_review.rs"]
mod queued_initial_generation_root_review;
