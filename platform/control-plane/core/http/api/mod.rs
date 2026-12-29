//! Public module routes. Handlers and their state stay with the feature.
use axum::{
    Router,
    handler::Handler,
    routing::{delete, get, post, put},
};

pub const P2P_PREFIX: &str = "/v1/admin/p2p";

pub fn forecast_trace<
    R: Clone + Send + Sync + 'static,
    S: Clone + Send + Sync + 'static,
    Summary: 'static,
    Upload: 'static,
>(
    summary: impl Handler<Summary, S>,
    upload: impl Handler<Upload, S>,
    state: S,
) -> Router<R> {
    Router::new()
        .route("/v1/admin/forecasting/trace", get(summary).put(upload))
        .with_state(state)
}

pub fn runtime_config<
    R: Clone + Send + Sync + 'static,
    S: Clone + Send + Sync + 'static,
    Snapshot: 'static,
    Namespace: 'static,
    Apply: 'static,
    Validate: 'static,
>(
    snapshot: impl Handler<Snapshot, S>,
    namespace: impl Handler<Namespace, S>,
    apply: impl Handler<Apply, S>,
    validate: impl Handler<Validate, S>,
    body_limit: usize,
    state: S,
) -> Router<R> {
    Router::new()
        .route("/v1/admin/runtime-config", get(snapshot))
        .route(
            "/v1/admin/runtime-config/{namespace}",
            get(namespace).patch(apply),
        )
        .route(
            "/v1/admin/runtime-config/{namespace}/validate",
            post(validate),
        )
        .layer(axum::extract::DefaultBodyLimit::max(body_limit))
        .with_state(state)
}

pub fn profile<
    R: Clone + Send + Sync + 'static,
    S: Clone + Send + Sync + 'static,
    Upload: 'static,
>(
    upload: impl Handler<Upload, S>,
    state: S,
) -> Router<R> {
    Router::new()
        .route("/v1/admin/offload/one-shot/profiles/{id}", put(upload))
        .with_state(state)
}

pub fn one_shot<
    R: Clone + Send + Sync + 'static,
    S: Clone + Send + Sync + 'static,
    Replace: 'static,
    Status: 'static,
    Events: 'static,
    Prepare: 'static,
    Clock: 'static,
    Drain: 'static,
    Session: 'static,
    Activate: 'static,
    Start: 'static,
>(
    replace: impl Handler<Replace, S>,
    status: impl Handler<Status, S>,
    events: impl Handler<Events, S>,
    prepare: impl Handler<Prepare, S>,
    clock: impl Handler<Clock, S>,
    drain: impl Handler<Drain, S>,
    session: impl Handler<Session, S>,
    activate: impl Handler<Activate, S>,
    start: impl Handler<Start, S>,
    state: S,
) -> Router<R> {
    Router::new()
        .route("/v1/admin/offload/one-shot/config", put(replace))
        .route("/v1/admin/offload/one-shot/status", get(status))
        .route(
            "/v1/admin/offload/one-shot/epochs/{epoch}/events",
            get(events),
        )
        .route(
            "/v1/admin/offload/one-shot/epochs/{epoch}/prepare",
            post(prepare),
        )
        .route("/v1/admin/offload/one-shot/clock-health", put(clock))
        .route("/v1/admin/offload/one-shot/drain-and-release", post(drain))
        .merge(sessions(session, activate, start))
        .with_state(state)
}

pub fn sessions<
    S: Clone + Send + Sync + 'static,
    Prepare: 'static,
    Activate: 'static,
    Start: 'static,
>(
    prepare: impl Handler<Prepare, S>,
    activate: impl Handler<Activate, S>,
    start: impl Handler<Start, S>,
) -> Router<S> {
    Router::new()
        .route(
            "/v1/admin/offload/one-shot/sessions/{sessionId}/epochs/{epoch}/prepare",
            post(prepare),
        )
        .route(
            "/v1/admin/offload/one-shot/sessions/{sessionId}/epochs/{epoch}/activate",
            post(activate),
        )
        .route(
            "/v1/admin/offload/one-shot/sessions/{sessionId}/start",
            post(start),
        )
}

pub fn peers<R: Clone + Send + Sync + 'static, S: Clone + Send + Sync + 'static, List: 'static>(
    list: impl Handler<List, S>,
    state: S,
) -> Router<R> {
    Router::new()
        .route("/v1/admin/p2p/peers", get(list))
        .with_state(state)
}

pub fn peer_details<
    List: 'static,
    S: Clone + Send + Sync + 'static,
    SetMode: 'static,
    Information: 'static,
>(
    list: impl Handler<List, ()>,
    set_mode: impl Handler<SetMode, S>,
    information: impl Handler<Information, S>,
) -> Router<S> {
    peers(list, ())
        .route("/v1/admin/p2p/peers/{id}", put(set_mode))
        .route("/v1/admin/p2p/peers/{id}/information", get(information))
}

pub fn node_information<S: Clone + Send + Sync + 'static, Local: 'static>(
    local: impl Handler<Local, S>,
) -> Router<S> {
    Router::new().route("/v1/admin/p2p/information", get(local))
}

pub fn membership<
    S: Clone + Send + Sync + 'static,
    Config: 'static,
    Change: 'static,
    Clear: 'static,
    State: 'static,
    Participate: 'static,
>(
    local: Router<S>,
    remote: Router<S>,
    config: impl Handler<Config, S>,
    change: impl Handler<Change, S>,
    clear: impl Handler<Clear, S>,
    state: impl Handler<State, S>,
    participate: impl Handler<Participate, S>,
) -> Router<S> {
    local
        .merge(remote)
        .route("/v1/admin/p2p/config", get(config).patch(change))
        .route("/v1/admin/p2p/overrides", delete(clear))
        .route("/v1/admin/p2p/state", get(state).put(participate))
}
