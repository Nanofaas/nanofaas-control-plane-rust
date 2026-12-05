//! Administrative HTTP boundary for the logical session.

use std::{collections::BTreeMap, sync::Arc};

use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use serde::Serialize;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};

use super::clock_health::ClockSample;
use super::prepare_service::{Members, Membership, PeerContact, Prepare, PrepareError};
use super::{
    ActivationFailure, ActivationTicket, Administration, ClockHealth, Command, Configure,
    ConfigureError, LogicalEpochService,
};
use crate::AppState;
use crate::offload_actuation::ActivationOutcome;
use crate::offload_epoch_lifecycle::RouteView;
use crate::offload_profile_http::{conflict, document, invalid, json_revision, require_json};
use crate::offload_routing_plan::{FunctionPlan, RoutingPlan};
use crate::offload_settings::{LogicalWindow, MAX_BYTES, OneShotSettings};

#[derive(Clone)]
struct Admin {
    commands: mpsc::Sender<Command>,
    activation: watch::Receiver<Option<ActivationTicket>>,
    session: String,
    local: PeerContact,
    membership: Membership,
    preparation: Arc<Semaphore>,
    administration: watch::Receiver<Administration>,
    routes: RouteView,
    state: AppState,
    clock: Arc<ClockHealth>,
}

impl LogicalEpochService {
    pub(crate) fn administrative_routes(
        &self,
        local: PeerContact,
        membership: impl Fn() -> Members + Send + Sync + 'static,
    ) -> Router {
        Router::new()
            .route("/v1/admin/offload/one-shot/config", put(replace))
            .route("/v1/admin/offload/one-shot/status", get(status))
            .route("/v1/admin/offload/one-shot/clock-health", put(clock_health))
            .route(
                "/v1/admin/offload/one-shot/drain-and-release",
                post(drain_and_release),
            )
            .route(
                "/v1/admin/offload/one-shot/sessions/{session}/epochs/{epoch}/prepare",
                post(prepare),
            )
            .route(
                "/v1/admin/offload/one-shot/sessions/{session}/epochs/{epoch}/activate",
                post(activate),
            )
            .with_state(Admin {
                commands: self.commands.clone(),
                activation: self.current.clone(),
                session: self.session.clone(),
                local,
                membership: Arc::new(membership),
                preparation: Arc::clone(&self.preparation),
                administration: self.administration.clone(),
                routes: self.route_view(),
                state: self.state.clone(),
                clock: Arc::clone(&self.clock),
            })
    }
}

async fn drain_and_release(State(admin): State<Admin>) -> Response {
    let Ok(permit) = admin.preparation.try_acquire_owned() else {
        return conflict();
    };
    if admin
        .activation
        .borrow()
        .as_ref()
        .is_some_and(|ticket| *ticket.request.borrow() && ticket.outcome.borrow().is_none())
    {
        return Json(false).into_response();
    }
    let (reply, result) = oneshot::channel();
    if admin
        .commands
        .send(Command::DrainAndRelease { permit, reply })
        .await
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match result.await {
        Ok(released) => Json(released).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn prepare(
    State(admin): State<Admin>,
    Path((session, epoch)): Path<(String, String)>,
    request: Request,
) -> Response {
    let Ok(Some(epoch)) = crate::spring_number::spring_long(&epoch) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if let Err(status) = require_json(request.headers()) {
        return status.into_response();
    }
    let body = match document(request, MAX_BYTES).await {
        Ok(body) => body,
        Err(status) => return status.into_response(),
    };
    let Ok(permit) = admin.preparation.try_acquire_owned() else {
        return conflict();
    };
    let window =
        match tokio::task::spawn_blocking(move || serde_json::from_slice::<LogicalWindow>(&body))
            .await
        {
            Ok(Ok(window)) => window,
            Ok(Err(_)) => return invalid("invalid logical window"),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
    let (reply, result) = oneshot::channel();
    if admin
        .commands
        .send(Command::Prepare(Prepare {
            session,
            epoch,
            window,
            incarnation: admin.local.incarnation,
            membership: admin.membership,
            permit,
            reply,
        }))
        .await
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match result.await {
        Ok(Ok(desired)) => Json(Report {
            status: "NEGOTIATED",
            plan: None,
            desired_replicas: &desired,
            ready_replicas: &BTreeMap::new(),
            reason: Some("negotiated; explicit activation required"),
            prepared_at: jiff::Timestamp::now().to_string(),
            diagnostics: [],
        })
        .into_response(),
        Ok(Err(PrepareError::Invalid(message))) => invalid(message),
        Ok(Err(PrepareError::Conflict)) => conflict(),
        Ok(Err(PrepareError::Failed(reason))) => failed(reason, jiff::Timestamp::now()),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Endpoint<'a> {
    peer_id: &'a str,
    incarnation: &'a str,
    invocation_uri: &'a str,
}

impl<'a> Endpoint<'a> {
    fn advertised(peer_id: &'a str, contact: &'a PeerContact) -> Option<Self> {
        let uri = contact.invocation_uri.as_ref().filter(|uri| {
            matches!(uri.scheme(), "http" | "https")
                && uri.has_host()
                && uri.username().is_empty()
                && uri.password().is_none()
                && uri.query().is_none()
                && uri.fragment().is_none()
        })?;
        Some(Self {
            peer_id,
            incarnation: &contact.incarnation,
            invocation_uri: uri.as_str(),
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Status<'a> {
    schema_version: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
    state: &'static str,
    busy: bool,
    clock_healthy: bool,
    catalog_generations: BTreeMap<String, u64>,
    peer_endpoints: Vec<Endpoint<'a>>,
    #[serde(serialize_with = "object_or_empty")]
    local_endpoint: Option<Endpoint<'a>>,
    revision: i64,
    #[serde(serialize_with = "object_or_empty")]
    active_plan: Option<Plan<'a>>,
    automatic_armed: bool,
}

fn object_or_empty<S: serde::Serializer>(
    value: &Option<impl Serialize>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match value {
        Some(value) => value.serialize(serializer),
        None => serializer
            .serialize_map(Some(0))
            .and_then(serde::ser::SerializeMap::end),
    }
}

async fn status(State(admin): State<Admin>) -> Response {
    let administration = *admin.administration.borrow();
    // The pinned plan revision may be older than the current configuration.
    // Read it first so a concurrent install cannot report the reverse.
    let router = admin.routes.active_router();
    let configuration = admin.state.offload_inputs().snapshot();
    let revision = configuration
        .as_ref()
        .map_or(0, |snapshot| snapshot.revision);
    let settings = configuration.as_ref().map(|snapshot| &snapshot.settings);
    let active_plan = router
        .as_ref()
        .map(|router| Plan::new(router.plan(), router.local_fallback()))
        .transpose();
    let Ok(active_plan) = active_plan else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let members = (admin.membership)();
    Json(Status {
        schema_version: settings.map_or(1, |settings| settings.schema_version),
        session_id: settings.and_then(|settings| settings.session_id.as_deref()),
        state: administration.state,
        busy: administration.busy,
        clock_healthy: admin.clock.healthy(jiff::Timestamp::now),
        catalog_generations: admin.state.offload_catalog_generations(),
        peer_endpoints: members
            .iter()
            .filter_map(|(id, contact)| Endpoint::advertised(id, contact))
            .collect(),
        local_endpoint: Endpoint::advertised(
            &admin.state.config().forecasting.node_id,
            &admin.local,
        ),
        revision,
        active_plan,
        automatic_armed: false,
    })
    .into_response()
}

async fn clock_health(State(admin): State<Admin>, request: Request) -> Response {
    if let Err(status) = require_json(request.headers()) {
        return status.into_response();
    }
    let body = match document(request, MAX_BYTES).await {
        Ok(body) => body,
        Err(status) => return status.into_response(),
    };
    let sample =
        match tokio::task::spawn_blocking(move || serde_json::from_slice::<ClockSample>(&body))
            .await
        {
            Ok(Ok(sample)) => sample,
            Ok(Err(_)) => return invalid("invalid clock measurement"),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
    match admin.clock.record(sample, jiff::Timestamp::now) {
        Some(healthy) => Json(serde_json::json!({"healthy": healthy})).into_response(),
        None => invalid("clock measurement must advance without future dating"),
    }
}

async fn replace(State(admin): State<Admin>, request: Request) -> Response {
    let expected = match json_revision(request.headers()) {
        Ok(expected) => expected,
        Err(status) => return status.into_response(),
    };
    let body = match document(request, MAX_BYTES).await {
        Ok(body) => body,
        Err(status) => return status.into_response(),
    };
    let settings = match tokio::task::spawn_blocking(move || OneShotSettings::decode(&body)).await {
        Ok(Ok(settings)) => settings,
        Ok(Err(_)) => return invalid("invalid one-shot configuration"),
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let (reply, result) = oneshot::channel();
    if admin
        .commands
        .send(Command::Configure(Box::new(Configure {
            expected,
            settings,
            reply,
        })))
        .await
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match result.await {
        Ok(Ok(snapshot)) => Json(snapshot.as_ref()).into_response(),
        Ok(Err(ConfigureError::Conflict)) => conflict(),
        Ok(Err(ConfigureError::Invalid(message))) => invalid(message),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn activate(
    State(admin): State<Admin>,
    Path((session, epoch)): Path<(String, String)>,
) -> Response {
    let Ok(Some(epoch)) = crate::spring_number::spring_long(&epoch) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match super::activate(&admin.activation, &admin.session, &session, epoch).await {
        Ok(report) => activation_response(&report),
        Err(ActivationFailure::NotStaged) => conflict(),
        Err(ActivationFailure::Failed { at, .. }) => failed("ACTIVATION_FAILED", at),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Plan<'a> {
    node_id: &'a str,
    incarnation: &'a str,
    epoch: i64,
    revision: i64,
    starts_at: String,
    ends_at: String,
    flow_quantum: f64,
    functions: &'a BTreeMap<String, FunctionPlan>,
    local_fallback: bool,
}

impl<'a> Plan<'a> {
    fn new(plan: &'a RoutingPlan, local_fallback: bool) -> Result<Self, jiff::Error> {
        let local = &plan.local;
        Ok(Self {
            node_id: &local.sender,
            incarnation: &local.incarnation,
            epoch: local.epoch,
            revision: local.revision,
            starts_at: jiff::Timestamp::from_nanosecond(local.start)?.to_string(),
            ends_at: jiff::Timestamp::from_nanosecond(local.end)?.to_string(),
            flow_quantum: plan.quantum,
            functions: &plan.functions,
            local_fallback,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Report<'a> {
    status: &'static str,
    plan: Option<Plan<'a>>,
    desired_replicas: &'a BTreeMap<String, i32>,
    ready_replicas: &'a BTreeMap<String, i32>,
    reason: Option<&'static str>,
    prepared_at: String,
    diagnostics: [(); 0],
}

fn activation_response(report: &ActivationOutcome) -> Response {
    let Ok(plan) = Plan::new(&report.plan, report.local_fallback) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    Json(Report {
        status: report.status.as_str(),
        plan: Some(plan),
        desired_replicas: &report.desired_replicas,
        ready_replicas: &report.ready_replicas,
        reason: Some("ready subset; unacknowledged outbound goes to terminal cloud"),
        prepared_at: report.prepared_at.to_string(),
        diagnostics: [],
    })
    .into_response()
}

fn failed(reason: &'static str, at: jiff::Timestamp) -> Response {
    Json(Report {
        status: "FAILED",
        plan: None,
        desired_replicas: &BTreeMap::new(),
        ready_replicas: &BTreeMap::new(),
        reason: Some(reason),
        prepared_at: at.to_string(),
        diagnostics: [],
    })
    .into_response()
}
