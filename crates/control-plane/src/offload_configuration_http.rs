//! Administrative HTTP boundary for the logical session.

use std::{collections::BTreeMap, sync::Arc};

use axum::{
    Json, Router,
    extract::{Path, RawQuery, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use serde::Serialize;
use serde_json::value::{RawValue, to_raw_value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

#[path = "offload_diagnostics_http.rs"]
mod diagnostics_http;

use self::diagnostics_http::{AssignmentDiagnostic, diagnostics};
use super::clock_health::ClockSample;
use super::epoch_events::{Entry, EventLog};
use super::prepare_service::{
    LocalContact, Members, Membership, PeerContact, Preparation, Prepare, PrepareError,
};
use super::scheduled_service::{Start, StartBody};
use super::{
    ActivationFailure, ActivationTicket, Administration, ClockHealth, Command, Configure,
    ConfigureError, LegacyPrepare, LogicalEpochService,
};
use crate::AppState;
use crate::offload_actuation::ActivationOutcome;
use crate::offload_epoch_lifecycle::RouteView;
use crate::offload_profile_http::{conflict, document, invalid, json_revision, require_json};
use crate::offload_routing_plan::{FunctionPlan, RoutingPlan};
use crate::offload_settings::{LegacyUtcWindow, LogicalWindow, MAX_BYTES, OneShotSettings};
use crate::service_profiles::content_hash;

#[derive(Clone)]
struct Admin {
    commands: mpsc::Sender<Command>,
    activation: watch::Receiver<Option<ActivationTicket>>,
    active_endpoint: LocalContact,
    membership: Membership,
    preparation: Arc<Semaphore>,
    administration: watch::Receiver<Administration>,
    routes: RouteView,
    state: AppState,
    clock: Arc<ClockHealth>,
    events: Arc<EventLog>,
}

impl LogicalEpochService {
    #[cfg(test)]
    pub(crate) fn administrative_routes(
        &self,
        local: PeerContact,
        membership: impl Fn() -> Members + Send + Sync + 'static,
    ) -> Router {
        self.administrative_routes_with_active_endpoint(membership, move || Some(local.clone()))
    }

    pub(crate) fn administrative_routes_with_active_endpoint(
        &self,
        membership: impl Fn() -> Members + Send + Sync + 'static,
        active_endpoint: impl Fn() -> Option<PeerContact> + Send + Sync + 'static,
    ) -> Router {
        Router::new()
            .route("/v1/admin/offload/one-shot/config", put(replace))
            .route("/v1/admin/offload/one-shot/status", get(status))
            .route(
                "/v1/admin/offload/one-shot/epochs/{epoch}/events",
                get(events),
            )
            .route(
                "/v1/admin/offload/one-shot/epochs/{epoch}/prepare",
                post(prepare_legacy),
            )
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
            .route(
                "/v1/admin/offload/one-shot/sessions/{session}/start",
                post(start),
            )
            .with_state(Admin {
                commands: self.commands.clone(),
                activation: self.current.clone(),
                active_endpoint: Arc::new(active_endpoint),
                membership: Arc::new(membership),
                preparation: Arc::clone(&self.preparation),
                administration: self.administration.clone(),
                routes: self.route_view(),
                state: self.state.clone(),
                clock: Arc::clone(&self.clock),
                events: Arc::clone(&self.events),
            })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EventPage {
    schema_version: u8,
    content_hash: String,
    entries: Box<RawValue>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EventEntry<'a> {
    cursor: i64,
    event: Event<'a>,
    operational_nanos: u128,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Event<'a> {
    schema_version: u8,
    node_id: &'a str,
    incarnation: &'a str,
    epoch: i64,
    round: u8,
    r#type: &'static str,
    monotonic_offset_nanos: u128,
    at: String,
    status: &'a str,
    censored: bool,
    correlation_id: String,
}

impl<'a> From<&'a Entry> for EventEntry<'a> {
    fn from(entry: &'a Entry) -> Self {
        let sample = &entry.sample;
        let nanos = sample.elapsed.as_nanos();
        let subsecond = sample.at.subsec_nanosecond();
        // Instant emits fractional seconds in groups of three digits.
        let precision = if subsecond == 0 {
            0
        } else if subsecond % 1_000_000 == 0 {
            3
        } else if subsecond % 1_000 == 0 {
            6
        } else {
            9
        };
        Self {
            cursor: entry.cursor,
            event: Event {
                schema_version: 1,
                node_id: &sample.node_id,
                incarnation: &sample.incarnation,
                epoch: sample.epoch,
                round: 0,
                r#type: "epoch",
                monotonic_offset_nanos: nanos,
                at: format!("{:.precision$}", sample.at),
                status: sample.status.as_ref(),
                censored: sample.censored,
                correlation_id: format!("{}:{}", sample.node_id, sample.epoch),
            },
            operational_nanos: nanos,
        }
    }
}

async fn events(
    State(admin): State<Admin>,
    Path(epoch): Path<i64>,
    RawQuery(query): RawQuery,
) -> Response {
    let params = || url::form_urlencoded::parse(query.as_deref().unwrap_or("").as_bytes());
    let after = params()
        .find(|(key, _)| key == "after")
        .filter(|(_, value)| !value.is_empty())
        .map_or_else(|| Ok(0), |(_, value)| value.parse::<i64>());
    let limit = params()
        .find(|(key, _)| key == "limit")
        .filter(|(_, value)| !value.is_empty())
        .map_or_else(|| Ok(100), |(_, value)| value.parse::<usize>());
    let (Ok(after), Ok(limit @ 1..=1000)) = (after, limit) else {
        return invalid("invalid event page");
    };
    if after < 0 {
        return invalid("invalid event page");
    }
    let entries = admin.events.page(epoch, after, limit);
    let entries = entries
        .iter()
        .map(|entry| EventEntry::from(entry.as_ref()))
        .collect::<Vec<_>>();
    let Ok(entries) = to_raw_value(&entries) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    Json(EventPage {
        schema_version: 1,
        content_hash: content_hash(entries.get().as_bytes()),
        entries,
    })
    .into_response()
}

#[test]
fn offload_event_entries_match_jackson_wire() {
    let entry = Entry {
        cursor: 5,
        sample: super::epoch_events::Sample {
            epoch: 2,
            node_id: "edge".into(),
            incarnation: "run".into(),
            status: "NEGOTIATED".into(),
            censored: true,
            elapsed: std::time::Duration::from_nanos(11),
            at: "2026-12-01T10:00:00.120Z".parse().unwrap(),
        },
    };
    let entries = to_raw_value(&[EventEntry::from(&entry)]).unwrap();
    // Jackson 3.1.8 JsonMapper with the pinned EpochEventStore record layout.
    let java = concat!(
        r#"[{"cursor":5,"event":{"schemaVersion":1,"nodeId":"edge","incarnation":"run","#,
        r#""epoch":2,"round":0,"type":"epoch","monotonicOffsetNanos":11,"at":"2026-12-01T10:00:00.120Z","#,
        r#""status":"NEGOTIATED","censored":true,"correlationId":"edge:2"},"operationalNanos":11}]"#,
    );
    assert_eq!(entries.get(), java);
}

async fn drain_and_release(State(admin): State<Admin>) -> Response {
    if admin.administration.borrow().busy {
        return conflict();
    }
    let Ok(permit) = admin.preparation.try_acquire_owned() else {
        return conflict();
    };
    if admin
        .activation
        .borrow()
        .as_ref()
        .is_some_and(ActivationTicket::in_progress)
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

async fn start(
    State(admin): State<Admin>,
    Path(session): Path<String>,
    request: Request,
) -> Response {
    if let Err(status) = require_json(request.headers()) {
        return status.into_response();
    }
    let bytes = match document(request, 8192).await {
        Ok(bytes) => bytes,
        Err(status) => return status.into_response(),
    };
    let Ok(crate::java_json::JsonObject(body)) =
        serde_json::from_slice::<crate::java_json::JsonObject<StartBody>>(&bytes)
    else {
        return invalid("invalid logical session start");
    };
    let Ok(permit) = admin.preparation.try_acquire_owned() else {
        return conflict();
    };
    let first_epoch = body.first_epoch;
    let (reply, result) = oneshot::channel();
    if admin
        .commands
        .send(Command::Arm(Start {
            session: session.clone(),
            body,
            permit,
            reply,
        }))
        .await
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match result.await {
        Ok(Ok(())) => Json(serde_json::json!({
            "schemaVersion": 2, "sessionId": session, "firstEpoch": first_epoch, "armed": true,
        }))
        .into_response(),
        Ok(Err(ConfigureError::Invalid(reason))) => invalid(reason),
        Ok(Err(ConfigureError::Conflict)) => conflict(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn prepare_request<W>(
    preparation: Arc<Semaphore>,
    request: Request,
    invalid_window: &'static str,
) -> Result<(OwnedSemaphorePermit, W), Response>
where
    W: serde::de::DeserializeOwned + Send + 'static,
{
    require_json(request.headers()).map_err(IntoResponse::into_response)?;
    let body = document(request, MAX_BYTES)
        .await
        .map_err(IntoResponse::into_response)?;
    let permit = preparation.try_acquire_owned().map_err(|_| conflict())?;
    match tokio::task::spawn_blocking(move || serde_json::from_slice::<W>(&body)).await {
        Ok(Ok(window)) => Ok((permit, window)),
        Ok(Err(_)) => Err(invalid(invalid_window)),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR.into_response()),
    }
}

async fn prepare_legacy(
    State(admin): State<Admin>,
    Path(epoch): Path<String>,
    request: Request,
) -> Response {
    let Ok(Some(epoch)) = crate::spring_number::spring_long(&epoch) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let (permit, window) =
        match prepare_request::<LegacyUtcWindow>(admin.preparation, request, "invalid UTC window")
            .await
        {
            Ok(prepared) => prepared,
            Err(response) => return response,
        };
    let (reply, result) = oneshot::channel();
    if admin
        .commands
        .send(Command::PrepareLegacy(LegacyPrepare {
            epoch,
            window,
            local: admin.active_endpoint,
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
        Ok(Ok(outcome)) => activation_response(&outcome),
        Ok(Err(PrepareError::Invalid(message))) => invalid(message),
        Ok(Err(PrepareError::Conflict)) => conflict(),
        Ok(Err(PrepareError::Failed(reason))) => failed(reason, jiff::Timestamp::now()),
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
    let (permit, window) = match prepare_request::<LogicalWindow>(
        admin.preparation,
        request,
        "invalid logical window",
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    if admin
        .activation
        .borrow()
        .as_ref()
        .is_some_and(ActivationTicket::in_progress)
    {
        return conflict();
    }
    let Some(local) = (admin.active_endpoint)() else {
        return conflict();
    };
    let (reply, result) = oneshot::channel();
    if admin
        .commands
        .send(Command::Prepare(Prepare {
            work: Preparation {
                session,
                epoch,
                window,
                scheduled_at: None,
                incarnation: local.incarnation.into(),
                local: admin.active_endpoint,
                membership: admin.membership,
                members: None,
            },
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
            prepared_at: &jiff::Timestamp::now().to_string(),
            diagnostics: Vec::new(),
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
    let local = (admin.active_endpoint)();
    let node = &admin.state.config().forecasting.node_id;
    let router = local
        .as_ref()
        .and_then(|contact| admin.routes.active_router((node, &contact.incarnation)));
    let catalog_generations = admin.state.offload_catalog_generations();
    let configuration = admin.state.offload_inputs().snapshot();
    let revision = configuration
        .as_ref()
        .map_or(0, |snapshot| snapshot.revision);
    let settings = configuration.as_ref().map(|snapshot| &snapshot.settings);
    let active_plan = router
        .as_ref()
        .filter(|router| {
            router.plan().functions.iter().all(|(name, function)| {
                catalog_generations
                    .get(name)
                    .and_then(|generation| i64::try_from(*generation).ok())
                    == Some(function.generation)
            })
        })
        .map(|router| Plan::new(router.plan(), router.local_fallback()))
        .transpose();
    let Ok(active_plan) = active_plan else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let members = (admin.membership)();
    let local_endpoint = local
        .as_ref()
        .and_then(|contact| Endpoint::advertised(node, contact));
    Json(Status {
        schema_version: settings.map_or(1, |settings| settings.schema_version),
        session_id: settings.and_then(|settings| settings.session_id.as_deref()),
        state: administration.state,
        busy: administration.busy,
        clock_healthy: admin.clock.healthy(jiff::Timestamp::now),
        catalog_generations,
        peer_endpoints: members
            .iter()
            .filter_map(|(id, contact)| Endpoint::advertised(id, contact))
            .collect(),
        local_endpoint,
        revision,
        active_plan,
        automatic_armed: administration.automatic_armed,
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
    let permit = if settings.schema_version == 1 && settings.scheduled {
        let Ok(permit) = admin.preparation.try_acquire_owned() else {
            return conflict();
        };
        Some(permit)
    } else {
        None
    };
    let (reply, result) = oneshot::channel();
    if admin
        .commands
        .send(Command::Configure(Box::new(Configure {
            expected,
            settings,
            permit,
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
    match super::activate(&admin.activation, &session, epoch, Some(&admin.preparation)).await {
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
    prepared_at: &'a str,
    diagnostics: Vec<AssignmentDiagnostic<'a>>,
}

fn activation_response(report: &ActivationOutcome) -> Response {
    let Ok(plan) = Plan::new(&report.plan, report.local_fallback) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let prepared_at = report.prepared_at.to_string();
    Json(Report {
        status: report.status.as_str(),
        plan: Some(plan),
        desired_replicas: &report.desired_replicas,
        ready_replicas: &report.ready_replicas,
        reason: Some("ready subset; unacknowledged outbound goes to terminal cloud"),
        prepared_at: &prepared_at,
        diagnostics: diagnostics(report, &prepared_at),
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
        prepared_at: &at.to_string(),
        diagnostics: Vec::new(),
    })
    .into_response()
}

#[tokio::test]
async fn offload_activation_serializes_assignment_observations() {
    use crate::offload_actuation::{ActivationDiagnostics, ActivationStatus, DiagnosticRow};
    use crate::offload_auction_state::{Assignment, RoundEnvelope};
    use crate::offload_readiness::{AckFailure, DiagnosticReason, Observation};
    use serde_json::json;
    use std::time::Duration;

    let report = ActivationOutcome {
        status: ActivationStatus::Degraded,
        plan: Arc::new(RoutingPlan {
            local: RoundEnvelope {
                sender: "buyer".into(),
                incarnation: "b-run".into(),
                target: String::new(),
                round: 2,
                message: String::new(),
                epoch: 42,
                start: 0,
                end: 1_000_000_000,
                revision: 1,
            },
            quantum: 0.1,
            functions: BTreeMap::new(),
        }),
        desired_replicas: BTreeMap::new(),
        ready_replicas: BTreeMap::new(),
        prepared_at: jiff::Timestamp::UNIX_EPOCH,
        local_fallback: false,
        diagnostics: Arc::new(ActivationDiagnostics {
            session: Some("session".into()),
            elapsed: Duration::from_millis(250),
            rows: vec![DiagnosticRow {
                assignment: Assignment {
                    id: "grant".into(),
                    buyer: "buyer".into(),
                    buyer_incarnation: "b-run".into(),
                    seller: "seller".into(),
                    seller_incarnation: "s-run".into(),
                    function: "f".into(),
                    version: "image".into(),
                    seller_generation: 1,
                    buyer_generation: 2,
                    epoch: 42,
                    quantity: 3,
                    ready: false,
                },
                observation: Observation {
                    confirmed_quantity: 0,
                    ready_received: true,
                    ack_sent: true,
                    ack_received: false,
                    ack_response_received: false,
                    reason: DiagnosticReason::Failed(AckFailure::Timeout),
                },
                residual_cloud_rate: 0.5,
            }],
        }),
    };
    let response = activation_response(&report);
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    let data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        data["diagnostics"],
        json!([{
            "observedAtUtc": "1970-01-01T00:00:00Z",
            "monotonicOffsetSeconds": 0.25,
            "sessionId": "session",
            "nodeId": "buyer",
            "epoch": 42,
            "round": 2,
            "assignmentId": "grant",
            "function": "f",
            "version": "image",
            "buyerGeneration": 2,
            "sellerGeneration": 1,
            "buyerId": "buyer",
            "buyerIncarnation": "b-run",
            "sellerId": "seller",
            "sellerIncarnation": "s-run",
            "negotiatedQuantity": 3,
            "confirmedQuantity": 0,
            "readyReceived": true,
            "ackSent": true,
            "ackReceived": false,
            "ackResponseReceived": false,
            "reason": "TIMEOUT",
            "residualCloudRate": 0.5
        }])
    );
}
