//! Administrative HTTP boundary for the logical session.

use std::collections::BTreeMap;

use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{post, put},
};
use serde::Serialize;
use tokio::sync::{mpsc, oneshot, watch};

use super::{
    ActivationFailure, ActivationTicket, Command, Configure, ConfigureError, LogicalEpochService,
};
use crate::offload_actuation::{ActivationOutcome, ActivationStatus};
use crate::offload_profile_http::{conflict, document, invalid, json_revision};
use crate::offload_routing_plan::FunctionPlan;
use crate::offload_settings::{MAX_BYTES, OneShotSettings};

#[derive(Clone)]
struct Admin {
    commands: mpsc::Sender<Command>,
    activation: watch::Receiver<Option<ActivationTicket>>,
    session: String,
}

impl LogicalEpochService {
    pub(crate) fn administrative_routes(&self) -> Router {
        Router::new()
            .route("/v1/admin/offload/one-shot/config", put(replace))
            .route(
                "/v1/admin/offload/one-shot/sessions/{session}/epochs/{epoch}/activate",
                post(activate),
            )
            .with_state(Admin {
                commands: self.commands.clone(),
                activation: self.current.clone(),
                session: self.session.clone(),
            })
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
    let local = &report.plan.local;
    let (Ok(starts_at), Ok(ends_at)) = (
        jiff::Timestamp::from_nanosecond(local.start),
        jiff::Timestamp::from_nanosecond(local.end),
    ) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    Json(Report {
        status: match report.status {
            ActivationStatus::Prepared => "PREPARED",
            ActivationStatus::Degraded => "DEGRADED",
        },
        plan: Some(Plan {
            node_id: &local.sender,
            incarnation: &local.incarnation,
            epoch: local.epoch,
            revision: local.revision,
            starts_at: starts_at.to_string(),
            ends_at: ends_at.to_string(),
            flow_quantum: report.plan.quantum,
            functions: &report.plan.functions,
            local_fallback: report.local_fallback,
        }),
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
