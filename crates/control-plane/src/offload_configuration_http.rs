//! Wire configuration replacement to the task that owns the logical session.

use axum::{
    Json, Router,
    extract::{Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::put,
};
use tokio::sync::{mpsc, oneshot};

use super::{Command, Configure, ConfigureError, LogicalEpochService};
use crate::offload_profile_http::{conflict, document, invalid, json_revision};
use crate::offload_settings::{MAX_BYTES, OneShotSettings};

impl LogicalEpochService {
    pub(crate) fn configuration_routes(&self) -> Router {
        Router::new()
            .route("/v1/admin/offload/one-shot/config", put(replace))
            .with_state(self.commands.clone())
    }
}

async fn replace(State(commands): State<mpsc::Sender<Command>>, request: Request) -> Response {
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
    if commands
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
