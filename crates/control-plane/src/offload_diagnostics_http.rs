//! Borrow the finalized one-shot observations for the administration API.

use serde::Serialize;

use crate::offload_actuation::ActivationOutcome;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AssignmentDiagnostic<'a> {
    observed_at_utc: &'a str,
    monotonic_offset_seconds: f64,
    session_id: Option<&'a str>,
    node_id: &'a str,
    epoch: i64,
    round: i32,
    assignment_id: &'a str,
    function: &'a str,
    version: &'a str,
    buyer_generation: i64,
    seller_generation: i64,
    buyer_id: &'a str,
    buyer_incarnation: &'a str,
    seller_id: &'a str,
    seller_incarnation: &'a str,
    negotiated_quantity: i64,
    confirmed_quantity: i64,
    ready_received: bool,
    ack_sent: bool,
    ack_received: bool,
    ack_response_received: bool,
    reason: &'static str,
    residual_cloud_rate: f64,
}

pub(super) fn diagnostics<'a>(
    outcome: &'a ActivationOutcome,
    observed_at: &'a str,
) -> Vec<AssignmentDiagnostic<'a>> {
    let frozen = outcome.diagnostics.as_ref();
    let elapsed = frozen.elapsed.as_secs_f64();
    let local = &outcome.plan.local;
    frozen
        .rows
        .iter()
        .map(|row| {
            let assignment = &row.assignment;
            let observation = &row.observation;
            AssignmentDiagnostic {
                observed_at_utc: observed_at,
                monotonic_offset_seconds: elapsed,
                session_id: frozen.session.as_deref(),
                node_id: &local.sender,
                epoch: local.epoch,
                round: local.round,
                assignment_id: &assignment.id,
                function: &assignment.function,
                version: &assignment.version,
                buyer_generation: assignment.buyer_generation,
                seller_generation: assignment.seller_generation,
                buyer_id: &assignment.buyer,
                buyer_incarnation: &assignment.buyer_incarnation,
                seller_id: &assignment.seller,
                seller_incarnation: &assignment.seller_incarnation,
                negotiated_quantity: assignment.quantity,
                confirmed_quantity: observation.confirmed_quantity,
                ready_received: observation.ready_received,
                ack_sent: observation.ack_sent,
                ack_received: observation.ack_received,
                ack_response_received: observation.ack_response_received,
                reason: observation.reason.as_str(),
                residual_cloud_rate: row.residual_cloud_rate,
            }
        })
        .collect()
}
