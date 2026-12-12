use nanofaas_concurrency_control::api::ControllerDecision;
use nanofaas_protocol::ConcurrencyControlMode;
#[test]
fn budget_is_function_wide() {
    let decision = ControllerDecision {
        mode: ConcurrencyControlMode::Budgeted,
        limit: 3,
    };
    assert_eq!(decision.gauge_value(), 3);
    assert_eq!(decision.target_in_flight_per_pod(), None);
}
