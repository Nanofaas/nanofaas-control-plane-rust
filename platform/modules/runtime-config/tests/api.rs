use nanofaas_runtime_config::api::{CONTROL_PLANE, MetricsSnapshot};

#[test]
fn api_exposes_runtime_config_contract_and_timer_snapshot() {
    assert_eq!(CONTROL_PLANE, "control-plane");
    let snapshot = MetricsSnapshot::EMPTY;
    assert_eq!(snapshot.revision, 0);
    assert_eq!(snapshot.timer.count, 0);
}
