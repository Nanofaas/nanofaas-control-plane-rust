#![cfg(feature = "server")]
use nanofaas_concurrency_control::api::ControllerDecision;
use nanofaas_protocol::{ConcurrencyControlConfig, ConcurrencyControlMode};
#[test]
fn static_controller_limits_per_replica_capacity() {
    let policy = ConcurrencyControlConfig {
        mode: Some(ConcurrencyControlMode::StaticPerPod),
        target_in_flight_per_pod: Some(3),
        min_target_in_flight_per_pod: None,
        max_target_in_flight_per_pod: None,
        upscale_cooldown_ms: None,
        downscale_cooldown_ms: None,
        high_load_threshold: None,
        low_load_threshold: None,
        target_latency_ms: None,
        weight: None,
    };
    let (effective, decision) = ControllerDecision::for_static(20, Some(&policy), 2);
    assert_eq!(effective, 6);
    assert_eq!(decision.target_in_flight_per_pod(), Some(3));
}
