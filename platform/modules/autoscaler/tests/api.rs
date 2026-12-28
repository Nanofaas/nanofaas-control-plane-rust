use nanofaas_autoscaler::api::ScalingDecision;
#[test]
fn reports_when_replica_bounds_limit_recommendation() {
    let decision = ScalingDecision {
        current_replicas: 2,
        recommended_replicas: 8,
        desired_replicas: 5,
        effective_replicas: 2,
        max_ratio: 4.0,
        downscale_signal: false,
        incomplete: false,
    };
    assert!(decision.limited());
}
