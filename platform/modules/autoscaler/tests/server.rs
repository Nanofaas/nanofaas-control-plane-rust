#![cfg(feature = "server")]
use nanofaas_autoscaler::{
    api::Workload, scaling_decision::calculate, scaling_observation::ScalingObservation,
};
use nanofaas_protocol::{ScalingConfig, ScalingMetric, ScalingStrategy};
#[test]
fn queue_depth_drives_replica_decision() {
    let mut observation = ScalingObservation::default();
    let workload = Workload {
        generation: 1,
        dispatched: 10,
        in_flight: 1,
    };
    let metrics = observation.read(Some(&workload), 8, false, 1000).unwrap();
    let config = ScalingConfig {
        min_replicas: Some(1),
        max_replicas: Some(10),
        strategy: Some(ScalingStrategy::Internal),
        metrics: Some(vec![ScalingMetric {
            r#type: Some("queue_depth".into()),
            target: Some("2".into()),
            query: None,
        }]),
        concurrency_control: None,
    };
    let decision = calculate(&config, 2, metrics).unwrap();
    assert_eq!(decision.desired_replicas, 8);
}
