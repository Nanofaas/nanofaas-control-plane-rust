use crate::autoscaler_api::Workload;
use crate::capacity::{ApplicationMetric, CapacityRegistry};
use crate::scaling_observation::ScalingObservation;

#[test]
fn scaling_observations_follow_the_active_generation_and_dispatch_counter() {
    let capacity = CapacityRegistry::new();
    let first = capacity.register("echo", 2).unwrap();
    let mut sampler = ScalingObservation::default();
    let read = |sampler: &mut ScalingObservation, id, queued, now| {
        let metric = capacity.metric_snapshot("echo", id);
        sampler.read(metric.as_ref().map(Workload::from).as_ref(), queued, now)
    };

    assert_eq!(read(&mut sampler, first.id, 0, 1000).unwrap().rps, None);
    let lease = capacity.try_acquire_direct("echo", 2).unwrap();
    for _ in 0..3 {
        capacity.record_application_metric("echo", ApplicationMetric::Dispatch);
    }
    let busy = read(&mut sampler, first.id, 2, 1500).unwrap();
    assert_eq!(
        (busy.queue_depth, busy.in_flight, busy.rps),
        (2.0, 1.0, Some(6.0))
    );
    drop(lease);
    capacity.retire_generation(&first);
    let next = capacity.register("echo", 2).unwrap();
    for _ in 0..5 {
        capacity.record_application_metric("echo", ApplicationMetric::Dispatch);
    }
    // No intervening poll sees the removal. The new counter exceeds the
    // old one, so only the generation fence can prevent a false rate.
    assert_eq!(read(&mut sampler, next.id, 0, 1700).unwrap().rps, None);
    capacity.record_application_metric("echo", ApplicationMetric::Dispatch);
    assert_eq!(read(&mut sampler, next.id, 0, 1950).unwrap().rps, Some(4.0));
    assert_eq!(read(&mut sampler, next.id, 0, 2000).unwrap().rps, Some(0.0));
    assert!(read(&mut sampler, first.id, 0, 2000).is_none());
}
