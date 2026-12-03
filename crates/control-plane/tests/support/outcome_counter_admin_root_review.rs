//! Independent deterministic expiry boundaries: no caller waiter is required.
use super::*;

fn fixture() -> (
    Arc<CapacityRegistry>,
    Arc<InvocationShared>,
    ExecutionOwnership,
    Instant,
) {
    let capacity = Arc::new(CapacityRegistry::new());
    let generation = capacity.register("fn", 1).expect("owned registration");
    let shared = InvocationShared::with_capacity(
        Config {
            experimental_in_memory: true,
            max_lifetime: Duration::from_millis(50),
            ..Config::default()
        },
        capacity.clone(),
        Arc::clone(&capacity),
    )
    .expect("client");
    let ownership = shared
        .admit_execution("fn", generation.id, 0)
        .expect("admission");
    let (sender, receiver) = oneshot::channel();
    assert!(shared.publish_live(
        "expired",
        "fn",
        generation.id,
        0,
        SystemTime::now(),
        ownership.logical_released(),
        Arc::new(Notify::new()),
        sender
    ));
    drop(receiver);
    let admitted = {
        let mut inner = shared.lock_inner();
        let record = inner.live.get_mut("expired").unwrap();
        record.waiters.clear();
        record.admitted_at
    };
    (capacity, shared, ownership, admitted)
}

#[test]
fn administrative_expiry_counts_once_without_waiters_at_the_exact_boundary() {
    let (capacity, shared, _owner, admitted) = fixture();
    shared.sweep_at(admitted + Duration::from_millis(50) - Duration::from_nanos(1));
    assert_eq!(capacity.application_metric_snapshot()["fn"].error, 0);
    shared.sweep_at(admitted + Duration::from_millis(50));
    let observed = capacity.application_metric_snapshot()["fn"];
    assert_eq!(
        (
            observed.success,
            observed.error,
            observed.cold_start,
            observed.warm_start
        ),
        (0, 1, 0, 0)
    );
    shared.sweep_at(admitted + Duration::from_millis(51));
    assert_eq!(capacity.application_metric_snapshot()["fn"], observed);
}

#[test]
fn administrative_expiry_cannot_charge_a_replacement_generation() {
    let (capacity, shared, _owner, admitted) = fixture();
    capacity.remove("fn");
    capacity.register("fn", 1).expect("replacement");
    shared.sweep_at(admitted + Duration::from_millis(50));
    let observed = capacity.application_metric_snapshot()["fn"];
    assert_eq!(
        (
            observed.success,
            observed.error,
            observed.cold_start,
            observed.warm_start
        ),
        (0, 0, 0, 0)
    );
}

// Independent timer checks reuse the same administrative-expiry fixture.
#[test]
fn timer_administrative_expiry_observes_exact_boundary_once_without_waiters() {
    let (capacity, shared, _owner, admitted) = fixture();
    let generation = shared.lock_inner().live["expired"].generation;
    shared.sweep_at(admitted + Duration::from_millis(50) - Duration::from_nanos(1));
    let before = capacity.metric_snapshot("fn", generation).unwrap();
    assert_eq!(before.service.count, 0);
    assert_eq!(before.end_to_end.count, 0);
    shared.sweep_at(admitted + Duration::from_millis(50));
    let terminal = capacity.metric_snapshot("fn", generation).unwrap();
    assert_eq!(terminal.service.count, 0);
    assert_eq!(terminal.end_to_end.count, 1);
    assert_eq!(terminal.end_to_end.total_millis, 50.0);
    shared.sweep_at(admitted + Duration::from_millis(51));
    let repeated = capacity.metric_snapshot("fn", generation).unwrap();
    assert_eq!(repeated.end_to_end.count, 1);
    assert_eq!(repeated.end_to_end.total_millis, 50.0);
}

#[test]
fn timer_administrative_expiry_never_records_against_replacement_generation() {
    let (capacity, shared, _owner, admitted) = fixture();
    let generation = shared.lock_inner().live["expired"].generation;
    capacity.remove("fn");
    let replacement = capacity.register("fn", 1).expect("replacement");
    shared.sweep_at(admitted + Duration::from_millis(50));
    assert!(capacity.metric_snapshot("fn", generation).is_none());
    let observed = capacity.metric_snapshot("fn", replacement.id).unwrap();
    assert_eq!(observed.service.count, 0);
    assert_eq!(observed.end_to_end.count, 0);
    assert_eq!(observed.end_to_end.total_millis, 0.0);
}
