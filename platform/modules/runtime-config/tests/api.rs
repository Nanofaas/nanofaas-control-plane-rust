use nanofaas_core_api::timer::{FINITE_BUCKETS, TimerSnapshot};
use nanofaas_runtime_config::api::{CONTROL_PLANE, MetricsSnapshot};

#[test]
fn api_exposes_runtime_config_contract_and_timer_snapshot() {
    assert_eq!(CONTROL_PLANE, "control-plane");
    let snapshot = MetricsSnapshot::EMPTY;
    assert_eq!(snapshot.revision, 0);
    assert_eq!(snapshot.timer.count, 0);
}

#[test]
fn snapshot_preserves_histogram() {
    let mut buckets = Box::new([0; FINITE_BUCKETS]);
    buckets[0] = 2;
    buckets[1] = 3;
    let snapshot = MetricsSnapshot {
        timer: TimerSnapshot {
            count: 5,
            sum_nanos: 1_250_000_000,
            max_nanos: 500_000_000,
            buckets: Some(buckets),
        },
        ..MetricsSnapshot::EMPTY
    };
    assert_eq!(snapshot.timer.cumulative_at(1), 5);
    assert_eq!(snapshot.timer.sum_seconds(), 1.25);
    assert_eq!(snapshot.timer.max_seconds(), 0.5);
    assert_eq!(MetricsSnapshot::EMPTY.timer.count, 0);
}

#[test]
fn composed_namespaces_are_unique_and_nonblank() {
    use nanofaas_runtime_config::api::METRIC_NAMESPACES;
    let mut names = std::collections::BTreeSet::new();
    for &name in METRIC_NAMESPACES {
        assert!(!name.trim().is_empty());
        assert!(names.insert(name), "duplicate runtime namespace: {name}");
    }
}
