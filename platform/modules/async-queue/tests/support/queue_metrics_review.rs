//! Fixed queue counters and bounded workload snapshots.

use super::*;
use crate::execution_runtime_api::{SchedulingTicket, TicketId};
use crate::invocation::InvocationKind;
use crate::pending_work::{PendingEntry, PendingWorkStore};
use std::time::{Duration, Instant};

fn make_ticket(execution_id: &str, function: &str) -> SchedulingTicket {
    SchedulingTicket::new(
        TicketId::new(execution_id, 1).expect("valid ticket id"),
        FunctionGeneration::new(function, 1).expect("valid generation"),
        0,
        Instant::now(),
        Instant::now(),
        None,
    )
    .expect("valid ticket")
}

#[test]
fn install_starts_with_six_zero_counters_and_lifecycle_ownership() {
    let registry = CapacityRegistry::new();
    registry.register("fn", 1).unwrap();
    let snapshot = registry.queue_metric_snapshot();
    let entry = snapshot.get("fn").expect("active lifecycle entry");
    assert!(entry.lifecycle_owned);
    assert_eq!(entry.counters, QueueCounters::default());
    assert_eq!(entry.counters.admitted, [0, 0]);
    assert_eq!(entry.counters.refused, [0, 0]);
    assert_eq!(entry.counters.replayed, [0, 0]);
}

#[test]
fn events_increment_only_their_intended_cell_and_repeated_registration_keeps_them() {
    let registry = CapacityRegistry::new();
    registry.register("fn", 1).unwrap();
    registry.record_queue_metric("fn", QueueMetric::Admitted(InvocationKind::Sync));
    registry.record_queue_metric("fn", QueueMetric::Refused(InvocationKind::Async));
    registry.record_queue_metric("fn", QueueMetric::Replayed(InvocationKind::Sync));

    let before = registry.queue_metric_snapshot()["fn"].counters;
    assert_eq!(before.admitted, [1, 0]);
    assert_eq!(before.refused, [0, 1]);
    assert_eq!(before.replayed, [1, 0]);

    // A repeated registration/PATCH adopts the active generation and keeps its
    // counters; it does not create a fresh generation.
    registry.register("fn", 4).unwrap();
    let after = registry.queue_metric_snapshot()["fn"].counters;
    assert_eq!(after, before);
}

#[test]
fn removal_re_registration_resets_and_a_stale_retire_cannot_erase_replacement_values() {
    let registry = CapacityRegistry::new();
    let old = registry.register("fn", 1).unwrap();
    registry.record_queue_metric("fn", QueueMetric::Admitted(InvocationKind::Sync));
    let lease = registry.try_acquire_direct("fn", 1).unwrap();
    registry.retire_generation(&old);
    assert!(!registry.queue_metric_snapshot().contains_key("fn"));

    let replacement = registry.register("fn", 1).unwrap();
    assert_ne!(old, replacement);
    let fresh = registry.queue_metric_snapshot()["fn"].counters;
    assert_eq!(fresh, QueueCounters::default());

    registry.record_queue_metric("fn", QueueMetric::Refused(InvocationKind::Async));
    // A delayed old-generation notification must not wipe the replacement.
    registry.retire_generation(&old);
    let current = registry.queue_metric_snapshot()["fn"].counters;
    assert_eq!(current.refused, [0, 1]);
    assert_eq!(current.admitted, [0, 0]);
    drop(lease);
}

#[test]
fn unowned_standalone_acquisition_cannot_create_counter_series() {
    let registry = CapacityRegistry::new();
    let lease = registry
        .try_acquire_direct("standalone", 1)
        .expect("unowned acquisition");
    let entry = registry.queue_metric_snapshot()["standalone"];
    assert!(!entry.lifecycle_owned);
    assert_eq!(entry.counters, QueueCounters::default());

    registry.record_queue_metric("standalone", QueueMetric::Admitted(InvocationKind::Sync));
    assert_eq!(
        registry.queue_metric_snapshot()["standalone"].counters,
        QueueCounters::default()
    );

    drop(lease);
    registry.record_queue_metric("standalone", QueueMetric::Admitted(InvocationKind::Sync));
    assert!(!registry.queue_metric_snapshot().contains_key("standalone"));
}

#[test]
fn reserved_counts_include_pending_claimed_submitting_and_prune_at_zero() {
    let mut store = PendingWorkStore::<()>::new(8);
    let ticket = make_ticket("e1", "fn");
    let id = ticket.id.clone();
    store.offer(PendingEntry::new(ticket, ())).unwrap();
    assert_eq!(store.reserved_counts().get("fn"), Some(&1));

    assert!(store.claim(&id).is_some());
    assert_eq!(store.reserved_counts().get("fn"), Some(&1));
    store.commit(&id).unwrap();
    assert_eq!(store.submitting_count(), 1);
    assert_eq!(store.reserved_counts().get("fn"), Some(&1));

    store.finish_submit(&id);
    assert!(store.reserved_counts().is_empty());

    let other = make_ticket("e2", "other");
    let other_id = other.id.clone();
    store.offer(PendingEntry::new(other, ())).unwrap();
    assert_eq!(store.reserved_counts().get("other"), Some(&1));
    store.remove(&other_id);
    assert!(store.reserved_counts().is_empty());
}

fn scratch_dir(prefix: &str) -> std::path::PathBuf {
    let base = std::env::temp_dir();
    for suffix in 0..64 {
        let path = base.join(format!("{prefix}-{}-{suffix}", std::process::id()));
        match std::fs::create_dir(&path) {
            Ok(()) => return path,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("create scratch directory: {error}"),
        }
    }
    panic!("could not create a unique scratch directory");
}

fn spec(name: &str) -> crate::resolve::ResolvedFunctionSpec {
    crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": name, "image": "unused", "executionMode": "LOCAL",
            "concurrency": 1, "maxRetries": 0
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(30 * 60),
    )
    .unwrap()
}

#[tokio::test]
async fn failed_catalog_save_and_noop_update_preserve_existing_counters() {
    let scratch = scratch_dir("nanofaas-queue-metrics-failed");
    let state = crate::AppState::new(crate::Config {
        catalog_path: scratch.join("functions.json"),
        ..crate::Config::default()
    })
    .await
    .unwrap();
    state.register_function(spec("kept")).await.unwrap();
    state
        .invocation()
        .record_queue_metric("kept", QueueMetric::Admitted(InvocationKind::Sync));

    let noop: crate::registry::FunctionUpdateRequest =
        serde_json::from_value(serde_json::json!({"concurrency": 1})).unwrap();
    state.update_function("kept", noop).await.unwrap();
    assert_eq!(
        state.invocation().capacity().queue_metric_snapshot()["kept"]
            .counters
            .admitted,
        [1, 0]
    );

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let failed = state.register_function(spec("failed")).await;
    assert!(matches!(
        failed,
        Err(crate::catalog_coordinator::MutationError::SaveFailed(_))
    ));
    let snapshot = state.invocation().capacity().queue_metric_snapshot();
    assert_eq!(snapshot["kept"].counters.admitted, [1, 0]);
    assert!(!snapshot.contains_key("failed"));

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    let _ = std::fs::remove_dir_all(scratch);
}

#[tokio::test]
async fn cancelled_catalog_registration_does_not_create_phantom_counters() {
    use std::sync::Arc;

    let scratch = scratch_dir("nanofaas-queue-metrics-cancelled");
    let state = crate::AppState::new(crate::Config {
        catalog_path: scratch.join("functions.json"),
        ..crate::Config::default()
    })
    .await
    .unwrap();
    state.register_function(spec("kept")).await.unwrap();
    state
        .invocation()
        .record_queue_metric("kept", QueueMetric::Admitted(InvocationKind::Async));

    let pause = crate::catalog_coordinator::TestPause::new();
    struct Release(Arc<crate::catalog_coordinator::TestPause>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let release = Release(Arc::clone(&pause));
    state.arm_catalog_pause(Arc::clone(&pause));
    let registration = {
        let state = state.clone();
        tokio::spawn(async move { state.register_function(spec("late")).await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("catalog save must reach the controlled pause");
    registration.abort();
    assert!(registration.await.unwrap_err().is_cancelled());
    drop(release);
    state.join_catalog_mutations().await.unwrap();

    let snapshot = state.invocation().capacity().queue_metric_snapshot();
    assert_eq!(snapshot["kept"].counters.admitted, [0, 1]);
    let late = snapshot.get("late").expect("owned transaction installed");
    assert!(late.lifecycle_owned);
    assert_eq!(late.counters, QueueCounters::default());

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    let _ = std::fs::remove_dir_all(scratch);
}
