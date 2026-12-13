//! Independent paused-time check of the first maintenance deadline.
use super::*;

#[tokio::test(start_paused = true)]
async fn maintenance_reaps_after_500ms_and_stops_after_join() {
    let module = SyncQueueModule::new(
        SyncQueueRuntimeSettings {
            enabled: true,
            admission_enabled: true,
            max_estimated_wait_nanos: 0,
            max_queue_wait_nanos: 0,
            retry_after_seconds: 1,
        },
        10,
        0,
        1,
        true,
    )
    .unwrap();
    module.record_dispatched("old", EpochTime::new(0, 0));
    assert_eq!(module.estimator.retention_snapshot().function_states, 1);
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert_eq!(
        module.estimator.retention_snapshot().function_states,
        1,
        "Java schedules the first maintenance after 500ms, not immediately"
    );
    tokio::time::advance(Duration::from_millis(499)).await;
    tokio::task::yield_now().await;
    assert_eq!(module.estimator.retention_snapshot().function_states, 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(module.estimator.retention_snapshot().function_states, 0);
    module.close().await.unwrap();
    assert!(module.maintenance.lock().await.is_none());

    let now = epoch_now();
    module.record_dispatched("after-close", now);
    let expired = EpochTime::new(now.seconds + 2, now.nanos);
    // Keep Tokio's scheduler clock separate from the estimator's epoch clock.
    // Advancing the estimator's clock through an observation does not prune.
    module
        .estimator
        .estimate_wait_seconds("after-close", 0, expired);
    let retained = module.estimator.retention_snapshot();
    assert_eq!(retained.function_states, 1);
    assert_eq!(retained.per_function_samples, 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert_eq!(module.estimator.retention_snapshot().function_states, 1);
    module.estimator.maintain(expired);
    assert_eq!(module.estimator.retention_snapshot().function_states, 0);
}
