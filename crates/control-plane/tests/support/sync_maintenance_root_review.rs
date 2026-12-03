//! Independent paused-time check of the first maintenance deadline.
use super::*;

#[tokio::test(start_paused = true)]
async fn maintenance_waits_initial_500ms_before_reaping() {
    let mut config = Config::default();
    config.sync_queue.throughput_window_nanos = 0;
    let module = SyncQueueModule::new(&config, AdmissionProfile::SyncQueue).unwrap();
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
}
