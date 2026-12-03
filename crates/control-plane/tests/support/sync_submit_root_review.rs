//! Independent submit, profile and durable-deletion regressions; no network.
use super::*;
use crate::config::{AdmissionProfile, Config, SyncQueueConfig};
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn warm_retry_admission_does_not_observe_unsettled_submit_sample() {
    let config = Config {
        experimental_in_memory: true,
        admission_profile: AdmissionProfile::SyncQueue,
        initial_strategy: "shared-queue".into(),
        max_input_references: 2,
        sync_queue: SyncQueueConfig {
            per_function_min_samples: 1,
            max_estimated_wait_nanos: 30_000_000_000,
            max_queue_wait_nanos: 60_000_000_000,
            ..SyncQueueConfig::default()
        },
        ..Config::default()
    };
    let shared = InvocationShared::new(config.clone()).unwrap();
    let capacity = Arc::clone(shared.capacity());
    let a = capacity.register("sample-a", 1).unwrap();
    let b = capacity.register("sample-b", 1).unwrap();
    let held_b = capacity.try_acquire(&b, || {}).unwrap();
    let runtime = QueueRuntime::start(&shared, Arc::clone(&capacity), &config).unwrap();
    let mut owners = Vec::new();
    let mut receivers = Vec::new();
    // No await: the background worker cannot run before this controlled pass.
    for (generation, retries) in [(a, 1), (b, 0)] {
        let name = generation.function.as_str();
        let owner = Arc::new(shared.admit_execution(name, generation.id, 16).unwrap());
        let input = owner.retain_queued_input().unwrap();
        let (sender, receiver) = mpsc::channel(2);
        shared
            .insert_live_queued(
                name,
                name,
                generation.id,
                retries,
                SystemTime::now(),
                owner.logical_released(),
                owner.input_references(),
                Arc::new(tokio::sync::Notify::new()),
                None,
                true,
                None,
                None,
                Arc::downgrade(&owner),
                sender.clone(),
                4,
                crate::invocation::InvocationKind::Sync,
            )
            .unwrap();
        let task = QueuedTicket::new(input, Arc::clone(&owner), sender);
        if retries == 1 {
            assert!(runtime.sync_enqueue_fresh(name, 1, name, 4, task).is_ok());
        } else {
            // Preload one blocked backlog entry directly. This fixture bypasses
            // only its initial admission policy, not A's retry or dispatch.
            assert!(
                runtime
                    .enqueue(name, 1, generation.clone(), Instant::now(), task, 4)
                    .is_ok()
            );
        }
        owners.push(owner);
        receivers.push(receiver);
    }
    assert_eq!(runtime.engine.pending_depth(), 2);
    runtime.engine.pass().unwrap();
    // A's base + queued reader exhaust its limit. Its warm failure tries to
    // retry while B remains pending. With no settled sample the estimate is
    // infinite; an incorrectly early sample instead permits a 30s estimate.
    let metrics = capacity.sync_metric_snapshot();
    let a = &metrics["sample-a"].counters;
    assert_eq!(a.admitted, 1, "unsettled submit sample admitted a retry");
    assert_eq!(a.rejected, 1);
    assert_eq!(
        a.rejected_by_reason[SyncQueueRejectReason::EstWait.index()],
        1
    );
    assert!(shared.execution_finished("sample-a"));
    shared.begin_shutdown();
    runtime.dispose();
    runtime.close().await.unwrap();
    drop(held_b);
    drop(receivers);
    drop(owners);
    assert_eq!(shared.snapshot().input_references, 0);
}

#[tokio::test]
async fn function_profile_does_not_accumulate_sync_estimator_samples() {
    let config = Config {
        experimental_in_memory: true,
        admission_profile: AdmissionProfile::FunctionQueue,
        initial_strategy: "shared-queue".into(),
        max_input_references: 2,
        sync_queue: SyncQueueConfig {
            per_function_min_samples: 1,
            max_estimated_wait_nanos: 30_000_000_000,
            ..SyncQueueConfig::default()
        },
        ..Config::default()
    };
    let shared = InvocationShared::new(config.clone()).unwrap();
    let capacity = Arc::clone(shared.capacity());
    let generation = capacity.register("function-profile", 1).unwrap();
    let runtime = QueueRuntime::start(&shared, Arc::clone(&capacity), &config).unwrap();
    let owner = Arc::new(
        shared
            .admit_execution("function-profile", generation.id, 16)
            .unwrap(),
    );
    let input = owner.retain_queued_input().unwrap();
    let (sender, receiver) = mpsc::channel(2);
    shared
        .insert_live_queued(
            "profile-id",
            "function-profile",
            generation.id,
            0,
            SystemTime::now(),
            owner.logical_released(),
            owner.input_references(),
            Arc::new(tokio::sync::Notify::new()),
            None,
            true,
            None,
            None,
            Arc::downgrade(&owner),
            sender.clone(),
            4,
            crate::invocation::InvocationKind::Sync,
        )
        .unwrap();
    let task = QueuedTicket::new(input, Arc::clone(&owner), sender);
    assert!(
        runtime
            .enqueue("profile-id", 1, generation, Instant::now(), task, 4)
            .is_ok()
    );
    runtime.engine.pass().unwrap();
    assert!(shared.execution_finished("profile-id"));
    // FUNCTION_QUEUE never invokes the sync throughput observer. With no
    // dispatch sample, an unknown function still has an infinite estimate.
    let estimate = runtime
        .sync
        .as_ref()
        .unwrap()
        .evaluate("unknown", 1, sync_queue::epoch_now());
    assert_eq!(estimate, Err(SyncQueueRejectReason::EstWait));
    shared.begin_shutdown();
    runtime.dispose();
    runtime.close().await.unwrap();
    drop(receiver);
    drop(owner);
    assert_eq!(shared.snapshot().input_references, 0);
}

#[tokio::test]
async fn canceled_durable_delete_clears_function_estimator_state() {
    use crate::catalog_coordinator::TestPause;
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    struct Release(Arc<TestPause>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let scratch = Scratch(std::env::temp_dir().join(format!(
        "nanofaas-sync-delete-{}-{}", std::process::id(),
        SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_nanos()
    )));
    std::fs::create_dir(&scratch.0).unwrap();
    let state = crate::AppState::new(Config {
        catalog_path: scratch.0.join("functions.json"),
        admission_profile: AdmissionProfile::SyncQueue,
        initial_strategy: "shared-queue".into(),
        sync_queue: SyncQueueConfig {
            per_function_min_samples: 2,
            max_estimated_wait_nanos: 1_000_000_000_000,
            ..SyncQueueConfig::default()
        },
        ..Config::default()
    })
    .await
    .unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": "deleted", "image": "unused", "executionMode": "LOCAL", "maxRetries": 0
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(1800),
    )
    .unwrap();
    state.register_function(spec).await.unwrap();
    let module = state.queue().sync.as_ref().unwrap();
    let now = sync_queue::epoch_now();
    for _ in 0..2 {
        module.record_dispatched("deleted", now);
    }
    for _ in 0..10 {
        module.record_dispatched("other", now);
    }
    assert_eq!(module.evaluate("deleted", 1, now), Ok(15.0));
    let pause = TestPause::new();
    let _release_on_failure = Release(Arc::clone(&pause));
    state.arm_catalog_pause(Arc::clone(&pause));
    let caller = {
        let state = state.clone();
        tokio::spawn(async move { state.remove_function("deleted").await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("delete reaches owned save");
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    pause.release();
    state.join_catalog_mutations().await.unwrap();
    assert!(state.get_function("deleted").is_none());
    let estimate = module.evaluate("deleted", 1, sync_queue::epoch_now());
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    // Removal deletes only per-function history. Global history remains12,
    // giving30/12 instead of the deleted function's stale30/2 estimate.
    assert_eq!(
        estimate,
        Ok(2.5),
        "caller cancellation skipped estimator removal"
    );
}
