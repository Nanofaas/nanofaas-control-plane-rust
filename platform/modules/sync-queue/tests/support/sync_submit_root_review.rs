//! Independent submit, profile and durable-deletion regressions; no network.
use super::*;
use crate::config::{AdmissionProfile, Config, SyncQueueConfig};
use std::time::{Duration, SystemTime};

#[cfg(feature = "k8s-deployment-provider")]
#[tokio::test]
async fn gateway_tickets_preserve_admission_eligibility_and_retry_deadlines() {
    use crate::{
        AppState,
        kubernetes_http_fixture::{Fixture, Gate, Reply},
    };
    use axum::{body::Body, http::Request};
    use serde_json::json;
    use tokio::time::timeout;
    use tower::ServiceExt;

    let bound = Duration::from_secs(3);
    let delay = Duration::from_millis(800);
    let max_wait = Duration::from_secs(4);
    for profile in [AdmissionProfile::FunctionQueue, AdmissionProfile::SyncQueue] {
        let runtime = Fixture::start().await;
        let response_gate = Arc::new(Gate::new(2));
        runtime.push(
            "POST",
            "/invoke",
            Reply::Gate {
                gate: Arc::clone(&response_gate),
                response: Box::new(Reply::Json(200, json!(1))),
            },
        );
        let state = AppState::new(Config {
            experimental_in_memory: true,
            admission_profile: profile,
            initial_strategy: "shared-queue".into(),
            retry_initial_backoff: delay,
            retry_max_backoff: delay,
            sync_queue: SyncQueueConfig {
                admission_enabled: true,
                max_queue_wait_nanos: i128::try_from(max_wait.as_nanos()).unwrap(),
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap();
        let function = crate::resolve::resolve(
            serde_json::from_value(json!({
                "name": "timed", "image": "unused", "executionMode": "EXTERNAL",
                "endpointUrl": format!("http://{}/invoke", runtime.addr),
                "concurrency": 1, "queueSize": 10, "maxRetries": 1, "timeoutMs": 8000,
            }))
            .unwrap(),
            state.config().function_defaults,
            state.config().max_lifetime,
        )
        .unwrap();
        state.register_function(function).await.unwrap();
        let capacity = state.invocation().capacity();
        let generation = capacity.active_generation("timed").unwrap();
        assert!(capacity.set_replica_dispatch_paused(&generation, true));
        let app = crate::router(state.clone());
        let pending_ticket = async || {
            timeout(bound, async {
                loop {
                    let mut tickets = state.queue().engine.pending_scheduling_tickets();
                    if !tickets.is_empty() {
                        assert_eq!(tickets.len(), 1);
                        break tickets.pop().unwrap();
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the gateway publishes a ticket while capacity is paused")
        };
        let admission_start = Instant::now();
        let caller = tokio::spawn(
            app.clone().oneshot(
                Request::post("/v1/functions/timed:invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"input":1}"#))
                    .unwrap(),
            ),
        );
        let first = pending_ticket().await;
        let admission_end = Instant::now();
        assert_eq!(first.id.attempt, 1);
        assert_eq!(first.generation, generation);
        assert!(admission_start <= first.not_before);
        assert!(first.not_before <= first.enqueued_at && first.enqueued_at <= admission_end);
        assert_eq!(state.queue().engine.queue_cap("timed"), Some(10));
        if profile == AdmissionProfile::SyncQueue {
            assert_eq!(first.queue_deadline, Some(first.not_before + max_wait));
        } else {
            assert_eq!(first.queue_deadline, None);
        }

        assert!(capacity.set_replica_dispatch_paused(&generation, false));
        timeout(bound, async {
            while runtime
                .requests()
                .iter()
                .all(|request| request.path() != "/invoke")
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first attempt reaches the held upstream response");
        assert!(capacity.set_replica_dispatch_paused(&generation, true));
        let failure_start = Instant::now();
        let callback = app
            .oneshot(
                Request::post(format!(
                    "/v1/internal/executions/{}:complete",
                    first.id.execution_id.as_str(),
                ))
                .header("content-type", "application/json")
                .header("X-Dispatch-Attempt", "1")
                .body(Body::from(
                    r#"{"success":false,"error":{"code":"RETRYABLE","message":"first attempt"}}"#,
                ))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(callback.status().as_u16(), 204);
        let retry = pending_ticket().await;
        let failure_end = Instant::now();
        assert_eq!(retry.id.execution_id, first.id.execution_id);
        assert_eq!(retry.id.attempt, 2);
        assert_eq!(retry.generation, generation);
        assert!(first.enqueued_at <= failure_start && failure_start <= retry.enqueued_at);
        assert!(retry.enqueued_at <= failure_end);
        assert!((failure_start + delay / 2..failure_end + delay).contains(&retry.not_before));
        assert_eq!(state.queue().engine.queue_cap("timed"), Some(10));
        if profile == AdmissionProfile::SyncQueue {
            let deadline = retry.queue_deadline.unwrap();
            assert!(retry.not_before < deadline);
            assert!((failure_start + max_wait..=retry.enqueued_at + max_wait).contains(&deadline));
        } else {
            assert_eq!(retry.queue_deadline, None);
        }
        assert!(!caller.is_finished());
        response_gate.arrive_and_wait().await;
        caller.abort();
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
        runtime.shutdown().await;
    }
}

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

#[tokio::test]
async fn dispatch_during_fresh_admission_settles_reservation_and_wait_sample() {
    let function = "echo";
    let config = Config {
        experimental_in_memory: true,
        admission_profile: AdmissionProfile::SyncQueue,
        initial_strategy: "shared-queue".into(),
        sync_queue: SyncQueueConfig {
            admission_enabled: true,
            per_function_min_samples: 1,
            max_estimated_wait_nanos: 30_000_000_000,
            max_queue_wait_nanos: 60_000_000_000,
            ..SyncQueueConfig::default()
        },
        ..Config::default()
    };
    let shared = InvocationShared::new(config.clone()).unwrap();
    let capacity = Arc::clone(shared.capacity());
    let generation = capacity.register(function, 1).unwrap();
    let runtime = QueueRuntime::start(&shared, Arc::clone(&capacity), &config).unwrap();
    let owner = Arc::new(shared.admit_execution(function, generation.id, 16).unwrap());
    let input = owner.retain_queued_input().unwrap();
    let (sender, mut receiver) = mpsc::channel(1);
    shared
        .insert_live_queued(
            "exec",
            function,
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

    let module = runtime.sync.as_ref().unwrap();
    assert_eq!(
        module.evaluate(function, 1, sync_queue::epoch_now()),
        Err(SyncQueueRejectReason::EstWait)
    );
    assert!(
        runtime
            .before_fresh_admitted
            .set(Box::new(|runtime| {
                assert_eq!(runtime.reserved_total(), 1);
                // The background worker cannot run on the current thread before
                // an await. Run its real pass before admission records success.
                runtime.engine.pass().unwrap();
                assert_eq!(runtime.reserved_total(), 0);
            }))
            .is_ok()
    );
    let ticket = QueuedTicket::new(input, Arc::clone(&owner), sender);
    assert!(
        runtime
            .sync_enqueue_fresh("exec", 1, function, 4, ticket)
            .is_ok()
    );
    let grant = receiver
        .try_recv()
        .expect("dispatch completed during admission");
    assert_eq!(
        capacity.sync_metric_snapshot()[function].counters.admitted,
        1
    );
    assert_eq!(runtime.reserved_total(), 0);
    let now = sync_queue::epoch_now();
    assert_eq!(module.evaluate(function, 1, now), Ok(30.0));

    module.record_dispatched("other", now);
    assert_eq!(module.evaluate(function, 1, now), Ok(30.0));
    runtime.function_removed(function);
    assert_eq!(module.evaluate(function, 1, now), Ok(15.0));

    drop(grant);
    shared.begin_shutdown();
    runtime.dispose();
    runtime.close().await.unwrap();
    drop(owner);
    assert_eq!(shared.snapshot().input_references, 0);
}

#[cfg(feature = "k8s-deployment-provider")]
#[tokio::test]
async fn shutdown_after_fresh_queue_insertion_returns_one_closed_response() {
    use crate::{AppState, kubernetes_http_fixture::Fixture};
    use axum::{body::Body, http::Request};
    use serde_json::json;
    use tower::ServiceExt;

    let upstream = Fixture::start().await;
    let state = Arc::new(
        AppState::new(Config {
            experimental_in_memory: true,
            admission_profile: AdmissionProfile::SyncQueue,
            initial_strategy: "shared-queue".into(),
            ..Config::default()
        })
        .await
        .unwrap(),
    );
    let spec = crate::resolve::resolve(
        serde_json::from_value(json!({
            "name": "echo", "image": "unused", "executionMode": "EXTERNAL",
            "endpointUrl": format!("http://{}/invoke", upstream.addr),
        }))
        .unwrap(),
        state.config().function_defaults,
        state.config().max_lifetime,
    )
    .unwrap();
    state.register_function(spec).await.unwrap();
    let state_for_shutdown = Arc::downgrade(&state);
    assert!(
        state
            .queue()
            .before_fresh_admitted
            .set(Box::new(move |runtime| {
                assert_eq!(runtime.reserved_total(), 1);
                assert_eq!(runtime.snapshot().pending, 1);
                state_for_shutdown.upgrade().unwrap().begin_shutdown();
                assert_eq!(runtime.reserved_total(), 0);
            }))
            .is_ok()
    );

    let app = crate::router(state.as_ref().clone());
    let invoke = || {
        app.clone().oneshot(
            Request::post("/v1/functions/echo:invoke")
                .header("content-type", "application/json")
                .header("idempotency-key", "close-during-admission")
                .body(Body::from(r#"{"input":1}"#))
                .unwrap(),
        )
    };
    let answer = tokio::time::timeout(Duration::from_secs(2), invoke())
        .await
        .expect("shutdown must resolve the client request")
        .unwrap();
    assert_eq!(answer.status().as_u16(), 503);
    assert!(state.invocation().is_closed());
    let second = invoke().await.unwrap();
    assert_eq!(second.status().as_u16(), 503);
    state.join_shutdown().await.unwrap();

    let capacity = state.invocation().capacity();
    let counters = capacity.sync_metric_snapshot()["echo"].counters;
    assert_eq!(counters.admitted, 1);
    assert_eq!(counters.rejected, 0);
    let application = capacity.application_metric_snapshot()["echo"];
    assert_eq!(application.dispatch, 0);
    assert_eq!(application.queue_rejected, 0);
    assert!(upstream.requests().is_empty());
    assert_eq!(state.queue_snapshot(), Default::default());
    let snapshot = state.invocation_snapshot();
    assert_eq!(snapshot.idempotency_keys_held, 0);
    assert_eq!(snapshot.retry_waiting, 0);
    assert_eq!(snapshot.executions_global, 0);
    assert_eq!(snapshot.input_references, 0);
    assert_eq!(snapshot.input_bytes_global, 0);
    upstream.shutdown().await;
}
