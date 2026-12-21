use super::*;
#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
use crate::runtime_config_api::METRIC_NAMESPACES;
use crate::{AppState, Config};
use axum::http::StatusCode;
#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
use axum::response::Response;
use std::time::Duration;
#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
use std::time::Instant;
#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
use tokio::sync::oneshot;

#[tokio::test]
async fn two_changes_are_admitted_and_a_disconnected_waiter_does_not_cancel_its_change() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        runtime_config_enabled: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let admin = state.runtime_config().unwrap();
    let gate = admin.lock_transaction().await;
    let submit = |rate| {
        let admin = Arc::clone(admin);
        tokio::spawn(async move {
            admin
                .submit(
                    CONTROL_PLANE.into(),
                    0,
                    Map::from_iter([("rateMaxPerSecond".into(), json!(rate))]),
                )
                .await
        })
    };
    let first = submit(42);
    wait_for_permits(admin, 1).await;
    let second = submit(43);
    wait_for_permits(admin, 0).await;
    let busy = submit(44).await.unwrap();
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(busy.into_body(), 8192).await.unwrap();
    let error = serde_json::from_slice::<Value>(&body).unwrap();
    assert_eq!(error["error"], "RUNTIME_CONFIG_BUSY");
    assert!(error["message"].is_string());
    first.abort();
    drop(gate);

    let second = tokio::time::timeout(Duration::from_secs(2), second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.status(), StatusCode::CONFLICT);
    assert_eq!(
        state.invocation().admission_limits().rate_max_per_second,
        42
    );
    assert_eq!(admin.metrics().revision, 1);

    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn revision_exhaustion_refuses_scheduler_before_switch_or_timing() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        runtime_config_enabled: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let admin = state.runtime_config().unwrap();
    admin.set_revision(i64::MAX);
    let snapshot = admin.test_snapshot(i64::MAX);
    let initial = state.queue().active_strategy_id();
    let target = if initial == "per-function" {
        "shared-queue"
    } else {
        "per-function"
    };
    assert_eq!(
        admin.test_snapshot(i64::MAX)["namespaces"]["scheduler"]["strategy"],
        initial
    );
    let response = admin
        .submit(
            "scheduler".to_owned(),
            i64::MAX,
            Map::from_iter([("strategy".to_owned(), json!(target))]),
        )
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let metrics = admin.metrics();
    assert_eq!(metrics.revision, i64::MAX);
    assert_eq!(metrics.timer.count, 0);
    let scheduler_slot = METRIC_NAMESPACES
        .iter()
        .position(|&n| n == "scheduler")
        .unwrap();
    assert_eq!(metrics.updates[scheduler_slot], [0, 0]);
    assert_eq!(admin.test_snapshot(metrics.revision), snapshot);
    assert_eq!(state.queue().active_strategy_id(), initial);
    assert_eq!(state.queue().switch_counts(), [0, 0, 0]);

    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
fn scheduler_patch() -> axum::extract::Request {
    axum::http::Request::patch("/v1/admin/runtime-config/scheduler")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            r#"{"expectedRevision":0,"values":{"strategy":"shared-queue"}}"#,
        ))
        .unwrap()
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
async fn response_json(response: Response) -> Value {
    let body = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn scheduler_patch_waits_for_the_engine_to_activate() {
    use std::{
        future::{Future, poll_fn},
        task::Poll,
    };
    use tower::ServiceExt;

    let state = AppState::new(Config {
        experimental_in_memory: true,
        runtime_config_enabled: true,
        initial_strategy: "per-function".into(),
        ..Config::default()
    })
    .await
    .unwrap();
    let admin = state.runtime_config().unwrap();
    let (entered_tx, entered) = oneshot::channel();
    let (release, gate) = oneshot::channel::<()>();
    let engine = state.queue().engine_for_test();
    *engine.observations.before_switch.lock().unwrap() = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = gate.blocking_recv();
    }));

    let app = crate::api::router(state.clone());
    let mut patch = std::pin::pin!(app.oneshot(scheduler_patch()));
    assert!(
        poll_fn(|cx| Poll::Ready(patch.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    tokio::time::timeout(Duration::from_secs(3), entered)
        .await
        .unwrap()
        .unwrap();
    // Poll the real router again with the switch held before the engine gate.
    assert!(
        poll_fn(|cx| Poll::Ready(patch.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert_eq!(engine.active_strategy().id(), "per-function");
    assert_eq!(engine.active_epoch(), 0);
    assert_eq!(admin.metrics().revision, 0);

    release.send(()).unwrap();
    let response = tokio::time::timeout(Duration::from_secs(3), patch)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response_json(response).await;
    assert_eq!(body["revision"], 1);
    assert_eq!(
        body["effectiveConfig"]["namespaces"]["scheduler"]["strategy"],
        "shared-queue"
    );
    assert_eq!(engine.active_strategy().id(), "shared-queue");
    assert_eq!(engine.active_epoch(), 1);
    assert_eq!(admin.metrics().revision, 1);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn scheduler_patch_reports_real_engine_refusal_without_publishing() {
    use crate::config::{AdmissionProfile, SyncQueueConfig};
    use crate::execution_runtime_api::MAX_SWITCH_REBUILD_TICKETS;
    use crate::queue::QueuedTicket;
    use tower::ServiceExt;

    let count = MAX_SWITCH_REBUILD_TICKETS + 1;
    let state = AppState::new(Config {
        experimental_in_memory: true,
        runtime_config_enabled: true,
        initial_strategy: "per-function".into(),
        admission_profile: AdmissionProfile::SyncQueue,
        sync_queue: SyncQueueConfig {
            max_depth: i32::try_from(count).unwrap(),
            ..SyncQueueConfig::default()
        },
        executions_global: count,
        executions_per_function: count,
        ..Config::default()
    })
    .await
    .unwrap();
    let admin = state.runtime_config().unwrap();
    let queue = state.queue();
    let engine = queue.engine_for_test();
    let shared = state.invocation();
    let generation = shared.capacity().register("held", 1).unwrap();
    let (grant, _receiver) = tokio::sync::mpsc::channel(1);
    let not_before = Instant::now() + Duration::from_secs(60);
    for id in 0..count {
        let owner = Arc::new(shared.admit_execution("held", generation.id, 0).unwrap());
        let ticket = QueuedTicket::new(owner.retain_queued_input().unwrap(), owner, grant.clone());
        assert!(
            queue
                .enqueue(
                    &format!("held-{id}"),
                    1,
                    generation.clone(),
                    not_before,
                    ticket,
                    count
                )
                .is_ok()
        );
    }
    assert_eq!(queue.reserved_total(), count);
    let snapshot = admin.test_snapshot(0);

    let response = crate::api::router(state.clone())
        .oneshot(scheduler_patch())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response_json(response).await,
        json!({
            "error": "RUNTIME_CONFIG_APPLY_FAILED",
            "message": "Apply failed; not committed",
            "detail": "too much reserved work to switch scheduler",
        })
    );
    assert_eq!(admin.metrics().revision, 0);
    assert_eq!(admin.test_snapshot(0), snapshot);
    assert_eq!(engine.active_epoch(), 0);
    assert_eq!(queue.switch_counts(), [0, 0, 1]);
    assert_eq!(queue.reserved_total(), count);
    assert_eq!(queue.snapshot().pending, count);

    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}

async fn wait_for_permits(admin: &RuntimeConfig, count: usize) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while admin.available_permits() != count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
