//! Independent controlled interleaving of volatile DELETE and re-registration.
use super::*;
use crate::queue::QueuedTicket;
use std::time::{Duration, Instant, SystemTime};

#[tokio::test]
async fn delayed_delete_notification_preserves_replacement_generation_queue() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": "replacement", "image": "unused", "executionMode": "LOCAL",
            "concurrency": 1, "queueSize": 4, "maxRetries": 0
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(1800),
    )
    .unwrap();
    state.register_function(spec.clone()).await.unwrap();
    let old = state
        .invocation()
        .capacity()
        .active_generation("replacement")
        .unwrap();
    // Execute the mutation prefix of volatile remove_function, pausing exactly
    // before its post-lock retire_function notification. No sleeps or races.
    state.with_registry(|registry| {
        assert!(registry.remove("replacement").unwrap().is_some());
        state.invocation().capacity().retire_generation(&old);
        state.invocation().pool().remove_reference("replacement");
    });
    state.register_function(spec).await.unwrap();
    let current = state
        .invocation()
        .capacity()
        .active_generation("replacement")
        .unwrap();
    assert_ne!(old, current);
    let shared = state.invocation();
    let owner = Arc::new(
        shared
            .admit_execution("replacement", current.id, 16)
            .unwrap(),
    );
    let queued = owner.retain_queued_input().unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(64);
    shared
        .insert_live_queued(
            "replacement-current",
            "replacement",
            current.id,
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
            crate::invocation::InvocationKind::Async,
        )
        .unwrap();
    assert!(
        state
            .queue()
            .enqueue(
                "replacement-current",
                1,
                current.clone(),
                Instant::now() + Duration::from_secs(60),
                QueuedTicket::new(queued, Arc::clone(&owner), sender),
                4,
            )
            .is_ok()
    );
    assert_eq!(state.queue().snapshot().pending, 1);
    // Resume the old deletion's post-lock notification. Its name is shared,
    // but the replacement generation's record and ticket must remain intact.
    shared.retire_function("replacement");
    assert_eq!(
        state.queue().snapshot().per_generation.get(&current),
        Some(&1)
    );
    assert!(!shared.execution_finished("replacement-current"));
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    drop(owner);
    assert_eq!(shared.snapshot().input_bytes_global, 0);
}

#[tokio::test]
async fn buffered_dispatch_grant_keeps_input_charged_until_its_guard_drops() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": "buffered", "image": "unused", "executionMode": "LOCAL",
            "concurrency": 1, "queueSize": 4, "maxRetries": 0
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(1800),
    )
    .unwrap();
    state.register_function(spec).await.unwrap();
    let shared = state.invocation();
    let generation = shared.capacity().active_generation("buffered").unwrap();
    let owner = Arc::new(
        shared
            .admit_execution("buffered", generation.id, 16)
            .unwrap(),
    );
    let queued = owner.retain_queued_input().unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(64);
    shared
        .insert_live_queued(
            "buffered-grant",
            "buffered",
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
            crate::invocation::InvocationKind::Async,
        )
        .unwrap();
    assert!(
        state
            .queue()
            .enqueue(
                "buffered-grant",
                1,
                generation,
                Instant::now(),
                QueuedTicket::new(queued, Arc::clone(&owner), sender),
                4,
            )
            .is_ok()
    );
    // Use the real engine worker/adapter, but hold its grant rather than start
    // I/O. Once submitted, the engine ticket no longer owns the reservation.
    let grant = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shared.snapshot().input_references, 2);
    // Coordinator teardown may release its original owner while a buffered
    // grant is being discarded. That grant still owns a physical input guard.
    drop(owner);
    assert_eq!(
        shared.snapshot().input_bytes_global,
        16,
        "a still-owned physical reader must retain its charged input"
    );
    drop(grant);
    assert_eq!(shared.snapshot().input_bytes_global, 0);
    assert_eq!(shared.snapshot().input_references, 0);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn concurrency_patch_wakes_blocked_queue_without_waiting_for_poll_timer() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": "patch-wake", "image": "unused", "executionMode": "LOCAL",
            "concurrency": 1, "queueSize": 4, "maxRetries": 0
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(1800),
    )
    .unwrap();
    state.register_function(spec).await.unwrap();
    let shared = state.invocation();
    let generation = shared.capacity().active_generation("patch-wake").unwrap();
    let held = shared.capacity().try_acquire(&generation, || {}).unwrap();
    let owner = Arc::new(
        shared
            .admit_execution("patch-wake", generation.id, 16)
            .unwrap(),
    );
    let queued = owner.retain_queued_input().unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(64);
    shared
        .insert_live_queued(
            "patch-grant",
            "patch-wake",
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
            crate::invocation::InvocationKind::Async,
        )
        .unwrap();
    assert!(
        state
            .queue()
            .enqueue(
                "patch-grant",
                1,
                generation,
                Instant::now(),
                QueuedTicket::new(queued, Arc::clone(&owner), sender),
                4,
            )
            .is_ok()
    );
    // Virtual time lets the worker run and park while capacity is exhausted.
    // The following deadline is shorter than its 50/500 ms safety polling.
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(matches!(
        receiver.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    state
        .update_function(
            "patch-wake",
            serde_json::from_value(serde_json::json!({"concurrency": 2})).unwrap(),
        )
        .await
        .unwrap();
    let grant = tokio::time::timeout(Duration::from_millis(10), receiver.recv())
        .await
        .expect("PATCH opened capacity but did not wake the blocked queue")
        .expect("grant channel closed");
    drop(grant);
    drop(held);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    drop(owner);
    assert_eq!(shared.snapshot().input_bytes_global, 0);
    let shared_weak = Arc::downgrade(shared);
    let capacity_weak = Arc::downgrade(shared.capacity());
    drop(state);
    assert!(
        shared_weak.upgrade().is_none(),
        "shutdown retained invocation ownership"
    );
    assert!(
        capacity_weak.upgrade().is_none(),
        "capacity notification formed an ownership cycle"
    );
}
