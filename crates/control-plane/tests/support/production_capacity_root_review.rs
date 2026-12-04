//! Independent observation of production admission, before spawned transport polls.
use super::*;

#[tokio::test]
async fn stale_initial_context_keeps_logical_identity_while_borrowing_current_capacity() {
    for recreate in [false, true] {
        let state = crate::AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let spec = crate::resolve::resolve(
            serde_json::from_value(serde_json::json!({
                "name": "fn", "image": "unused", "executionMode": "LOCAL",
                "concurrency": 1, "maxRetries": 1
            }))
            .unwrap(),
            crate::config::FunctionDefaults::default(),
            Duration::from_secs(30 * 60),
        )
        .unwrap();
        state.register_function(spec.clone()).await.unwrap();
        let crate::registry::DispatchLookup::Available(dispatch, logical) =
            state.dispatch_lookup("fn")
        else {
            panic!("registered function missing");
        };
        state.remove_function("fn").await.unwrap();
        if recreate {
            state.register_function(spec).await.unwrap();
        }
        let shared = state.invocation();
        let ownership = shared.admit_execution("fn", logical, 1).unwrap();
        let (sender, _receiver) = oneshot::channel();
        shared
            .spawn_execution(
                ExecutionContext {
                    execution_id: "stale-initial".into(),
                    dispatch,
                    generation: logical,
                    input: DispatchInput::Local(Arc::from(
                        RawValue::from_string("1".into()).unwrap(),
                    )),
                    idempotency_header: None,
                    trace_id: None,
                    started_at: SystemTime::now(),
                    kind: InvocationKind::Sync,
                },
                ownership,
                sender,
                None,
            )
            .unwrap();
        // Current-thread runtime: no await between spawn and these observations,
        // so the physical lease is held but LOCAL has not executed yet.
        let physical = shared.capacity().active_generation("fn").unwrap();
        assert_ne!(physical.id, logical);
        assert_eq!(
            shared.current_generation("stale-initial"),
            Some(("fn".into(), logical))
        );
        assert!(!shared.generation_is_current("fn", logical));
        assert_eq!(
            shared
                .snapshot()
                .concurrency_by_generation
                .get(&physical.id),
            Some(&1)
        );
        assert!(shared.try_concurrency_direct("fn", 1).is_err());
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
        let drained = shared.snapshot();
        assert!(drained.concurrency_by_generation.is_empty());
        assert_eq!(drained.executions_global, 0);
        assert_eq!(drained.input_references, 0);
        assert_eq!(shared.capacity().entry_count(), usize::from(recreate));
    }
}

#[tokio::test]
async fn retry_uses_current_patch_limits_and_timeout_patch_preserves_throttle() {
    let state = crate::AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": "fn", "image": "unused", "executionMode": "LOCAL",
            "concurrency": 2, "maxRetries": 0
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(30 * 60),
    )
    .unwrap();
    state.register_function(spec).await.unwrap();
    let shared = state.invocation();
    let capacity = shared.capacity();
    let generation = capacity.active_generation("fn").unwrap();
    let held = shared.try_concurrency_direct("fn", 99).unwrap();
    let patch = |value| serde_json::from_value(value).unwrap();
    state
        .update_function("fn", patch(serde_json::json!({"concurrency": 1})))
        .await
        .unwrap();
    assert!(
        shared
            .try_concurrency_generation("fn", generation.id)
            .is_err()
    );
    state
        .update_function("fn", patch(serde_json::json!({"concurrency": 2})))
        .await
        .unwrap();
    let retry = shared
        .try_concurrency_generation("fn", generation.id)
        .unwrap();
    assert_eq!(capacity.in_flight("fn"), 2);
    drop(retry);
    capacity.set_effective_concurrency("fn", 1);
    state
        .update_function("fn", patch(serde_json::json!({"timeoutMs": 500})))
        .await
        .unwrap();
    assert_eq!(capacity.effective_concurrency("fn"), 1);
    state
        .update_function("fn", patch(serde_json::json!({"concurrency": 4})))
        .await
        .unwrap();
    assert_eq!(capacity.effective_concurrency("fn"), 1);
    assert_eq!(capacity.active_generation("fn"), Some(generation));
    assert_eq!(capacity.in_flight("fn"), 1);
    drop(held);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}
