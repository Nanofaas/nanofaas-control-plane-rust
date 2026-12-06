// Independent controlled interleaving: request lookup precedes replacement and publication.
// Include as a child of api.rs to exercise real private admission without a test hook.
use super::*;

#[tokio::test]
async fn fresh_queue_publication_uses_current_capacity_but_keeps_logical_generation() {
    let state = AppState::new(crate::config::Config {
        experimental_in_memory: true,
        ..crate::config::Config::default()
    })
    .await
    .unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": "replacement", "image": "unused", "executionMode": "LOCAL",
            "concurrency": 1, "queueSize": 4, "maxRetries": 1
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(1800),
    )
    .unwrap();
    state.register_function(spec.clone()).await.unwrap();
    let crate::registry::DispatchLookup::Available(dispatch, logical) =
        state.dispatch_lookup("replacement")
    else {
        panic!("initial function missing")
    };
    state.remove_function("replacement").await.unwrap();
    state.register_function(spec).await.unwrap();
    let current = state
        .invocation()
        .capacity()
        .active_generation("replacement")
        .unwrap();
    assert_ne!(logical, current.id);
    // Keep the new physical generation occupied; the first ticket must remain pending.
    let held = state
        .invocation()
        .capacity()
        .try_acquire(&current, || {})
        .unwrap();
    let (sender, receiver) = oneshot::channel();
    let input = DispatchInput::Local(Arc::from(
        serde_json::value::RawValue::from_string("1".into()).unwrap(),
    ));
    let admitted = admit_queued(
        &state,
        "replacement",
        dispatch,
        logical,
        input,
        1,
        true,
        Some(sender),
        None,
        None,
        None,
        crate::invocation::InvocationKind::Sync,
    )
    .await;
    assert!(
        admitted.is_ok(),
        "Java resolves fresh ticket capacity by name at publication: {admitted:?}"
    );
    let (execution_id, offloaded_to) = admitted.unwrap();
    assert!(offloaded_to.is_none());
    assert_eq!(
        state.queue().snapshot().per_generation.get(&current),
        Some(&1)
    );
    // A callback before physical dispatch can trigger a retry. The logical
    // generation remains old, so that retry must conclude with its prior error,
    // not attach to the replacement merely because the first ticket did.
    let answer = Arc::new(crate::invocation::TerminalAnswer::error(
        "OLD_LOGICAL_GENERATION",
        "retry must remain fenced".into(),
        Some(503),
    ));
    let waiters = state
        .invocation()
        .complete_callback(&execution_id, Some(1), &answer);
    for waiter in waiters {
        let _ = waiter.send(Arc::clone(&answer));
    }
    let received = tokio::time::timeout(Duration::from_secs(2), receiver)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        received.error.as_ref().unwrap().code.as_deref(),
        Some("OLD_LOGICAL_GENERATION")
    );
    assert_eq!(state.queue().snapshot().pending, 0);
    drop(held);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}
