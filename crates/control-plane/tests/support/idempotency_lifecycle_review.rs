//! Independent resource regressions for the HTTP/store integration.
use super::*;

#[tokio::test]
async fn timed_out_replays_cannot_accumulate_unbounded_closed_waiter_channels() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        waiters_global: 2,
        waiters_per_function: 2,
        ..Config::default()
    })
    .unwrap();
    let original_quota = shared.reserve_waiter("fn").unwrap();
    let (sender, original_receiver) = oneshot::channel();
    assert!(shared.publish_live(
        "held",
        "fn",
        1,
        0,
        SystemTime::now(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Notify::new()),
        sender,
    ));
    for _ in 0..128 {
        let quota = shared.reserve_waiter("fn").unwrap();
        let (sender, receiver) = oneshot::channel();
        assert!(shared.subscribe_live("held", sender));
        // Same ownership drops as a timed-out/disconnected API waiter.
        drop(receiver);
        drop(quota);
        assert_eq!(shared.snapshot().waiters_global, 1);
    }
    let retained = shared.lock_inner().live["held"].waiters.len();
    assert!(
        retained <= 2,
        "active waiter quota is two, but {retained} channels accumulated from sequential expired callers"
    );
    drop(original_receiver);
    drop(original_quota);
    shared.begin_shutdown();
}

#[tokio::test]
async fn scraping_an_expired_key_does_not_run_the_maintenance_it_observes() {
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    // No listener/background task: the expired entry cannot disappear due to
    // an unrelated 500 ms tick while we test the metrics endpoint itself.
    let state = crate::state::AppState::new(Config {
        experimental_in_memory: true,
        max_lifetime: Duration::from_millis(10_000),
        max_keys: 1,
        ..Config::default()
    })
    .await
    .unwrap();
    let shared = state.invocation();
    let old = Instant::now() - Duration::from_secs(20);
    assert!(matches!(
        shared
            .lock_inner()
            .idempotency
            .acquire_or_get("fn", "expired", old),
        AcquireResult::Claimed { .. }
    ));
    assert!(matches!(
        shared
            .lock_inner()
            .idempotency
            .acquire_or_get("fn", "second", old),
        AcquireResult::BudgetExhausted
    ));
    assert_eq!(shared.snapshot().idempotency_keys_held, 1);
    let response = crate::management::management_router(state.clone())
        .oneshot(
            axum::http::Request::builder()
                .uri("/actuator/prometheus")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(
        text.lines().any(|line| line == "idempotency_keys_held 1"),
        "{text}"
    );
    assert_eq!(shared.snapshot().idempotency_keys_held, 1);
    assert!(
        text.lines()
            .any(|line| line == "idempotency_key_budget_rejections_total 1"),
        "{text}"
    );
    shared.sweep_now();
    assert_eq!(shared.snapshot().idempotency_keys_held, 0);
    shared.begin_shutdown();
}

#[tokio::test]
async fn publishing_a_claim_wakes_callers_already_waiting_for_admission() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .unwrap();
    let token = match shared.keyed_lookup("fn", "key", Instant::now()) {
        KeyedLookup::Fresh { token } => token,
        other => panic!("expected fresh claim, got {other:?}"),
    };
    let wake = shared.idempotency_wake();
    let notified = wake.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    assert!(matches!(
        shared.keyed_lookup("fn", "key", Instant::now()),
        KeyedLookup::Pending
    ));
    let (sender, receiver) = oneshot::channel();
    shared
        .insert_live(
            "execution",
            "fn",
            1,
            0,
            SystemTime::now(),
            Arc::new(AtomicBool::new(false)),
            InputReferences::new(
                shared.config.max_input_references,
                Arc::clone(&shared.input_references_gauge),
            ),
            Arc::new(Notify::new()),
            Some(sender),
            true,
            Some("key"),
            Some(&token),
            crate::invocation::InvocationKind::Sync,
        )
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), notified)
            .await
            .is_ok(),
        "publication left an already registered caller asleep until terminal completion"
    );
    assert!(matches!(
        shared.keyed_lookup("fn", "key", Instant::now()),
        KeyedLookup::Live { .. }
    ));
    drop(receiver);
    shared.begin_shutdown();
}

#[tokio::test]
async fn pending_claim_uses_function_deadline_before_reserving_a_result_waiter() {
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let state = crate::state::AppState::new(Config {
        experimental_in_memory: true,
        waiters_global: 1,
        waiters_per_function: 1,
        ..Config::default()
    })
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let response = router.clone().oneshot(axum::http::Request::builder()
        .method("POST").uri("/v1/functions").header("content-type", "application/json")
        .body(axum::body::Body::from(r#"{"name":"pending","image":"unused","executionMode":"EXTERNAL","endpointUrl":"http://127.0.0.1:1","timeoutMs":100,"maxRetries":0}"#)).unwrap()).await.unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::CREATED);
    let shared = state.invocation();
    assert!(matches!(
        shared.keyed_lookup("pending", "owned", Instant::now()),
        KeyedLookup::Fresh { .. }
    ));
    let occupied = shared.reserve_waiter("pending").unwrap();
    let started = Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        router.oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/v1/functions/pending:invoke")
                .header("content-type", "application/json")
                .header("idempotency-key", "owned")
                .header("x-timeout-ms", "1")
                .body(axum::body::Body::from(r#"{"input":1}"#))
                .unwrap(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::CONFLICT);
    assert!(
        started.elapsed() >= Duration::from_millis(100),
        "pending admission used the caller's result timeout"
    );
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(error["error"], "IDEMPOTENCY_KEY_IN_USE");
    assert_eq!(
        error["message"],
        "Idempotency key is still claimed by another request"
    );
    assert_eq!(shared.snapshot().waiters_global, 1);
    assert_eq!(shared.snapshot().executions_global, 0);
    drop(occupied);
    shared.begin_shutdown();
}
