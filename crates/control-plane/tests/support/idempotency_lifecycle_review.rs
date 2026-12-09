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
async fn cancelling_unpublished_and_waiting_callers_releases_only_their_ownership() {
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    let state = crate::AppState::new(Config {
        experimental_in_memory: true,
        waiters_global: 1,
        waiters_per_function: 1,
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        admission_profile: crate::config::AdmissionProfile::Direct,
        ..Config::default()
    })
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let request = |path: &str, body: &'static str| {
        router.clone().oneshot(
            axum::http::Request::post(path)
                .header("content-type", "application/json")
                .header("idempotency-key", "shared")
                .body(axum::body::Body::from(body))
                .unwrap(),
        )
    };
    let registered = request(
        "/v1/functions",
        r#"{"name":"fn","image":"unused","executionMode":"LOCAL","timeoutMs":5000}"#,
    )
    .await
    .unwrap();
    assert_eq!(registered.status(), axum::http::StatusCode::CREATED);
    let shared = state.invocation();
    let generation = shared.capacity().active_generation("fn").unwrap();
    let baseline = shared.snapshot();

    let (ready, held) = oneshot::channel();
    let owner = tokio::spawn({
        let shared = Arc::clone(shared);
        async move {
            let KeyedLookup::Fresh { token } = shared.keyed_lookup("fn", "shared", Instant::now())
            else {
                panic!("the test caller must acquire the unpublished claim");
            };
            let claim = shared.keyed_claim("fn", "shared", token);
            let execution = shared.admit_execution("fn", generation.id, 32).unwrap();
            let waiter = shared.reserve_waiter("fn").unwrap();
            ready.send(()).unwrap();
            // The fixture suspends with the same guards as a fresh admission.
            // Production does not yield in this part of admission.
            std::future::pending::<()>().await;
            drop((claim, execution, waiter));
        }
    });
    tokio::time::timeout(Duration::from_secs(1), held)
        .await
        .unwrap()
        .unwrap();
    let pending = shared.snapshot();
    assert_eq!(pending.idempotency_keys_held, 1);
    assert_eq!(pending.executions_global, 1);
    assert_eq!(pending.input_bytes_global, 32);
    assert_eq!(pending.waiters_global, 1);
    assert_eq!(pending.live, 0);

    let mut cancelled = Box::pin(request("/v1/functions/fn:invoke", r#"{"input":"dropped"}"#));
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    drop(cancelled);
    assert_eq!(shared.snapshot(), pending);
    assert!(matches!(
        shared.keyed_lookup("fn", "shared", Instant::now()),
        KeyedLookup::Pending
    ));

    let mut survivor = Box::pin(request(
        "/v1/functions/fn:invoke",
        r#"{"input":"survivor"}"#,
    ));
    assert!(futures_util::poll!(&mut survivor).is_pending());
    owner.abort();
    assert!(owner.await.unwrap_err().is_cancelled());
    assert_eq!(shared.snapshot(), baseline);

    let result = tokio::time::timeout(Duration::from_secs(2), survivor)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.status(), axum::http::StatusCode::OK);
    let result = result.into_body().collect().await.unwrap().to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&result).unwrap();
    assert_eq!(body["output"], "survivor");

    let replay = request("/v1/functions/fn:invoke", r#"{"input":"replay"}"#)
        .await
        .unwrap();
    assert_eq!(replay.status(), axum::http::StatusCode::OK);
    let replay = replay.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&replay).unwrap(),
        body
    );
    assert_eq!(
        shared.capacity().application_metric_snapshot()["fn"].dispatch,
        1
    );
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    let drained = shared.snapshot();
    assert_eq!(drained.live, 0);
    assert_eq!(drained.executions_global, 0);
    assert_eq!(drained.input_bytes_global, 0);
    assert_eq!(drained.waiters_global, 0);
}

#[tokio::test]
async fn pending_claim_uses_function_deadline_before_reserving_a_result_waiter() {
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let state = crate::state::AppState::new(Config {
        experimental_in_memory: true,
        waiters_global: 1,
        waiters_per_function: 1,
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        async_enabled: true,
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
    for action in [
        "invoke",
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        "enqueue",
    ] {
        let started = Instant::now();
        let response = tokio::time::timeout(
            Duration::from_secs(2),
            router.clone().oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!("/v1/functions/pending:{action}"))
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
        assert_eq!(
            response.status(),
            axum::http::StatusCode::CONFLICT,
            "{action}"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(100),
            "{action} pending admission used the caller's result timeout"
        );
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["error"], "IDEMPOTENCY_KEY_IN_USE");
        assert_eq!(
            error["message"],
            "Idempotency key is still claimed by another request"
        );
    }
    assert_eq!(shared.snapshot().waiters_global, 1);
    assert_eq!(shared.snapshot().executions_global, 0);
    drop(occupied);
    shared.begin_shutdown();
}

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
async fn run_same_key_async_admission_race(reject_first: bool) {
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
        response::Response,
    };
    use serde_json::{Value, json};
    use tower::ServiceExt;

    async fn envelope(response: Response) -> Value {
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap()
    }

    async fn wait_for_output(shared: &InvocationShared, id: &str, expected: &str) {
        let outcome = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(ExecutionStatusSnapshot::Terminal { answer, .. }) =
                    shared.status_snapshot(id)
                {
                    break answer;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("admitted work must complete");
        assert_eq!(outcome.state, TerminalState::Success);
        let view = serde_json::to_value(outcome.output.as_ref().unwrap()).unwrap();
        assert_eq!(view, json!(expected));
    }

    let state = crate::AppState::new(Config {
        experimental_in_memory: true,
        admission_profile: crate::config::AdmissionProfile::FunctionQueue,
        async_enabled: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let router = crate::router(state.clone());
    let register = Request::post("/v1/functions")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"name":"fn","image":"unused","executionMode":"LOCAL","queueSize":1,"concurrency":1,"timeoutMs":5000,"maxRetries":0}"#))
        .unwrap();
    assert_eq!(
        router.clone().oneshot(register).await.unwrap().status(),
        StatusCode::CREATED
    );
    let enqueue = |key: &str, input: &str| {
        router.clone().oneshot(
            Request::post("/v1/functions/fn:enqueue")
                .header("content-type", "application/json")
                .header("idempotency-key", key)
                .body(Body::from(json!({"input": input}).to_string()))
                .unwrap(),
        )
    };
    let shared = state.invocation();
    let capacity = shared.capacity();
    let filler = if reject_first {
        capacity.set_effective_concurrency("fn", 0);
        let accepted = enqueue("filler", "filler").await.unwrap();
        assert_eq!(accepted.status(), StatusCode::ACCEPTED);
        assert_eq!(state.queue_snapshot().pending, 1);
        Some(
            envelope(accepted).await["executionId"]
                .as_str()
                .unwrap()
                .to_owned(),
        )
    } else {
        let now = Instant::now();
        let KeyedLookup::Fresh { token } = shared.keyed_lookup("fn", "shared", now) else {
            panic!("the old key must start absent");
        };
        let mut inner = shared.lock_inner();
        inner
            .idempotency
            .publish_claim("fn", "shared", &token, "evicted", now)
            .unwrap();
        assert!(
            inner
                .idempotency
                .mark_reclaimable("fn", "shared", "evicted", now)
        );
        drop(inner);
        assert!(shared.status("evicted").is_none());
        None
    };

    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    *shared.before_admission_enqueue.lock().unwrap() = Some(Box::new(move |id| {
        entered_tx.send(id.to_owned()).unwrap();
        release_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the fixture must release admission");
    }));
    let first = tokio::spawn(enqueue("shared", "first"));
    let first_id = tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first_id, "evicted");
    let before = shared.snapshot();
    assert_eq!(before.idempotency_keys_held, 1 + usize::from(reject_first));
    assert_eq!(before.executions_global, 1 + usize::from(reject_first));
    assert!(matches!(
        shared.keyed_lookup("fn", "shared", Instant::now()),
        KeyedLookup::Pending
    ));

    let mut second = Box::pin(enqueue("shared", "second"));
    assert!(futures_util::poll!(&mut second).is_pending());
    assert_eq!(
        shared.snapshot(),
        before,
        "the contender cannot reserve a second admission"
    );
    assert!(!first.is_finished());

    release_tx.send(()).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    if let Some(filler) = filler {
        assert_eq!(first.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(shared.status(&first_id).is_none());
        capacity.set_effective_concurrency("fn", 1);
        wait_for_output(shared, &filler, "filler").await;
    } else {
        assert_eq!(first.status(), StatusCode::ACCEPTED);
        assert_eq!(envelope(first).await["executionId"], first_id);
    }

    let accepted = tokio::time::timeout(Duration::from_secs(2), second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(accepted.status(), StatusCode::ACCEPTED);
    let body = envelope(accepted).await;
    let id = body["executionId"].as_str().unwrap();
    if reject_first {
        assert_ne!(id, first_id);
        wait_for_output(shared, id, "second").await;
        assert!(shared.status(&first_id).is_none());
    } else {
        assert_eq!(id, first_id);
        wait_for_output(shared, id, "first").await;
    }
    let metrics = capacity.application_metric_snapshot()["fn"];
    assert_eq!(metrics.dispatch, 1 + u64::from(reject_first));
    assert_eq!(metrics.queue_rejected, u64::from(reject_first));
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    assert_eq!(state.queue_snapshot(), Default::default());
    let drained = shared.snapshot();
    assert_eq!(drained.idempotency_keys_held, 0);
    assert_eq!(drained.executions_global, 0);
    assert_eq!(drained.input_bytes_global, 0);
}

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abandoned_async_binding_has_one_winner_and_one_publication() {
    run_same_key_async_admission_race(false).await;
}

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_async_contender_reclaims_key_after_first_queue_rejection() {
    run_same_key_async_admission_race(true).await;
}

#[tokio::test]
async fn archival_replay_uses_the_error_state_even_without_error_details() {
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::Value;
    use tower::ServiceExt;

    let state = crate::AppState::new(Config {
        experimental_in_memory: true,
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        admission_profile: crate::config::AdmissionProfile::Direct,
        ..Config::default()
    })
    .await
    .unwrap();
    let router = crate::router(state.clone());
    let register = Request::post("/v1/functions")
        .header("content-type", "application/json")
        .body(Body::from(
            r#"{"name":"fn","image":"unused","executionMode":"LOCAL","maxRetries":0}"#,
        ))
        .unwrap();
    assert_eq!(
        router.clone().oneshot(register).await.unwrap().status(),
        StatusCode::CREATED
    );
    let shared = state.invocation();
    let capacity = shared.capacity();
    let generation = capacity.active_generation("fn").unwrap();
    let owner = shared.admit_execution("fn", generation.id, 16).unwrap();
    let key = "bare-failure";
    let id = "bare-error";
    let KeyedLookup::Fresh { token } = shared.keyed_lookup("fn", key, Instant::now()) else {
        panic!("the initial execution owns the key");
    };
    shared
        .insert_live(
            id,
            "fn",
            generation.id,
            0,
            SystemTime::now(),
            owner.logical_released(),
            owner.input_references(),
            Arc::new(Notify::new()),
            None,
            true,
            Some(key),
            Some(&token),
            InvocationKind::Sync,
        )
        .unwrap();
    let answer = Arc::new(TerminalAnswer {
        error: None,
        ..TerminalAnswer::error("UNUSED", "unused".into(), None)
    });
    let conclusion = shared.conclude_attempt(id, Some(1), &answer);
    assert!(matches!(conclusion, AttemptConclusion::Terminal { .. }));
    assert!(shared.lock_inner().live[id].completed);

    let replay = || {
        router.clone().oneshot(
            Request::post("/v1/functions/fn:invoke")
                .header("content-type", "application/json")
                .header("idempotency-key", key)
                .body(Body::from(r#"{"input":"must-not-run"}"#))
                .unwrap(),
        )
    };
    let live_replay = replay().await.unwrap();
    assert_eq!(live_replay.status(), StatusCode::OK);
    let live: Value =
        serde_json::from_slice(&to_bytes(live_replay.into_body(), 64 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(live["executionId"], id);
    assert_eq!(live["status"], "error");
    assert_eq!(live.get("error"), Some(&Value::Null));

    shared.remove_completed(id);
    assert!(!shared.lock_inner().live.contains_key(id));
    drop(owner);
    let archived_replay = replay().await.unwrap();
    assert_eq!(archived_replay.status(), StatusCode::OK);
    let archived: Value = serde_json::from_slice(
        &to_bytes(archived_replay.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(archived, live);

    let status = router
        .oneshot(
            Request::get("/v1/executions/bare-error")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    let status: Value =
        serde_json::from_slice(&to_bytes(status.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(status["status"], "error");
    assert_eq!(status.get("error"), Some(&Value::Null));
    assert_eq!(capacity.application_metric_snapshot()["fn"].dispatch, 0);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}
