//! Independent observation of production admission, before spawned transport polls.
use super::*;

#[tokio::test]
async fn administrative_expiry_closes_the_held_transport_and_archives_the_error() {
    expire_held_http_exchange(
        "/held",
        1,
        |target| serde_json::json!({"executionMode": "EXTERNAL", "endpointUrl": target}),
    )
    .await;
}

#[cfg(feature = "ordinary-offload-preview")]
#[tokio::test]
async fn administrative_expiry_releases_offload_input_when_the_remote_transport_drops() {
    expire_held_http_exchange("/held/v1/functions/expiring:invoke", 0, |target| {
        serde_json::json!({
            "executionMode": "LOCAL",
            "offload": {"enabled": true, "mode": "ALWAYS", "targetUrl": target}
        })
    })
    .await;
}

async fn expire_held_http_exchange(
    expected_path: &str,
    expected_local_leases: usize,
    transport: impl FnOnce(String) -> serde_json::Value,
) {
    use crate::http_pool_fixture::{Fixture, Mode};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start(Mode::HoldNoResponse).await;
    let config = Config {
        experimental_in_memory: true,
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        admission_profile: crate::config::AdmissionProfile::Direct,
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        async_enabled: false,
        max_lifetime: Duration::from_secs(30),
        metrics_profile: crate::config::MetricsProfile::Advanced,
        ..Config::default()
    };
    let mut spec = transport(fixture.url("/held"));
    spec.as_object_mut().unwrap().extend(
        serde_json::json!({
            "name": "expiring", "image": "unused", "concurrency": 1,
            "timeoutMs": 10_000, "maxRetries": 0
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    let registered = crate::resolve::resolve(
        serde_json::from_value(spec).unwrap(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = crate::AppState::new(config.clone()).await.unwrap();
    state.register_function(registered).await.unwrap();
    let shared = state.invocation();
    let generation = shared.capacity().active_generation("expiring").unwrap();
    let app = crate::router(state.clone());
    let invoke = Request::post("/v1/functions/expiring:invoke")
        .header("content-type", "application/json")
        .header("x-timeout-ms", "15000")
        .body(Body::from(r#"{"input":1}"#))
        .unwrap();
    let caller = tokio::spawn(app.clone().oneshot(invoke));
    let limit = Duration::from_secs(2);
    tokio::time::timeout(limit, async {
        while fixture.paths().is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("backend must receive the request before administrative expiry");
    assert_eq!(fixture.paths(), [expected_path]);
    let (execution_id, deadline) = {
        let inner = shared.lock_inner();
        let (id, current) = inner.live.iter().next().unwrap();
        (id.clone(), current.admitted_at + config.max_lifetime)
    };
    assert!(!caller.is_finished());
    let live = shared.snapshot();
    assert_eq!(live.outcomes, 0);
    assert_eq!(live.executions_global, 1);
    assert!(live.input_bytes_global > 0);
    assert_eq!(
        live.concurrency_by_generation.values().sum::<usize>(),
        expected_local_leases
    );
    shared.sweep_at(deadline);
    // On the current-thread runtime the aborted task still owns its input
    // until the executor can drop it at the next suspension point.
    let settled = shared.snapshot();
    assert_eq!(settled.outcomes, 1);
    assert_eq!(settled.executions_global, 0);
    assert_eq!(settled.input_bytes_global, live.input_bytes_global);
    assert_eq!(
        settled.concurrency_by_generation,
        live.concurrency_by_generation
    );
    assert_eq!(fixture.eofs(), 0);
    let expired = shared.status(&execution_id).unwrap();
    assert_eq!(expired.status, "error");
    assert_eq!(
        expired.error.unwrap().code.as_deref(),
        Some("EXECUTION_EXPIRED")
    );
    let observations = || {
        let timers = shared
            .capacity()
            .function_timer_snapshot("expiring")
            .unwrap();
        let detailed = timers.detailed.unwrap();
        let counters = shared.capacity().application_metric_snapshot()["expiring"];
        assert_eq!(counters.dispatch, 1);
        assert_eq!(counters.success, 0);
        assert_eq!(counters.error, 1);
        assert_eq!(timers.latency.count, 0);
        assert_eq!(detailed.queue_wait.count, 0);
        let metric = shared
            .capacity()
            .metric_snapshot("expiring", generation.id)
            .unwrap();
        assert_eq!(metric.end_to_end.count, 1);
        assert_eq!(metric.end_to_end.total_millis, 30_000.0);
    };
    observations();

    let answer = tokio::time::timeout(limit, caller)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(answer.status(), 200);
    let id = answer.headers()["x-execution-id"]
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(id, execution_id);
    let body = axum::body::to_bytes(answer.into_body(), 4096)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["status"], "error");
    assert_eq!(body["error"]["code"], "EXECUTION_EXPIRED");
    assert_eq!(
        body["error"]["message"],
        "Execution exceeded its maximum lifetime before a dispatch outcome arrived"
    );
    assert!(body["statusCode"].is_null());
    assert!(body["output"].is_null());

    tokio::time::timeout(limit, async {
        while {
            let snapshot = shared.snapshot();
            fixture.eofs() == 0
                || !snapshot.concurrency_by_generation.is_empty()
                || snapshot.input_bytes_global != 0
        } {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("expiry must close the held connection and release its lease");
    let drained = shared.snapshot();
    assert_eq!(drained.live, 0);
    assert_eq!(drained.executions_global, 0);
    assert_eq!(drained.waiters_global, 0);
    assert_eq!(drained.input_bytes_global, 0);
    assert_eq!(drained.outcomes, 1);
    assert_eq!(fixture.paths(), [expected_path]);
    assert_eq!(fixture.eofs(), 1);

    for output in ["late", "duplicate"] {
        let late = app
            .clone()
            .oneshot(
                Request::post(format!("/v1/internal/executions/{id}:complete"))
                    .header("content-type", "application/json")
                    .header("x-dispatch-attempt", "1")
                    .body(Body::from(
                        serde_json::json!({"success": true, "output": output}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(late.status(), 204);
    }
    assert_eq!(shared.snapshot(), drained);
    observations();

    let archived = app
        .oneshot(
            Request::get(format!("/v1/executions/{id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(archived.status(), 200);
    let archived = axum::body::to_bytes(archived.into_body(), 4096)
        .await
        .unwrap();
    let archived: serde_json::Value = serde_json::from_slice(&archived).unwrap();
    assert_eq!(archived["executionId"], id);
    assert_eq!(archived["status"], "error");
    assert_eq!(archived["error"], body["error"]);
    assert!(archived["output"].is_null());
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn lost_key_claim_during_publication_releases_direct_admission() {
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let state = crate::AppState::new(config.clone()).await.unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": "fn", "image": "unused", "executionMode": "LOCAL", "concurrency": 1
        }))
        .unwrap(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    state.register_function(spec).await.unwrap();
    let crate::registry::DispatchLookup::Available(dispatch, generation) =
        state.dispatch_lookup("fn")
    else {
        panic!("registered function missing");
    };

    let shared = state.invocation();
    let now = Instant::now();
    let KeyedLookup::Fresh { token } = shared.keyed_lookup("fn", "key", now) else {
        panic!("first caller must claim the key");
    };
    let mut stale = shared.keyed_claim("fn", "key", token);
    let ownership = shared.admit_execution("fn", generation, 65).unwrap();
    let KeyedLookup::Fresh { token } = shared.keyed_lookup("fn", "key", now + config.max_lifetime)
    else {
        panic!("second caller must reclaim the expired pending key");
    };
    let replacement = shared.keyed_claim("fn", "key", token);
    assert_eq!(shared.snapshot().executions_global, 1);
    assert_eq!(shared.snapshot().input_bytes_global, 65);

    let (sender, mut receiver) = oneshot::channel();
    let result = shared.spawn_execution(
        ExecutionContext {
            execution_id: "stale-publication".into(),
            dispatch,
            generation,
            input: DispatchInput::Local(Arc::from(RawValue::from_string("1".into()).unwrap())),
            idempotency_header: Some(HeaderValue::from_static("key")),
            trace_id: None,
            started_at: SystemTime::now(),
            kind: InvocationKind::Sync,
        },
        ownership,
        sender,
        Some(&mut stale),
    );
    assert!(
        matches!(result, Err(AdmissionError::ClaimLost)),
        "{result:?}"
    );
    drop(stale);
    let rolled_back = shared.snapshot();
    assert_eq!(rolled_back.live, 0);
    assert_eq!(rolled_back.outcomes, 0);
    assert_eq!(rolled_back.executions_global, 0);
    assert_eq!(rolled_back.input_bytes_global, 0);
    assert_eq!(rolled_back.input_references, 0);
    assert!(rolled_back.concurrency_by_generation.is_empty());
    assert!(matches!(
        receiver.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    assert!(matches!(
        shared.keyed_lookup("fn", "key", now),
        KeyedLookup::Pending
    ));
    drop(replacement);
    assert_eq!(shared.snapshot().idempotency_keys_held, 0);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}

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
