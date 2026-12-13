use super::AppState;
use crate::api::router;
use crate::capacity::CapacityRegistry;
use crate::concurrency_governor::govern_once;
use crate::config::{AdmissionProfile, Config, MetricsProfile};
use crate::management::management_router;
use crate::timer::{ActiveTiming, AttemptTiming, TerminalTiming, TimerOutcome, TimerPath};
use axum::body::Body;
use axum::http::{Request, StatusCode, header::CONTENT_TYPE};
use http_body_util::BodyExt;
use serde_json::json;
use std::time::{Duration, Instant};
use tower::ServiceExt;

const FUNCTIONS: [&str; 2] = ["alpha", "beta"];
const CONFIGURED: i32 = 64;

async fn registered_pair(budget: i32, weights: [i32; 2], target_ms: i32) -> AppState {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        admission_profile: AdmissionProfile::Direct,
        async_enabled: false,
        metrics_profile: MetricsProfile::Advanced,
        concurrency_control_total_budget: budget,
        ..Config::default()
    })
    .await
    .expect("budgeted controller configuration");
    let api = router(state.clone());
    for (name, weight) in FUNCTIONS.into_iter().zip(weights) {
        let body = json!({
            "name": name,
            "image": "example/echo:1",
            "executionMode": "EXTERNAL",
            "endpointUrl": "http://127.0.0.1:9/invoke",
            "concurrency": CONFIGURED,
            "scalingConfig": {
                "strategy": "NONE",
                "concurrencyControl": {
                    "mode": "BUDGETED",
                    "targetLatencyMs": target_ms,
                    "weight": weight,
                }
            }
        });
        let response = api
            .clone()
            .oneshot(
                Request::post("/v1/functions")
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED, "{name}");
    }

    // Both functions ask for nine in the first tick. Holding actual leases
    // exercises the governor's retained-work observation before any samples.
    let capacity = state.invocation().capacity();
    let leases: Vec<_> = FUNCTIONS
        .into_iter()
        .flat_map(|name| {
            (0..8).map(move |_| capacity.try_acquire_direct(name, CONFIGURED).unwrap())
        })
        .collect();
    tick(&state, 0);
    drop(leases);
    state
}

fn tick(state: &AppState, now_ms: i64) -> [i32; 2] {
    let capacity = state.invocation().capacity();
    let budget = state.config().concurrency_control_total_budget;
    govern_once(
        state.with_registry(|registry| registry.control_snapshot()),
        Default::default(),
        capacity.as_ref(),
        state.queue().as_ref(),
        1,
        budget,
        || now_ms,
    );
    let grants = FUNCTIONS.map(|name| capacity.state(name).unwrap().effective);
    assert!(grants.iter().all(|grant| *grant > 0), "{grants:?}");
    assert!(
        grants.iter().sum::<i32>() <= budget,
        "{grants:?} exceed {budget}"
    );
    grants
}

fn record_service(capacity: &CapacityRegistry, latencies_ms: [u64; 2]) {
    let base = Instant::now();
    for (name, latency_ms) in FUNCTIONS.into_iter().zip(latencies_ms) {
        let generation = capacity.active_generation(name).unwrap();
        for _ in 0..100 {
            capacity.record_terminal_timers_if_generation(
                name,
                generation.id,
                TerminalTiming {
                    admitted_at: base,
                    settled_at: base + Duration::from_millis(latency_ms),
                    path: TimerPath::Sync,
                    outcome: TimerOutcome::Success,
                },
                ActiveTiming::Attempt(AttemptTiming {
                    enqueued_at: base,
                    started_at: Some(base),
                    cold: false,
                    init_ms: None,
                }),
            );
        }
    }
}

#[tokio::test]
async fn budgeted_functions_compete_for_one_budget_and_publish_the_grants() {
    for (budget, weights, target_ms, expected) in [
        (10, [1, 1], 200, [5, 5]),
        (20, [1, 1], 100, [10, 10]),
        (16, [4, 1], 50, [13, 3]),
    ] {
        let state = registered_pair(budget, weights, target_ms).await;
        let capacity = state.invocation().capacity();
        let mut grants = [0; 2];
        for round in 1..=5 {
            // Same completion rate as the Java fixture: 100,000 per five seconds.
            record_service(capacity, [5, 5]);
            grants = tick(&state, round * 5);
        }
        assert_eq!(grants, expected, "budget {budget}, weights {weights:?}");

        let response = management_router(state.clone())
            .oneshot(
                Request::get("/actuator/prometheus")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let metrics = std::str::from_utf8(&body).unwrap();
        for (name, grant) in FUNCTIONS.into_iter().zip(grants) {
            let line = format!("function_effective_concurrency{{function=\"{name}\"}} {grant}");
            assert!(
                metrics.lines().any(|sample| sample == line),
                "missing {line}"
            );
            let leases: Vec<_> = (0..grant)
                .map(|_| {
                    capacity
                        .try_acquire_direct(name, CONFIGURED)
                        .expect("grant is usable")
                })
                .collect();
            assert!(capacity.try_acquire_direct(name, CONFIGURED).is_none());
            drop(leases);
        }
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn budgeted_slowdown_reallocates_capacity_to_the_healthy_function() {
    // At the Java fixture's rate the healthy grant is stable. Under higher
    // demand the shared budget binds and the healthy function gains capacity.
    for (interval_ms, before, after) in [(500, [6, 6], [5, 6]), (100, [12, 12], [9, 15])] {
        let state = registered_pair(24, [1, 1], 100).await;
        let capacity = state.invocation().capacity();
        record_service(capacity, [20, 20]);
        assert_eq!(tick(&state, interval_ms), before);
        record_service(capacity, [600, 20]);
        assert_eq!(tick(&state, 2 * interval_ms), after);
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }
}
