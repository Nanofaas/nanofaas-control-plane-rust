use super::AppState;
use crate::api::router;
use crate::capacity::{CapacityRegistry, FunctionMetricSnapshot};
use crate::concurrency_governor::govern_once;
use crate::config::{AdmissionProfile, Config};
use crate::timer::{ActiveTiming, AttemptTiming, TerminalTiming, TimerOutcome, TimerPath};
use axum::body::Body;
use axum::http::{Request, StatusCode, header::CONTENT_TYPE};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tower::ServiceExt;

const FUNCTIONS: [&str; 2] = ["control", "longer"];
const CONCURRENCY: i32 = 24;
const BACKLOG: usize = 80;

async fn post(api: &axum::Router, path: &str, body: Value) -> StatusCode {
    api.clone()
        .oneshot(
            Request::post(path)
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

fn record_samples(
    capacity: &CapacityRegistry,
    name: &str,
    count: usize,
    total_ms: u64,
    outcome: TimerOutcome,
) {
    let generation = capacity.active_generation(name).unwrap();
    let admitted_at = Instant::now();
    let settled_at = admitted_at + Duration::from_millis(total_ms);
    let timing = match outcome {
        TimerOutcome::Timeout => ActiveTiming::NoAttempt,
        _ => ActiveTiming::Attempt(AttemptTiming {
            enqueued_at: admitted_at,
            started_at: Some(settled_at - Duration::from_millis(50)),
            cold: false,
            init_ms: None,
        }),
    };
    for _ in 0..count {
        capacity.record_terminal_timers_if_generation(
            name,
            generation.id,
            TerminalTiming {
                admitted_at,
                settled_at,
                path: TimerPath::Sync,
                outcome,
            },
            timing,
        );
    }
}

fn observations(capacity: &CapacityRegistry) -> [FunctionMetricSnapshot; 2] {
    FUNCTIONS.map(|name| {
        let generation = capacity.active_generation(name).unwrap();
        capacity.metric_snapshot(name, generation.id).unwrap()
    })
}

#[tokio::test]
async fn sojourn_governor_distinguishes_end_to_end_time_from_service_at_equal_backlog() {
    for mixed_outcomes in [false, true] {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            admission_profile: AdmissionProfile::FunctionQueue,
            async_enabled: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let api = router(state.clone());
        let capacity = state.invocation().capacity();
        let mut leases = Vec::new();
        for name in FUNCTIONS {
            assert_eq!(
                post(
                    &api,
                    "/v1/functions",
                    json!({
                        "name": name,
                        "image": "example/echo:1",
                        "executionMode": "EXTERNAL",
                        "endpointUrl": "http://127.0.0.1:9/invoke",
                        "concurrency": CONCURRENCY,
                        "queueSize": 128,
                        "scalingConfig": {
                            "strategy": "NONE",
                            "concurrencyControl": {
                                "mode": "SOJOURN",
                                "targetLatencyMs": 100,
                                "minTargetInFlightPerPod": 1,
                                "maxTargetInFlightPerPod": 16,
                            }
                        }
                    })
                )
                .await,
                StatusCode::CREATED,
            );
            // Hold the original capacity until shutdown so dispatch cannot
            // change the backlog while the governor changes the limit.
            leases.extend(
                (0..CONCURRENCY).map(|_| capacity.try_acquire_direct(name, CONCURRENCY).unwrap()),
            );
            let path = format!("/v1/functions/{name}:enqueue");
            for _ in 0..BACKLOG {
                assert_eq!(
                    post(&api, &path, json!({"input": 1})).await,
                    StatusCode::ACCEPTED,
                );
            }
        }
        let tick = |now_ms| {
            let reserved = state.queue().reserved_counts();
            assert_eq!(FUNCTIONS.map(|name| reserved[name]), [BACKLOG; 2]);
            govern_once(
                state.with_registry(|registry| registry.control_snapshot()),
                Default::default(),
                capacity.as_ref(),
                state.queue().as_ref(),
                1,
                24,
                || now_ms,
            );
            FUNCTIONS.map(|name| capacity.state(name).unwrap().effective)
        };
        tick(0);
        for name in FUNCTIONS {
            record_samples(capacity, name, 100, 60, TimerOutcome::Success);
        }
        assert_eq!(tick(5_000), [2, 2]);
        let baseline = observations(capacity);
        for (index, name) in FUNCTIONS.into_iter().enumerate() {
            if mixed_outcomes {
                // Retried successes contribute only the final 50 ms attempt.
                // A timeout without an observed attempt adds only to e2e.
                record_samples(capacity, name, 40, [60, 160][index], TimerOutcome::Success);
                record_samples(
                    capacity,
                    name,
                    20,
                    [60, 2_500][index],
                    TimerOutcome::Timeout,
                );
            } else {
                record_samples(capacity, name, 100, [60, 400][index], TimerOutcome::Success);
            }
        }
        let [control, longer] = observations(capacity);
        assert_eq!(control.service, longer.service);
        assert_eq!([control.in_flight, longer.in_flight], [CONCURRENCY; 2]);
        assert_eq!([control.dispatched, longer.dispatched], [0; 2]);
        assert_eq!(control.end_to_end.count, longer.end_to_end.count);
        assert_eq!(
            control.service.count - baseline[0].service.count,
            if mixed_outcomes { 40 } else { 100 }
        );
        assert_eq!(
            control.end_to_end.count - baseline[0].end_to_end.count,
            if mixed_outcomes { 60 } else { 100 }
        );
        assert!(longer.end_to_end.total_millis > control.end_to_end.total_millis);
        let [control_limit, longer_limit] = tick(10_000);
        assert!(
            longer_limit > control_limit,
            "mixed={mixed_outcomes}: {longer_limit} <= {control_limit}"
        );

        state.begin_shutdown();
        drop(leases);
        state.join_shutdown().await.unwrap();
        assert!(state.queue().reserved_counts().is_empty());
        assert_eq!(
            FUNCTIONS.map(|name| capacity.state(name).map_or(0, |state| state.in_flight)),
            [0; 2],
        );
    }
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn sojourn_sees_sync_and_async_reservations() {
    use crate::concurrency_control::governor::Reservations;
    use crate::config::SyncQueueConfig;

    let state = AppState::new(Config {
        experimental_in_memory: true,
        admission_profile: AdmissionProfile::SyncQueue,
        async_enabled: true,
        sync_queue: SyncQueueConfig {
            admission_enabled: false,
            max_queue_wait_nanos: 8_000_000_000,
            ..SyncQueueConfig::default()
        },
        ..Config::default()
    })
    .await
    .unwrap();
    let api = router(state.clone());
    assert_eq!(
        post(
            &api,
            "/v1/functions",
            json!({
                "name":"work", "image":"example/echo:1", "executionMode":"EXTERNAL",
                "endpointUrl":"http://127.0.0.1:9/invoke", "concurrency":1,
                "queueSize":8, "timeoutMs":10000,
                "scalingConfig":{"strategy":"NONE","concurrencyControl":{"mode":"SOJOURN"}}
            }),
        )
        .await,
        StatusCode::CREATED
    );
    let lease = state
        .invocation()
        .capacity()
        .try_acquire_direct("work", 1)
        .unwrap();
    let sync_api = api.clone();
    let sync = tokio::spawn(async move {
        post(
            &sync_api,
            "/v1/functions/work:invoke",
            json!({"input":"sync"}),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.queue_snapshot().pending != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("sync invocation waits for capacity");
    // Read through the governor's input, independently of queue snapshots.
    assert_eq!(state.queue().counts()["work"], 1);
    assert_eq!(
        post(&api, "/v1/functions/work:enqueue", json!({"input":"async"})).await,
        StatusCode::ACCEPTED
    );
    assert_eq!(state.queue_snapshot().pending, 2);
    assert_eq!(state.queue().counts()["work"], 2);
    state.begin_shutdown();
    drop(lease);
    state.join_shutdown().await.unwrap();
    sync.await.unwrap();
    assert!(state.queue().counts().is_empty());
}
