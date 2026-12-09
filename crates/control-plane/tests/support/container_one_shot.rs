use crate::container_one_shot::{OneShotReplica, enabled_for};
use crate::container_readiness::ReadinessProbe;
use crate::http_pool::{HttpPool, PoolConfig, PoolError};
use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};
use axum::body::Bytes;
use hyper::Request;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

const EXECUTION_PATH: &str = "/runtime/executions/exec";

#[test]
fn profile_selection_depends_on_the_exact_marker_in_any_runtime_mode() {
    for mode in [Value::Null, json!("HTTP"), json!("STDIO"), json!("FILE")] {
        for (env, expected) in [
            (Value::Null, false),
            (json!({}), false),
            (json!({"NANOFAAS_ONE_SHOT_PROFILE": "TRUE"}), false),
            (json!({"NANOFAAS_ONE_SHOT_PROFILE": "true "}), false),
            (json!({"NANOFAAS_ONE_SHOT_PROFILE": "true"}), true),
        ] {
            let spec = serde_json::from_value(json!({"runtimeMode": mode, "env": env})).unwrap();
            assert_eq!(enabled_for(&spec), expected, "{spec:?}");
        }
    }
}

fn runtime_status(incarnation: &str, active_handlers: i32) -> Value {
    json!({
        "schemaVersion": 1,
        "maxConcurrentHandlers": 1,
        "activeHandlers": active_handlers,
        "physicalReleaseProof": true,
        "incarnation": incarnation
    })
}

fn receipt(state: &str, incarnation: &str, attempt: i32) -> Reply {
    Reply::Json(
        200,
        json!({
            "state": state,
            "incarnation": incarnation,
            "executionId": "exec",
            "dispatchAttempt": attempt,
            "handlerStarted": true,
            "occupancySeconds": 0.125
        }),
    )
}

async fn adopt(runtime: &Fixture, probe: &ReadinessProbe, id: &str) -> OneShotReplica {
    OneShotReplica::adopt(probe, id.to_owned(), format!("http://{}", runtime.addr))
        .await
        .expect("the fixture proved the runtime idle")
}

#[tokio::test]
async fn sent_attempt_remains_occupied_after_the_dispatch_owner_drops() {
    let runtime = Fixture::start().await;
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 1)),
    );
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 0)),
    );
    runtime.push("GET", EXECUTION_PATH, receipt("ACTIVE", "r1", 2));
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", "r1", 1));
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", "other", 2));
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", "r1", 2));
    runtime.push("POST", "/invoke", Reply::Hold);

    let probe = ReadinessProbe::new().unwrap();
    assert!(
        OneShotReplica::adopt(
            &probe,
            "engine-1".to_owned(),
            format!("http://{}", runtime.addr)
        )
        .await
        .is_none()
    );
    let replica = adopt(&runtime, &probe, "engine-1").await;
    let unsent = replica.acquire("exec", 1).expect("unsent reservation");
    assert!(replica.owns_execution("exec"));
    assert!(!replica.owns_execution("other"));
    runtime.set_method_reply("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 0)),
    );
    assert!(replica.observe_capacity(&probe).await);
    assert!(!unsent.execution_evidence(&probe).await);
    assert!(replica.acquire("other", 1).is_none());
    drop(unsent);
    assert!(!replica.owns_execution("exec"));
    let mut lease = replica
        .acquire("exec", 2)
        .expect("unsent drop released the slot");
    assert_eq!(
        lease.endpoint_url(),
        format!("http://{}/invoke", runtime.addr)
    );
    let pool = HttpPool::new(PoolConfig {
        max_connections: 1,
        pending_max: 1,
        acquire_timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(1),
    });
    let mut transport = pool.acquire(&lease.endpoint_url()).await.unwrap();
    let request = Request::post(transport.path_and_query())
        .header("host", transport.host_header())
        .header("x-execution-id", "exec")
        .header("x-dispatch-attempt", "2")
        .body(Bytes::from_static(b"{}"))
        .unwrap();
    let dispatch = transport.exchange_if(
        request,
        || {
            if lease.mark_dispatched() {
                Ok(())
            } else {
                Err(PoolError::AdmissionRefused)
            }
        },
        |_| async { Ok(()) },
    );
    let received = async {
        while !runtime
            .requests()
            .iter()
            .any(|request| request.path() == "/invoke")
        {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        result = dispatch => panic!("the held transport completed before cancellation: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(1), received) => {
            result.expect("the runtime received the dispatch before cancellation");
        }
    }
    drop(transport);
    drop(lease);
    assert!(replica.owns_execution("exec"));
    for _ in 0..3 {
        assert!(!replica.observe_release(&probe).await);
        assert!(replica.acquire("exec", 1).is_none());
    }
    assert!(replica.observe_release(&probe).await);
    assert!(!replica.owns_execution("exec"));
    assert!(replica.acquire("exec", 1).is_some());
    assert!(!replica.observe_release(&probe).await);
    runtime.shutdown().await;
}

#[tokio::test]
async fn draining_after_transport_acquisition_refuses_send_without_invoking_runtime() {
    let runtime = Fixture::start().await;
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 0)),
    );
    let probe = ReadinessProbe::new().unwrap();
    let replica = adopt(&runtime, &probe, "engine-1").await;
    let mut lease = replica.acquire("exec", 1).unwrap();
    let pool = HttpPool::new(PoolConfig {
        max_connections: 1,
        pending_max: 1,
        acquire_timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(1),
    });
    let mut transport = pool.acquire(&lease.endpoint_url()).await.unwrap();
    let request = Request::post(transport.path_and_query())
        .header("host", transport.host_header())
        .header("x-execution-id", "exec")
        .header("x-dispatch-attempt", "1")
        .body(Bytes::from_static(b"{}"))
        .unwrap();

    replica.begin_drain();
    let result = transport
        .exchange_if(
            request,
            || {
                if lease.mark_dispatched() {
                    Ok(())
                } else {
                    Err(PoolError::AdmissionRefused)
                }
            },
            |_| async { Ok(()) },
        )
        .await;
    assert!(matches!(result, Err(PoolError::AdmissionRefused)));
    assert!(!replica.is_drained());
    drop(transport);
    drop(lease);
    assert!(replica.is_drained());
    assert!(replica.acquire("exec", 1).is_none());
    assert!(
        runtime
            .requests()
            .iter()
            .all(|request| request.path() != "/invoke")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn drain_deadline_bounds_the_receipt_probe_and_keeps_the_slot_fenced() {
    let runtime = Fixture::start().await;
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 0)),
    );
    let Reply::Json(code, value) = receipt("RELEASED", "r1", 1) else {
        unreachable!("receipt fixture returns JSON");
    };
    runtime.push(
        "GET",
        EXECUTION_PATH,
        Reply::DelayedResponse {
            code,
            value,
            delay: Duration::from_millis(600),
        },
    );
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", "r1", 1));

    let probe = ReadinessProbe::new().unwrap();
    let replica = adopt(&runtime, &probe, "engine-1").await;
    let mut lease = replica.acquire("exec", 1).unwrap();
    assert!(lease.mark_dispatched());
    drop(lease);
    replica.begin_drain();

    let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
    let first = tokio::time::timeout(
        Duration::from_millis(350),
        replica.wait_drained(&probe, deadline),
    )
    .await
    .expect("the drain budget bounds a slow receipt response");
    assert!(!first);
    assert!(!replica.is_drained());
    assert!(replica.acquire("exec", 1).is_none());

    let retry_deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    assert!(replica.wait_drained(&probe, retry_deadline).await);
    assert!(replica.is_drained());
    assert!(replica.acquire("exec", 1).is_none());
    runtime.shutdown().await;
}

#[tokio::test]
async fn execution_evidence_requires_a_sent_lease_and_a_matching_receipt() {
    let runtime = Fixture::start().await;
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 0)),
    );
    runtime.push("GET", EXECUTION_PATH, receipt("ACTIVE", "r1", 2));
    runtime.push("GET", EXECUTION_PATH, receipt("ACTIVE", "r1", 1));
    runtime.push(
        "GET",
        EXECUTION_PATH,
        Reply::Json(
            200,
            json!({
                "state": "RELEASED",
                "incarnation": "r1",
                "executionId": "exec",
                "dispatchAttempt": 1,
                "handlerStarted": false,
                "occupancySeconds": 0.0
            }),
        ),
    );
    let probe = ReadinessProbe::new().unwrap();
    let replica = adopt(&runtime, &probe, "engine-1").await;
    let mut lease = replica.acquire("exec", 1).unwrap();

    assert!(!lease.execution_evidence(&probe).await);
    assert_eq!(runtime.requests().len(), 1);
    assert!(lease.mark_dispatched());

    assert!(!lease.execution_evidence(&probe).await);
    assert!(replica.owns_execution("exec"));
    assert!(lease.execution_evidence(&probe).await);
    assert!(replica.owns_execution("exec"));

    assert!(!lease.execution_evidence(&probe).await);
    assert!(!replica.owns_execution("exec"));
    assert!(replica.acquire("other", 1).is_some());
    runtime.shutdown().await;
}

#[tokio::test]
async fn targeted_release_skips_the_next_dispatch_without_probing_it() {
    let runtime = Fixture::start().await;
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 0)),
    );
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", "r1", 1));
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", "r1", 2));
    let probe = ReadinessProbe::new().unwrap();
    let replica = adopt(&runtime, &probe, "engine-1").await;

    let mut first = replica.acquire("exec", 1).unwrap();
    assert!(first.mark_dispatched());
    assert!(replica.observe_release_for(&probe, "exec", 1).await);
    let mut next = replica.acquire("exec", 2).unwrap();
    assert!(next.mark_dispatched());

    assert!(!replica.observe_release_for(&probe, "exec", 1).await);
    assert!(!replica.observe_release_for(&probe, "other", 2).await);
    assert_eq!(runtime.requests().len(), 2);
    assert!(replica.owns_execution("exec"));
    assert!(replica.observe_release_for(&probe, "exec", 2).await);
    assert!(!replica.owns_execution("exec"));
    runtime.shutdown().await;
}

#[tokio::test]
async fn late_duplicate_observation_preserves_the_next_reservation() {
    let runtime = Fixture::start().await;
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 0)),
    );
    let gate = Arc::new(Gate::new(2));
    runtime.push(
        "GET",
        EXECUTION_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(receipt("RELEASED", "r1", 1)),
        },
    );
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", "r1", 1));
    let probe = ReadinessProbe::new().unwrap();
    let replica = adopt(&runtime, &probe, "engine-1").await;
    let mut first = replica.acquire("exec", 1).unwrap();
    assert!(first.mark_dispatched());
    let fast_observer = async {
        tokio::time::timeout(Duration::from_secs(1), async {
            while runtime.requests().len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("slow observer reached the fixture");
        assert!(replica.observe_release(&probe).await);
        let mut next = replica.acquire("exec", 2).unwrap();
        assert!(next.mark_dispatched());
        gate.arrive_and_wait().await;
    };
    let (slow_released, ()) = tokio::join!(replica.observe_release(&probe), fast_observer);
    assert!(!slow_released);
    assert!(!first.mark_dispatched());
    assert!(replica.acquire("exec", 1).is_none());
    runtime.shutdown().await;
}

#[tokio::test]
async fn removal_closes_only_the_verified_container_identity() {
    let runtime = Fixture::start().await;
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r1", 0)),
    );
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, runtime_status("r2", 0)),
    );
    let probe = ReadinessProbe::new().unwrap();
    let retired = adopt(&runtime, &probe, "engine-1").await;
    let mut lease = retired.acquire("exec", 1).unwrap();
    retired.begin_drain();
    assert!(!lease.mark_dispatched());
    assert!(retired.acquire("exec", 1).is_none());
    assert!(!retired.confirm_removed("engine-2"));
    assert!(!retired.is_drained());
    assert!(retired.confirm_removed("engine-1"));

    let replacement = adopt(&runtime, &probe, "engine-2").await;
    let mut replacement_lease = replacement.acquire("exec", 1).unwrap();
    assert!(replacement_lease.mark_dispatched());
    drop(lease);
    assert!(retired.is_drained());
    assert!(retired.acquire("exec", 1).is_none());
    assert!(replacement.acquire("exec", 1).is_none());
    replacement.begin_drain();
    assert!(!replacement.confirm_removed("engine-1"));
    assert!(!replacement.is_drained());
    assert!(replacement.confirm_removed("engine-2"));
    assert!(replacement.is_drained());
    assert!(replacement.acquire("exec", 1).is_none());
    runtime.shutdown().await;
}
