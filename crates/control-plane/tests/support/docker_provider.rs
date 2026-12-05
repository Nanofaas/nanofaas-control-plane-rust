use super::{FakeDocker, ResponseSpec, version_response};
use crate::container_readiness::ReadinessProbe;
use crate::deployment_result::ReplicaStatus;
use crate::docker_engine::{DockerEngineClient, DockerEngineError};
use crate::docker_provider::{DockerPlacement, DockerProvider, DockerProviderError};
use crate::http_pool::{HttpPool, PoolConfig, PoolError};
use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};
use axum::body::Bytes;
use hyper::Request;
use nanofaas_protocol::FunctionSpec;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout};

const EXECUTION_PATH: &str = "/runtime/executions/exec";

fn provider_spec() -> FunctionSpec {
    serde_json::from_value(json!({
        "name": "echo",
        "image": "img:latest",
        "command": ["java", "-jar", "app.jar"],
        "env": {"FUNCTION_NAME": "overridden", "WARM": "false", "CUSTOM": "x"},
        "resources": {
            "requests": {"cpu": 0.25, "memoryMiB": 256},
            "limits": {"cpu": 1, "memoryMiB": 512}
        },
        "timeoutMs": 1000,
        "executionMode": "DEPLOYMENT"
    }))
    .expect("provider spec")
}

fn idle_status() -> Value {
    json!({
        "schemaVersion": 1,
        "maxConcurrentHandlers": 1,
        "activeHandlers": 0,
        "physicalReleaseProof": true,
        "incarnation": "process-1"
    })
}

fn busy_status() -> Value {
    json!({
        "schemaVersion": 1,
        "maxConcurrentHandlers": 1,
        "activeHandlers": 1,
        "physicalReleaseProof": true,
        "incarnation": "process-1"
    })
}

async fn provider_for(fake: &FakeDocker, runtime: &Fixture, one_shot: bool) -> DockerProvider {
    let engine = DockerEngineClient::connect(fake.socket())
        .await
        .expect("connect Engine");
    let probe = ReadinessProbe::loopback(runtime.addr.port()).expect("probe");
    let mut provider = DockerProvider::new(
        engine,
        "echo",
        None,
        "nanofaas-echo",
        DockerPlacement::Network("nanofaas".to_owned()),
        probe,
        one_shot,
    )
    .expect("provider identity");
    provider.readiness_deadline = Duration::from_millis(200);
    provider.readiness_poll = Duration::from_millis(5);
    provider
}

fn pull_response() -> ResponseSpec {
    ResponseSpec::json(200, r#"{"status":"Pulled"}"#)
}

fn receipt(state: &str, attempt: i32) -> Reply {
    Reply::Json(
        200,
        json!({
            "state": state,
            "incarnation": "process-1",
            "executionId": "exec",
            "dispatchAttempt": attempt,
            "handlerStarted": true,
            "occupancySeconds": 0.125
        }),
    )
}

#[tokio::test]
async fn ordinary_admission_rotates_and_uses_the_capped_global_limit() {
    for (concurrency, fifth_admitted) in [(2, false), (1_073_741_824, true)] {
        let fake = FakeDocker::start(vec![
            version_response(),
            pull_response(),
            ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
            ResponseSpec::empty(204),
            ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
            ResponseSpec::empty(204),
        ])
        .await;
        let runtime = Fixture::start().await;
        for _ in 0..2 {
            runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        }
        let provider = provider_for(&fake, &runtime, false).await;
        let mut spec = provider_spec();
        spec.concurrency = Some(concurrency);
        provider.provision(&spec, 2, None).await.unwrap();

        let leases: Vec<_> = (0..4)
            .map(|_| provider.acquire_ordinary().expect("ordinary admission"))
            .collect();
        let endpoints: Vec<_> = leases.iter().map(|lease| lease.endpoint_url()).collect();
        assert_eq!(
            endpoints,
            [
                "http://nanofaas-echo-r1:8080/invoke",
                "http://nanofaas-echo-r2:8080/invoke",
                "http://nanofaas-echo-r1:8080/invoke",
                "http://nanofaas-echo-r2:8080/invoke",
            ]
        );
        assert_eq!(provider.acquire_ordinary().is_some(), fifth_admitted);
        assert!(
            runtime
                .requests()
                .iter()
                .all(|request| request.path() == "/health")
        );
        drop(leases);
        assert!(provider.acquire_ordinary().is_some());
        runtime.shutdown().await;
    }
}

#[tokio::test]
async fn ordinary_recovery_fences_the_previous_lease_before_http_send() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"original"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(
            200,
            r#"[{"Id":"original","Names":["/nanofaas-echo-r1"],"State":"running"}]"#,
        ),
        ResponseSpec::inspected_timeout(1000),
        ResponseSpec::json(
            200,
            r#"[{"Id":"replacement","Names":["/nanofaas-echo-r1"],"State":"running"}]"#,
        ),
        ResponseSpec::inspected_timeout(1000),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    }
    let provider = provider_for(&fake, &runtime, false).await;
    let mut spec = provider_spec();
    spec.concurrency = Some(1);
    let first = provider.provision(&spec, 1, None).await.unwrap();
    let mut old = provider.acquire_ordinary().unwrap();
    let pool = HttpPool::new(PoolConfig {
        max_connections: 1,
        pending_max: 1,
        acquire_timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(1),
    });
    let mut transport = pool
        .acquire(&format!("http://{}/invoke", runtime.addr))
        .await
        .unwrap();
    let middle = provider.reconcile(&spec, 1, None).await.unwrap();
    assert_ne!(first.deployment_objects, middle.deployment_objects);

    let request = Request::post(transport.path_and_query())
        .header("host", transport.host_header())
        .body(Bytes::from_static(b"{}"))
        .unwrap();
    assert!(matches!(
        transport
            .exchange_if(
                request,
                || {
                    old.mark_dispatched()
                        .then_some(())
                        .ok_or(PoolError::AdmissionRefused)
                },
                |_| async { Ok(()) }
            )
            .await,
        Err(PoolError::AdmissionRefused)
    ));
    drop(transport);
    let mut preceding_replacement = provider.acquire_ordinary().unwrap();
    let renewed = provider.reconcile(&spec, 1, None).await.unwrap();
    assert_ne!(middle.deployment_objects, renewed.deployment_objects);
    assert!(!preceding_replacement.mark_dispatched());

    let mut current = provider.acquire_ordinary().unwrap();
    assert_eq!(current.endpoint_url(), old.endpoint_url());
    assert!(current.mark_dispatched());
    drop(old);
    drop(preceding_replacement);
    assert!(provider.acquire_ordinary().is_none());
    drop(current);
    assert!(provider.acquire_ordinary().is_some());
    assert!(
        runtime
            .requests()
            .iter()
            .all(|request| request.path() == "/health")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn ordinary_delete_uses_the_committed_timeout_after_failed_recovery() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"inventory failed"}"#),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;
    let mut spec = provider_spec();
    spec.timeout_ms = Some(80);
    provider.provision(&spec, 1, None).await.unwrap();
    let mut active = provider.acquire_ordinary().unwrap();
    assert!(active.mark_dispatched());

    spec.timeout_ms = Some(1);
    assert!(provider.reconcile(&spec, 1, None).await.is_err());
    let started = Instant::now();
    timeout(Duration::from_secs(1), provider.deprovision())
        .await
        .expect("ordinary DELETE does not wait forever for a busy lease")
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(80));
    assert!(provider.acquire_ordinary().is_none());
    assert_eq!(
        fake.requests().last().unwrap().path,
        "/v1.44/containers/id-1?force=1"
    );
    drop(active);
    runtime.shutdown().await;
}

#[tokio::test]
async fn two_replicas_refuse_only_the_execution_already_holding_a_slot() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..2 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    }
    runtime.push("POST", "/invoke", Reply::Hold);
    runtime.push("GET", EXECUTION_PATH, receipt("ACTIVE", 1));
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", 2));
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", 1));
    let provider = provider_for(&fake, &runtime, true).await;
    provider.provision(&provider_spec(), 2, None).await.unwrap();
    let mut lease = provider.acquire_one_shot("exec", 1).unwrap();
    assert_eq!(lease.endpoint_url(), "http://nanofaas-echo-r1:8080/invoke");
    assert!(provider.acquire_one_shot("exec", 2).is_none());

    let pool = HttpPool::new(PoolConfig {
        max_connections: 1,
        pending_max: 1,
        acquire_timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(1),
    });
    let mut transport = pool
        .acquire(&format!("http://{}/invoke", runtime.addr))
        .await
        .unwrap();
    let request = Request::post(transport.path_and_query())
        .header("host", transport.host_header())
        .header("x-execution-id", "exec")
        .header("x-dispatch-attempt", "1")
        .body(Bytes::from_static(b"{}"))
        .unwrap();
    let dispatch = transport.exchange_if(
        request,
        || {
            lease
                .mark_dispatched()
                .then_some(())
                .ok_or(PoolError::AdmissionRefused)
        },
        |_| async { Ok(()) },
    );
    tokio::select! {
        result = dispatch => panic!("the held dispatch finished before cancellation: {result:?}"),
        arrived = timeout(Duration::from_secs(1), async {
            while !runtime.requests().iter().any(|request| request.path() == "/invoke") {
                tokio::task::yield_now().await;
            }
        }) => arrived.unwrap(),
    }
    drop(transport);
    drop(lease);

    assert!(provider.acquire_one_shot("exec", 2).is_none());
    let other = provider.acquire_one_shot("other", 1).unwrap();
    assert_eq!(other.endpoint_url(), "http://nanofaas-echo-r2:8080/invoke");
    let deadline = Instant::now() + Duration::from_secs(1);
    assert!(!provider.observe_release("exec", 2, deadline).await);
    for _ in 0..2 {
        assert!(!provider.observe_release("exec", 1, deadline).await);
        assert!(provider.acquire_one_shot("exec", 2).is_none());
    }
    assert!(provider.observe_release("exec", 1, deadline).await);
    assert_eq!(
        provider.acquire_one_shot("exec", 2).unwrap().endpoint_url(),
        "http://nanofaas-echo-r1:8080/invoke"
    );
    drop(other);
    runtime.shutdown().await;
}

fn receipt_for(execution: &str, state: &str, incarnation: &str, attempt: i32) -> Reply {
    Reply::Json(
        200,
        json!({
            "state": state,
            "incarnation": incarnation,
            "executionId": execution,
            "dispatchAttempt": attempt,
            "handlerStarted": true,
            "occupancySeconds": 0.125
        }),
    )
}

async fn wait_for_acquire(provider: &DockerProvider, execution: &str, attempt: i32) -> bool {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if provider.acquire_one_shot(execution, attempt).is_some() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn background_observer_frees_a_slot_only_after_a_matching_receipt() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = Arc::new(provider_for(&fake, &runtime, true).await);
    provider.start_release_observer();
    provider.provision(&provider_spec(), 1, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !runtime
            .requests()
            .iter()
            .any(|request| request.path().starts_with("/runtime/executions/")),
        "an idle one-shot provider must not poll execution receipts"
    );

    runtime.set_method_reply("GET", EXECUTION_PATH, receipt("ACTIVE", 1));
    let mut lease = provider.acquire_one_shot("exec", 1).unwrap();
    assert!(lease.mark_dispatched());
    drop(lease);
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(
        provider.acquire_one_shot("exec", 2).is_none(),
        "ACTIVE receipt must retain occupancy"
    );

    runtime.set_method_reply("GET", EXECUTION_PATH, receipt("RELEASED", 2));
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        provider.acquire_one_shot("exec", 2).is_none(),
        "a different attempt cannot free the sent slot"
    );

    runtime.set_method_reply(
        "GET",
        EXECUTION_PATH,
        receipt_for("exec", "RELEASED", "other-process", 1),
    );
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        provider.acquire_one_shot("exec", 2).is_none(),
        "a different incarnation cannot free the sent slot"
    );

    runtime.set_method_reply("GET", EXECUTION_PATH, Reply::Status(404));
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        provider.acquire_one_shot("exec", 2).is_none(),
        "a missing receipt cannot free the sent slot"
    );

    runtime.set_method_reply("GET", EXECUTION_PATH, receipt("RELEASED", 1));
    assert!(
        wait_for_acquire(&provider, "exec", 2).await,
        "a matching RELEASED receipt must reopen the slot"
    );
    provider.begin_shutdown();
    provider.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_send_that_races_observer_start_is_not_missed() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = Arc::new(provider_for(&fake, &runtime, true).await);
    provider.provision(&provider_spec(), 1, None).await.unwrap();
    runtime.set_method_reply("GET", EXECUTION_PATH, receipt("ACTIVE", 1));
    let mut lease = provider.acquire_one_shot("exec", 1).unwrap();
    assert!(lease.mark_dispatched());
    drop(lease);
    // The buffered wake was stored before the observer started waiting.
    provider.start_release_observer();
    assert!(provider.acquire_one_shot("exec", 2).is_none());
    runtime.set_method_reply("GET", EXECUTION_PATH, receipt("RELEASED", 1));
    assert!(wait_for_acquire(&provider, "exec", 2).await);
    provider.begin_shutdown();
    provider.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn one_observer_releases_two_simultaneous_sent_replicas_independently() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..2 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    }
    let provider = Arc::new(provider_for(&fake, &runtime, true).await);
    provider.start_release_observer();
    provider.provision(&provider_spec(), 2, None).await.unwrap();
    runtime.set_method_reply(
        "GET",
        "/runtime/executions/one",
        receipt_for("one", "ACTIVE", "process-1", 1),
    );
    runtime.set_method_reply(
        "GET",
        "/runtime/executions/two",
        receipt_for("two", "ACTIVE", "process-1", 1),
    );
    let mut first = provider.acquire_one_shot("one", 1).unwrap();
    let mut second = provider.acquire_one_shot("two", 1).unwrap();
    assert!(first.mark_dispatched());
    assert!(second.mark_dispatched());
    drop(first);
    drop(second);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(provider.acquire_one_shot("one", 2).is_none());
    assert!(provider.acquire_one_shot("two", 2).is_none());

    runtime.set_method_reply(
        "GET",
        "/runtime/executions/one",
        receipt_for("one", "RELEASED", "process-1", 1),
    );
    assert!(wait_for_acquire(&provider, "one", 2).await);
    assert!(
        provider.acquire_one_shot("two", 2).is_none(),
        "the second sent slot must remain occupied"
    );
    runtime.set_method_reply(
        "GET",
        "/runtime/executions/two",
        receipt_for("two", "RELEASED", "process-1", 1),
    );
    assert!(wait_for_acquire(&provider, "two", 2).await);
    provider.begin_shutdown();
    provider.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn canceled_http_keeps_the_sent_slot_until_the_observer_sees_release() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = Arc::new(provider_for(&fake, &runtime, true).await);
    provider.start_release_observer();
    provider.provision(&provider_spec(), 1, None).await.unwrap();
    runtime.set_method_reply("GET", EXECUTION_PATH, receipt("ACTIVE", 1));
    runtime.push("POST", "/invoke", Reply::Hold);
    let mut lease = provider.acquire_one_shot("exec", 1).unwrap();
    let pool = HttpPool::new(PoolConfig {
        max_connections: 1,
        pending_max: 1,
        acquire_timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(1),
    });
    let mut transport = pool
        .acquire(&format!("http://{}/invoke", runtime.addr))
        .await
        .unwrap();
    let request = Request::post(transport.path_and_query())
        .header("host", transport.host_header())
        .header("x-execution-id", "exec")
        .header("x-dispatch-attempt", "1")
        .body(Bytes::from_static(b"{}"))
        .unwrap();
    let dispatch = transport.exchange_if(
        request,
        || {
            lease
                .mark_dispatched()
                .then_some(())
                .ok_or(PoolError::AdmissionRefused)
        },
        |_| async { Ok(()) },
    );
    tokio::select! {
        result = dispatch => panic!("the held dispatch completed before cancellation: {result:?}"),
        arrived = timeout(Duration::from_secs(1), async {
            while !runtime.requests().iter().any(|request| request.path() == "/invoke") {
                tokio::task::yield_now().await;
            }
        }) => arrived.unwrap(),
    }
    drop(transport);
    drop(lease);
    assert!(provider.acquire_one_shot("exec", 2).is_none());
    runtime.set_method_reply("GET", EXECUTION_PATH, receipt("RELEASED", 1));
    assert!(wait_for_acquire(&provider, "exec", 2).await);
    provider.begin_shutdown();
    provider.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn shutdown_aborts_a_blocked_receipt_probe_and_joins_the_observer() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = Arc::new(provider_for(&fake, &runtime, true).await);
    provider.start_release_observer();
    provider.provision(&provider_spec(), 1, None).await.unwrap();
    runtime.set_method_reply("GET", EXECUTION_PATH, Reply::Hold);
    let mut lease = provider.acquire_one_shot("exec", 1).unwrap();
    assert!(lease.mark_dispatched());
    drop(lease);
    timeout(Duration::from_secs(1), async {
        while !runtime
            .requests()
            .iter()
            .any(|request| request.path() == EXECUTION_PATH)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("observer started the held receipt request");

    provider.begin_shutdown();
    let joined = timeout(Duration::from_secs(1), provider.join_shutdown())
        .await
        .expect("shutdown must abort a blocked receipt probe");
    assert!(joined.is_ok());
    provider.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn cancelled_and_timed_out_deletes_keep_the_slot_until_a_later_drain() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", EXECUTION_PATH, Reply::Hold);
    runtime.push("GET", EXECUTION_PATH, Reply::Hold);
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", 1));
    let provider = provider_for(&fake, &runtime, true).await;
    provider.provision(&provider_spec(), 1, None).await.unwrap();
    let mut lease = provider.acquire_one_shot("exec", 1).unwrap();
    assert!(lease.mark_dispatched());
    drop(lease);
    let before = fake.requests().len();

    tokio::select! {
        result = provider.deprovision() => panic!("DELETE completed before cancellation: {result:?}"),
        arrived = timeout(Duration::from_secs(1), async {
            while !runtime.requests().iter().any(|request| request.path() == EXECUTION_PATH) {
                tokio::task::yield_now().await;
            }
        }) => arrived.unwrap(),
    }
    assert!(provider.acquire_one_shot("other", 1).is_none());
    assert!(matches!(
        provider.deprovision().await,
        Err(DockerProviderError::DrainPending(_))
    ));
    assert_eq!(fake.requests().len(), before);

    provider.deprovision().await.unwrap();
    let requests = fake.requests();
    assert_eq!(requests.len(), before + 2);
    assert_eq!(requests[before + 1].path, "/v1.44/containers/id-1?force=1");
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_reuses_the_slot_for_the_same_engine_id_and_incarnation() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(
            200,
            r#"[{"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running"}]"#,
        ),
        ResponseSpec::inspected_timeout(1000),
    ])
    .await;
    let runtime = Fixture::start().await;
    let gate = Arc::new(Gate::new(2));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push(
        "GET",
        "/health",
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, json!({"status":"up"}))),
        },
    );
    for _ in 0..2 {
        runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    }
    runtime.push("GET", EXECUTION_PATH, receipt("RELEASED", 1));
    let provider = provider_for(&fake, &runtime, true).await;
    let spec = provider_spec();
    provider.provision(&spec, 1, None).await.unwrap();

    let (reconciled, ()) = tokio::join!(provider.reconcile(&spec, 1, None), async {
        timeout(Duration::from_secs(1), async {
            while runtime
                .requests()
                .iter()
                .filter(|request| request.path() == "/health")
                .count()
                < 2
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut lease = provider.acquire_one_shot("exec", 1).unwrap();
        assert!(lease.mark_dispatched());
        gate.arrive_and_wait().await;
    });
    reconciled.unwrap();
    assert!(provider.acquire_one_shot("other", 1).is_none());
    assert!(
        provider
            .observe_release("exec", 1, Instant::now() + Duration::from_secs(1))
            .await
    );
    assert!(provider.acquire_one_shot("other", 1).is_some());
    runtime.shutdown().await;
}

#[tokio::test]
async fn named_network_provision_publishes_after_the_whole_batch() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let result = provider
        .provision(&provider_spec(), 2, None)
        .await
        .expect("provision");
    assert_eq!(result.endpoint_url, None);
    assert_eq!(result.backend_id, "container-local");
    assert_eq!(
        result
            .deployment_objects
            .get("containerNamePrefix")
            .map(String::as_str),
        Some("nanofaas-echo")
    );
    let target = result
        .deployment_objects
        .get("invocationTargetInstance")
        .expect("invocation target");
    assert_eq!(target.len(), 36);
    assert_eq!(target.as_bytes()[14], b'4');
    assert!(matches!(target.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
    assert_eq!(
        provider.replica_status(2),
        ReplicaStatus {
            desired_replicas: 2,
            ready_replicas: 2
        }
    );
    let requests = fake.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path.contains("/images/create"))
            .count(),
        1
    );
    let first: Value = serde_json::from_slice(&requests[2].body).expect("create body");
    assert_eq!(first["HostConfig"]["NetworkMode"], "nanofaas");
    assert!(first["HostConfig"].get("PortBindings").is_none());
    assert_eq!(first["HostConfig"]["CpuShares"], 256);
    assert_eq!(first["HostConfig"]["NanoCpus"], 1_000_000_000i64);
    assert_eq!(first["HostConfig"]["Memory"], 536_870_912i64);
    assert_eq!(first["Labels"]["io.nanofaas.function"], "echo");
    assert_eq!(first["Labels"]["io.nanofaas.replica"], "1");
    assert_eq!(first["Cmd"], json!(["java", "-jar", "app.jar"]));
    let env = first["Env"].as_array().expect("env");
    assert!(env.contains(&json!("FUNCTION_NAME=echo")));
    assert!(env.contains(&json!("WARM=true")));
    assert!(env.contains(&json!("CUSTOM=x")));
    assert!(!env.contains(&json!("FUNCTION_NAME=overridden")));
    runtime.shutdown().await;
}

#[tokio::test]
async fn runtime_constraints_are_kept_when_the_provider_grows() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..2 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    }
    let provider = provider_for(&fake, &runtime, false)
        .await
        .with_runtime_constraints(Some("0-1".to_owned()), true);
    let spec = provider_spec();
    provider.provision(&spec, 1, None).await.unwrap();
    provider.scale_up(&spec, 2, None).await.unwrap();

    let requests = fake.requests();
    let creates: Vec<_> = requests
        .iter()
        .filter(|request| request.path.starts_with("/v1.44/containers/create?"))
        .map(|request| serde_json::from_slice::<Value>(&request.body).unwrap())
        .collect();
    assert_eq!(creates.len(), 2);
    for create in creates {
        let host = &create["HostConfig"];
        assert_eq!(host["CpusetCpus"], "0-1");
        assert_eq!(host["Memory"], 536_870_912i64);
        assert_eq!(host["MemorySwap"], 536_870_912i64);
    }
    runtime.shutdown().await;
}

#[tokio::test]
async fn provision_is_idempotent_after_publication() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let first = tokio::time::timeout(
        Duration::from_secs(2),
        provider.provision(&provider_spec(), 1, None),
    )
    .await
    .expect("idempotent provision must not self-lock")
    .expect("first provision");
    let before = fake.requests().len();
    let second = tokio::time::timeout(
        Duration::from_secs(2),
        provider.provision(&provider_spec(), 1, None),
    )
    .await
    .expect("idempotent provision must not self-lock")
    .expect("idempotent provision");
    assert_eq!(fake.requests().len(), before);
    assert_eq!(
        first.deployment_objects.get("invocationTargetInstance"),
        second.deployment_objects.get("invocationTargetInstance")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn zero_desired_provision_does_not_pull_or_create() {
    let fake = FakeDocker::start(vec![version_response()]).await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let result = tokio::time::timeout(
        Duration::from_secs(2),
        provider.provision(&provider_spec(), 0, None),
    )
    .await
    .expect("zero provision must not self-lock")
    .expect("zero provision");
    assert_eq!(result.endpoint_url, None);
    assert_eq!(fake.requests().len(), 1);
    runtime.shutdown().await;
}

#[tokio::test]
async fn function_metadata_mismatch_is_rejected_before_io() {
    let fake = FakeDocker::start(vec![version_response()]).await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;
    let mut spec = provider_spec();
    spec.name = Some("other".to_owned());

    let error = provider
        .provision(&spec, 1, None)
        .await
        .expect_err("name mismatch");
    assert!(matches!(error, DockerProviderError::InvalidSpec(_)));
    assert_eq!(fake.requests().len(), 1);
    runtime.shutdown().await;
}

#[tokio::test]
async fn conflict_rolls_back_only_created_ids() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(409, r#"{"message":"Conflict"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 2, None)
        .await
        .expect_err("conflict");
    assert!(matches!(
        error,
        DockerProviderError::Engine(DockerEngineError::Conflict)
    ));
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(deletes, vec!["/v1.44/containers/id-1?force=1"]);
    runtime.shutdown().await;
}

#[tokio::test]
async fn failed_start_rolls_back_the_acknowledged_id() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::json(500, r#"{"message":"start failed"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect_err("start failure");
    assert!(matches!(
        error,
        DockerProviderError::Engine(DockerEngineError::StartFailed { id, .. }) if id == "id-1"
    ));
    assert!(
        fake.requests()
            .iter()
            .any(|request| request.path == "/v1.44/containers/id-1?force=1")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn failed_rollback_retains_non_routable_residual_ids() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::json(500, r#"{"message":"start failed"}"#),
        ResponseSpec::json(500, r#"{"message":"remove failed"}"#),
        ResponseSpec::json(500, r#"{"message":"list failed"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect_err("start failure");
    assert!(matches!(
        error,
        DockerProviderError::Rollback { residual_ids, .. }
            if residual_ids == vec!["id-1".to_string()]
    ));
    assert_eq!(
        provider.replica_status(1),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 0
        }
    );
    let before = fake.requests().len();
    let next = provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect_err("pending removal refuses provision");
    assert!(matches!(next, DockerProviderError::InvalidSpec(_)));
    let reconcile = provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect_err("pending removal refuses reconcile before I/O");
    assert!(matches!(reconcile, DockerProviderError::InvalidSpec(_)));
    assert_eq!(fake.requests().len(), before);

    // A later discovery failure still attempts the known residual ID.
    let cleanup = provider
        .deprovision()
        .await
        .expect_err("discovery failure remains pending");
    assert!(matches!(cleanup, DockerProviderError::Cleanup(_)));
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        vec![
            "/v1.44/containers/id-1?force=1",
            "/v1.44/containers/id-1?force=1"
        ]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn retry_delete_preserves_distinct_ids_for_the_same_replica_index() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"original"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(
            200,
            r#"[{"Id":"replacement","Names":["/nanofaas-echo-r1"],"State":"running"}]"#,
        ),
        ResponseSpec::json(500, r#"{"message":"remove original failed"}"#),
        ResponseSpec::json(500, r#"{"message":"remove replacement failed"}"#),
        ResponseSpec::json(500, r#"{"message":"list failed"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;
    let spec = provider_spec();
    provider.provision(&spec, 1, None).await.unwrap();

    let error = provider.deprovision().await.unwrap_err();
    assert!(matches!(error, DockerProviderError::Cleanup(failures) if failures.len() == 2));
    assert_eq!(provider.replica_status(1).ready_replicas, 0);

    let error = provider.deprovision().await.unwrap_err();
    assert!(matches!(error, DockerProviderError::Cleanup(failures) if failures.len() == 1));
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        [
            "/v1.44/containers/original?force=1",
            "/v1.44/containers/replacement?force=1",
            "/v1.44/containers/original?force=1",
            "/v1.44/containers/replacement?force=1",
        ]
    );

    provider.deprovision().await.unwrap();
    provider.provision(&spec, 0, None).await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn failed_second_readiness_does_not_publish_the_batch() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/health", Reply::Hold);
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 2, None)
        .await
        .expect_err("second readiness fails");
    assert!(
        matches!(error, DockerProviderError::ReadinessFailed(_)),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        provider.replica_status(2),
        ReplicaStatus {
            desired_replicas: 2,
            ready_replicas: 0
        }
    );
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        vec![
            "/v1.44/containers/id-2?force=1",
            "/v1.44/containers/id-1?force=1"
        ]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn newly_started_one_shot_requires_idle_proof_before_ready() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, busy_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect_err("busy runtime is not ready");
    assert!(matches!(
        error,
        DockerProviderError::AdoptionProofMissing(_)
    ));
    assert_eq!(
        provider.replica_status(1),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 0
        }
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_adopts_with_idle_proof_and_creates_missing_replica() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
        ResponseSpec::inspected_timeout(1000),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let result = provider
        .reconcile(&provider_spec(), 2, None)
        .await
        .expect("reconcile");
    assert_eq!(result.endpoint_url, None);
    assert_eq!(
        provider.replica_status(2),
        ReplicaStatus {
            desired_replicas: 2,
            ready_replicas: 2
        }
    );
    assert_eq!(
        fake.requests()
            .iter()
            .filter(|request| request.path.contains("/images/create"))
            .count(),
        1
    );
    assert!(
        fake.requests()
            .iter()
            .any(|request| request.path.contains("name=nanofaas-echo-r2"))
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconciliation_fills_a_gap_without_replacing_the_higher_replica() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            json!([
                {"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running"},
                {"Id":"id-3","Names":["/nanofaas-echo-r3"],"State":"running"}
            ])
            .to_string(),
        ),
        ResponseSpec::inspected_timeout(1000),
        ResponseSpec::inspected_timeout(1000),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    }
    let provider = provider_for(&fake, &runtime, false).await;
    provider.reconcile(&provider_spec(), 3, None).await.unwrap();
    assert_eq!(provider.replica_status(3).ready_replicas, 3);

    let requests = fake.requests();
    assert!(requests.iter().all(|request| request.method != "DELETE"));
    let created: Vec<_> = requests
        .iter()
        .filter(|request| request.path.contains("/containers/create"))
        .collect();
    assert_eq!(created.len(), 1);
    assert!(created[0].path.ends_with("name=nanofaas-echo-r2"));
    assert_eq!(
        requests.last().unwrap().path,
        "/v1.44/containers/id-2/start"
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn successful_empty_discovery_replaces_stale_state() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-new"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect("initial provision");
    provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect("reconcile replaces stale observation");
    let creates: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.path.contains("/containers/create"))
        .map(|request| request.path)
        .collect();
    assert_eq!(
        creates,
        vec![
            "/v1.44/containers/create?name=nanofaas-echo-r1",
            "/v1.44/containers/create?name=nanofaas-echo-r1"
        ]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_discovery_failure_does_not_mutate() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(500, r#"{"message":"list failed"}"#),
    ])
    .await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect_err("discovery failure");
    assert!(matches!(
        error,
        DockerProviderError::Engine(DockerEngineError::Status { status: 500, .. })
    ));
    assert!(!fake.requests().iter().any(|request| {
        request.method == "DELETE" || request.path.contains("/containers/create")
    }));
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_one_shot_proof_missing_does_not_mutate() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/runtime/status", Reply::Json(200, busy_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect_err("busy runtime cannot be adopted");
    assert!(matches!(
        error,
        DockerProviderError::AdoptionProofMissing(_)
    ));
    assert!(!fake.requests().iter().any(|request| {
        request.method == "DELETE" || request.path.contains("/containers/create")
    }));
    runtime.shutdown().await;
}

#[tokio::test]
async fn stopped_one_shot_discovery_is_rejected_before_mutation() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[
                {"Id":"id-2","Names":["/nanofaas-echo-r2"],"State":"exited","Ports":[]},
                {"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}
            ]"#,
        ),
    ])
    .await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .reconcile(&provider_spec(), 2, None)
        .await
        .expect_err("stopped one-shot discovery is rejected");
    assert!(matches!(error, DockerProviderError::InvalidSpec(_)));
    assert!(
        !fake
            .requests()
            .iter()
            .any(|request| request.method == "DELETE")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn ordinary_reconcile_uses_health_not_idle_proof() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
        ResponseSpec::inspected_timeout(1000),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;

    provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect("ordinary health adoption");
    assert_eq!(
        provider.replica_status(1),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 1
        }
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_removes_excess_running_replicas_highest_first() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[
                {"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]},
                {"Id":"id-2","Names":["/nanofaas-echo-r2"],"State":"running","Ports":[]}
            ]"#,
        ),
        ResponseSpec::inspected_timeout(1000),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect("scale down");
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(deletes, vec!["/v1.44/containers/id-2?force=1"]);
    runtime.shutdown().await;
}

#[tokio::test]
async fn namespace_mismatch_is_rejected_without_mutation() {
    let fake = FakeDocker::start(vec![version_response()]).await;
    let runtime = Fixture::start().await;
    let engine = DockerEngineClient::connect(fake.socket())
        .await
        .expect("connect Engine");
    let probe = ReadinessProbe::loopback(runtime.addr.port()).expect("probe");

    let error = match DockerProvider::new(
        engine,
        "echo",
        Some("other"),
        "nanofaas-echo",
        DockerPlacement::Network("nanofaas".to_owned()),
        probe,
        true,
    ) {
        Ok(_) => panic!("namespace mismatch must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(error, DockerProviderError::Identity(_)));
    assert_eq!(fake.requests().len(), 1);
    runtime.shutdown().await;
}

#[tokio::test]
async fn ordinary_scale_down_removes_highest_first_and_keeps_the_target() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-3"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    }
    let provider = provider_for(&fake, &runtime, false).await;
    let spec = provider_spec();
    let initial = provider.provision(&spec, 3, None).await.expect("provision");
    let target = initial
        .deployment_objects
        .get("invocationTargetInstance")
        .cloned()
        .expect("target");

    let mut busy = provider.acquire_ordinary().expect("retained admission");
    assert_eq!(busy.endpoint_url(), "http://nanofaas-echo-r1:8080/invoke");
    assert!(busy.mark_dispatched());

    provider
        .scale_down(&spec, 1)
        .await
        .expect("scale down removes idle higher indexes");
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        vec![
            "/v1.44/containers/id-3?force=1",
            "/v1.44/containers/id-2?force=1"
        ]
    );
    assert_eq!(provider.replica_status(1).ready_replicas, 1);

    let after = provider
        .provision(&spec, 1, None)
        .await
        .expect("idempotent");
    assert_eq!(
        after.deployment_objects.get("invocationTargetInstance"),
        Some(&target)
    );
    let mut retained = provider
        .acquire_ordinary()
        .expect("retained replica serves");
    assert_eq!(
        retained.endpoint_url(),
        "http://nanofaas-echo-r1:8080/invoke"
    );
    assert!(retained.mark_dispatched());
    drop(retained);
    drop(busy);
    runtime.shutdown().await;
}

#[tokio::test]
async fn one_shot_scale_down_keeps_a_busy_retained_replica_without_probing() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-3"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    }
    let provider = provider_for(&fake, &runtime, true).await;
    let spec = provider_spec();
    let initial = provider.provision(&spec, 3, None).await.expect("provision");
    let target = initial
        .deployment_objects
        .get("invocationTargetInstance")
        .cloned()
        .expect("target");

    let mut busy = provider
        .acquire_one_shot("exec", 1)
        .expect("retained one-shot reservation");
    assert!(busy.mark_dispatched());
    let probes_before = runtime.requests().len();

    provider
        .scale_down(&spec, 1)
        .await
        .expect("idle departing one-shot slots are drained");
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        vec![
            "/v1.44/containers/id-3?force=1",
            "/v1.44/containers/id-2?force=1"
        ]
    );
    assert_eq!(
        runtime.requests().len(),
        probes_before,
        "retained one-shot replicas must not be re-probed during live scale"
    );
    assert_eq!(provider.replica_status(1).ready_replicas, 1);
    let after = provider
        .provision(&spec, 1, None)
        .await
        .expect("idempotent");
    assert_eq!(
        after.deployment_objects.get("invocationTargetInstance"),
        Some(&target)
    );
    drop(busy);
    runtime.shutdown().await;
}

#[tokio::test]
async fn ordinary_scale_down_keeps_capacity_while_a_departing_lease_drains() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-3"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    }
    let provider = provider_for(&fake, &runtime, false).await;
    let mut spec = provider_spec();
    spec.concurrency = Some(1);
    provider.provision(&spec, 3, None).await.unwrap();
    drop(provider.acquire_ordinary().unwrap());
    drop(provider.acquire_ordinary().unwrap());
    let mut departing = provider.acquire_ordinary().unwrap();
    assert_eq!(
        departing.endpoint_url(),
        "http://nanofaas-echo-r3:8080/invoke"
    );
    assert!(departing.mark_dispatched());

    let (scaled, retained) = tokio::join!(provider.scale_down(&spec, 1), async {
        timeout(Duration::from_secs(1), async {
            while provider.replica_status(1).ready_replicas == 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(provider.replica_status(1).ready_replicas, 2);
        let mut retained = provider
            .acquire_ordinary()
            .expect("retained replica still admits");
        assert_eq!(
            retained.endpoint_url(),
            "http://nanofaas-echo-r1:8080/invoke"
        );
        assert!(retained.mark_dispatched());
        drop(departing);
        retained
    });
    scaled.unwrap();
    assert_eq!(provider.replica_status(1).ready_replicas, 1);
    assert!(provider.acquire_ordinary().is_none());
    drop(retained);
    assert!(provider.acquire_ordinary().is_some());
    runtime.shutdown().await;
}

#[tokio::test]
async fn ordinary_scale_down_retry_keeps_confirmed_removals_and_fences_only_the_departure() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-3"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"remove replica 2 failed"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    }
    let provider = provider_for(&fake, &runtime, false).await;
    let spec = provider_spec();
    let initial = provider.provision(&spec, 3, None).await.unwrap();
    let result = provider.scale_down(&spec, 1).await;
    assert!(matches!(
        result,
        Err(DockerProviderError::Engine(DockerEngineError::Status {
            status: 500,
            ..
        }))
    ));
    assert_eq!(provider.replica_status(1).ready_replicas, 2);

    let leases: Vec<_> = (0..2)
        .map(|_| provider.acquire_ordinary().unwrap())
        .collect();
    let endpoints: Vec<_> = leases.iter().map(|lease| lease.endpoint_url()).collect();
    assert_eq!(
        endpoints,
        [
            "http://nanofaas-echo-r1:8080/invoke",
            "http://nanofaas-echo-r2:8080/invoke"
        ]
    );
    drop(leases);

    provider.scale_down(&spec, 1).await.unwrap();
    assert_eq!(provider.replica_status(1).ready_replicas, 1);
    assert_eq!(
        provider
            .provision(&spec, 1, None)
            .await
            .unwrap()
            .deployment_objects,
        initial.deployment_objects
    );
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        [
            "/v1.44/containers/id-3?force=1",
            "/v1.44/containers/id-2?force=1",
            "/v1.44/containers/id-2?force=1",
        ]
    );
    assert_eq!(runtime.requests().len(), 3);
    runtime.shutdown().await;
}

#[tokio::test]
async fn ordinary_scale_down_stops_on_a_busy_departing_replica_without_delete() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;
    let spec = provider_spec();
    let initial = provider.provision(&spec, 1, None).await.expect("provision");
    let target = initial
        .deployment_objects
        .get("invocationTargetInstance")
        .cloned()
        .expect("target");

    let mut busy = provider.acquire_ordinary().expect("ordinary admission");
    assert!(busy.mark_dispatched());
    let error = provider.scale_down(&spec, 0).await.expect_err("busy drain");
    assert!(matches!(error, DockerProviderError::DrainPending(_)));
    assert!(
        !fake
            .requests()
            .iter()
            .any(|request| request.method == "DELETE")
    );
    assert_eq!(provider.replica_status(0).ready_replicas, 1);
    assert!(provider.acquire_ordinary().is_some());
    let after = provider
        .provision(&spec, 0, None)
        .await
        .expect("idempotent");
    assert_eq!(
        after.deployment_objects.get("invocationTargetInstance"),
        Some(&target)
    );

    drop(busy);
    provider
        .scale_down(&spec, 0)
        .await
        .expect("drained retry removes the replica");
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(deletes, vec!["/v1.44/containers/id-1?force=1"]);
    runtime.shutdown().await;
}

#[tokio::test]
async fn sparse_scale_up_starts_only_the_missing_middle_index() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;
    let spec = provider_spec();
    let target = provider.seed_observed_for_test(
        &spec,
        vec![
            (
                1,
                "id-1".to_owned(),
                "http://nanofaas-echo-r1:8080".to_owned(),
            ),
            (
                3,
                "id-3".to_owned(),
                "http://nanofaas-echo-r3:8080".to_owned(),
            ),
        ],
    );

    provider
        .scale_up(&spec, 3, None)
        .await
        .expect("only the missing index starts");
    let creates: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.path.contains("/containers/create"))
        .map(|request| request.path)
        .collect();
    assert_eq!(
        creates,
        vec!["/v1.44/containers/create?name=nanofaas-echo-r2"]
    );
    assert_eq!(provider.replica_status(3).ready_replicas, 3);
    let after = provider
        .provision(&spec, 3, None)
        .await
        .expect("idempotent");
    assert_eq!(
        after.deployment_objects.get("invocationTargetInstance"),
        Some(&target)
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn ordinary_scale_up_retains_the_successful_prefix_and_retries() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-3"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-4"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/health", Reply::Hold);
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;
    let spec = provider_spec();
    let initial = provider.provision(&spec, 1, None).await.expect("provision");
    let target = initial
        .deployment_objects
        .get("invocationTargetInstance")
        .cloned()
        .expect("target");
    let mut retained = provider.acquire_ordinary().expect("retained admission");
    assert_eq!(retained.backend(), "id-1");
    assert!(retained.mark_dispatched());

    let error = provider
        .scale_up(&spec, 3, None)
        .await
        .expect_err("r3 readiness fails");
    assert!(matches!(error, DockerProviderError::ReadinessFailed(_)));
    assert_eq!(
        provider.replica_status(3).ready_replicas,
        2,
        "r2 commits, r3 is cleaned"
    );
    assert_eq!(
        provider
            .provision(&spec, 3, None)
            .await
            .expect("idempotent")
            .deployment_objects
            .get("invocationTargetInstance"),
        Some(&target)
    );
    let mut next = provider.acquire_ordinary().expect("retained capacity");
    assert_eq!(next.backend(), "id-1");
    assert!(next.mark_dispatched());
    let added = provider.acquire_ordinary().expect("r2 joins capacity");
    assert_eq!(added.backend(), "id-2");
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(deletes, vec!["/v1.44/containers/id-3?force=1"]);

    provider
        .scale_up(&spec, 3, None)
        .await
        .expect("retry starts the missing r3");
    assert_eq!(provider.replica_status(3).ready_replicas, 3);
    drop(added);
    drop(next);
    drop(retained);
    runtime.shutdown().await;
}

#[tokio::test]
async fn scale_up_keeps_failed_cleanup_ids_for_a_later_retry() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-3"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"remove failed"}"#),
        ResponseSpec::json(500, r#"{"message":"remove still failed"}"#),
        ResponseSpec::empty(204),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-4"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/health", Reply::Hold);
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;
    let spec = provider_spec();
    provider.provision(&spec, 1, None).await.expect("provision");

    let error = provider
        .scale_up(&spec, 3, None)
        .await
        .expect_err("cleanup failure");
    assert!(matches!(
        error,
        DockerProviderError::Rollback { residual_ids, .. }
            if residual_ids == vec!["id-3".to_owned()]
    ));
    assert_eq!(provider.replica_status(3).ready_replicas, 2);

    assert!(matches!(
        provider.reconcile(&spec, 3, None).await,
        Err(DockerProviderError::Cleanup(failures)) if failures.len() == 1
    ));
    assert_eq!(provider.replica_status(3).ready_replicas, 2);
    assert!(provider.acquire_ordinary().is_some());
    assert!(
        fake.requests()
            .iter()
            .all(|request| !request.path.starts_with("/v1.44/containers/json"))
    );

    provider
        .scale_up(&spec, 3, None)
        .await
        .expect("retry cleans the known id and starts r3");
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        vec![
            "/v1.44/containers/id-3?force=1",
            "/v1.44/containers/id-3?force=1",
            "/v1.44/containers/id-3?force=1"
        ]
    );
    assert_eq!(provider.replica_status(3).ready_replicas, 3);
    runtime.shutdown().await;
}

#[tokio::test]
async fn one_shot_scale_up_probes_only_new_replicas() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-3"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    }
    let provider = provider_for(&fake, &runtime, true).await;
    let spec = provider_spec();
    let initial = provider.provision(&spec, 1, None).await.expect("provision");
    let target = initial
        .deployment_objects
        .get("invocationTargetInstance")
        .cloned()
        .expect("target");
    let mut busy = provider
        .acquire_one_shot("exec", 1)
        .expect("retained one-shot");
    assert!(busy.mark_dispatched());
    let probes_before = runtime.requests().len();

    provider
        .scale_up(&spec, 3, None)
        .await
        .expect("two new one-shot replicas start");
    assert_eq!(provider.replica_status(3).ready_replicas, 3);
    assert_eq!(
        runtime.requests().len(),
        probes_before + 4,
        "only r2 and r3 receive health and idle probes"
    );
    assert_eq!(
        provider
            .provision(&spec, 3, None)
            .await
            .expect("idempotent")
            .deployment_objects
            .get("invocationTargetInstance"),
        Some(&target)
    );
    drop(busy);
    runtime.shutdown().await;
}

#[tokio::test]
async fn scale_up_cancelled_during_readiness_retries_the_acknowledged_id() {
    assert_cancelled_scale_up_cleanup(false).await;
}

#[tokio::test]
async fn scale_up_cancelled_during_engine_start_retries_the_acknowledged_id() {
    assert_cancelled_scale_up_cleanup(true).await;
}

async fn assert_cancelled_scale_up_cleanup(during_start: bool) {
    let start = if during_start {
        ResponseSpec::stalled(500, "unfinished start response", Duration::from_secs(1))
    } else {
        ResponseSpec::empty(204)
    };
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"cancelled-id"}"#),
        start,
        ResponseSpec::empty(204),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"replacement-id"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    if !during_start {
        runtime.push("GET", "/health", Reply::Hold);
    }
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let mut provider = provider_for(&fake, &runtime, false).await;
    provider.readiness_deadline = Duration::from_secs(5);
    let spec = provider_spec();
    provider.provision(&spec, 1, None).await.unwrap();

    tokio::select! {
        result = provider.scale_up(&spec, 2, None) => panic!("scale-up returned early: {result:?}"),
        result = timeout(Duration::from_secs(2), async {
            loop {
                let reached_barrier = if during_start {
                    fake.requests().iter().any(|request| {
                        request.path == "/v1.44/containers/cancelled-id/start"
                    })
                } else {
                    runtime.requests().len() == 2
                };
                if reached_barrier {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }) => result.expect("second replica reached the cancellation point"),
    }

    assert_eq!(provider.replica_status(2).ready_replicas, 1);
    let mut retained = provider.acquire_ordinary().unwrap();
    assert_eq!(retained.backend(), "id-1");
    assert!(retained.mark_dispatched());
    provider.scale_up(&spec, 2, None).await.unwrap();
    assert_eq!(provider.replica_status(2).ready_replicas, 2);
    let next = provider.acquire_ordinary().unwrap();
    assert_eq!(
        provider.acquire_ordinary().unwrap().backend(),
        "replacement-id"
    );
    drop(next);
    let requests = fake.requests();
    assert_eq!(requests[7].method, "DELETE");
    assert_eq!(requests[7].path, "/v1.44/containers/cancelled-id?force=1");
    assert_eq!(requests[8].method, "POST");
    assert!(requests[8].path.starts_with("/v1.44/images/create?"));
    drop(retained);
    runtime.shutdown().await;
}
