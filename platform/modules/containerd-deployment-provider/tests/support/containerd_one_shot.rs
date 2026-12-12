//! Native proof of the private one-shot registration and dispatch path.
//! The router registers a real SDK replica and the observer reopens its slot
//! after the SDK releases the execution.

use std::{fs, path::Path, sync::Arc, time::Duration};

use axum::{body::Body, http::Request};
use nanofaas_containerd_transport_probe::{Task, TaskStatus, connect_version};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::{
    AppState, Config,
    catalog::{Catalog, CatalogLimits, test_hooks::FaultPoint},
    container_readiness::{ExecutionProof, ReadinessProbe},
    containerd_lifecycle::{ContainerdConfig, ContainerdLease, cleanup},
    containerd_recovery::{AttemptIntent, AttemptPhase, read},
    state::{AppStateError, with_containerd_startup_save_fault},
};

const FUNCTION_TIMEOUT_MS: i32 = 30_000;
const LIMITS: CatalogLimits = CatalogLimits {
    max_functions: 8,
    max_bytes: 64 * 1024,
};

async fn register(router: &axum::Router, body: Value) -> (u16, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn invoke(router: &axum::Router, name: &str, seed: u64) -> (u16, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "input": {
                            "iterations": 0,
                            "working_set_bytes": 0,
                            "seed": seed
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

async fn request_scale(router: &axum::Router, name: &str, replicas: i32) -> (u16, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::put(format!("/v1/functions/{name}/replicas"))
                .header("content-type", "application/json")
                .body(Body::from(json!({"replicas": replicas}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn verify_reactivated_slot(
    router: &axum::Router,
    catalog: &Catalog,
    name: &str,
    previous_id: &str,
) -> String {
    let (status, reactivated) = request_scale(router, name, 1).await;
    assert_eq!(status, 200, "{reactivated}");
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("reactivation must preserve the registered function");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(1));
    assert!(entry.deployment_metadata.effective_endpoint_url.is_some());
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Desired);
    assert_eq!(record.attempts.len(), 1);
    let attempt = &record.attempts[&1];
    assert_eq!(attempt.phase, AttemptPhase::Published);
    assert_ne!(attempt.identity.container_id, previous_id);

    let (status, invoked) = invoke(router, name, 61).await;
    assert_eq!(status, 200, "{invoked}");
    assert_eq!(invoked["output"], 61);
    let (status, repeated) = request_scale(router, name, 1).await;
    assert_eq!(status, 200, "{repeated}");
    let entries = catalog.load(LIMITS).unwrap();
    assert_eq!(
        read(
            &entries[0].deployment_metadata.deployment_objects,
            LIMITS.max_bytes
        )
        .unwrap()
        .unwrap(),
        record
    );
    let (status, zero) = request_scale(router, name, 0).await;
    assert_eq!(status, 200, "{zero}");
    attempt.identity.container_id.clone()
}

pub(crate) async fn verify_one_shot_admission(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    let name = "one-shot-admission";
    let catalog_path = fixture.join("one-shot-admission.json");
    let state_paths = fs::read_dir(&config.location.state_directory)
        .unwrap()
        .count();
    let receipts = fs::read_dir(&config.location.receipt_directory)
        .unwrap()
        .count();

    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: catalog_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let spec = json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": FUNCTION_TIMEOUT_MS,
        "concurrency": 1,
        "scalingConfig": {"minReplicas": 1, "maxReplicas": 2},
        "env": {
            "NANOFAAS_ONE_SHOT_PROFILE": "true",
            "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1"
        }
    });
    let (status, registered) = register(&router, spec.clone()).await;
    assert_eq!(status, 201, "{registered}");
    let admission = state.invocation().containerd_admission.as_ref().unwrap();
    let reserved = admission.acquire(name, "held-before-dispatch", 1);
    assert!(matches!(
        reserved.as_ref(),
        Some(ContainerdLease::OneShot(_))
    ));
    let (status, saturated) = invoke(&router, name, 99).await;
    assert_eq!(status, 503, "{saturated}");
    assert_eq!(saturated["error"]["code"], "RUNTIME_HANDLER_SATURATED");
    drop(reserved);

    let catalog = Catalog::new(catalog_path.clone());
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("one-shot registration must persist exactly one function");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(1));
    let record = read(&entry.deployment_metadata.deployment_objects, 64 * 1024)
        .unwrap()
        .unwrap();
    assert_eq!(record.intent, AttemptIntent::Desired);
    assert_eq!(record.attempts.len(), 1);
    let attempt = &record.attempts[&1];
    assert_eq!(attempt.phase, AttemptPhase::Published);

    let base_url = entry
        .deployment_metadata
        .effective_endpoint_url
        .as_deref()
        .and_then(|endpoint| endpoint.strip_suffix("/invoke"))
        .expect("the catalog contains the verified SDK endpoint");
    let probe = ReadinessProbe::new().unwrap();
    let incarnation = probe.idle_incarnation(base_url).await.unwrap();
    let (status, first) = invoke(&router, name, 23).await;
    assert_eq!(status, 200, "{first}");
    assert_eq!(first["output"], 23);
    let execution_id = first["executionId"].as_str().unwrap();

    // Only the background admission observer can reopen the registered slot.
    let next = tokio::time::timeout(config.timeout, async {
        loop {
            let (status, envelope) = invoke(&router, name, 25).await;
            if status == 200 {
                break envelope;
            }
            assert_eq!(status, 503, "{envelope}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the registered one-shot slot reopens after its SDK receipt");
    assert_eq!(next["output"], 25);
    assert_ne!(next["executionId"], execution_id);
    assert_eq!(
        probe
            .observe_execution(base_url, execution_id, Some("1"), &incarnation)
            .await,
        Some(ExecutionProof::Released {
            handler_started: true
        })
    );
    assert_eq!(
        probe
            .observe_execution(base_url, execution_id, Some("2"), &incarnation)
            .await,
        None
    );

    tokio::time::timeout(config.timeout, async {
        while probe.idle_incarnation(base_url).await.as_deref() != Some(&incarnation) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the original SDK incarnation becomes idle before restart");

    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
    let original_task = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original_task.status, TaskStatus::Running);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    drop(router);
    drop(state);

    let restored = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: catalog_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let router = crate::api::router(restored.clone());
    let restored_entries = catalog.load(LIMITS).unwrap();
    let [restored_entry] = restored_entries.as_slice() else {
        panic!("restart must retain exactly one registered function");
    };
    assert_eq!(
        read(
            &restored_entry.deployment_metadata.deployment_objects,
            LIMITS.max_bytes
        )
        .unwrap()
        .unwrap(),
        record
    );
    let current_task = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current_task.status, TaskStatus::Running);
    assert_eq!(current_task.pid, original_task.pid);
    assert_eq!(
        probe.idle_incarnation(base_url).await.as_deref(),
        Some(incarnation.as_str())
    );
    let (status, after_restart) = invoke(&router, name, 41).await;
    assert_eq!(status, 200, "{after_restart}");
    assert_eq!(after_restart["output"], 41);

    let admission = restored.invocation().containerd_admission.as_ref().unwrap();
    let reserved = tokio::time::timeout(config.timeout, async {
        loop {
            if let Some(lease) = admission.acquire(name, "held-during-delete", 1) {
                break lease;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the restored slot reopens after its SDK receipt");
    assert!(matches!(reserved, ContainerdLease::OneShot(_)));

    let before_growth = catalog.load(LIMITS).unwrap();
    let state_before_growth = fs::read_dir(&config.location.state_directory)
        .unwrap()
        .count();
    let receipts_before_growth = fs::read_dir(&config.location.receipt_directory)
        .unwrap()
        .count();
    restored.arm_catalog_fault(FaultPoint::AfterFileSync);
    let (status, error) = request_scale(&router, name, 2).await;
    assert_eq!(status, 503, "{error}");
    let after_rejection = catalog.load(LIMITS).unwrap();
    assert_eq!(
        after_rejection[0].deployment_metadata.desired_replicas,
        Some(1)
    );
    assert_eq!(
        after_rejection[0].deployment_metadata.deployment_objects,
        before_growth[0].deployment_metadata.deployment_objects
    );
    assert_eq!(
        fs::read_dir(&config.location.state_directory)
            .unwrap()
            .count(),
        state_before_growth
    );
    assert_eq!(
        fs::read_dir(&config.location.receipt_directory)
            .unwrap()
            .count(),
        receipts_before_growth
    );
    assert!(
        admission
            .acquire(name, "no-growth-after-rejected-save", 1)
            .is_none()
    );

    let (status, response) = request_scale(&router, name, 2).await;
    assert_eq!(status, 200, "{response}");
    let grown = catalog.load(LIMITS).unwrap();
    let [grown] = grown.as_slice() else {
        panic!("growth must leave one function in the catalog");
    };
    assert_eq!(grown.deployment_metadata.desired_replicas, Some(2));
    let grown_record = read(
        &grown.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(grown_record.intent, AttemptIntent::Desired);
    assert_eq!(grown_record.attempts.len(), 2);
    assert_eq!(&grown_record.attempts[&1], attempt);
    let new_attempt = &grown_record.attempts[&2];
    assert_eq!(new_attempt.phase, AttemptPhase::Published);
    assert_ne!(
        new_attempt.identity.container_id,
        attempt.identity.container_id
    );
    let current_task = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current_task.pid, original_task.pid);
    let new_task = Task::new(&namespace, &new_attempt.identity.container_id).unwrap();
    let new_pid = new_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap()
        .pid;

    let added_lease = admission.acquire(name, "new-slot-after-growth", 1).unwrap();
    assert!(matches!(added_lease, ContainerdLease::OneShot(_)));
    assert_ne!(added_lease.endpoint_url(), reserved.endpoint_url());
    assert!(admission.acquire(name, "no-third-slot", 1).is_none());
    drop(added_lease);
    let (status, after_growth) = invoke(&router, name, 47).await;
    assert_eq!(status, 200, "{after_growth}");
    assert_eq!(after_growth["output"], 47);

    let (status, response) = request_scale(&router, name, 2).await;
    assert_eq!(status, 200, "{response}");
    let repeated = catalog.load(LIMITS).unwrap();
    assert_eq!(
        read(
            &repeated[0].deployment_metadata.deployment_objects,
            LIMITS.max_bytes
        )
        .unwrap()
        .unwrap(),
        grown_record
    );
    assert_eq!(
        new_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .pid,
        new_pid
    );

    let departing = tokio::time::timeout(config.timeout, async {
        loop {
            if let Some(lease) = admission.acquire(name, "held-departing-slot", 1) {
                break lease;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the second slot reopens after its SDK receipt");
    assert_ne!(departing.endpoint_url(), reserved.endpoint_url());
    let mut shrink = Box::pin(request_scale(&router, name, 1));
    assert!(
        tokio::time::timeout(Duration::from_millis(250), &mut shrink)
            .await
            .is_err(),
        "PUT must wait while the departing slot is reserved",
    );
    let before_shrink = catalog.load(LIMITS).unwrap();
    assert_eq!(
        before_shrink[0].deployment_metadata.desired_replicas,
        Some(2)
    );
    assert_eq!(
        new_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .pid,
        new_pid
    );
    drop(departing);
    let (status, shrunk) = tokio::time::timeout(config.timeout, shrink)
        .await
        .expect("PUT completes when the departing slot drains");
    assert_eq!(status, 200, "{shrunk}");
    let shrunk_entries = catalog.load(LIMITS).unwrap();
    assert_eq!(
        shrunk_entries[0].deployment_metadata.desired_replicas,
        Some(1)
    );
    let shrunk_record = read(
        &shrunk_entries[0].deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(shrunk_record, record);
    assert!(
        new_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        task.observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .pid,
        original_task.pid
    );
    assert!(
        admission
            .acquire(name, "survivor-still-reserved", 1)
            .is_none()
    );
    let (status, replayed) = request_scale(&router, name, 1).await;
    assert_eq!(status, 200, "{replayed}");

    let mut deletion = Box::pin(
        router.clone().oneshot(
            Request::delete(format!("/v1/functions/{name}"))
                .body(Body::empty())
                .unwrap(),
        ),
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(250), &mut deletion)
            .await
            .is_err(),
        "DELETE must wait while a one-shot slot is reserved",
    );
    let while_draining = catalog.load(LIMITS).unwrap();
    let [while_draining] = while_draining.as_slice() else {
        panic!("DELETE must retain the registration while draining");
    };
    assert_eq!(
        read(
            &while_draining.deployment_metadata.deployment_objects,
            LIMITS.max_bytes
        )
        .unwrap()
        .unwrap(),
        shrunk_record,
        "startup must still see Desired while physical dispatch is fenced",
    );
    let draining_task = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(draining_task.pid, original_task.pid);
    assert_eq!(draining_task.status, TaskStatus::Running);

    drop(reserved);
    let response = tokio::time::timeout(config.timeout, deletion)
        .await
        .expect("DELETE completes when the slot drains")
        .unwrap();
    assert_eq!(response.status(), 204);
    assert!(catalog.load(LIMITS).unwrap().is_empty());
    assert!(
        task.observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        new_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read_dir(&config.location.state_directory)
            .unwrap()
            .count(),
        state_paths
    );
    assert_eq!(
        fs::read_dir(&config.location.receipt_directory)
            .unwrap()
            .count(),
        receipts
    );

    let (status, registered) = register(&router, spec.clone()).await;
    assert_eq!(status, 201, "{registered}");
    let before_zero = catalog.load(LIMITS).unwrap();
    let before_zero = read(
        &before_zero[0].deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    let last_task = Task::new(&namespace, &before_zero.attempts[&1].identity.container_id).unwrap();
    restored.arm_catalog_fault(FaultPoint::AfterFileSync);
    let (status, error) = request_scale(&router, name, 0).await;
    assert_eq!(status, 503, "{error}");
    let failed_zero = catalog.load(LIMITS).unwrap();
    assert_eq!(failed_zero[0].deployment_metadata.desired_replicas, Some(1));
    assert_eq!(
        read(
            &failed_zero[0].deployment_metadata.deployment_objects,
            LIMITS.max_bytes
        )
        .unwrap()
        .unwrap(),
        before_zero
    );
    assert_eq!(
        last_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .status,
        TaskStatus::Running
    );
    let (status, zero) = request_scale(&router, name, 0).await;
    assert_eq!(status, 200, "{zero}");
    let zero = catalog.load(LIMITS).unwrap();
    let [entry] = zero.as_slice() else {
        panic!("scale to zero must retain the registration");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(0));
    assert!(entry.deployment_metadata.effective_endpoint_url.is_none());
    let zero_record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(zero_record.intent, AttemptIntent::Desired);
    assert!(zero_record.attempts.is_empty());
    assert!(
        last_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read_dir(&config.location.state_directory)
            .unwrap()
            .count(),
        state_paths
    );
    assert_eq!(
        fs::read_dir(&config.location.receipt_directory)
            .unwrap()
            .count(),
        receipts
    );
    let (status, unavailable) = invoke(&router, name, 53).await;
    assert_eq!(status, 503, "{unavailable}");
    let live_id = verify_reactivated_slot(
        &router,
        &catalog,
        name,
        &before_zero.attempts[&1].identity.container_id,
    )
    .await;

    restored.begin_shutdown();
    restored.join_catalog_mutations().await.unwrap();
    restored.join_shutdown().await.unwrap();
    drop(router);
    drop(restored);

    let restarted = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path,
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let router = crate::api::router(restarted.clone());
    let (status, repeated_zero) = request_scale(&router, name, 0).await;
    assert_eq!(status, 200, "{repeated_zero}");
    let (status, unavailable) = invoke(&router, name, 59).await;
    assert_eq!(status, 503, "{unavailable}");
    verify_reactivated_slot(&router, &catalog, name, &live_id).await;

    let mut empty_spec = spec;
    empty_spec["name"] = json!("one-shot-empty-registration");
    empty_spec["image"] = json!("registry.invalid/nanofaas/unused");
    empty_spec["scalingConfig"]["minReplicas"] = json!(0);
    let empty_path = fixture.join("one-shot-empty-registration.json");
    let mut missing_daemon = config.as_ref().clone();
    missing_daemon.location.socket_path = fixture
        .join("absent-daemon.sock")
        .to_str()
        .unwrap()
        .to_owned();
    missing_daemon.availability_timeout = Some(Duration::from_millis(100));
    let empty_state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: empty_path.clone(),
            ..Config::default()
        },
        Arc::new(missing_daemon),
    )
    .await
    .unwrap();
    let empty_router = crate::api::router(empty_state.clone());
    let (status, registered) = register(&empty_router, empty_spec).await;
    assert_eq!(status, 201, "{registered}");
    assert!(registered["endpointUrl"].is_null());
    let entries = Catalog::new(empty_path).load(LIMITS).unwrap();
    let empty = entries
        .iter()
        .find(|entry| entry.spec.name.as_deref() == Some("one-shot-empty-registration"))
        .unwrap();
    assert_eq!(empty.deployment_metadata.desired_replicas, Some(0));
    let empty_record = read(
        &empty.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(empty_record.intent, AttemptIntent::Desired);
    assert!(empty_record.attempts.is_empty());
    assert_eq!(
        fs::read_dir(&config.location.state_directory)
            .unwrap()
            .count(),
        state_paths
    );
    assert_eq!(
        fs::read_dir(&config.location.receipt_directory)
            .unwrap()
            .count(),
        receipts
    );

    empty_state.begin_shutdown();
    empty_state.join_catalog_mutations().await.unwrap();
    empty_state.join_shutdown().await.unwrap();
    restarted.begin_shutdown();
    restarted.join_catalog_mutations().await.unwrap();
    restarted.join_shutdown().await.unwrap();
}

pub(crate) async fn verify_one_shot_repair(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    let name = "one-shot-repair";
    let catalog_path = fixture.join("one-shot-repair.json");
    let start = || {
        AppState::new_with_containerd_provider(
            Config {
                experimental_in_memory: false,
                catalog_path: catalog_path.clone(),
                ..Config::default()
            },
            Arc::clone(&config),
        )
    };
    let state = start().await.unwrap();
    let router = crate::api::router(state.clone());
    let (status, registered) = register(
        &router,
        json!({
            "name": name,
            "image": image,
            "executionMode": "DEPLOYMENT",
            "timeoutMs": FUNCTION_TIMEOUT_MS,
            "concurrency": 1,
            "scalingConfig": {"minReplicas": 1, "maxReplicas": 2},
            "env": {
                "NANOFAAS_ONE_SHOT_PROFILE": "true",
                "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1"
            }
        }),
    )
    .await;
    assert_eq!(status, 201, "{registered}");
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    drop(router);
    drop(state);

    let catalog = Catalog::new(catalog_path.clone());
    let mut growing = catalog.load(LIMITS).unwrap();
    let original = read(
        &growing[0].deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    let attempt = &original.attempts[&1];
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let original_task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
    let original_pid = original_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap()
        .pid;
    let state_paths = fs::read_dir(&config.location.state_directory)
        .unwrap()
        .count();
    let receipts = fs::read_dir(&config.location.receipt_directory)
        .unwrap()
        .count();

    // A crash between saving the desired count and reserving the new attempt.
    growing[0].deployment_metadata.desired_replicas = Some(2);
    catalog.save(&growing, LIMITS).unwrap();
    let saved = fs::read(&catalog_path).unwrap();
    let failed = with_containerd_startup_save_fault(0, FaultPoint::AfterFileSync, start()).await;
    assert!(
        matches!(failed, Err(AppStateError::Catalog(message)) if message.contains("injected catalog fault"))
    );
    assert_eq!(fs::read(&catalog_path).unwrap(), saved);
    assert_eq!(
        fs::read_dir(&config.location.state_directory)
            .unwrap()
            .count(),
        state_paths
    );
    assert_eq!(
        fs::read_dir(&config.location.receipt_directory)
            .unwrap()
            .count(),
        receipts
    );

    let grown = start().await.unwrap();
    let mut shrinking = catalog.load(LIMITS).unwrap();
    let grown_record = read(
        &shrinking[0].deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(grown_record.attempts.len(), 2);
    assert_eq!(&grown_record.attempts[&1], attempt);
    let new_attempt = &grown_record.attempts[&2];
    assert_eq!(new_attempt.phase, AttemptPhase::Published);
    let new_task = Task::new(&namespace, &new_attempt.identity.container_id).unwrap();
    assert_eq!(
        new_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .status,
        TaskStatus::Running
    );
    assert_eq!(
        original_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .pid,
        original_pid
    );
    grown.begin_shutdown();
    grown.join_catalog_mutations().await.unwrap();
    grown.join_shutdown().await.unwrap();
    drop(grown);

    // A crash after the drain and desired-count save, before exact cleanup.
    shrinking[0].deployment_metadata.desired_replicas = Some(1);
    catalog.save(&shrinking, LIMITS).unwrap();
    let restored = start().await.unwrap();
    let router = crate::api::router(restored.clone());
    let restored_entries = catalog.load(LIMITS).unwrap();
    assert_eq!(
        restored_entries[0].deployment_metadata.desired_replicas,
        Some(1)
    );
    assert_eq!(
        read(
            &restored_entries[0].deployment_metadata.deployment_objects,
            LIMITS.max_bytes
        )
        .unwrap()
        .unwrap(),
        original
    );
    assert_eq!(
        original_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .pid,
        original_pid
    );
    assert!(
        new_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read_dir(&config.location.state_directory)
            .unwrap()
            .count(),
        state_paths
    );
    assert_eq!(
        fs::read_dir(&config.location.receipt_directory)
            .unwrap()
            .count(),
        receipts
    );
    let (status, invoked) = invoke(&router, name, 67).await;
    assert_eq!(status, 200, "{invoked}");
    assert_eq!(invoked["output"], 67);
    let (status, reduced) = request_scale(&router, name, 0).await;
    assert_eq!(status, 200, "{reduced}");
    restored.begin_shutdown();
    restored.join_catalog_mutations().await.unwrap();
    restored.join_shutdown().await.unwrap();
}

pub(crate) async fn verify_missing_one_shot_proof(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    let catalog_path = fixture.join("one-shot-missing-proof.json");
    let location = &config.location;
    let state_paths = fs::read_dir(&location.state_directory).unwrap().count();
    let receipts = fs::read_dir(&location.receipt_directory).unwrap().count();
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: catalog_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    // BusyBox serves /health successfully. It does not expose /runtime/status.
    let mut spec = json!({
        "name": "one-shot-missing-proof",
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": FUNCTION_TIMEOUT_MS,
        "concurrency": 1,
        "command": ["/bin/busybox", "httpd", "-f", "-p", "8080", "-h", "/app"],
        "env": {"NANOFAAS_ONE_SHOT_PROFILE": "true"}
    });
    let (status, error) = register(&router, spec.clone()).await;
    assert_eq!(status, 500, "{error}");
    assert!(
        catalog_path.exists(),
        "the initial reservation was persisted"
    );
    let catalog = Catalog::new(catalog_path.clone());
    assert!(catalog.load(LIMITS).unwrap().is_empty());
    assert_eq!(
        fs::read_dir(&location.state_directory).unwrap().count(),
        state_paths
    );
    assert_eq!(
        fs::read_dir(&location.receipt_directory).unwrap().count(),
        receipts
    );

    spec.as_object_mut().unwrap().remove("env");
    let (status, ordinary) = register(&router, spec).await;
    assert_eq!(status, 201, "{ordinary}");
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    drop(router);
    drop(state);

    // Keep the exact live task and present it to startup as one-shot. Its
    // valid ownership and readiness must not substitute for the SDK proof.
    let mut entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_mut_slice() else {
        panic!("ordinary registration must persist exactly one function");
    };
    entry
        .spec
        .env
        .get_or_insert_default()
        .insert("NANOFAAS_ONE_SHOT_PROFILE".to_owned(), "true".to_owned());
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    entries[0].deployment_metadata.desired_replicas = Some(2);
    catalog.save(&entries, LIMITS).unwrap();
    let saved = fs::read(&catalog_path).unwrap();

    let attempt = &record.attempts[&1];
    let namespace = location.namespace.parse().unwrap();
    let (client, _) = connect_version(Path::new(&location.socket_path), &namespace, config.timeout)
        .await
        .unwrap();
    let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
    let before = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before.status, TaskStatus::Running);

    let restored = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: catalog_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let router = crate::api::router(restored.clone());
    let (status, unavailable) = invoke(&router, "one-shot-missing-proof", 1).await;
    assert_eq!(status, 409, "{unavailable}");
    assert_eq!(unavailable["error"], "FUNCTION_APPLICATION_PENDING");
    let removal = router
        .oneshot(
            Request::delete("/v1/functions/one-shot-missing-proof")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(removal.status(), 503);
    let error = axum::body::to_bytes(removal.into_body(), 64 * 1024)
        .await
        .unwrap();
    let error: Value = serde_json::from_slice(&error).unwrap();
    assert_eq!(error["error"], "SERVICE_UNAVAILABLE");
    assert_eq!(error["message"], "containerd one-shot drain is pending");
    let after = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.status, TaskStatus::Running);
    assert_eq!(after.pid, before.pid);
    assert_eq!(fs::read(catalog_path).unwrap(), saved);

    restored.begin_shutdown();
    restored.join_catalog_mutations().await.unwrap();
    restored.join_shutdown().await.unwrap();
    cleanup(&config, attempt).await.unwrap();
}
