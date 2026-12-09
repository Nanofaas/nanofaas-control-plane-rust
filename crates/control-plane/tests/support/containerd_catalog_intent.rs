use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use nanofaas_containerd_transport_probe::{
    ContainerRecord, OciProcessOverrides, Task, TaskStatus, connect_version,
};
use nanofaas_protocol::{ExecutionMode, FunctionSpec};
use serde_json::json;

use crate::{
    Config,
    capacity::CapacityRegistry,
    catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata, test_hooks::FaultPoint},
    catalog_coordinator::{CatalogCoordinator, MutationError, TestPause},
    config::FunctionDefaults,
    containerd_lifecycle::{
        ContainerdConfig, LifecycleError, cleanup, cleanup_catalog_attempt, prepare,
        recover_desired_membership, recover_ready_endpoint,
    },
    containerd_recovery::{
        AttemptIdentity, AttemptIntent, AttemptPhase, AttemptRecord, AttemptsRecord, RecordError,
        RecoveryLocation, read, read_single, store, store_single,
    },
    deployment_result::{CONTAINERD_ATTEMPT_RECORD_KEY, CONTAINERD_BACKEND_ID},
    invocation::InvocationShared,
    registry::{DispatchLookup, Registry, RegistryError},
    resolve::{ResolvedFunctionSpec, resolve},
};

const LIMITS: CatalogLimits = CatalogLimits {
    max_functions: 8,
    max_bytes: 64 * 1024,
};
const LIFETIME: Duration = Duration::from_secs(30 * 60);

fn coordinator(
    catalog: Option<Catalog>,
    registry: Arc<Mutex<Registry>>,
    containerd: Option<Arc<ContainerdConfig>>,
) -> Arc<CatalogCoordinator> {
    let invocation = InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .unwrap();
    CatalogCoordinator::new(
        catalog,
        None,
        None,
        None,
        containerd,
        LIMITS,
        registry,
        LIMITS.max_bytes,
        LIFETIME,
        FunctionDefaults::default(),
        invocation,
        Arc::new(CapacityRegistry::new()),
    )
}

fn spec(value: serde_json::Value) -> ResolvedFunctionSpec {
    resolve(
        serde_json::from_value(value).unwrap(),
        FunctionDefaults::default(),
        LIFETIME,
    )
    .unwrap()
}

pub(crate) async fn verify_pending_catalog(fixture: &Path, config: &ContainerdConfig, image: &str) {
    let pending = spec(json!({
        "name": "pending-containerd",
        "image": image,
        "executionMode": "DEPLOYMENT",
    }));
    let registry = Arc::new(Mutex::new(Registry::new()));
    let memory = coordinator(None, registry.clone(), None);
    assert!(matches!(
        memory.save_containerd_intent(&pending, config).await,
        Err(MutationError::Unsupported(reason)) if reason.contains("durable function catalog")
    ));

    let before = std::fs::read_dir(&config.location.state_directory)
        .unwrap()
        .count();
    let receipts_before = std::fs::read_dir(&config.location.receipt_directory)
        .unwrap()
        .count();
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    for (name, fault) in [
        ("catalog-rejected.json", Some(FaultPoint::AfterFileSync)),
        ("catalog-uncertain.json", Some(FaultPoint::AfterRename)),
        ("catalog-pending.json", None),
    ] {
        let catalog = Catalog::new(fixture.join(name));
        let registry = Arc::new(Mutex::new(Registry::new()));
        let owner = coordinator(Some(catalog.clone()), registry.clone(), None);
        if let Some(fault) = fault {
            owner.arm_fault(fault);
        }
        let result = owner.save_containerd_intent(&pending, config).await;
        {
            let registry = registry.lock().unwrap();
            assert!(registry.get(&pending.name).is_none());
            assert!(match fault {
                None => matches!(
                    registry.dispatch_lookup(&pending.name),
                    DispatchLookup::Unavailable { .. }
                ),
                Some(_) => matches!(
                    registry.dispatch_lookup(&pending.name),
                    DispatchLookup::Missing
                ),
            });
        }
        assert_eq!(
            std::fs::read_dir(&config.location.state_directory)
                .unwrap()
                .count(),
            before
        );
        assert_eq!(
            std::fs::read_dir(&config.location.receipt_directory)
                .unwrap()
                .count(),
            receipts_before
        );
        let mut entries = catalog.load(LIMITS).unwrap();
        match fault {
            Some(FaultPoint::AfterFileSync) => {
                assert!(matches!(result, Err(MutationError::SaveFailed(_))));
                assert!(entries.is_empty());
                assert!(!owner.is_failed());
                continue;
            }
            Some(FaultPoint::AfterRename) => {
                assert!(matches!(result, Err(MutationError::CommitUncertain(_))));
                assert!(owner.is_failed());
                assert!(matches!(
                    owner.save_containerd_intent(&pending, config).await,
                    Err(MutationError::CommitUncertain(_))
                ));
            }
            None => {
                assert!(result.is_ok());
                assert_eq!(entries.len(), 1);
                let expected_entry = entries.pop().unwrap();
                assert!(matches!(
                    owner.save_containerd_intent(&pending, config).await,
                    Err(MutationError::Registry(RegistryError::Pending { .. }))
                ));
                owner
                    .register(spec(json!({
                        "name": "sibling",
                        "image": "example:latest",
                        "executionMode": "EXTERNAL",
                        "endpointUrl": "http://127.0.0.1:8080",
                    })))
                    .await
                    .unwrap();
                entries = catalog.load(LIMITS).unwrap();
                assert_eq!(entries.len(), 2);
                assert!(entries.contains(&expected_entry));
            }
            Some(_) => unreachable!("only the before and after rename faults are exercised"),
        }
        let entry = entries
            .iter()
            .find(|entry| entry.spec.name.as_deref() == Some(pending.name.as_str()))
            .unwrap();
        let record = read_single(
            &entry.deployment_metadata.deployment_objects,
            LIMITS.max_bytes,
        )
        .unwrap()
        .unwrap();
        assert_eq!(record.phase, AttemptPhase::Pending);
        let id = &record.identity;
        let metadata =
            ContainerRecord::new(&namespace, &id.container_id, &id.snapshot_key, id.token).unwrap();
        let task = Task::new(&namespace, &id.container_id).unwrap();
        assert!(
            metadata
                .observe_owned(&client, config.timeout)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .is_none()
        );
    }
}

/// Block an actual catalog save while observing the serialized registration.
struct SavePause(Arc<TestPause>);

impl SavePause {
    fn arm(owner: &CatalogCoordinator) -> Self {
        let pause = TestPause::new();
        owner.arm_pause(pause.clone());
        Self(pause)
    }

    async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(8), async {
            while !self.0.has_entered() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("catalog save reached the expected boundary");
    }
}

impl Drop for SavePause {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// Drive one ordinary registration and invocation through the real app router.
/// The published catalog entry is the cleanup identity; no provider handle is
/// exposed to the application modules.
pub(crate) async fn verify_http_dispatch(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let catalog_path = fixture.join("http-dispatch.json");
    let name = "http-containerd";
    let state = crate::AppState::new_with_containerd_provider(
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

    let registration = serde_json::to_vec(&json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": 30_000,
        "concurrency": 1,
    }))
    .unwrap();
    let response = router
        .clone()
        .oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(registration))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 201, "{}", String::from_utf8_lossy(&body));
    let registered: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(registered["name"], name);
    assert_eq!(registered["requestedExecutionMode"], "DEPLOYMENT");
    assert_eq!(registered["effectiveExecutionMode"], "DEPLOYMENT");
    assert_eq!(registered["deploymentBackend"], CONTAINERD_BACKEND_ID);
    let endpoint = registered["endpointUrl"].as_str().unwrap();
    assert!(endpoint.starts_with("http://") && endpoint.ends_with(":8080/invoke"));
    assert!(
        registered["deploymentObjects"]
            .get(CONTAINERD_ATTEMPT_RECORD_KEY)
            .is_none()
    );

    let seed = 23;
    let invocation = serde_json::to_vec(&json!({
        "input": {"iterations": 0, "working_set_bytes": 0, "seed": seed}
    }))
    .unwrap();
    let response = router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(invocation))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 200, "{}", String::from_utf8_lossy(&body));
    let invoked: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(invoked["status"], "success");
    assert_eq!(invoked["output"], seed);
    let execution_id = invoked["executionId"].as_str().unwrap();
    let base = endpoint.strip_suffix("/invoke").unwrap();
    let receipt = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout)
        .build()
        .unwrap()
        .get(format!("{base}/runtime/executions/{execution_id}"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let receipt: serde_json::Value = serde_json::from_slice(&receipt).unwrap();
    assert_eq!(receipt["executionId"], execution_id);
    assert_eq!(receipt["dispatchAttempt"], "1");
    assert_eq!(receipt["state"], "RELEASED");

    let catalog = Catalog::new(catalog_path.clone());
    let entries = catalog.load(LIMITS).unwrap();
    let [entry]: [crate::catalog::CatalogEntry; 1] = entries.try_into().unwrap();
    assert_eq!(entry.spec.name.as_deref(), Some(name));
    assert_eq!(
        entry.spec.endpoint_url.as_deref(),
        Some(endpoint),
        "the published catalog must retain the endpoint dispatch used"
    );
    let published = read_single(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(published.phase, AttemptPhase::Published);
    let namespace = config.location.namespace.parse().unwrap();
    let task = Task::new(&namespace, &published.identity.container_id).unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let delete = || {
        router.clone().oneshot(
            Request::delete(format!("/v1/functions/{name}"))
                .body(Body::empty())
                .unwrap(),
        )
    };

    let capacity = state.invocation().capacity();
    let generation = capacity.active_generation(name).unwrap();
    let lease = capacity.try_acquire(&generation, || {}).unwrap();
    let before = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before.status, TaskStatus::Running);

    state.arm_catalog_fault(FaultPoint::AfterFileSync);
    assert_eq!(delete().await.unwrap().status().as_u16(), 503);
    assert_eq!(catalog.load(LIMITS).unwrap(), [entry.clone()]);
    assert_eq!(
        task.observe(&client, config.timeout).await.unwrap(),
        Some(before),
    );
    assert_eq!(capacity.active_generation(name), Some(generation.clone()));
    assert_eq!(capacity.in_flight(name), 1);
    assert!(capacity.try_acquire(&generation, || {}).is_none());
    drop(lease);

    let after_rollback = router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "input": {"iterations": 0, "working_set_bytes": 0, "seed": seed + 1}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = after_rollback.status();
    let body = axum::body::to_bytes(after_rollback.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 200, "{}", String::from_utf8_lossy(&body));
    let invoked: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(invoked["output"], seed + 1);
    assert_ne!(invoked["executionId"], execution_id);
    assert_eq!(capacity.active_generation(name), Some(generation));

    let token = u128::from_be_bytes(published.identity.token);
    let receipt_path =
        Path::new(&config.location.receipt_directory).join(format!("{token:032x}.json"));
    let withheld = fixture.join("withheld-delete-receipt.json");
    std::fs::rename(&receipt_path, &withheld).unwrap();
    let partial = delete().await;
    std::fs::rename(&withheld, &receipt_path).unwrap();
    let partial = partial.unwrap();
    assert_eq!(partial.status().as_u16(), 409);
    let body = axum::body::to_bytes(partial.into_body(), 64 * 1024)
        .await
        .unwrap();
    let partial: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(partial["error"], "FUNCTION_REMOVAL_PENDING");
    let [pending]: [crate::catalog::CatalogEntry; 1] =
        catalog.load(LIMITS).unwrap().try_into().unwrap();
    let pending = read_single(
        &pending.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(pending.phase, AttemptPhase::Pending);
    assert_eq!(pending.identity, published.identity);
    let invocation = router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":0}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(invocation.status().as_u16(), 409);

    assert_eq!(delete().await.unwrap().status().as_u16(), 204);
    assert!(catalog.load(LIMITS).unwrap().is_empty());
    assert!(!receipt_path.exists());
    assert!(
        task.observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    std::fs::remove_file(catalog_path).unwrap();
}

/// Drives a real owned registration to the final save with a healthy replica.
pub(crate) async fn verify_registration(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    const CALLBACK_URL: &str = "http://127.0.0.1:12345/v1/internal/executions";
    let config = Arc::new(ContainerdConfig {
        callback_url: Some(CALLBACK_URL.to_owned()),
        ..config.as_ref().clone()
    });

    assert!(matches!(
        recover_ready_endpoint(&config, &Default::default(), LIMITS.max_bytes).await,
        Err(LifecycleError::MissingRecord)
    ));
    let corrupt = [(CONTAINERD_ATTEMPT_RECORD_KEY.to_owned(), "{".to_owned())].into();
    assert!(matches!(
        recover_ready_endpoint(&config, &corrupt, LIMITS.max_bytes).await,
        Err(LifecycleError::Record(RecordError::InvalidJson))
    ));
    let namespace = config.location.namespace.parse().unwrap();
    let (mut client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let receipt_count = std::fs::read_dir(&config.location.receipt_directory)
        .unwrap()
        .count();
    for (name, replicas, fault) in [
        ("registration-cancelled", 1, None),
        ("registration-rejected", 1, Some(FaultPoint::AfterFileSync)),
        ("registration-uncertain", 1, Some(FaultPoint::AfterRename)),
        (
            "registration-batch-rollback",
            2,
            Some(FaultPoint::AfterFileSync),
        ),
    ] {
        let catalog_path = fixture.join(format!("{name}.json"));
        let catalog = Catalog::new(&catalog_path);
        let registry = Arc::new(Mutex::new(Registry::new()));
        let owner = coordinator(
            Some(catalog.clone()),
            registry.clone(),
            Some(config.clone()),
        );
        let pending_save = SavePause::arm(&owner);
        let pending = spec(json!({
            "name": name,
            "image": image,
            "executionMode": "DEPLOYMENT",
            "scalingConfig": {"minReplicas": replicas, "maxReplicas": replicas},
            "env": {"CALLBACK_URL": "http://127.0.0.1:23456"},
            "command": ["/bin/busybox", "sh", "-ec",
                r#"test "$CALLBACK_URL" = "$1"; exec /bin/busybox httpd -f -p 8080 -h /app"#,
                "verify-callback-url", CALLBACK_URL],
        }));
        let register = tokio::spawn({
            let owner = Arc::clone(&owner);
            async move { owner.register(pending).await }
        });
        pending_save.entered().await;
        assert!(catalog.load(LIMITS).unwrap().is_empty());
        assert!(matches!(
            registry.lock().unwrap().dispatch_lookup(name),
            DispatchLookup::Missing
        ));
        let final_save = SavePause::arm(&owner);
        if let Some(point) = fault {
            owner.arm_fault(point);
        } else {
            register.abort();
        }
        drop(pending_save);

        final_save.entered().await;
        assert!(matches!(
            registry.lock().unwrap().dispatch_lookup(name),
            DispatchLookup::Unavailable { .. }
        ));
        let [entry]: [crate::catalog::CatalogEntry; 1] =
            catalog.load(LIMITS).unwrap().try_into().unwrap();
        let pending_record = read(
            &entry.deployment_metadata.deployment_objects,
            LIMITS.max_bytes,
        )
        .unwrap()
        .unwrap();
        assert_eq!(pending_record.intent, AttemptIntent::Cleanup);
        assert_eq!(pending_record.attempts.len(), replicas);
        let pending = &pending_record.attempts[&1];
        assert_eq!(pending.phase, AttemptPhase::Pending);
        let task = Task::new(&namespace, &pending.identity.container_id).unwrap();
        let observed = task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed.status, TaskStatus::Running);
        for attempt in pending_record.attempts.values().skip(1) {
            let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
            assert_eq!(
                task.observe(&client, config.timeout)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                TaskStatus::Running
            );
        }
        assert!(matches!(
            recover_ready_endpoint(
                &config,
                &entry.deployment_metadata.deployment_objects,
                LIMITS.max_bytes
            )
            .await,
            Err(LifecycleError::PendingRecord)
        ));
        drop(final_save);

        let result = register.await;
        owner.join().await.unwrap();
        let visible = registry.lock().unwrap().get(name);
        let entries = catalog.load(LIMITS).unwrap();
        if matches!(fault, Some(FaultPoint::AfterFileSync)) {
            assert!(matches!(result, Ok(Err(MutationError::SaveFailed(_)))));
            assert!(visible.is_none());
            assert!(entries.is_empty());
            assert!(!owner.is_failed());
        } else {
            let [entry]: [crate::catalog::CatalogEntry; 1] = entries.try_into().unwrap();
            let published = read_single(
                &entry.deployment_metadata.deployment_objects,
                LIMITS.max_bytes,
            )
            .unwrap()
            .unwrap();
            assert_eq!(published.phase, AttemptPhase::Published);
            assert_eq!(published.identity, pending.identity);
            assert_eq!(published.location, config.location);
            let endpoint = entry.spec.endpoint_url.as_deref().unwrap();
            assert!(endpoint.starts_with("http://") && endpoint.ends_with(":8080/invoke"));
            let objects = &entry.deployment_metadata.deployment_objects;
            if fault.is_none() && std::env::var("NANOFAAS_NATIVE_RESTART").as_deref() == Ok("1") {
                std::fs::write(fixture.join("restart-request"), b"").unwrap();
                tokio::time::timeout(config.timeout, async {
                    while !fixture.join("daemon-restarted").exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("containerd restarts before catalog recovery");
                (client, _) = connect_version(
                    Path::new(&config.location.socket_path),
                    &namespace,
                    config.timeout,
                )
                .await
                .unwrap();
            }
            assert_eq!(
                recover_ready_endpoint(&config, objects, LIMITS.max_bytes)
                    .await
                    .unwrap()
                    .as_deref(),
                Some(endpoint)
            );
            if fault.is_some() {
                assert!(matches!(result, Ok(Err(MutationError::CommitUncertain(_)))));
                assert!(visible.is_none());
                assert!(owner.is_failed());
            } else {
                assert!(matches!(result, Err(error) if error.is_cancelled()));
                let response = visible.unwrap();
                assert_eq!(
                    response.deployment_backend.as_deref(),
                    Some(CONTAINERD_BACKEND_ID)
                );
                assert_eq!(response.endpoint_url.as_deref(), Some(endpoint));
                assert!(
                    !response
                        .deployment_objects
                        .contains_key(CONTAINERD_ATTEMPT_RECORD_KEY)
                );
                assert!(!owner.is_failed());
            }
            assert_eq!(
                task.observe(&client, config.timeout).await.unwrap(),
                Some(observed)
            );
            cleanup_catalog_attempt(&config, objects, LIMITS.max_bytes)
                .await
                .unwrap();
            assert_eq!(
                recover_ready_endpoint(&config, objects, LIMITS.max_bytes)
                    .await
                    .unwrap(),
                None
            );
        }
        for attempt in pending_record.attempts.values() {
            let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
            assert!(
                task.observe(&client, config.timeout)
                    .await
                    .unwrap()
                    .is_none(),
                "all owned tasks must be removed after the failure or test cleanup"
            );
        }
        assert_eq!(
            std::fs::read_dir(&config.location.receipt_directory)
                .unwrap()
                .count(),
            receipt_count
        );
        std::fs::remove_file(&catalog_path).unwrap();
    }
}

fn deployment_entry(name: &str, objects: BTreeMap<String, String>) -> CatalogEntry {
    let spec: FunctionSpec = serde_json::from_value(json!({
        "name": name,
        "image": "example:latest",
        "executionMode": "DEPLOYMENT",
        "scalingConfig": {"minReplicas": 1}
    }))
    .expect("valid function spec");
    let metadata = DeploymentMetadata::new(
        Some(ExecutionMode::Deployment),
        Some(ExecutionMode::Deployment),
        Some(CONTAINERD_BACKEND_ID.to_owned()),
        None,
        None,
        Some(objects),
        Some(1),
    )
    .expect("valid deployment metadata");
    CatalogEntry::new(spec, Some(metadata))
}

/// Restart the control plane against a published attempt. Startup must adopt
/// the existing task, keep its durable identity and resume dispatch without
/// replacing the PID or incarnation.
pub(crate) async fn verify_published_startup(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let catalog_path = fixture.join("startup-published.json");
    let name = "startup-published";
    let settings = || Config {
        experimental_in_memory: false,
        catalog_path: catalog_path.clone(),
        ..Config::default()
    };

    let state = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    let router = crate::api::router(state.clone());
    let registration = serde_json::to_vec(&json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": 30_000,
        "concurrency": 1,
    }))
    .unwrap();
    let response = router
        .clone()
        .oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(registration))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 201, "{}", String::from_utf8_lossy(&body));
    let registered: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let endpoint = registered["endpointUrl"].as_str().unwrap().to_owned();

    let catalog = Catalog::new(catalog_path.clone());
    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let published = read_single(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(published.phase, AttemptPhase::Published);
    let identity = published.identity.clone();
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let metadata = ContainerRecord::new(
        &namespace,
        &identity.container_id,
        &identity.snapshot_key,
        identity.token,
    )
    .unwrap();
    let cgroup_path = |container: nanofaas_containerd_transport_probe::Container| {
        let spec = container
            .spec
            .expect("the daemon stores the OCI specification");
        serde_json::from_slice::<serde_json::Value>(&spec.value).unwrap()["linux"]["cgroupsPath"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let cgroup_before = cgroup_path(
        metadata
            .observe_owned(&client, config.timeout)
            .await
            .unwrap()
            .unwrap(),
    );
    let parent = config
        .cgroups_path
        .as_deref()
        .expect("the native fixture supplies a delegated cgroupfs parent");
    assert_eq!(
        cgroup_before,
        format!("{}/{}", parent.trim_end_matches('/'), identity.container_id)
    );
    let task = Task::new(&namespace, &identity.container_id).unwrap();
    let before = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before.status, TaskStatus::Running);

    // Reopen a catalog written in the original single-attempt format.
    drop(router);
    drop(state);
    let mut legacy = entry;
    legacy.deployment_metadata.deployment_objects.insert(
        CONTAINERD_ATTEMPT_RECORD_KEY.to_owned(),
        json!({
            "version": 1,
            "phase": published.phase,
            "location": published.location,
            "identity": &identity,
        })
        .to_string(),
    );
    // Put both a pending attempt and an untracked lookalike on the same
    // daemon. They use the same image and have passed the same readiness probe.
    let pending = prepare(&config, image).await.unwrap();
    let untracked = prepare(&config, image).await.unwrap();
    let mut pending_objects = BTreeMap::new();
    pending
        .store_attempt(&mut pending_objects, LIMITS.max_bytes)
        .unwrap();
    let pending_entry = deployment_entry("startup-mixed-pending", pending_objects);
    catalog.save(&[legacy, pending_entry], LIMITS).unwrap();
    let launch_spec = spec(json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT"
    }))
    .to_function_spec();
    let pending_endpoint = pending.launch_ready(&config, &launch_spec).await.unwrap();
    let untracked_endpoint = untracked.launch_ready(&config, &launch_spec).await.unwrap();
    assert_ne!(pending_endpoint, endpoint);
    assert_ne!(untracked_endpoint, endpoint);
    assert_ne!(untracked_endpoint, pending_endpoint);
    let pending_id = &pending.record().identity;
    let pending_task = Task::new(&namespace, &pending_id.container_id).unwrap();
    let untracked_id = &untracked.record().identity;
    let untracked_task = Task::new(&namespace, &untracked_id.container_id).unwrap();
    let untracked_metadata = ContainerRecord::new(
        &namespace,
        &untracked_id.container_id,
        &untracked_id.snapshot_key,
        untracked_id.token,
    )
    .unwrap();
    let untracked_before = untracked_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(untracked_before.status, TaskStatus::Running);
    assert!(
        untracked_metadata
            .observe_owned(&client, config.timeout)
            .await
            .unwrap()
            .is_some()
    );

    let restarted = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    let recovered = restarted
        .get_function(name)
        .expect("the published attempt is recovered");
    assert_eq!(recovered.endpoint_url.as_deref(), Some(endpoint.as_str()));
    let admission = restarted
        .invocation()
        .containerd_admission
        .as_ref()
        .unwrap();
    assert_eq!(
        admission.tracked_attempts(name),
        [identity.container_id.clone()]
    );
    assert_eq!(
        admission
            .endpoint_for(name, &identity.container_id)
            .as_deref(),
        Some(endpoint.as_str()),
        "the published URL must point to the recovered replica"
    );
    assert!(matches!(
        restarted.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));

    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let record = read_single(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.phase, AttemptPhase::Published);
    assert_eq!(
        record.identity, identity,
        "startup must preserve the durable attempt identity"
    );
    let after = task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after, before, "startup must adopt the same task and PID");
    let cgroup_after = cgroup_path(
        metadata
            .observe_owned(&client, config.timeout)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        cgroup_after, cgroup_before,
        "recovery must preserve the live OCI cgroup path"
    );
    assert!(matches!(
        restarted.dispatch_lookup("startup-mixed-pending"),
        DispatchLookup::Missing
    ));
    assert!(
        pending_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        untracked_task
            .observe(&client, config.timeout)
            .await
            .unwrap(),
        Some(untracked_before)
    );
    assert!(
        untracked_metadata
            .observe_owned(&client, config.timeout)
            .await
            .unwrap()
            .is_some()
    );

    let router = crate::api::router(restarted.clone());
    let response = router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"input":{"iterations":0,"working_set_bytes":0,"seed":37}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 200, "{}", String::from_utf8_lossy(&body));
    let invoked: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(invoked["status"], "success");
    assert_eq!(invoked["output"], 37);

    let execution_id = invoked["executionId"].as_str().unwrap();
    let base = endpoint.strip_suffix("/invoke").unwrap();
    let receipt = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout)
        .build()
        .unwrap()
        .get(format!("{base}/runtime/executions/{execution_id}"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let receipt: serde_json::Value = serde_json::from_slice(&receipt).unwrap();
    assert_eq!(receipt["executionId"], execution_id);
    assert_eq!(receipt["dispatchAttempt"], "1");
    assert_eq!(receipt["state"], "RELEASED");

    // DELETE must fence an unsent lease before waiting for it to be dropped.
    let mut lease = admission.acquire(name, "unsent-before-delete", 1).unwrap();
    let deleting = tokio::spawn(
        router.oneshot(
            Request::delete(format!("/v1/functions/{name}"))
                .body(Body::empty())
                .unwrap(),
        ),
    );
    tokio::time::timeout(config.timeout, async {
        while !admission.tracked_attempts(name).is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("DELETE must remove the recovered membership before draining");
    assert!(!deleting.is_finished(), "DELETE must wait for the lease");
    assert!(
        !lease.mark_dispatched(),
        "the retired lease cannot send HTTP"
    );
    drop(lease);
    let deleted = tokio::time::timeout(config.timeout, deleting)
        .await
        .expect("DELETE must finish after releasing the lease")
        .unwrap()
        .unwrap();
    assert_eq!(deleted.status(), 204);
    assert!(
        task.observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    cleanup(&config, untracked.record()).await.unwrap();
    restarted.begin_shutdown();
    restarted.join_catalog_mutations().await.unwrap();
    restarted.join_shutdown().await.unwrap();
    std::fs::remove_file(catalog_path).unwrap();
}

/// Startup replaces a published replica that is stopped or absent, publishes
/// the same identity when a persisted REPLACING attempt is already ready, and
/// never reuses the token of a cleaned attempt. Each post-recovery state is
/// exercised through the public invocation API.
pub(crate) async fn verify_replacement_startup(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let catalog_path = fixture.join("startup-replacement.json");
    let name = "startup-replacement";
    let catalog = Catalog::new(catalog_path.clone());
    let settings = || Config {
        experimental_in_memory: false,
        catalog_path: catalog_path.clone(),
        ..Config::default()
    };
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let invoke = |state: &crate::AppState| {
        let router = crate::api::router(state.clone());
        let name = name.to_owned();
        async move {
            let response = router
                .oneshot(
                    Request::post(format!("/v1/functions/{name}:invoke"))
                        .header("content-type", "application/json")
                        .body(Body::from(
                            r#"{"input":{"iterations":0,"working_set_bytes":0,"seed":41}}"#,
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .unwrap();
            assert_eq!(status.as_u16(), 200, "{}", String::from_utf8_lossy(&body));
            let invoked: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(invoked["status"], "success");
            assert_eq!(invoked["output"], 41);
        }
    };

    let state = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    let router = crate::api::router(state.clone());
    let registration = serde_json::to_vec(&json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": 30_000,
        "concurrency": 1,
    }))
    .unwrap();
    let response = router
        .oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(registration))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 201, "{}", String::from_utf8_lossy(&body));

    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let published = read_single(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(published.phase, AttemptPhase::Published);
    let old_identity = published.identity.clone();
    let old_task = Task::new(&namespace, &old_identity.container_id).unwrap();
    let old_pid = old_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap()
        .pid;
    old_task
        .stop_owned(&client, config.timeout, config.stop_timeout)
        .await
        .unwrap();
    assert_eq!(
        old_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .status,
        TaskStatus::Stopped
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();

    // A stopped published replica is cleaned by its exact old identity and
    // replaced with a fresh token before admission reopens.
    let replaced = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        replaced.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let replacement = read_single(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(replacement.phase, AttemptPhase::Published);
    assert_ne!(replacement.identity.container_id, old_identity.container_id);
    assert_ne!(replacement.identity.token, old_identity.token);
    assert!(
        old_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none(),
        "startup cleanup must remove the stopped old task"
    );
    let replacement_task = Task::new(&namespace, &replacement.identity.container_id).unwrap();
    let replacement_pid = replacement_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap()
        .pid;
    assert_ne!(replacement_pid, old_pid);
    invoke(&replaced).await;

    // A persisted REPLACING record whose exact task is already running and
    // ready is promoted without relaunching or changing its identity.
    let mut replacing_entry = entry.clone();
    let mut replacing = replacement.clone();
    replacing.phase = AttemptPhase::Replacing;
    store_single(
        &mut replacing_entry.deployment_metadata.deployment_objects,
        AttemptIntent::Desired,
        &replacing,
        LIMITS.max_bytes,
    )
    .unwrap();
    replaced.begin_shutdown();
    replaced.join_catalog_mutations().await.unwrap();
    replaced.join_shutdown().await.unwrap();
    catalog
        .save(std::slice::from_ref(&replacing_entry), LIMITS)
        .unwrap();

    // Missing CNI evidence is an observation error, even with a running task.
    let token = u128::from_be_bytes(replacement.identity.token);
    let receipt_path =
        Path::new(&config.location.receipt_directory).join(format!("{token:032x}.json"));
    let withheld = fixture.join("withheld-replacement-receipt.json");
    std::fs::rename(&receipt_path, &withheld).unwrap();
    let unverified =
        crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config)).await;
    std::fs::rename(&withheld, &receipt_path).unwrap();
    let unverified = unverified.unwrap();
    assert!(matches!(
        unverified.dispatch_lookup(name),
        DispatchLookup::Unavailable { .. }
    ));
    assert_eq!(catalog.load(LIMITS).unwrap(), [replacing_entry]);
    unverified.begin_shutdown();
    unverified.join_catalog_mutations().await.unwrap();
    unverified.join_shutdown().await.unwrap();

    let resumed = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let resumed_record = read_single(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(resumed_record.phase, AttemptPhase::Published);
    assert_eq!(
        resumed_record.identity, replacement.identity,
        "a ready REPLACING attempt must be published with the same identity"
    );
    assert_eq!(
        replacement_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .pid,
        replacement_pid,
        "resume must not relaunch the running attempt"
    );
    invoke(&resumed).await;

    resumed.begin_shutdown();
    resumed.join_catalog_mutations().await.unwrap();
    resumed.join_shutdown().await.unwrap();

    // Lose the task after a durable replacement intent. The previous network
    // and snapshot can still be present even though no task is observable.
    let mut entry = entry;
    store_single(
        &mut entry.deployment_metadata.deployment_objects,
        AttemptIntent::Desired,
        &replacing,
        LIMITS.max_bytes,
    )
    .unwrap();
    catalog.save(&[entry], LIMITS).unwrap();
    replacement_task
        .stop_owned(&client, config.timeout, config.stop_timeout)
        .await
        .unwrap();
    replacement_task
        .delete_exited(&client, config.timeout)
        .await
        .unwrap();
    assert!(
        replacement_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        receipt_path.is_file(),
        "fixture must retain the old CNI attachment"
    );

    let absent = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        absent.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let recovered = read_single(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(recovered.phase, AttemptPhase::Published);
    assert_ne!(
        recovered.identity.container_id,
        replacement.identity.container_id
    );
    assert_ne!(recovered.identity.token, replacement.identity.token);
    assert!(!receipt_path.exists());
    let recovered_task = Task::new(&namespace, &recovered.identity.container_id).unwrap();
    assert_eq!(
        recovered_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .status,
        TaskStatus::Running
    );
    invoke(&absent).await;

    cleanup_catalog_attempt(
        &config,
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .await
    .unwrap();
    absent.begin_shutdown();
    absent.join_catalog_mutations().await.unwrap();
    absent.join_shutdown().await.unwrap();
    std::fs::remove_file(catalog_path).unwrap();
}

/// Restore a v2 desired deployment with two live indexed tasks. Startup must
/// preserve both exact identities, install derived ordinary membership and
/// route API invocations across both real replicas.
pub(crate) async fn verify_multi_replica_startup(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let catalog_path = fixture.join("startup-multi.json");
    let name = "startup-multi";
    let catalog = Catalog::new(catalog_path.clone());
    let settings = || Config {
        experimental_in_memory: false,
        catalog_path: catalog_path.clone(),
        ..Config::default()
    };
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let resolved = spec(json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": 30_000,
        "concurrency": 1,
    }));
    let function_spec = resolved.to_function_spec();

    let prepared1 = prepare(&config, image).await.unwrap();
    let endpoint1 = prepared1
        .launch_ready(&config, &function_spec)
        .await
        .unwrap();
    let prepared2 = prepare(&config, image).await.unwrap();
    let endpoint2 = prepared2
        .launch_ready(&config, &function_spec)
        .await
        .unwrap();
    let mut record1 = prepared1.record().clone();
    record1.phase = AttemptPhase::Published;
    let mut record2 = prepared2.record().clone();
    record2.phase = AttemptPhase::Published;
    assert_ne!(record1.identity.token, record2.identity.token);
    let mut objects = BTreeMap::new();
    store(
        &mut objects,
        &AttemptsRecord::new(
            AttemptIntent::Desired,
            BTreeMap::from([(1, record1.clone()), (2, record2.clone())]),
        ),
        LIMITS.max_bytes,
    )
    .unwrap();
    let metadata = DeploymentMetadata::new(
        Some(ExecutionMode::Deployment),
        Some(ExecutionMode::Deployment),
        Some(CONTAINERD_BACKEND_ID.to_owned()),
        None,
        Some(endpoint1.clone()),
        Some(objects),
        Some(2),
    )
    .unwrap();
    let mut entry = CatalogEntry::new(function_spec, Some(metadata));
    entry.spec.endpoint_url = Some(endpoint1.clone());
    catalog.save(&[entry], LIMITS).unwrap();

    let task1 = Task::new(&namespace, &record1.identity.container_id).unwrap();
    let task2 = Task::new(&namespace, &record2.identity.container_id).unwrap();
    let before1 = task1
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    let before2 = task2
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before1.status, TaskStatus::Running);
    assert_eq!(before2.status, TaskStatus::Running);

    let state = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        state.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    let loaded = catalog.load(LIMITS).unwrap();
    let [entry]: [CatalogEntry; 1] = loaded.try_into().unwrap();
    let restored = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(restored.attempts.get(&1), Some(&record1));
    assert_eq!(restored.attempts.get(&2), Some(&record2));

    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout)
        .build()
        .unwrap();
    let assert_routes = async |state: &crate::AppState, seeds: [i32; 2]| {
        let router = crate::api::router(state.clone());
        let mut served = BTreeSet::new();
        for seed in seeds {
            let response = router
            .clone()
            .oneshot(
                Request::post(format!("/v1/functions/{name}:invoke"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"input": {"iterations": 0, "working_set_bytes": 0, "seed": seed}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .unwrap();
            assert_eq!(status.as_u16(), 200, "{}", String::from_utf8_lossy(&body));
            let invoked: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(invoked["status"], "success");
            assert_eq!(invoked["output"], seed);
            let execution_id = invoked["executionId"].as_str().unwrap();
            let mut found = None;
            for (index, endpoint) in [(1, &endpoint1), (2, &endpoint2)] {
                let base = endpoint.strip_suffix("/invoke").unwrap();
                let receipt = http
                    .get(format!("{base}/runtime/executions/{execution_id}"))
                    .send()
                    .await
                    .unwrap();
                if receipt.status().is_success() {
                    let receipt: serde_json::Value =
                        serde_json::from_slice(&receipt.bytes().await.unwrap()).unwrap();
                    assert_eq!(receipt["executionId"], execution_id);
                    assert_eq!(receipt["dispatchAttempt"], "1");
                    assert_eq!(receipt["state"], "RELEASED");
                    assert!(
                        found.replace(index).is_none(),
                        "one execution reached both replicas"
                    );
                } else {
                    assert_eq!(receipt.status().as_u16(), 404);
                }
            }
            served.insert(found.expect("one replica owns the execution receipt"));
        }
        assert_eq!(
            served,
            BTreeSet::from([1, 2]),
            "both distinct task identities must receive an API invocation"
        );
    };
    assert_routes(&state, [51, 52]).await;

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();

    let restarted = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        restarted.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    let loaded = catalog.load(LIMITS).unwrap();
    let [entry]: [CatalogEntry; 1] = loaded.try_into().unwrap();
    let recovered = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        recovered.attempts.get(&1).map(|record| &record.identity),
        Some(&record1.identity)
    );
    assert_eq!(
        recovered.attempts.get(&2).map(|record| &record.identity),
        Some(&record2.identity)
    );
    assert_eq!(
        task1
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap(),
        before1,
        "restart must preserve the first replica PID and token"
    );
    assert_eq!(
        task2
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap(),
        before2,
        "restart must preserve the second replica PID and token"
    );

    assert_routes(&restarted, [53, 54]).await;
    restarted.begin_shutdown();
    restarted.join_catalog_mutations().await.unwrap();
    restarted.join_shutdown().await.unwrap();
    cleanup(&config, &record1).await.unwrap();
    cleanup(&config, &record2).await.unwrap();

    // A desired empty deployment still exists, but has no admission endpoint.
    let mut empty = entry;
    empty.deployment_metadata.desired_replicas = Some(0);
    store(
        &mut empty.deployment_metadata.deployment_objects,
        &AttemptsRecord::new(AttemptIntent::Desired, BTreeMap::new()),
        LIMITS.max_bytes,
    )
    .unwrap();
    catalog.save(&[empty], LIMITS).unwrap();
    let zero = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        zero.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    assert!(zero.get_function(name).unwrap().endpoint_url.is_none());
    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(0));
    assert!(entry.spec.endpoint_url.is_none());
    assert!(entry.deployment_metadata.effective_endpoint_url.is_none());
    let response = crate::api::router(zero.clone())
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":0}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    let invocation: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(invocation["error"]["code"], "RUNTIME_HANDLER_SATURATED");
    assert_eq!(invocation["statusCode"], 503);
    let removal = crate::api::router(zero.clone())
        .oneshot(
            Request::delete(format!("/v1/functions/{name}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(removal.status().as_u16(), 204);
    assert!(catalog.load(LIMITS).unwrap().is_empty());
    assert!(zero.get_function(name).is_none());
    zero.begin_shutdown();
    zero.join_catalog_mutations().await.unwrap();
    zero.join_shutdown().await.unwrap();
    std::fs::remove_file(catalog_path).unwrap();
}

/// Startup reconciles a sparse v2 desired catalog. A ready higher index is
/// kept, the missing in-range index is filled, and repeat startup replaces
/// neither. A proven absent in-range attempt is cleaned and replaced at its
/// exact index while the other replica keeps its token and PID.
pub(crate) async fn verify_sparse_multi_startup(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let catalog_path = fixture.join("startup-sparse-multi.json");
    let name = "startup-sparse-multi";
    let catalog = Catalog::new(catalog_path.clone());
    let settings = || Config {
        experimental_in_memory: false,
        catalog_path: catalog_path.clone(),
        ..Config::default()
    };
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let resolved = spec(json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": 30_000,
        "concurrency": 1,
    }));
    let function_spec = resolved.to_function_spec();

    // Seed only replica index 2. Index 1 is missing, so the durable desired
    // count and the attempt map disagree until startup repairs the gap.
    let prepared = prepare(&config, image).await.unwrap();
    let seeded_endpoint = prepared
        .launch_ready(&config, &function_spec)
        .await
        .unwrap();
    let mut seeded = prepared.record().clone();
    seeded.phase = AttemptPhase::Published;
    let mut objects = BTreeMap::new();
    store(
        &mut objects,
        &AttemptsRecord::new(
            AttemptIntent::Desired,
            BTreeMap::from([(2, seeded.clone())]),
        ),
        LIMITS.max_bytes,
    )
    .unwrap();
    let metadata = DeploymentMetadata::new(
        Some(ExecutionMode::Deployment),
        Some(ExecutionMode::Deployment),
        Some(CONTAINERD_BACKEND_ID.to_owned()),
        None,
        Some(seeded_endpoint.clone()),
        Some(objects),
        Some(2),
    )
    .unwrap();
    let mut entry = CatalogEntry::new(function_spec, Some(metadata));
    entry.spec.endpoint_url = Some(seeded_endpoint.clone());
    catalog.save(&[entry], LIMITS).unwrap();

    let seeded_task = Task::new(&namespace, &seeded.identity.container_id).unwrap();
    let seeded_before = seeded_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seeded_before.status, TaskStatus::Running);

    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout)
        .build()
        .unwrap();
    let assert_routes = async |state: &crate::AppState, seeds: [i32; 2]| {
        let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
        let members = recover_desired_membership(
            &config,
            &entry.deployment_metadata.deployment_objects,
            2,
            LIMITS.max_bytes,
        )
        .await
        .unwrap();
        assert_eq!(members.len(), 2);
        let endpoints: Vec<String> = members
            .iter()
            .map(|member| member.endpoint.clone())
            .collect();
        assert_eq!(
            entry.spec.endpoint_url.as_deref(),
            Some(endpoints[0].as_str()),
            "the first fixed index owns the published endpoint"
        );
        assert_ne!(endpoints[0], endpoints[1]);
        let router = crate::api::router(state.clone());
        let mut served = BTreeSet::new();
        for seed in seeds {
            let response = router
                .clone()
                .oneshot(
                    Request::post(format!("/v1/functions/{name}:invoke"))
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({"input": {"iterations": 0, "working_set_bytes": 0, "seed": seed}})
                                .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .unwrap();
            assert_eq!(status.as_u16(), 200, "{}", String::from_utf8_lossy(&body));
            let invoked: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(invoked["status"], "success");
            assert_eq!(invoked["output"], seed);
            let execution_id = invoked["executionId"].as_str().unwrap();
            let mut found = None;
            for (index, endpoint) in endpoints.iter().enumerate() {
                let base = endpoint.strip_suffix("/invoke").unwrap();
                let receipt = http
                    .get(format!("{base}/runtime/executions/{execution_id}"))
                    .send()
                    .await
                    .unwrap();
                if receipt.status().is_success() {
                    let receipt: serde_json::Value =
                        serde_json::from_slice(&receipt.bytes().await.unwrap()).unwrap();
                    assert_eq!(receipt["executionId"], execution_id);
                    assert_eq!(receipt["dispatchAttempt"], "1");
                    assert_eq!(receipt["state"], "RELEASED");
                    assert!(
                        found.replace(index).is_none(),
                        "one execution reached both replicas"
                    );
                } else {
                    assert_eq!(receipt.status().as_u16(), 404);
                }
            }
            served.insert(found.expect("one verified replica owns the execution receipt"));
        }
        assert_eq!(
            served,
            BTreeSet::from([0, 1]),
            "repeat invocations must use both fixed slots"
        );
    };

    let state = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        state.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let repaired = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(repaired.intent, AttemptIntent::Desired);
    assert_eq!(repaired.attempts.len(), 2);
    let filled = repaired.attempts.get(&1).expect("the gap is filled");
    let kept = repaired
        .attempts
        .get(&2)
        .expect("the higher ready index is kept");
    assert_eq!(kept.identity, seeded.identity);
    assert_eq!(kept.phase, AttemptPhase::Published);
    assert_eq!(filled.phase, AttemptPhase::Published);
    assert_ne!(filled.identity.token, seeded.identity.token);
    let filled_task = Task::new(&namespace, &filled.identity.container_id).unwrap();
    let filled_before = filled_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(filled_before.status, TaskStatus::Running);
    assert_eq!(
        seeded_task.observe(&client, config.timeout).await.unwrap(),
        Some(seeded_before),
        "startup must preserve the ready higher index token and PID"
    );
    assert_routes(&state, [71, 72]).await;

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();

    // Repeat startup: both exact attempts are ready and must not be replaced.
    let restarted = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        restarted.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let unchanged = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        unchanged.attempts.get(&1).unwrap().identity,
        filled.identity
    );
    assert_eq!(
        unchanged.attempts.get(&2).unwrap().identity,
        seeded.identity
    );
    assert_eq!(
        filled_task.observe(&client, config.timeout).await.unwrap(),
        Some(filled_before),
        "repeat startup must preserve the filled slot"
    );
    assert_eq!(
        seeded_task.observe(&client, config.timeout).await.unwrap(),
        Some(seeded_before),
        "repeat startup must preserve the higher slot"
    );
    assert_routes(&restarted, [73, 74]).await;

    restarted.begin_shutdown();
    restarted.join_catalog_mutations().await.unwrap();
    restarted.join_shutdown().await.unwrap();

    // One proven absent in-range attempt: the stopped index-2 task is cleaned
    // and replaced at its exact index; index 1 keeps its token and PID.
    seeded_task
        .stop_owned(&client, config.timeout, config.stop_timeout)
        .await
        .unwrap();
    seeded_task
        .delete_exited(&client, config.timeout)
        .await
        .unwrap();
    assert!(
        seeded_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    let absent = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        absent.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    let [entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let replaced = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(replaced.attempts.get(&1).unwrap().identity, filled.identity);
    let replacement = replaced.attempts.get(&2).expect("index 2 is replaced");
    assert_eq!(replacement.phase, AttemptPhase::Published);
    assert_ne!(
        replacement.identity.container_id,
        seeded.identity.container_id
    );
    assert_ne!(replacement.identity.token, seeded.identity.token);
    assert_eq!(
        filled_task.observe(&client, config.timeout).await.unwrap(),
        Some(filled_before),
        "replacing the absent slot must not disturb the ready slot"
    );
    let replacement_task = Task::new(&namespace, &replacement.identity.container_id).unwrap();
    assert_eq!(
        replacement_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .status,
        TaskStatus::Running
    );
    assert_routes(&absent, [75, 76]).await;

    cleanup(&config, &replaced.attempts[&1]).await.unwrap();
    cleanup(&config, &replaced.attempts[&2]).await.unwrap();
    absent.begin_shutdown();
    absent.join_catalog_mutations().await.unwrap();
    absent.join_shutdown().await.unwrap();
    std::fs::remove_file(catalog_path).unwrap();
}

/// Ordinary DELETE of a two-replica desired deployment. A precommit catalog
/// fault preserves both tasks. Withholding one real CNI receipt leaves a
/// retryable partial cleanup: the other replica is removed, the function stays
/// fenced and a later DELETE completes once the receipt is restored.
pub(crate) async fn verify_multi_replica_delete(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    for fault in [FaultPoint::AfterFileSync, FaultPoint::AfterRename] {
        verify_multi_replica_delete_with_fault(fixture, config.clone(), image, fault).await;
    }
}

async fn verify_multi_replica_delete_with_fault(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
    fault: FaultPoint,
) {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let catalog_path = fixture.join("delete-multi.json");
    let name = "delete-multi";
    let catalog = Catalog::new(catalog_path.clone());
    let settings = || Config {
        experimental_in_memory: false,
        catalog_path: catalog_path.clone(),
        ..Config::default()
    };
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let resolved = spec(json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": 30_000,
        "concurrency": 1,
    }));
    let function_spec = resolved.to_function_spec();
    let mut records = BTreeMap::new();
    let mut primary_endpoint = None;
    for index in 1..=3 {
        let prepared = prepare(&config, image).await.unwrap();
        let endpoint = prepared
            .launch_ready(&config, &function_spec)
            .await
            .unwrap();
        primary_endpoint.get_or_insert(endpoint);
        let mut record = prepared.record().clone();
        record.phase = AttemptPhase::Published;
        records.insert(index, record);
    }
    let mut objects = BTreeMap::new();
    store(
        &mut objects,
        &AttemptsRecord::new(AttemptIntent::Desired, records.clone()),
        LIMITS.max_bytes,
    )
    .unwrap();
    let metadata = DeploymentMetadata::new(
        Some(ExecutionMode::Deployment),
        Some(ExecutionMode::Deployment),
        Some(CONTAINERD_BACKEND_ID.to_owned()),
        None,
        primary_endpoint.clone(),
        Some(objects),
        Some(3),
    )
    .unwrap();
    let mut entry = CatalogEntry::new(function_spec, Some(metadata));
    entry.spec.endpoint_url = primary_endpoint;
    let unrelated = deployment_entry(
        "other-invalid",
        BTreeMap::from([(CONTAINERD_ATTEMPT_RECORD_KEY.to_owned(), "{".to_owned())]),
    );
    catalog.save(&[entry, unrelated.clone()], LIMITS).unwrap();
    let load_target = || {
        catalog
            .load(LIMITS)
            .unwrap()
            .into_iter()
            .find(|entry| entry.spec.name.as_deref() == Some(name))
            .unwrap()
    };

    let tasks: Vec<_> = records
        .values()
        .map(|record| Task::new(&namespace, &record.identity.container_id).unwrap())
        .collect();
    let receipt_path = |index: u32| {
        let token = u128::from_be_bytes(records[&index].identity.token);
        Path::new(&config.location.receipt_directory).join(format!("{token:032x}.json"))
    };
    for task in &tasks {
        assert_eq!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskStatus::Running
        );
    }

    let state = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    let router = crate::api::router(state.clone());
    let delete = || {
        router.clone().oneshot(
            Request::delete(format!("/v1/functions/{name}"))
                .body(Body::empty())
                .unwrap(),
        )
    };

    assert!(matches!(
        state.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));
    assert_eq!(
        state
            .invocation()
            .containerd_admission
            .as_ref()
            .unwrap()
            .tracked_attempts(name)
            .len(),
        3
    );

    state.arm_catalog_fault(fault);
    let write_failed = delete().await.unwrap();
    assert_eq!(write_failed.status().as_u16(), 503);
    let body = axum::body::to_bytes(write_failed.into_body(), 64 * 1024)
        .await
        .unwrap();
    let failure: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(
        failure["message"]
            .as_str()
            .unwrap()
            .contains("injected catalog fault")
    );
    for task in &tasks {
        assert_eq!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskStatus::Running
        );
    }
    let entry = load_target();
    let before = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    if fault == FaultPoint::AfterRename {
        assert!(failure["message"].as_str().unwrap().contains("uncertain"));
        assert_eq!(before.intent, AttemptIntent::Cleanup);
        for (index, record) in &records {
            assert_eq!(before.attempts[index].identity, record.identity);
        }
        drop(router);
        state.begin_shutdown();
        state.join_catalog_mutations().await.unwrap();
        state.join_shutdown().await.unwrap();
        let restarted = crate::AppState::new_with_containerd_provider(settings(), config.clone())
            .await
            .unwrap();
        assert!(restarted.get_function(name).is_none());
        assert_eq!(catalog.load(LIMITS).unwrap(), [unrelated]);
        for (index, task) in (1..=3).zip(&tasks) {
            assert!(
                task.observe(&client, config.timeout)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(!receipt_path(index).exists());
        }
        restarted.begin_shutdown();
        restarted.join_catalog_mutations().await.unwrap();
        restarted.join_shutdown().await.unwrap();
        std::fs::remove_file(catalog_path).unwrap();
        return;
    }
    assert_eq!(before.intent, AttemptIntent::Desired);
    assert_eq!(before.attempts, records);

    let withheld = [
        (1, fixture.join("withheld-delete-multi-1.json")),
        (3, fixture.join("withheld-delete-multi-3.json")),
    ];
    for (index, backup) in &withheld {
        std::fs::rename(receipt_path(*index), backup).unwrap();
    }
    let partial = delete().await.unwrap();
    assert_eq!(partial.status().as_u16(), 409);
    let body = axum::body::to_bytes(partial.into_body(), 64 * 1024)
        .await
        .unwrap();
    let partial: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(partial["error"], "FUNCTION_REMOVAL_PENDING");

    for (index, task) in (1..=3).zip(&tasks) {
        assert!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .is_none(),
            "cleanup must attempt to stop every task, including index {index}"
        );
        let identity = &records[&index].identity;
        let metadata = ContainerRecord::new(
            &namespace,
            &identity.container_id,
            &identity.snapshot_key,
            identity.token,
        )
        .unwrap();
        assert_eq!(
            metadata
                .observe_owned(&client, config.timeout)
                .await
                .unwrap()
                .is_some(),
            index != 2,
            "only the middle replica has been fully removed"
        );
    }
    assert!(!receipt_path(2).exists());
    assert!(withheld.iter().all(|(_, backup)| backup.exists()));
    let DispatchLookup::RemovalPending {
        remaining_resources,
        ..
    } = state.dispatch_lookup(name)
    else {
        panic!("the function must remain fenced after partial cleanup");
    };
    let expected_remaining: BTreeSet<_> = [1, 3]
        .map(|index| records[&index].identity.container_id.clone())
        .into();
    assert_eq!(remaining_resources.len(), 2);
    assert_eq!(
        remaining_resources.into_iter().collect::<BTreeSet<_>>(),
        expected_remaining
    );
    for id in &expected_remaining {
        assert!(partial["message"].as_str().unwrap().contains(id));
    }
    let rejected = router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":0}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rejected.status().as_u16(), 409);
    let scale = router
        .clone()
        .oneshot(
            Request::put(format!("/v1/functions/{name}/replicas"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"replicas":4}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(scale.status().as_u16(), 409);
    let scale: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(scale.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(scale["error"], "FUNCTION_REMOVAL_PENDING");
    let entry = load_target();
    let pending = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(pending.intent, AttemptIntent::Cleanup);
    assert_eq!(pending.attempts.len(), records.len());
    for (index, record) in &records {
        assert_eq!(pending.attempts[index].identity, record.identity);
    }
    assert!(
        pending
            .attempts
            .values()
            .all(|attempt| attempt.phase == AttemptPhase::Pending)
    );

    drop(router);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    let restarted = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();
    assert!(matches!(
        restarted.dispatch_lookup(name),
        DispatchLookup::RemovalPending { .. }
    ));
    assert_eq!(
        load_target(),
        entry,
        "startup keeps the exact intent after partial cleanup"
    );

    for (index, backup) in &withheld {
        std::fs::rename(backup, receipt_path(*index)).unwrap();
    }
    let retried = crate::api::router(restarted.clone())
        .oneshot(
            Request::delete(format!("/v1/functions/{name}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retried.status().as_u16(), 204);
    assert_eq!(catalog.load(LIMITS).unwrap(), [unrelated]);
    assert!(restarted.get_function(name).is_none());
    for (index, task) in (1..=3).zip(&tasks) {
        assert!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!receipt_path(index).exists());
    }

    restarted.begin_shutdown();
    restarted.join_catalog_mutations().await.unwrap();
    restarted.join_shutdown().await.unwrap();
    std::fs::remove_file(catalog_path).unwrap();
}

/// Fail Task/Start and the bridge DEL in one registration, then recover the
/// same attempt from the saved Cleanup intent.
pub(crate) async fn verify_failed_start_cleanup(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    use std::{fs, os::unix::fs::PermissionsExt, process::Command};

    use axum::{body::Body, http::Request};
    use nanofaas_containerd_transport_probe::first_task_address;
    use tower::ServiceExt;

    use crate::containerd_cni_attachment::{CniAttachmentError, CniAttachmentStore};

    let faults = fixture.join("failed-start-fixture");
    fs::create_dir(&faults).unwrap();
    let mut config = (*config).clone();
    for plugin in fs::read_dir(&config.plugin_directory).unwrap() {
        let plugin = plugin.unwrap();
        let name = plugin.file_name();
        let target = if name == "bridge" {
            faults.join("real-bridge")
        } else {
            faults.join(name)
        };
        std::os::unix::fs::symlink(plugin.path(), target).unwrap();
    }
    std::os::unix::fs::symlink(&config.runtime.binary_name, faults.join("real-crun")).unwrap();
    let write_script = |name, script| {
        let path = faults.join(name);
        fs::write(&path, script).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path
    };
    let runtime = write_script(
        "fail-start",
        r#"#!/bin/sh
set -eu
fixture=${0%/*}
for arg do
    if [ "$arg" = start ]; then
        for id do :; done
        printf '%s\n' "$id" >> "$fixture/start-failures"
        exit 23
    fi
done
exec "$fixture/real-crun" "$@"
"#,
    );
    write_script(
        "bridge",
        r#"#!/bin/sh
set -eu
fixture=${0%/*}
if [ "$CNI_COMMAND" = DEL ] && [ -f "$fixture/block-del" ]; then
    cat >/dev/null
    printf '%s\n' "$CNI_CONTAINERID" >> "$fixture/del-failures"
    exit 24
fi
exec "$fixture/real-bridge" "$@"
"#,
    );
    let block_del = faults.join("block-del");
    fs::write(&block_del, []).unwrap();
    config.runtime.binary_name = runtime.to_str().unwrap().into();
    config.plugin_directory = faults.clone();
    let config = Arc::new(config);
    let name = "failed-start-cleanup";
    let catalog_path = fixture.join("failed-start-cleanup.json");
    let catalog = Catalog::new(catalog_path.clone());
    let open = || {
        crate::AppState::new_with_containerd_provider(
            Config {
                experimental_in_memory: false,
                catalog_path: catalog_path.clone(),
                ..Config::default()
            },
            Arc::clone(&config),
        )
    };
    let state = open().await.unwrap();
    let registration = spec(json!({
        "name": name, "image": image, "executionMode": "DEPLOYMENT"
    }));
    assert!(matches!(
        state.register_function(registration).await,
        Err(MutationError::Provider)
    ));
    let [saved]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let record = read(
        &saved.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Cleanup);
    let attempt = record.single_attempt().unwrap();
    assert_eq!(attempt.phase, AttemptPhase::Pending);
    let id = &attempt.identity;
    let token = format!("{:032x}", u128::from_be_bytes(id.token));
    assert_eq!(
        fs::read_to_string(faults.join("start-failures")).unwrap(),
        format!("{}\n", id.container_id)
    );
    assert_eq!(
        fs::read_to_string(faults.join("del-failures")).unwrap(),
        format!("{token}\n")
    );

    let receipts =
        CniAttachmentStore::new(&config.location.receipt_directory, config.max_receipt_bytes);
    let receipt = receipts
        .read_owned(&token, &config.location.namespace, &id.container_id)
        .unwrap();
    let namespace_path = Path::new(&config.location.state_directory).join(format!("{token}.netns"));
    let address = first_task_address(
        receipt.add_result.as_ref().unwrap(),
        &namespace_path,
        "eth0",
    )
    .unwrap()
    .unwrap();
    let allocation = fixture
        .join("ipam")
        .join(&config.network_name)
        .join(address.to_string());
    assert!(allocation.is_file());
    let snapshot_info = || {
        Command::new("ctr")
            .args([
                "--address",
                &config.location.socket_path,
                "--namespace",
                &config.location.namespace,
                "snapshots",
                "--snapshotter",
                "overlayfs",
                "info",
                &id.snapshot_key,
            ])
            .output()
            .unwrap()
    };
    assert!(snapshot_info().status.success());
    let expect_fenced = |state: &crate::AppState| {
        let DispatchLookup::RemovalPending {
            remaining_resources,
            ..
        } = state.dispatch_lookup(name)
        else {
            panic!("the failed registration must stay fenced");
        };
        assert_eq!(remaining_resources, [id.container_id.clone()]);
    };
    expect_fenced(&state);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    drop(state);

    let restarted = open().await.unwrap();
    expect_fenced(&restarted);
    assert_eq!(catalog.load(LIMITS).unwrap(), [saved]);
    assert!(allocation.is_file());
    assert_eq!(
        fs::read_to_string(faults.join("del-failures")).unwrap(),
        format!("{token}\n{token}\n")
    );
    fs::remove_file(block_del).unwrap();
    let deleted = crate::api::router(restarted.clone())
        .oneshot(
            Request::delete(format!("/v1/functions/{name}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(deleted.status(), 204);
    assert!(catalog.load(LIMITS).unwrap().is_empty());
    assert!(!allocation.exists());
    assert!(!namespace_path.exists());
    assert!(matches!(
        receipts.read_owned(&token, &config.location.namespace, &id.container_id),
        Err(CniAttachmentError::Missing)
    ));
    let snapshot = snapshot_info();
    let reason = String::from_utf8_lossy(&snapshot.stderr);
    assert!(
        !snapshot.status.success() && reason.contains("not found"),
        "{reason}"
    );
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let metadata =
        ContainerRecord::new(&namespace, &id.container_id, &id.snapshot_key, id.token).unwrap();
    assert!(
        metadata
            .observe_owned(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Task::new(&namespace, &id.container_id)
            .unwrap()
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );

    restarted.begin_shutdown();
    restarted.join_catalog_mutations().await.unwrap();
    restarted.join_shutdown().await.unwrap();
    fs::remove_file(catalog_path).unwrap();
    fs::remove_dir_all(faults).unwrap();
}

/// Startup resolves ownership before any runtime call. A valid pending attempt
/// is cleaned by its exact durable identity and its entry is removed only after
/// the catalog save commits. A live duplicate prevents startup before any
/// cleanup can be attempted through startup or the API.
pub(crate) async fn verify_pending_startup(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    let catalog_path = fixture.join("startup-pending.json");
    let catalog = Catalog::new(catalog_path.clone());
    let settings = || Config {
        experimental_in_memory: false,
        catalog_path: catalog_path.clone(),
        ..Config::default()
    };
    let registry = Arc::new(Mutex::new(Registry::new()));
    let owner = coordinator(Some(catalog.clone()), registry, Some(Arc::clone(&config)));

    let pending_spec = spec(json!({
        "name": "startup-pending",
        "image": image,
        "executionMode": "DEPLOYMENT",
    }));
    let prepared = owner
        .save_containerd_intent(&pending_spec, &config)
        .await
        .unwrap();
    prepared
        .launch(&config, OciProcessOverrides::default(), None)
        .await
        .unwrap();
    owner.join().await.unwrap();

    let [pending_entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let pending = read_single(
        &pending_entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(pending.phase, AttemptPhase::Pending);
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let task = Task::new(&namespace, &pending.identity.container_id).unwrap();
    assert_eq!(
        task.observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap()
            .status,
        TaskStatus::Running
    );

    let mut entries = catalog.load(LIMITS).unwrap();
    entries.push(deployment_entry("startup-legacy", BTreeMap::new()));

    let mut mismatched_objects = BTreeMap::new();
    let mismatched = AttemptRecord::pending(
        RecoveryLocation {
            socket_path: "/other/containerd.sock".to_owned(),
            namespace: "other-namespace".to_owned(),
            state_directory: "/other/state".to_owned(),
            receipt_directory: "/other/receipts".to_owned(),
        },
        AttemptIdentity {
            container_id: "startup-mismatched".to_owned(),
            snapshot_key: "startup-mismatched-snapshot".to_owned(),
            parent_chain_id: format!("sha256:{}", "b".repeat(64)),
            lease_id: "startup-mismatched-lease".to_owned(),
            token: [0x11; 16],
        },
    );
    store_single(
        &mut mismatched_objects,
        AttemptIntent::Cleanup,
        &mismatched,
        LIMITS.max_bytes,
    )
    .unwrap();
    entries.push(deployment_entry("startup-mismatched", mismatched_objects));

    entries.push(deployment_entry(
        "startup-malformed",
        BTreeMap::from([(CONTAINERD_ATTEMPT_RECORD_KEY.to_owned(), "{".to_owned())]),
    ));
    let mut duplicate = pending_entry;
    duplicate.spec.name = Some("startup-duplicate".to_owned());
    let mut duplicate_inside_record = duplicate.clone();
    duplicate_inside_record
        .deployment_metadata
        .deployment_objects
        .insert(
            CONTAINERD_ATTEMPT_RECORD_KEY.to_owned(),
            json!({
                "version": 2,
                "intent": "cleanup",
                "attempts": { "1": &pending, "2": &pending },
            })
            .to_string(),
        );
    for conflicting_entry in [duplicate, duplicate_inside_record] {
        entries.push(conflicting_entry);
        catalog.save(&entries, LIMITS).unwrap();

        let ambiguous =
            crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config)).await;
        assert!(
            matches!(
                ambiguous,
                Err(crate::state::AppStateError::Catalog(message))
                    if message.contains("duplicate containerd attempt token")
            ),
            "duplicate ownership must fence all runtime calls"
        );
        assert_eq!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskStatus::Running
        );
        assert_eq!(catalog.load(LIMITS).unwrap().len(), entries.len());
        entries.pop();
    }

    catalog.save(&entries, LIMITS).unwrap();
    let state = crate::AppState::new_with_containerd_provider(settings(), Arc::clone(&config))
        .await
        .unwrap();

    // The pending attempt is cleaned and its entry is removed by the startup
    // save. Its task and receipt are gone.
    assert!(state.get_function("startup-pending").is_none());
    assert!(matches!(
        state.dispatch_lookup("startup-pending"),
        DispatchLookup::Missing
    ));
    assert!(
        task.observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    let token = u128::from_be_bytes(pending.identity.token);
    let receipt_path =
        Path::new(&config.location.receipt_directory).join(format!("{token:032x}.json"));
    assert!(!receipt_path.exists());

    // Invalid ownership remains hidden, reserves its name and is not cleaned.
    let entries = catalog.load(LIMITS).unwrap();
    assert_eq!(entries.len(), 3);
    for name in ["startup-legacy", "startup-mismatched", "startup-malformed"] {
        assert!(state.get_function(name).is_none());
        assert!(matches!(
            state.dispatch_lookup(name),
            DispatchLookup::Unavailable { .. }
        ));
        assert!(
            entries
                .iter()
                .any(|entry| entry.spec.name.as_deref() == Some(name)),
            "invalid ownership must remain durable for the migration decision"
        );
    }
    let reserved = state
        .register_function(spec(json!({
            "name": "startup-legacy",
            "image": "unused",
            "executionMode": "EXTERNAL",
            "endpointUrl": "http://127.0.0.1:1/",
            "maxRetries": 0
        })))
        .await
        .expect_err("an unavailable recovery record reserves its name");
    assert!(matches!(
        reserved,
        MutationError::Registry(RegistryError::Pending { .. })
    ));

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    std::fs::remove_file(catalog_path).unwrap();
}
