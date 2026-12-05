use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use nanofaas_containerd_transport_probe::{ContainerRecord, Task, TaskStatus, connect_version};
use serde_json::json;

use crate::{
    Config,
    capacity::CapacityRegistry,
    catalog::{Catalog, CatalogLimits, test_hooks::FaultPoint},
    catalog_coordinator::{CatalogCoordinator, MutationError, TestPause},
    config::FunctionDefaults,
    containerd_lifecycle::{
        ContainerdConfig, LifecycleError, cleanup_catalog_attempt, recover_ready_endpoint,
    },
    containerd_recovery::{AttemptPhase, RecordError, read},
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
        let record = read(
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

/// Drives a real owned registration to the final save with a healthy replica.
pub(crate) async fn verify_registration(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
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
    for (name, fault) in [
        ("registration-cancelled", None),
        ("registration-rejected", Some(FaultPoint::AfterFileSync)),
        ("registration-uncertain", Some(FaultPoint::AfterRename)),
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
            "command": ["/bin/busybox", "httpd", "-f", "-p", "8080", "-h", "/app"],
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
        let pending = read(
            &entry.deployment_metadata.deployment_objects,
            LIMITS.max_bytes,
        )
        .unwrap()
        .unwrap();
        assert_eq!(pending.phase, AttemptPhase::Pending);
        let task = Task::new(&namespace, &pending.identity.container_id).unwrap();
        let observed = task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed.status, TaskStatus::Running);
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
            let published = read(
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
        assert!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            std::fs::read_dir(&config.location.receipt_directory)
                .unwrap()
                .count(),
            receipt_count
        );
        std::fs::remove_file(&catalog_path).unwrap();
    }
}
