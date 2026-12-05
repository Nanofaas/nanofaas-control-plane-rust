use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use nanofaas_containerd_transport_probe::{ContainerRecord, Task, connect_version};
use serde_json::json;

use crate::{
    Config,
    capacity::CapacityRegistry,
    catalog::{Catalog, CatalogLimits, test_hooks::FaultPoint},
    catalog_coordinator::{CatalogCoordinator, MutationError},
    config::FunctionDefaults,
    containerd_lifecycle::ContainerdConfig,
    containerd_recovery::{AttemptPhase, read},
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
    let memory = coordinator(None, registry.clone());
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
        let owner = coordinator(Some(catalog.clone()), registry.clone());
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
