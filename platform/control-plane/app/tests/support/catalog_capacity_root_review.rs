//! Independent production-capacity review; include inside catalog_coordinator.
use super::*;

struct Scratch(std::path::PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
impl Scratch {
    fn new() -> Self {
        let scratch = Self(std::env::temp_dir().join(format!(
            "nanofaas-capacity-review-{}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                .unwrap().as_nanos()
        )));
        std::fs::create_dir(&scratch.0).unwrap();
        scratch
    }
}

#[tokio::test]
async fn capacity_notification_releases_the_catalog_transaction_lock() {
    let scratch = Scratch::new();
    let invocation = InvocationShared::new(crate::Config::default()).unwrap();
    let capacity = Arc::clone(invocation.capacity());
    let coordinator = CatalogCoordinator::new(
        Some(Catalog::new(scratch.0.join("functions.json"))),
        #[cfg(feature = "k8s-deployment-provider")]
        None,
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        None,
        #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
        None,
        CatalogLimits {
            max_functions: 8,
            max_bytes: 1024 * 1024,
        },
        Arc::new(Mutex::new(Registry::new())),
        1024 * 1024,
        std::time::Duration::from_secs(30 * 60),
        FunctionDefaults::default(),
        invocation,
        Arc::clone(&capacity),
    );
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": "fn", "image": "unused", "executionMode": "LOCAL",
            "concurrency": 1, "maxRetries": 0
        }))
        .unwrap(),
        FunctionDefaults::default(),
        std::time::Duration::from_secs(30 * 60),
    )
    .unwrap();
    coordinator.register(spec).await.unwrap();
    let held = capacity.try_acquire_direct("fn", 1).unwrap();
    let weak = Arc::downgrade(&coordinator);
    let (sender, receiver) = std::sync::mpsc::channel();
    capacity.add_capacity_listener(move |_| {
        let coordinator = weak.upgrade().unwrap();
        // Observe without blocking: a held synchronous lock would otherwise
        // defeat a Tokio timeout on the same runtime thread.
        sender
            .send((
                coordinator.serial.try_lock().is_ok(),
                coordinator.registry.try_lock().is_ok(),
            ))
            .unwrap();
    });
    coordinator
        .update(
            "fn",
            serde_json::from_value(serde_json::json!({"concurrency": 2})).unwrap(),
        )
        .await
        .unwrap();
    let observed = receiver.try_recv().expect("closed-to-open update notifies");
    drop(held);
    coordinator.join().await.unwrap();
    assert_eq!(
        observed,
        (true, true),
        "listener ran under an outer catalog lock"
    );
}

#[tokio::test]
async fn failed_durable_save_does_not_install_capacity() {
    let scratch = Scratch::new();
    let state = crate::AppState::new(crate::Config {
        catalog_path: scratch.0.join("functions.json"),
        ..crate::Config::default()
    })
    .await
    .unwrap();
    let spec = |name: &str| {
        crate::resolve::resolve(
            serde_json::from_value(serde_json::json!({
                "name": name, "image": "unused", "executionMode": "EXTERNAL",
                "endpointUrl": "http://127.0.0.1:1/", "maxRetries": 0
            }))
            .unwrap(),
            FunctionDefaults::default(),
            std::time::Duration::from_secs(30 * 60),
        )
        .unwrap()
    };
    state.register_function(spec("kept")).await.unwrap();
    let kept = match state.dispatch_lookup("kept") {
        crate::registry::DispatchLookup::Available(_, generation) => generation,
        other => panic!("registered function must be available: {other:?}"),
    };
    let capacity = state.invocation().capacity();
    assert!(capacity.is_active_id("kept", kept));
    let held = capacity.try_acquire_direct("kept", 1).unwrap();

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let failed = state.register_function(spec("failed")).await;
    assert!(
        matches!(failed, Err(MutationError::SaveFailed(_))),
        "{failed:?}"
    );
    assert_eq!(
        capacity.configured_concurrency("failed"),
        0,
        "a non-committed save must not install candidate capacity"
    );
    assert_eq!(capacity.entry_count(), 1);
    assert!(capacity.is_active_id("kept", kept));
    assert_eq!(capacity.in_flight("kept"), 1);
    assert!(capacity.is_active_id("kept", kept));

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterRename);
    let uncertain = state.register_function(spec("uncertain")).await;
    assert!(
        matches!(uncertain, Err(MutationError::CommitUncertain(_))),
        "{uncertain:?}"
    );
    assert_eq!(
        capacity.configured_concurrency("uncertain"),
        0,
        "an uncertain commit must not install candidate capacity"
    );
    assert_eq!(capacity.entry_count(), 1);
    assert!(capacity.is_active_id("kept", kept));
    assert_eq!(capacity.in_flight("kept"), 1);

    drop(held);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
}

#[tokio::test]
async fn cancelled_registration_adopts_capacity_acquired_during_durable_save() {
    let scratch = Scratch::new();
    let state = crate::AppState::new(crate::Config {
        catalog_path: scratch.0.join("functions.json"),
        ..crate::Config::default()
    })
    .await
    .unwrap();
    let pause = TestPause::new();
    struct ReleasePause(Arc<TestPause>);
    impl Drop for ReleasePause {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let release = ReleasePause(Arc::clone(&pause));
    state.arm_catalog_pause(Arc::clone(&pause));
    let registration = {
        let state = state.clone();
        tokio::spawn(async move {
            let spec = crate::resolve::resolve(
                serde_json::from_value(serde_json::json!({
                    "name": "adopted", "image": "unused", "executionMode": "LOCAL",
                    "concurrency": 1, "maxRetries": 0
                }))
                .unwrap(),
                FunctionDefaults::default(),
                std::time::Duration::from_secs(30 * 60),
            )
            .unwrap();
            state.register_function(spec).await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("catalog save must reach the controlled pause");
    assert!(matches!(
        state.dispatch_lookup("adopted"),
        crate::registry::DispatchLookup::Missing
    ));
    let capacity = state.invocation().capacity();
    let held = capacity.try_acquire_direct("adopted", 99).unwrap();
    let physical = held.generation().clone();
    registration.abort();
    assert!(registration.await.unwrap_err().is_cancelled());
    drop(release);
    state.join_catalog_mutations().await.unwrap();
    let crate::registry::DispatchLookup::Available(spec, generation) =
        state.dispatch_lookup("adopted")
    else {
        panic!("owned transaction must finish despite caller cancellation");
    };
    assert_eq!(
        generation, physical.id,
        "commit must adopt the occupied standalone bucket"
    );
    assert_eq!(spec.concurrency, 1);
    assert_eq!(capacity.configured_concurrency("adopted"), 1);
    assert_eq!(capacity.in_flight("adopted"), 1);
    assert!(capacity.try_acquire_direct("adopted", 99).is_none());
    drop(held);
    assert_eq!(capacity.active_generation("adopted"), Some(physical));
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}
