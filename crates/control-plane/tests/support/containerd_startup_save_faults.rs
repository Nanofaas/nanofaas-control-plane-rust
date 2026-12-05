use std::{path::Path, sync::Arc};

use axum::{body::Body, http::Request};
use nanofaas_containerd_transport_probe::{Task, TaskStatus, connect_version};
use serde_json::json;
use tower::ServiceExt;

use crate::{
    AppState, Config,
    catalog::{Catalog, CatalogLimits, test_hooks::FaultPoint},
    containerd_lifecycle::ContainerdConfig,
    containerd_recovery::{AttemptPhase, AttemptRecord, read_single},
    state::{AppStateError, with_containerd_startup_save_fault},
};

const LIMITS: CatalogLimits = CatalogLimits {
    max_functions: 8,
    max_bytes: 32 * 1024,
};

fn attempt(catalog: &Catalog) -> AttemptRecord {
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("one function must remain in the catalog");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(1));
    read_single(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap()
}

async fn shutdown(state: AppState) {
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
}

pub(crate) async fn verify_startup_save_faults(
    fixture: &Path,
    provider: Arc<ContainerdConfig>,
    image: &str,
) {
    let namespace = provider.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&provider.location.socket_path),
        &namespace,
        provider.timeout,
    )
    .await
    .unwrap();
    let receipts = Path::new(&provider.location.receipt_directory);
    let baseline_receipts = std::fs::read_dir(receipts).unwrap().count();
    let name = "startup-save-fault";

    for (case, prior_saves, fault, saved_phase) in [
        (
            "reserve-before-rename",
            0,
            FaultPoint::AfterFileSync,
            AttemptPhase::Published,
        ),
        (
            "reserve-after-rename",
            0,
            FaultPoint::AfterRename,
            AttemptPhase::Replacing,
        ),
        (
            "publish-before-rename",
            1,
            FaultPoint::AfterFileSync,
            AttemptPhase::Replacing,
        ),
        (
            "publish-after-rename",
            1,
            FaultPoint::AfterRename,
            AttemptPhase::Published,
        ),
    ] {
        let path = fixture.join(format!("{case}.json"));
        let catalog = Catalog::new(path.clone());
        let settings = || Config {
            experimental_in_memory: false,
            catalog_path: path.clone(),
            ..Config::default()
        };
        let state = AppState::new_with_containerd_provider(settings(), provider.clone())
            .await
            .unwrap();
        let registration = crate::api::router(state.clone())
            .oneshot(
                Request::post("/v1/functions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "name": name,
                            "image": image,
                            "executionMode": "DEPLOYMENT",
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(registration.status().as_u16(), 201, "{case}");

        let old = attempt(&catalog);
        let old_task = Task::new(&namespace, &old.identity.container_id).unwrap();
        shutdown(state).await;
        old_task
            .stop_owned(&client, provider.timeout, provider.stop_timeout)
            .await
            .unwrap();

        let failed = with_containerd_startup_save_fault(
            prior_saves,
            fault,
            AppState::new_with_containerd_provider(settings(), provider.clone()),
        )
        .await;
        assert!(
            matches!(
                failed,
                Err(AppStateError::Catalog(message)) if message.contains("injected catalog fault")
            ),
            "{case}"
        );
        let saved = attempt(&catalog);
        assert_eq!(saved.phase, saved_phase, "{case}");
        assert!(
            old_task
                .observe(&client, provider.timeout)
                .await
                .unwrap()
                .is_none()
        );
        let saved_task = Task::new(&namespace, &saved.identity.container_id).unwrap();
        let observation = saved_task.observe(&client, provider.timeout).await.unwrap();
        if prior_saves == 0 {
            // Neither failed reserve may launch or create a new receipt.
            assert!(observation.is_none(), "{case}");
            assert_eq!(
                std::fs::read_dir(receipts).unwrap().count(),
                baseline_receipts
            );
            assert_eq!(
                saved.identity == old.identity,
                fault == FaultPoint::AfterFileSync
            );
        } else {
            assert_ne!(saved.identity.token, old.identity.token);
            assert_eq!(
                observation.as_ref().unwrap().status,
                TaskStatus::Running,
                "{case}"
            );
            assert_eq!(
                std::fs::read_dir(receipts).unwrap().count(),
                baseline_receipts + 1
            );
        }

        let restarted = AppState::new_with_containerd_provider(settings(), provider.clone())
            .await
            .unwrap();
        assert!(restarted.get_function(name).is_some(), "{case}");
        let ready = attempt(&catalog);
        assert_eq!(ready.phase, AttemptPhase::Published, "{case}");
        assert_eq!(ready.identity == saved.identity, prior_saves == 1, "{case}");
        if let Some(before) = observation {
            assert_eq!(
                saved_task.observe(&client, provider.timeout).await.unwrap(),
                Some(before),
                "{case}"
            );
        }
        let removal = crate::api::router(restarted.clone())
            .oneshot(
                Request::delete(format!("/v1/functions/{name}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(removal.status().as_u16(), 204, "{case}");
        shutdown(restarted).await;
        assert_eq!(
            std::fs::read_dir(receipts).unwrap().count(),
            baseline_receipts
        );
    }
}
