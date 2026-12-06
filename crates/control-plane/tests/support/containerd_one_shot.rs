//! Native proof of the private one-shot registration and dispatch path.
//! The router registers a real SDK replica and the observer reopens its slot
//! after the SDK releases the execution.

use std::{fs, path::Path, sync::Arc, time::Duration};

use axum::{body::Body, http::Request};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::{
    AppState, Config,
    catalog::{Catalog, CatalogLimits},
    container_readiness::{ExecutionProof, ReadinessProbe},
    containerd_lifecycle::{ContainerdConfig, ContainerdLease, cleanup},
    containerd_recovery::{AttemptIntent, AttemptPhase, read},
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

pub(crate) async fn verify_one_shot_admission(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    let name = "one-shot-admission";
    let catalog_path = fixture.join("one-shot-admission.json");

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
    let (status, registered) = register(
        &router,
        json!({
            "name": name,
            "image": image,
            "executionMode": "DEPLOYMENT",
            "timeoutMs": FUNCTION_TIMEOUT_MS,
            "concurrency": 1,
            "scalingConfig": {"minReplicas": 1, "maxReplicas": 1},
            "env": {
                "NANOFAAS_ONE_SHOT_PROFILE": "true",
                "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1"
            }
        }),
    )
    .await;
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

    let catalog = Catalog::new(catalog_path);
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

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    // The test owns teardown until one-shot deletion is wired.
    cleanup(&config, attempt).await.unwrap();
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
    let (status, error) = register(
        &router,
        json!({
            "name": "one-shot-missing-proof",
            "image": image,
            "executionMode": "DEPLOYMENT",
            "timeoutMs": FUNCTION_TIMEOUT_MS,
            "concurrency": 1,
            "command": ["/bin/busybox", "httpd", "-f", "-p", "8080", "-h", "/app"],
            "env": {"NANOFAAS_ONE_SHOT_PROFILE": "true"}
        }),
    )
    .await;
    assert_eq!(status, 500, "{error}");
    assert!(
        catalog_path.exists(),
        "the initial reservation was persisted"
    );
    assert!(Catalog::new(catalog_path).load(LIMITS).unwrap().is_empty());
    assert_eq!(
        fs::read_dir(&location.state_directory).unwrap().count(),
        state_paths
    );
    assert_eq!(
        fs::read_dir(&location.receipt_directory).unwrap().count(),
        receipts
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
}
