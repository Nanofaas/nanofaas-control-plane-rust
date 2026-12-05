//! Private native fixture for containerd one-shot admission through dispatch.
//!
//! One-shot provider registration, scaling, deletion and recovery remain
//! gated. This fixture installs one exact adopted slot directly into the
//! admission helper, then drives the unchanged SDK runtime through the public
//! router. It proves that a sent lease survives the logical call, refuses a
//! successor, and reopens only after the matching RELEASED receipt.

use std::{path::Path, sync::Arc, time::Duration};

use axum::{body::Body, http::Request};
use nanofaas_containerd_transport_probe::OciProcessOverrides;
use nanofaas_protocol::FunctionSpec;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::{
    AppState, Config,
    container_env::runtime_environment,
    container_one_shot::OneShotReplica,
    container_ports::{FUNCTION_PORT, host_url},
    container_readiness::ReadinessProbe,
    containerd_lifecycle::{ContainerdConfig, cleanup, prepare},
};

const FUNCTION_TIMEOUT_MS: i32 = 30_000;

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

    // Start the unchanged SDK runtime directly. Public containerd registration
    // still rejects one-shot functions; this fixture owns the exact slot.
    let launch_spec: FunctionSpec = serde_json::from_value(json!({
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "timeoutMs": FUNCTION_TIMEOUT_MS,
        "env": {
            "NANOFAAS_ONE_SHOT_PROFILE": "true",
            "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1"
        }
    }))
    .unwrap();
    let prepared = prepare(&config, image).await.unwrap();
    let environment: Vec<_> = runtime_environment(&launch_spec, None)
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    let started = prepared
        .launch(
            &config,
            OciProcessOverrides {
                command: launch_spec
                    .command
                    .as_deref()
                    .filter(|command| !command.is_empty()),
                environment: &environment,
                ..OciProcessOverrides::default()
            },
            launch_spec.resources.as_ref(),
        )
        .await
        .unwrap();
    let base_url = host_url(started.address, FUNCTION_PORT);
    let probe = ReadinessProbe::new().unwrap();
    assert!(
        probe
            .wait_ready(&base_url, config.timeout, Duration::from_millis(250))
            .await
    );
    let incarnation = probe
        .idle_incarnation(&base_url)
        .await
        .expect("the SDK reports an idle one-shot incarnation");

    // Register a zero-replica function through the real catalog. That path
    // performs no daemon or image call; the fixture installs the exact slot.
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path,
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
            "scalingConfig": {"minReplicas": 0, "maxReplicas": 1}
        }),
    )
    .await;
    assert_eq!(status, 201, "{registered}");
    let admission = state
        .invocation()
        .containerd_admission
        .as_ref()
        .expect("the private containerd composition installs admission");
    // The slot shares the admission's single buffered wake, so a sent dispatch
    // wakes the bounded observer instead of a per-attempt task.
    let slot = Arc::new(
        OneShotReplica::adopt_with_incarnation_and_wake(
            prepared.record().identity.container_id.clone(),
            base_url,
            incarnation,
            admission.one_shot_wake(),
        )
        .unwrap(),
    );
    assert!(admission.install_one_shot(
        name,
        vec![Arc::clone(&slot)],
        &probe,
        config.readiness_poll_interval,
    ));

    // The logical call ends when the HTTP answer completes. The sent lease
    // remains owned by the slot until the admission observer sees the exact
    // receipt; the dispatch composition, not the caller, drives that probe.
    let (status, first) = invoke(&router, name, 23).await;
    assert_eq!(status, 200, "{first}");
    assert_eq!(first["output"], 23);
    let execution_id = first["executionId"]
        .as_str()
        .expect("the invocation envelope carries the execution identity")
        .to_owned();

    // A receipt for a different attempt is never release proof. This check is
    // slot-scoped and deterministic even while the observer runs.
    assert!(!slot.observe_release_for(&probe, &execution_id, 2).await);

    // The observer reopens the physical slot after the matching SDK RELEASED
    // receipt. No manual probe drives this release.
    let deadline = tokio::time::Instant::now() + config.timeout;
    tokio::time::timeout_at(deadline, async {
        while !slot.is_idle() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the observer reopened the slot after the matching RELEASED receipt");
    assert!(!slot.owns_execution(&execution_id));

    // The reopened slot serves a new logical execution.
    let (status, next) = invoke(&router, name, 25).await;
    assert_eq!(status, 200, "{next}");
    assert_eq!(next["output"], 25);

    cleanup(&config, prepared.record()).await.unwrap();
    assert!(slot.confirm_removed(slot.engine_id()));
    assert!(slot.is_drained());

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
}
