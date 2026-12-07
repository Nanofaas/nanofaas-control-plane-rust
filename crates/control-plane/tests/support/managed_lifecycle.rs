//! Catalog, router and physical attempt integration using the provider loopback fixtures.

use super::*;
use crate::catalog_coordinator::MutationError;
use crate::config::Config;
use crate::registry::{FunctionUpdateRequest, RegistryError};
use crate::resolve::resolve;
use crate::state::AppState;

#[tokio::test]
async fn registration_rejects_image_validation_conflict_and_keeps_catalog_unchanged() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    let path = managed_catalog_path(&fixture, "image-validation");
    let state = AppState::new_with_managed_provider(
        persistent_managed_config(path.clone()),
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    fixture.push("POST", "/api/v1/namespaces/probe/pods", Reply::Status(409));
    let router = crate::api::router(state.clone());
    let request = || {
        Request::post("/v1/functions")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&spec(Some(1), Some(30_000))).unwrap(),
            ))
            .unwrap()
    };
    assert_eq!(
        router
            .clone()
            .oneshot(request())
            .await
            .unwrap()
            .status()
            .as_u16(),
        500
    );
    assert!(state.list_functions().is_empty());
    assert!(!path.exists());
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path(), "/api/v1/namespaces/probe/pods");

    fixture.push(
        "GET",
        VALIDATION_POD,
        Reply::Json(
            200,
            json!({
                "apiVersion":"v1", "kind":"Pod",
                "metadata":{"name":"imgval-echo","uid":"validated-image"},
                "status":{"containerStatuses":[{
                    "name":"validate", "image":"nanofaas/echo:1", "imageID":"",
                    "ready":false, "restartCount":0,
                    "state":{"waiting":{"reason":"ErrImagePull","message":"manifest unknown"}}
                }]}
            }),
        ),
    );
    let response = router.oneshot(request()).await.unwrap();
    assert_eq!(response.status().as_u16(), 422);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "error":"IMAGE_NOT_FOUND",
            "message":"Image not found in registry: nanofaas/echo:1"
        })
    );
    let requests = fixture.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[3].path(), VALIDATION_POD);
    assert_eq!(requests[3].method, "DELETE");
    assert_eq!(
        requests[3].json()["preconditions"]["uid"],
        "validated-image"
    );
    assert!(!path.exists());
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn catalog_size_refusal_compensates_provisioned_resources() {
    let fixture = Fixture::start().await;
    let watch_closed = Arc::new(AtomicUsize::new(0));
    set_initial_view(&fixture, vec![], vec![], Some(Arc::clone(&watch_closed)));
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    for path in [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.push("DELETE", path, Reply::Status(200));
    }
    let provider = Arc::new(provider(&fixture));
    let config = Config {
        experimental_in_memory: false,
        catalog_path: std::env::temp_dir().join(format!(
            "nanofaas-catalog-size-{}-{}.json",
            std::process::id(),
            fixture.addr.port()
        )),
        catalog_max_bytes: 1,
        ..Config::default()
    };
    let resolved = resolve(spec, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    let result = state.register_function(resolved).await;
    assert!(
        matches!(result, Err(MutationError::SaveFailed(_))),
        "{result:?}"
    );
    assert!(state.list_functions().is_empty());
    let requests = fixture.requests();
    let deletes: Vec<_> = requests
        .iter()
        .filter(|r| r.method == "DELETE")
        .map(|r| r.path())
        .collect();
    // Provisioning removes an obsolete HPA. Compensation then removes all three objects.
    assert_eq!(
        deletes,
        [
            VALIDATION_POD,
            HPA_PATH,
            HPA_PATH,
            SERVICE_PATH,
            DEPLOYMENT_PATH
        ]
    );
    wait_for_watch(&fixture, 1).await;
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    wait_until(Duration::from_secs(2), || {
        watch_closed.load(Ordering::SeqCst) == 1
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn api_partial_delete_blocks_patch_and_invocation_until_delete_retry() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    for service_status in [500, 200] {
        fixture.push("DELETE", HPA_PATH, Reply::Status(200));
        fixture.push("DELETE", SERVICE_PATH, Reply::Status(service_status));
        fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));
    }
    let provider = Arc::new(provider(&fixture));
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolved = resolve(spec, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    let router = crate::api::router(state);
    for (method, path, body, expected) in [
        ("DELETE", "/v1/functions/echo", "", 409),
        ("PATCH", "/v1/functions/echo", r#"{"timeoutMs":4000}"#, 409),
        ("POST", "/v1/functions/echo:invoke", r#"{"input":1}"#, 409),
        ("DELETE", "/v1/functions/echo", "", 204),
        ("GET", "/v1/functions/echo", "", 404),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status().as_u16(), expected, "{method} {path}");
        if expected == 409 {
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let error: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(error["error"], "FUNCTION_REMOVAL_PENDING");
            assert!(
                error["message"]
                    .as_str()
                    .unwrap()
                    .contains("[service/probe/fn-echo]"),
                "{error}"
            );
        }
    }
    let requests = fixture.requests();
    let deletes: Vec<_> = requests
        .iter()
        .filter(|r| r.method == "DELETE")
        .map(|r| r.path())
        .collect();
    assert_eq!(
        deletes,
        [
            VALIDATION_POD,
            HPA_PATH,
            HPA_PATH,
            SERVICE_PATH,
            DEPLOYMENT_PATH,
            HPA_PATH,
            SERVICE_PATH,
            DEPLOYMENT_PATH
        ]
    );
    drop(router);
    Arc::try_unwrap(provider).ok().unwrap().shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn api_patch_replays_failed_application_once() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let initial = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &initial);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Status(500));
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(
            200,
            deployment_json(&spec(Some(1), Some(50_000)), 1, 1, 1, 1),
        ),
    );
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    let router = crate::api::router(state.clone());
    for (status, count) in [(500, 1), (200, 2), (200, 2)] {
        let request = Request::patch("/v1/functions/echo")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"timeoutMs":50000}"#))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(state.get_function(FUNCTION).unwrap().timeout_ms, 50_000);
        assert_eq!(
            fixture
                .requests()
                .iter()
                .filter(|r| r.method == "PATCH" && r.path() == DEPLOYMENT_PATH)
                .count(),
            count
        );
    }
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn delete_of_restored_foreign_backend_never_calls_kubernetes() {
    let fixture = Fixture::start().await;
    let path = std::env::temp_dir().join(format!(
        "nanofaas-foreign-provider-{}-{}.json",
        std::process::id(),
        fixture.addr.port()
    ));
    let original = json!({"schemaVersion":1,"functions":[{
        "spec": spec(Some(1), Some(30_000)),
        "deploymentMetadata": {
            "requestedExecutionMode":"DEPLOYMENT","effectiveExecutionMode":"DEPLOYMENT",
            "deploymentBackend":"containerd","deploymentObjects":{},"desiredReplicas":1
        }
    }]});
    let bytes = serde_json::to_vec(&original).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let state = AppState::new_with_managed_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: path.clone(),
            ..Config::default()
        },
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    let result = state.remove_function(FUNCTION).await;
    assert!(
        matches!(
            result,
            Err(MutationError::Registry(
                RegistryError::ManagedUnavailable { .. }
            ))
        ),
        "{result:?}"
    );
    assert!(fixture.requests().is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(path).unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn startup_reconciles_saved_replica_target_and_retains_failed_sibling() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let initial = spec(Some(1), Some(50_000));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&initial)),
    );
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, deployment_json(&initial, 3, 0, 1, 1)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    let path = std::env::temp_dir().join(format!(
        "nanofaas-startup-managed-{}-{}.json",
        std::process::id(),
        fixture.addr.port()
    ));
    let healthy = json!({"spec":initial,"deploymentMetadata":{
        "requestedExecutionMode":"DEPLOYMENT","effectiveExecutionMode":"DEPLOYMENT",
        "deploymentBackend":"k8s","deploymentObjects":objects(),"desiredReplicas":3
    }});
    let mut invalid = healthy.clone();
    invalid["spec"]["name"] = json!("broken");
    let snapshot = json!({"schemaVersion":1,"functions":[invalid, healthy]});
    std::fs::write(&path, serde_json::to_vec(&snapshot).unwrap()).unwrap();
    let state = AppState::new_with_managed_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: path.clone(),
            ..Config::default()
        },
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    assert_eq!(state.list_functions().len(), 1);
    assert_eq!(state.get_function(FUNCTION).unwrap().timeout_ms, 50_000);
    let crate::registry::DispatchLookup::Unavailable { reason, .. } =
        state.dispatch_lookup("broken")
    else {
        panic!("failed reconcile became available")
    };
    assert!(reason.contains("do not match"), "{reason}");
    let requests = fixture.requests();
    let creates: Vec<_> = requests
        .iter()
        .filter(|r| r.method == "POST" && r.path() == DEPLOYMENT_COLLECTION)
        .collect();
    assert_eq!(creates.len(), 1);
    assert_eq!(
        serde_json::from_slice::<Value>(&creates[0].body).unwrap()["spec"]["replicas"],
        3
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"].as_array().unwrap().len(), 2);
    assert_eq!(saved["functions"][0]["spec"]["name"], "broken");
    assert_eq!(
        saved["functions"][0]["deploymentMetadata"]["deploymentObjects"],
        snapshot["functions"][0]["deploymentMetadata"]["deploymentObjects"]
    );
    let writes_before_delete = resource_write_count(&fixture);
    let rejected = state.remove_function("broken").await;
    assert!(
        matches!(
            rejected,
            Err(MutationError::Registry(
                RegistryError::ManagedUnavailable { .. }
            ))
        ),
        "{rejected:?}"
    );
    assert_eq!(resource_write_count(&fixture), writes_before_delete);
    assert_eq!(state.registry_stats().functions, 2);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(path).unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn router_invokes_discovered_replica_over_http() {
    use crate::http_pool_fixture::{Fixture as Backend, Mode};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    // NanoFaaS pods serve on 8080. Isolate parallel test processes by loopback IP.
    let [_, a, b, c] = std::process::id().to_be_bytes();
    let backend = Backend::start_at(Mode::Normal, SocketAddr::from(([127, a, b, c], 8080))).await;
    let fixture = Fixture::start().await;
    let address = backend.addr.ip().to_string();
    let slice = slice_json(
        "echo-pod",
        RESOURCE_NAME,
        vec![endpoint(&[&address], Some(true))],
        "1",
    );
    set_initial_view(&fixture, vec![slice], vec![], None);
    let mut initial = spec(Some(1), Some(30_000));
    initial.max_retries = Some(0);
    provision_replies(&fixture, &initial);
    let catalog_path = managed_catalog_path(&fixture, "replica-api");
    let config = Config {
        #[cfg(feature = "sync-queue")]
        admission_profile: crate::config::AdmissionProfile::SyncQueue,
        http_pool_max_connections: 1,
        ..persistent_managed_config(catalog_path.clone())
    };
    let provider = Arc::new(provider(&fixture));
    let state = AppState::new_with_managed_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    let router = crate::api::router(state.clone());
    let registration = Request::post("/v1/functions")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&initial).unwrap()))
        .unwrap();
    assert_eq!(
        router
            .clone()
            .oneshot(registration)
            .await
            .unwrap()
            .status()
            .as_u16(),
        201
    );
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 2, 2, 1, 1)),
    );
    let response = router
        .clone()
        .oneshot(
            Request::get("/v1/functions/echo/replicas")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let status = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&status).unwrap(),
        serde_json::json!({"name":"echo", "desiredReplicas":2, "readyReplicas":1})
    );
    fixture.set_method_reply("GET", SCALE_PATH, Reply::Json(200, scale_json(2)));
    fixture.push("PUT", SCALE_PATH, Reply::Status(500));
    fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(3)));
    let original_catalog = std::fs::read(&catalog_path).unwrap();
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    for expected in [503, 500, 200, 200] {
        let response = router
            .clone()
            .oneshot(
                Request::put("/v1/functions/echo/replicas")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"replicas":3}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), expected);
        if expected == 503 {
            assert_eq!(std::fs::read(&catalog_path).unwrap(), original_catalog);
            assert!(!fixture.requests().iter().any(|r| r.path() == SCALE_PATH));
            continue;
        }
        let saved: Value = serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
        assert_eq!(
            saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
            3
        );
        if expected == 200 {
            let body = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                serde_json::json!({"function":"echo","replicas":3})
            );
        }
    }
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|r| r.method == "PUT" && r.path() == SCALE_PATH)
            .count(),
        2
    );
    let request = || {
        Request::post("/v1/functions/echo:invoke")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"input":1}"#))
            .unwrap()
    };
    let reservation = provider.acquire(FUNCTION).expect("one ready replica");
    let refused = router.clone().oneshot(request()).await.unwrap();
    let status = refused.status();
    let bytes = axum::body::to_bytes(refused.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 503, "{}", String::from_utf8_lossy(&bytes));
    let refused: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(refused["error"]["code"], "RUNTIME_HANDLER_SATURATED");
    assert_eq!(refused["error"]["message"], "No admissible managed replica");
    assert!(backend.paths().is_empty());
    drop(reservation);
    let response = router.clone().oneshot(request()).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 200, "{}", String::from_utf8_lossy(&bytes));
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["status"],
        "success"
    );
    assert_eq!(backend.paths(), ["/invoke"]);
    let pool = state.invocation().pool();
    let held = pool.acquire(&backend.url("/invoke")).await.unwrap();
    let key = held.key().clone();
    let waiting = tokio::spawn(router.clone().oneshot(request()));
    wait_until(Duration::from_secs(2), || pool.pending(&key) == 1).await;

    // Pause teardown before it can close the replica pool. Only the generation
    // fence can reject the reserved target when HTTP capacity opens here.
    let gate = Arc::new(Gate::new(2));
    fixture.push(
        "DELETE",
        HPA_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Status(200)),
        },
    );
    for path in [SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.push("DELETE", path, Reply::Status(200));
    }
    let removal = Request::delete("/v1/functions/echo")
        .body(Body::empty())
        .unwrap();
    let deleting = tokio::spawn(router.oneshot(removal));
    wait_until(Duration::from_secs(2), || {
        state.get_function(FUNCTION).is_none()
    })
    .await;
    drop(held);
    let rejected = tokio::time::timeout(Duration::from_secs(3), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let status = rejected.status();
    let bytes = axum::body::to_bytes(rejected.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 503, "{}", String::from_utf8_lossy(&bytes));
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["error"]["message"],
        "Managed target no longer admissible"
    );
    assert_eq!(
        backend.paths(),
        ["/invoke"],
        "retired attempt reached the backend"
    );
    gate.arrive_and_wait().await;
    assert_eq!(deleting.await.unwrap().unwrap().status().as_u16(), 204);
    assert!(state.get_function(FUNCTION).is_none());
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    backend.shutdown().await;
    std::fs::remove_file(catalog_path).unwrap();
}

fn managed_catalog_path(fixture: &Fixture, label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "nanofaas-managed-{label}-{}-{}.json",
        std::process::id(),
        fixture.addr.port()
    ))
}

fn persistent_managed_config(path: std::path::PathBuf) -> Config {
    Config {
        experimental_in_memory: false,
        catalog_path: path,
        ..Config::default()
    }
}

fn deployment_patches(fixture: &Fixture) -> usize {
    fixture
        .requests()
        .iter()
        .filter(|request| request.method == "PATCH" && request.path() == DEPLOYMENT_PATH)
        .count()
}

#[tokio::test]
async fn managed_patch_commits_durable_spec_before_failed_remote_apply() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let initial = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &initial);
    // A changed timeout changes the derived pod environment, so update_spec
    // reads the Deployment twice and then PATCHes it.
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Status(500));
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(
            200,
            deployment_json(&spec(Some(1), Some(50_000)), 1, 1, 1, 1),
        ),
    );
    let path = managed_catalog_path(&fixture, "patch-durable");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(
        initial.clone(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    // Settle the background watch before measuring I/O caused by PATCH.
    wait_for_watch(&fixture, 1).await;

    // An identical healthy PATCH is answered locally without provider I/O.
    let before = fixture.requests().len();
    let unchanged = state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: Some(1),
                timeout_ms: Some(30_000),
                max_retries: None,
                concurrency_control: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(unchanged.timeout_ms, 30_000);
    assert_eq!(
        fixture.requests().len(),
        before,
        "an identical healthy PATCH must stay local"
    );

    // The changed spec is durably committed before the remote application.
    let error = state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(50_000),
                max_retries: None,
                concurrency_control: None,
            },
        )
        .await
        .expect_err("the provider PATCH fails");
    assert!(matches!(error, MutationError::Provider), "{error:?}");
    assert_eq!(state.get_function(FUNCTION).unwrap().timeout_ms, 50_000);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        saved["functions"][0]["spec"]["timeoutMs"], 50_000,
        "the committed spec must be durable before the remote write: {saved}"
    );
    assert_eq!(deployment_patches(&fixture), 1);

    // The identical PATCH replays once because the volatile marker is pending.
    state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(50_000),
                max_retries: None,
                concurrency_control: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(deployment_patches(&fixture), 2);
    assert_eq!(state.get_function(FUNCTION).unwrap().timeout_ms, 50_000);

    // A successful replay clears the marker, so the next identical PATCH is
    // local again.
    let before = fixture.requests().len();
    state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(50_000),
                max_retries: None,
                concurrency_control: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(fixture.requests().len(), before);
    assert_eq!(deployment_patches(&fixture), 2);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn managed_patch_precommit_failure_does_not_touch_provider() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let initial = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &initial);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(
            200,
            deployment_json(&spec(Some(1), Some(50_000)), 1, 1, 1, 1),
        ),
    );
    let path = managed_catalog_path(&fixture, "patch-precommit");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    // Settle the background watch before measuring I/O caused by PATCH.
    wait_for_watch(&fixture, 1).await;
    let before = fixture.requests().len();

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let error = state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(50_000),
                max_retries: None,
                concurrency_control: None,
            },
        )
        .await
        .expect_err("the precommit save failure must fail the PATCH");
    assert!(matches!(error, MutationError::SaveFailed(_)), "{error:?}");
    assert_eq!(
        fixture.requests().len(),
        before,
        "no provider I/O may precede a durable commit"
    );
    assert_eq!(state.get_function(FUNCTION).unwrap().timeout_ms, 30_000);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["timeoutMs"], 30_000);

    // The retry commits durably and applies once.
    state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(50_000),
                max_retries: None,
                concurrency_control: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(state.get_function(FUNCTION).unwrap().timeout_ms, 50_000);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["timeoutMs"], 50_000);
    assert_eq!(deployment_patches(&fixture), 1);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn partial_provision_rollback_retains_recovery_and_resumes_cleanup() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let spec = spec(Some(1), Some(30_000));
    // Deployment create succeeds, Service create fails, and rollback cannot
    // delete the created Deployment.
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, deployment_json(&spec, 1, 0, 1, 1)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push("POST", SERVICE_COLLECTION, Reply::Status(500));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(500));
    let path = managed_catalog_path(&fixture, "provision-rollback");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(spec.clone(), config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();

    let result = state.register_function(resolved).await;
    assert!(matches!(result, Err(MutationError::Provider)), "{result:?}");
    assert!(state.get_function(FUNCTION).is_none());
    assert!(state.list_functions().is_empty());
    assert_eq!(
        state.registry_stats().functions,
        1,
        "a failed cleanup must retain a recovery record"
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["name"], FUNCTION, "{saved}");
    assert!(
        !saved.to_string().contains("remainingResources"),
        "removal diagnostics stay volatile"
    );

    let reserved = state
        .register_function(
            resolve(
                spec.clone(),
                state.config().function_defaults,
                state.config().max_lifetime,
            )
            .unwrap(),
        )
        .await;
    match reserved {
        Err(MutationError::Registry(RegistryError::RemovalPending {
            name,
            remaining_resources,
        })) => {
            assert_eq!(name, FUNCTION);
            assert_eq!(remaining_resources, ["deployment/probe/fn-echo"]);
        }
        other => panic!("expected a removal-pending reservation, got {other:?}"),
    }

    // A repeated DELETE resumes the cleanup and forgets the durable record.
    state.remove_function(FUNCTION).await.unwrap();
    assert!(state.get_function(FUNCTION).is_none());
    assert_eq!(state.registry_stats().functions, 0);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(saved["functions"].as_array().unwrap().is_empty(), "{saved}");

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn precommit_save_failure_with_partial_deprovision_retains_recovery() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    // Compensation after the precommit failure deletes the HPA and Deployment
    // but fails to delete the Service.
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(500));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));
    let path = managed_catalog_path(&fixture, "register-compensation");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(spec.clone(), config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let result = state.register_function(resolved).await;
    assert!(
        matches!(result, Err(MutationError::SaveFailed(_))),
        "{result:?}"
    );
    assert!(state.get_function(FUNCTION).is_none());
    assert_eq!(
        state.registry_stats().functions,
        1,
        "partial compensation must retain the cleanup record"
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["name"], FUNCTION, "{saved}");

    let reserved = state
        .register_function(
            resolve(
                spec.clone(),
                state.config().function_defaults,
                state.config().max_lifetime,
            )
            .unwrap(),
        )
        .await;
    match reserved {
        Err(MutationError::Registry(RegistryError::RemovalPending {
            name,
            remaining_resources,
        })) => {
            assert_eq!(name, FUNCTION);
            assert_eq!(remaining_resources, ["service/probe/fn-echo"]);
        }
        other => panic!("expected a removal-pending reservation, got {other:?}"),
    }

    state.remove_function(FUNCTION).await.unwrap();
    assert_eq!(state.registry_stats().functions, 0);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(saved["functions"].as_array().unwrap().is_empty(), "{saved}");

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn second_recovery_persistence_failure_retains_in_memory_record() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(500));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));
    let path = managed_catalog_path(&fixture, "second-persistence");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(spec.clone(), config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();

    // Fail both the precommit save and the recovery save. The recovery record
    // must stay in memory even though neither write reached the catalog.
    let pause = crate::catalog_coordinator::TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let caller = {
        let state = state.clone();
        tokio::spawn(async move { state.register_function(resolved).await })
    };
    wait_until(Duration::from_secs(2), || pause.has_entered()).await;
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    pause.release();
    let result = caller.await.expect("register task");
    assert!(
        matches!(result, Err(MutationError::SaveFailed(_))),
        "{result:?}"
    );
    assert!(state.get_function(FUNCTION).is_none());
    assert_eq!(
        state.registry_stats().functions,
        1,
        "the in-memory recovery record must survive a failed second save"
    );
    assert!(
        std::fs::read(&path).is_err(),
        "neither failed save may publish a catalog file"
    );

    let reserved = state
        .register_function(
            resolve(
                spec.clone(),
                state.config().function_defaults,
                state.config().max_lifetime,
            )
            .unwrap(),
        )
        .await;
    match reserved {
        Err(MutationError::Registry(RegistryError::RemovalPending {
            name,
            remaining_resources,
        })) => {
            assert_eq!(name, FUNCTION);
            assert_eq!(remaining_resources, ["service/probe/fn-echo"]);
        }
        other => panic!("expected a removal-pending reservation, got {other:?}"),
    }

    state.remove_function(FUNCTION).await.unwrap();
    assert_eq!(state.registry_stats().functions, 0);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn failed_delete_save_reconciles_with_fresh_generation_and_fences_old_permit() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    // Teardown succeeded, but the precommit delete save fails; reconcile must
    // restore the Deployment and Service and restore availability under a new identity.
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, deployment_json(&spec, 1, 1, 1, 1)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, service_json(&spec)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    let path = managed_catalog_path(&fixture, "delete-reconcile");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(spec.clone(), config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();

    let crate::registry::DispatchLookup::Available(_, old_generation) =
        state.dispatch_lookup(FUNCTION)
    else {
        panic!("registered function must be available");
    };
    let old = crate::generation::FunctionGeneration::new(FUNCTION, old_generation)
        .expect("old generation");
    let mut old_lease = state
        .invocation()
        .capacity()
        .try_acquire(&old, || {})
        .expect("an old physical permit is held across the delete");
    assert_eq!(state.invocation().capacity().in_flight(FUNCTION), 1);

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let error = state
        .remove_function(FUNCTION)
        .await
        .expect_err("the precommit delete save must fail");
    assert!(matches!(error, MutationError::SaveFailed(_)), "{error:?}");

    assert!(
        state.get_function(FUNCTION).is_some(),
        "a successful reconcile restores availability"
    );
    let crate::registry::DispatchLookup::Available(_, restored_generation) =
        state.dispatch_lookup(FUNCTION)
    else {
        panic!("reconciled function must be available");
    };
    assert_ne!(
        restored_generation, old_generation,
        "restoring availability must allocate a fresh identity"
    );
    let restored = crate::generation::FunctionGeneration::new(FUNCTION, restored_generation)
        .expect("restored generation");
    assert!(
        !state
            .invocation()
            .capacity()
            .is_active_id(FUNCTION, old_generation)
    );
    assert!(
        state
            .invocation()
            .capacity()
            .is_active_id(FUNCTION, restored_generation)
    );
    let capacity = state.invocation().capacity();
    let old_state = capacity
        .generation_state(&old)
        .expect("retired generation retained while its permit drains");
    assert_eq!(
        (old_state.phase, old_state.in_flight),
        (crate::capacity::GenerationPhase::Retiring, 1)
    );
    let restored_state = capacity
        .generation_state(&restored)
        .expect("restored active generation");
    assert_eq!(
        (restored_state.phase, restored_state.in_flight),
        (crate::capacity::GenerationPhase::Active, 0)
    );

    // The durable catalog still identifies the restored function.
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["name"], FUNCTION, "{saved}");

    // Releasing the old permit drains only the retired generation; it cannot
    // debit the restored generation.
    let replacement_lease = capacity
        .try_acquire(&restored, || {})
        .expect("active replacement permit");
    old_lease.release();
    assert!(capacity.generation_state(&old).is_none());
    let restored_state = capacity
        .generation_state(&restored)
        .expect("restored generation remains active");
    assert_eq!(
        (restored_state.phase, restored_state.in_flight),
        (crate::capacity::GenerationPhase::Active, 1)
    );
    drop(replacement_lease);

    // Old attempts stay fenced from the replacement's counters.
    capacity.record_completion_if_generation(
        FUNCTION,
        old_generation,
        crate::capacity::CompletionObservation {
            success: true,
            start: None,
        },
    );
    assert_eq!(
        capacity.application_metric_snapshot()[FUNCTION].success,
        0,
        "an old completion cannot debit the restored generation"
    );
    capacity.record_completion_if_generation(
        FUNCTION,
        restored_generation,
        crate::capacity::CompletionObservation {
            success: true,
            start: None,
        },
    );
    assert_eq!(capacity.application_metric_snapshot()[FUNCTION].success, 1);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn accepted_managed_register_outlives_a_cancelled_caller_at_remote_write() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let spec = spec(Some(1), Some(30_000));
    let gate = Arc::new(Gate::new(2));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(201, deployment_json(&spec, 1, 0, 1, 1))),
        },
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, service_json(&spec)),
    );
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));
    let path = managed_catalog_path(&fixture, "caller-cancel");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(spec, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();

    let caller = {
        let state = state.clone();
        tokio::spawn(async move { state.register_function(resolved).await })
    };
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .any(|request| request.method == "POST" && request.path() == DEPLOYMENT_COLLECTION)
    })
    .await;
    caller.abort();
    let _ = caller.await;
    gate.arrive_and_wait().await;

    wait_until(Duration::from_secs(2), || {
        state.get_function(FUNCTION).is_some()
    })
    .await;
    assert!(
        fixture
            .requests()
            .iter()
            .any(|request| request.method == "POST" && request.path() == SERVICE_COLLECTION),
        "the accepted provisioning work must continue after caller cancellation"
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["name"], FUNCTION, "{saved}");

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn shutdown_joins_accepted_managed_work_before_provider_shutdown() {
    let fixture = Fixture::start().await;
    let watch_closed = Arc::new(AtomicUsize::new(0));
    set_initial_view(&fixture, vec![], vec![], Some(Arc::clone(&watch_closed)));
    let spec = spec(Some(1), Some(30_000));
    let gate = Arc::new(Gate::new(2));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(201, deployment_json(&spec, 1, 0, 1, 1))),
        },
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, service_json(&spec)),
    );
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));
    let path = managed_catalog_path(&fixture, "shutdown-join");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(spec, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();

    let caller = {
        let state = state.clone();
        tokio::spawn(async move { state.register_function(resolved).await })
    };
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .any(|request| request.method == "POST" && request.path() == DEPLOYMENT_COLLECTION)
    })
    .await;
    caller.abort();
    let _ = caller.await;

    state.begin_shutdown();
    let mut join = Box::pin(state.join_catalog_mutations());
    assert!(
        futures_util::poll!(&mut join).is_pending(),
        "shutdown must join the accepted remote write"
    );
    assert!(matches!(
        state
            .register_function(
                resolve(
                    spec_for("late", Some(1), Some(30_000)),
                    Config::default().function_defaults,
                    Config::default().max_lifetime,
                )
                .unwrap()
            )
            .await,
        Err(MutationError::Closed)
    ));
    gate.arrive_and_wait().await;
    join.await.expect("accepted mutation must finish");

    assert!(
        state.get_function(FUNCTION).is_some(),
        "the accepted register must publish before shutdown completes"
    );
    wait_until(Duration::from_secs(2), || {
        watch_closed.load(Ordering::SeqCst) == 1
    })
    .await;
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["name"], FUNCTION, "{saved}");

    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[cfg(feature = "async-queue")]
#[tokio::test]
async fn queued_callback_holds_replica_until_backend_response() {
    use crate::http_pool_fixture::{Fixture as Backend, Mode};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    let [_, a, b, c] = std::process::id().to_be_bytes();
    let (release, gate) = tokio::sync::watch::channel(false);
    let backend = Backend::start_at(
        Mode::Hold(gate),
        SocketAddr::from(([127, a ^ 128, b, c], 8080)),
    )
    .await;
    let fixture = Fixture::start().await;
    let address = backend.addr.ip().to_string();
    set_initial_view(
        &fixture,
        vec![slice_json(
            "queued",
            RESOURCE_NAME,
            vec![endpoint(&[&address], Some(true))],
            "1",
        )],
        vec![],
        None,
    );
    let mut initial = spec(Some(1), Some(30_000));
    initial.max_retries = Some(0);
    provision_replies(&fixture, &initial);
    // When initial readiness is enabled, the Deployment confirmation is a
    // separate read from provisioning and must agree with the EndpointSlice.
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    fixture.push(
        "GET",
        &deployment_path_for(&resource_name(&initial)),
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let provider = Arc::new(provider(&fixture));
    let state = AppState::new_with_managed_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    let router = crate::api::router(state.clone());
    let request = Request::post("/v1/functions/echo:enqueue")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"input":5}"#))
        .unwrap();
    let enqueued = router.clone().oneshot(request).await.unwrap();
    let status = enqueued.status();
    let bytes = axum::body::to_bytes(enqueued.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 202, "{}", String::from_utf8_lossy(&bytes));
    let receipt: Value = serde_json::from_slice(&bytes).unwrap();
    let id = receipt["executionId"].as_str().unwrap();
    wait_until(Duration::from_secs(2), || backend.paths().len() == 1).await;
    let callback = Request::post(format!("/v1/internal/executions/{id}:complete"))
        .header("content-type", "application/json")
        .header("x-dispatch-attempt", "1")
        .body(Body::from(r#"{"success":true,"output":"early"}"#))
        .unwrap();
    assert_eq!(
        router
            .clone()
            .oneshot(callback)
            .await
            .unwrap()
            .status()
            .as_u16(),
        204
    );
    let status = Request::get(format!("/v1/executions/{id}"))
        .body(Body::empty())
        .unwrap();
    let answer = router.oneshot(status).await.unwrap();
    assert_eq!(answer.status().as_u16(), 200);
    let bytes = axum::body::to_bytes(answer.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["output"],
        "early"
    );
    assert!(
        provider.acquire(FUNCTION).is_none(),
        "callback released the physical replica"
    );
    release.send(true).unwrap();
    wait_until(Duration::from_secs(2), || {
        provider.acquire(FUNCTION).is_some()
    })
    .await;
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    backend.shutdown().await;
    fixture.shutdown().await;
}

fn external_spec_for(name: &str) -> FunctionSpec {
    FunctionSpec {
        name: Some(name.to_string()),
        image: Some("img:latest".to_string()),
        command: None,
        env: None,
        resources: None,
        timeout_ms: Some(30_000),
        concurrency: Some(1),
        queue_size: Some(10),
        max_retries: Some(0),
        endpoint_url: Some(format!("http://127.0.0.1:1/{name}")),
        execution_mode: Some(ExecutionMode::External),
        runtime_mode: None,
        runtime_command: None,
        scaling_config: None,
        image_pull_secrets: None,
        offload: None,
    }
}

async fn wait_for_serialized_waiters(state: &AppState, expected: usize) {
    wait_until(Duration::from_secs(2), || {
        state.catalog_available_admissions()
            == crate::catalog_coordinator::MAX_PENDING_MUTATIONS - expected
    })
    .await;
}

#[tokio::test]
async fn mixed_managed_external_mutations_serialize_across_gated_provider_io() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let managed = spec_for("managed", Some(1), Some(30_000));
    let managed_resource = resource_name(&managed);
    let managed_deployment = deployment_path_for(&managed_resource);
    let managed_service = service_path_for(&managed_resource);
    let managed_hpa = hpa_path_for(&managed_resource);

    // Phase 1: hold the managed Deployment create. An EXTERNAL register must
    // be accepted behind the serialized mutation owner and committed against
    // the managed register's visible result, not a stale pre-provision clone.
    let register_gate = Arc::new(Gate::new(2));
    fixture.push("GET", &managed_deployment, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Gate {
            gate: Arc::clone(&register_gate),
            response: Box::new(Reply::Json(201, deployment_json(&managed, 1, 0, 1, 1))),
        },
    );
    fixture.push("GET", &managed_service, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, service_json(&managed)),
    );
    fixture.push("DELETE", &managed_hpa, Reply::Status(200));

    let path = managed_catalog_path(&fixture, "mixed-concurrent");
    let config = persistent_managed_config(path.clone());
    let managed_resolved = resolve(
        managed.clone(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let external_resolved = resolve(
        external_spec_for("external"),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();

    let managed_register = {
        let state = state.clone();
        tokio::spawn(async move { state.register_function(managed_resolved).await })
    };
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .any(|request| request.method == "POST" && request.path() == DEPLOYMENT_COLLECTION)
    })
    .await;
    let external_register = {
        let state = state.clone();
        tokio::spawn(async move { state.register_function(external_resolved).await })
    };
    wait_for_serialized_waiters(&state, 2).await;
    register_gate.arrive_and_wait().await;
    managed_register
        .await
        .expect("managed register task")
        .expect("managed register");
    external_register
        .await
        .expect("external register task")
        .expect("external register");

    assert_eq!(state.registry_stats().functions, 2);
    assert_eq!(state.invocation().capacity().entry_count(), 2);
    assert_eq!(
        state
            .get_function("managed")
            .unwrap()
            .deployment_backend
            .as_deref(),
        Some(BACKEND_ID)
    );
    assert_eq!(
        state
            .get_function("external")
            .unwrap()
            .endpoint_url
            .as_deref(),
        Some("http://127.0.0.1:1/external")
    );
    let crate::registry::DispatchLookup::Available(_, managed_generation) =
        state.dispatch_lookup("managed")
    else {
        panic!("managed function must be available");
    };
    let crate::registry::DispatchLookup::Available(_, external_generation) =
        state.dispatch_lookup("external")
    else {
        panic!("external function must be available");
    };
    assert!(
        state
            .invocation()
            .capacity()
            .is_active_id("managed", managed_generation)
    );
    assert!(
        state
            .invocation()
            .capacity()
            .is_active_id("external", external_generation)
    );
    assert!(
        fixture
            .requests()
            .iter()
            .all(|request| !request.path().contains("fn-external")),
        "an EXTERNAL mutation must not reach the Kubernetes provider"
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let names: Vec<_> = saved["functions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|function| function["spec"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["external", "managed"], "{saved}");

    // Phase 2: hold the managed PATCH's first Deployment read. The concurrent
    // EXTERNAL PATCH must observe the committed managed spec.
    let patch_gate = Arc::new(Gate::new(2));
    fixture.push(
        "GET",
        &managed_deployment,
        Reply::Gate {
            gate: Arc::clone(&patch_gate),
            response: Box::new(Reply::Json(200, deployment_json(&managed, 1, 1, 1, 1))),
        },
    );
    fixture.set_method_reply(
        "GET",
        &managed_deployment,
        Reply::Json(200, deployment_json(&managed, 1, 1, 1, 1)),
    );
    fixture.set_method_reply(
        "PATCH",
        &managed_deployment,
        Reply::Json(
            200,
            deployment_json(&spec_for("managed", Some(1), Some(50_000)), 1, 1, 1, 1),
        ),
    );
    let reads_before = fixture
        .requests()
        .iter()
        .filter(|request| request.method == "GET" && request.path() == managed_deployment)
        .count();
    let managed_patch = {
        let state = state.clone();
        tokio::spawn(async move {
            state
                .update_function(
                    "managed",
                    FunctionUpdateRequest {
                        concurrency: None,
                        timeout_ms: Some(50_000),
                        max_retries: None,
                        concurrency_control: None,
                    },
                )
                .await
        })
    };
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .filter(|request| request.method == "GET" && request.path() == managed_deployment)
            .count()
            > reads_before
    })
    .await;
    let external_patch = {
        let state = state.clone();
        tokio::spawn(async move {
            state
                .update_function(
                    "external",
                    FunctionUpdateRequest {
                        concurrency: None,
                        timeout_ms: Some(40_000),
                        max_retries: None,
                        concurrency_control: None,
                    },
                )
                .await
        })
    };
    wait_for_serialized_waiters(&state, 2).await;
    patch_gate.arrive_and_wait().await;
    managed_patch
        .await
        .expect("managed patch task")
        .expect("managed patch");
    external_patch
        .await
        .expect("external patch task")
        .expect("external patch");
    assert_eq!(state.get_function("managed").unwrap().timeout_ms, 50_000);
    assert_eq!(state.get_function("external").unwrap().timeout_ms, 40_000);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let managed_saved = saved["functions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|function| function["spec"]["name"] == "managed")
        .unwrap();
    let external_saved = saved["functions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|function| function["spec"]["name"] == "external")
        .unwrap();
    assert_eq!(managed_saved["spec"]["timeoutMs"], 50_000, "{saved}");
    assert_eq!(external_saved["spec"]["timeoutMs"], 40_000, "{saved}");

    // Phase 3: hold another managed PATCH while an EXTERNAL DELETE runs. The
    // delete must commit against the managed update and stay deleted.
    let delete_gate = Arc::new(Gate::new(2));
    let updated = spec_for("managed", Some(1), Some(50_000));
    fixture.push(
        "GET",
        &managed_deployment,
        Reply::Gate {
            gate: Arc::clone(&delete_gate),
            response: Box::new(Reply::Json(200, deployment_json(&updated, 1, 1, 1, 1))),
        },
    );
    fixture.set_method_reply(
        "GET",
        &managed_deployment,
        Reply::Json(200, deployment_json(&updated, 1, 1, 1, 1)),
    );
    fixture.set_method_reply(
        "PATCH",
        &managed_deployment,
        Reply::Json(
            200,
            deployment_json(&spec_for("managed", Some(1), Some(60_000)), 1, 1, 1, 1),
        ),
    );
    let reads_before = fixture
        .requests()
        .iter()
        .filter(|request| request.method == "GET" && request.path() == managed_deployment)
        .count();
    let managed_patch = {
        let state = state.clone();
        tokio::spawn(async move {
            state
                .update_function(
                    "managed",
                    FunctionUpdateRequest {
                        concurrency: None,
                        timeout_ms: Some(60_000),
                        max_retries: None,
                        concurrency_control: None,
                    },
                )
                .await
        })
    };
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .filter(|request| request.method == "GET" && request.path() == managed_deployment)
            .count()
            > reads_before
    })
    .await;
    let external_delete = {
        let state = state.clone();
        tokio::spawn(async move { state.remove_function("external").await })
    };
    wait_for_serialized_waiters(&state, 2).await;
    delete_gate.arrive_and_wait().await;
    managed_patch
        .await
        .expect("managed patch task")
        .expect("managed patch");
    let removed = external_delete
        .await
        .expect("external delete task")
        .expect("external delete");
    assert!(removed.is_some());
    assert!(state.get_function("external").is_none());
    assert_eq!(state.get_function("managed").unwrap().timeout_ms, 60_000);
    assert_eq!(state.registry_stats().functions, 1);
    assert_eq!(state.invocation().capacity().entry_count(), 1);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"].as_array().unwrap().len(), 1, "{saved}");
    assert_eq!(saved["functions"][0]["spec"]["name"], "managed", "{saved}");
    assert_eq!(
        saved["functions"][0]["spec"]["timeoutMs"], 60_000,
        "{saved}"
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn failed_rollback_reconcile_keeps_managed_record_hidden() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    // Teardown succeeds, the precommit delete save fails, and reconcile then
    // fails on its first Deployment read.
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(500));
    let path = managed_catalog_path(&fixture, "rollback-reconcile-failed");
    let config = persistent_managed_config(path.clone());
    let defaults = config.function_defaults;
    let max_lifetime = config.max_lifetime;
    let resolved = resolve(spec.clone(), defaults, max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let error = state
        .remove_function(FUNCTION)
        .await
        .expect_err("the precommit delete save must fail");
    assert!(matches!(error, MutationError::SaveFailed(_)), "{error:?}");

    assert!(
        state.get_function(FUNCTION).is_none(),
        "a failed reconcile must not restore availability"
    );
    assert!(state.list_functions().is_empty());
    assert_eq!(
        state.registry_stats().functions,
        1,
        "the hidden recovery record must be retained"
    );
    let crate::registry::DispatchLookup::Unavailable { name, reason } =
        state.dispatch_lookup(FUNCTION)
    else {
        panic!("failed reconcile must leave the record unavailable");
    };
    assert_eq!(name, FUNCTION);
    assert!(!reason.is_empty());

    // The durable catalog still identifies the recovery record.
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["name"], FUNCTION, "{saved}");

    // The hidden record reserves the name and refuses changes.
    let reserved = state
        .register_function(
            resolve(
                spec.clone(),
                state.config().function_defaults,
                state.config().max_lifetime,
            )
            .unwrap(),
        )
        .await;
    assert!(
        matches!(
            reserved,
            Err(MutationError::Registry(RegistryError::Pending { ref name, .. }))
                if name == FUNCTION
        ),
        "{reserved:?}"
    );
    let patched = state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(40_000),
                max_retries: None,
                concurrency_control: None,
            },
        )
        .await;
    assert!(
        matches!(
            patched,
            Err(MutationError::Registry(RegistryError::Pending { ref name, .. }))
                if name == FUNCTION
        ),
        "{patched:?}"
    );

    // A repeated DELETE resumes cleanup and forgets the durable record.
    state.remove_function(FUNCTION).await.unwrap();
    assert!(state.get_function(FUNCTION).is_none());
    assert_eq!(state.registry_stats().functions, 0);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(saved["functions"].as_array().unwrap().is_empty(), "{saved}");

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn timed_restore_retry_recovers_survivor_without_recreating_deleted_function() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let initial = spec(Some(1), Some(30_000));
    let entry = json!({"spec": initial, "deploymentMetadata":{
        "requestedExecutionMode":"DEPLOYMENT","effectiveExecutionMode":"DEPLOYMENT",
        "deploymentBackend":"k8s","deploymentObjects":objects(),"desiredReplicas":1
    }});
    let mut retired = entry.clone();
    retired["spec"]["name"] = json!("retired");
    for key in ["deployment", "service"] {
        retired["deploymentMetadata"]["deploymentObjects"][key] = json!("fn-retired");
    }
    let retired_path = deployment_path_for("fn-retired");
    for path in [DEPLOYMENT_PATH, &retired_path] {
        fixture.push("GET", path, Reply::Status(500));
    }
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&initial)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    let path = managed_catalog_path(&fixture, "restore-retry");
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({"schemaVersion":1,"functions":[entry,retired]})).unwrap(),
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(
        persistent_managed_config(path.clone()),
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    assert!(state.list_functions().is_empty());
    assert!(state.remove_function("retired").await.unwrap().is_some());
    tokio::time::pause();
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    wait_until(Duration::from_secs(3), || {
        state.get_function(FUNCTION).is_some()
    })
    .await;
    let requests = fixture.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.method == "GET" && r.path() == retired_path)
            .count(),
        1
    );
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.method == "GET" && r.path() == DEPLOYMENT_PATH)
            .count(),
        2
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"].as_array().unwrap().len(), 1);
    assert_eq!(saved["functions"][0]["spec"]["name"], FUNCTION);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(path).unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn withdrawn_endpoint_rejects_reserved_invocation_after_http_pool_wait() {
    use crate::http_pool_fixture::{Fixture as Backend, Mode};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let [_, a, b, c] = std::process::id().to_be_bytes();
    // Port 8080 is fixed by the runtime ABI. Reserve a different loopback
    // address from the regular lifecycle and queued-callback fixtures.
    let backend =
        Backend::start_at(Mode::Normal, SocketAddr::from(([127, a ^ 64, b, c], 8080))).await;
    let fixture = Fixture::start().await;
    let address = backend.addr.ip().to_string();
    let slice = slice_json(
        "echo-pod",
        RESOURCE_NAME,
        vec![endpoint(&[&address], Some(true))],
        "1",
    );
    let gate = Arc::new(Gate::new(2));
    set_initial_view(&fixture, vec![slice.clone()], vec![], None);
    fixture.push_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event("DELETED", slice),
            gate: Arc::clone(&gate),
            hold: Some(Arc::new(AtomicUsize::new(0))),
        },
    );
    let mut initial = spec(Some(1), Some(30_000));
    initial.max_retries = Some(0);
    provision_replies(&fixture, &initial);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    let config = Config {
        experimental_in_memory: true,
        #[cfg(feature = "sync-queue")]
        admission_profile: crate::config::AdmissionProfile::SyncQueue,
        http_pool_max_connections: 1,
        ..Config::default()
    };
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let provider = Arc::new(provider(&fixture));
    let state = AppState::new_with_managed_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    assert_eq!(
        provider
            .replica_status(FUNCTION)
            .await
            .unwrap()
            .ready_replicas,
        1
    );
    let pool = state.invocation().pool();
    let held = pool.acquire(&backend.url("/invoke")).await.unwrap();
    let request = Request::post("/v1/functions/echo:invoke")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"input":1}"#))
        .unwrap();
    let waiting = tokio::spawn(crate::api::router(state.clone()).oneshot(request));
    wait_until(Duration::from_secs(2), || pool.pending(held.key()) == 1).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        gate.arrive_and_wait().await;
        while provider
            .replica_status(FUNCTION)
            .await
            .unwrap()
            .ready_replicas
            != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("withdrawal reached the live provider");
    drop(held);
    let refused = tokio::time::timeout(Duration::from_secs(3), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(refused.status().as_u16(), 503);
    let bytes = axum::body::to_bytes(refused.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["error"]["message"],
        "Managed target no longer admissible"
    );
    assert!(backend.paths().is_empty());
    assert!(state.get_function(FUNCTION).is_some());
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    backend.shutdown().await;
}

#[tokio::test]
async fn restart_after_partial_delete_reconciles_the_saved_registration() {
    let kube = Fixture::start().await;
    set_initial_view(&kube, vec![], vec![], None);
    let initial = spec(Some(1), Some(30_000));
    provision_replies(&kube, &initial);
    kube.push("DELETE", HPA_PATH, Reply::Status(200));
    kube.push("DELETE", SERVICE_PATH, Reply::Status(500));
    kube.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));

    let path = managed_catalog_path(&kube, "partial-delete-restart");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(
        initial.clone(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(config.clone(), Arc::new(provider(&kube)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    let original = std::fs::read(&path).unwrap();
    assert!(matches!(
        state.remove_function(FUNCTION).await,
        Err(MutationError::Registry(
            RegistryError::RemovalPending { .. }
        ))
    ));
    assert!(state.get_function(FUNCTION).is_none());
    assert_eq!(std::fs::read(&path).unwrap(), original);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    drop(state);

    let observed_requests = kube.requests().len();
    set_initial_view(&kube, vec![], vec![], None);
    kube.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    kube.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&initial)),
    );
    kube.push("GET", HPA_PATH, Reply::Status(404));
    kube.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, deployment_json(&initial, 1, 0, 1, 1)),
    );
    let restarted = AppState::new_with_managed_provider(config, Arc::new(provider(&kube)))
        .await
        .unwrap();
    assert!(restarted.get_function(FUNCTION).is_some());
    let requests = kube.requests();
    let resource_writes: Vec<_> = requests[observed_requests..]
        .iter()
        .filter(|request| matches!(request.method.as_str(), "POST" | "PUT" | "PATCH" | "DELETE"))
        .map(|request| (request.method.as_str(), request.path()))
        .collect();
    assert_eq!(resource_writes, [("POST", DEPLOYMENT_COLLECTION)]);
    assert_eq!(std::fs::read(&path).unwrap(), original);

    restarted.begin_shutdown();
    restarted.join_catalog_mutations().await.unwrap();
    restarted.join_shutdown().await.unwrap();
    std::fs::remove_file(path).unwrap();
    kube.shutdown().await;
}
