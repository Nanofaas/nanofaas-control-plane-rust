//! Catalog, router and physical attempt integration using the provider loopback fixtures.

use super::*;
use crate::catalog_coordinator::MutationError;
use crate::config::Config;
use crate::kubernetes_http_fixture::pod_listener;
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
async fn local_registration_skips_kubernetes_image_validation() {
    let fixture = Fixture::start().await;
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let mut local = spec(Some(1), Some(30_000));
    local.execution_mode = Some(ExecutionMode::Echo);
    let resolved = resolve(local, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();

    state.register_function(resolved).await.unwrap();
    assert_eq!(
        state
            .get_function(FUNCTION)
            .unwrap()
            .effective_execution_mode,
        ExecutionMode::Echo
    );
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    assert!(fixture.requests().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn duplicate_managed_registration_skips_validation_and_provider_mutations() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let initial = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &initial);
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    let original = state.register_function(resolved.clone()).await.unwrap();
    let writes = resource_write_count(&fixture);
    let mut later = resolved;
    later.image = "different:latest".to_owned();
    assert!(matches!(
        state.register_function(later).await,
        Err(MutationError::Registry(RegistryError::Duplicate))
    ));
    assert_eq!(
        resource_write_count(&fixture),
        writes,
        "duplicate registration must not reach validation, provisioning or cleanup"
    );
    assert_eq!(state.get_function(FUNCTION).unwrap().image, original.image);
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
    let gate = Arc::new(Gate::new(2));
    fixture.push(
        "DELETE",
        SERVICE_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Status(500)),
        },
    );
    for path in [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.set_method_reply("DELETE", path, Reply::Status(200));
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
    let router = crate::api::router(state.clone());
    let request = |method, path, body| {
        Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap()
    };
    let assert_pending = |response: axum::response::Response| async move {
        assert_eq!(response.status().as_u16(), 409);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let error: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["error"], "FUNCTION_REMOVAL_PENDING");
        let message = error["message"].as_str().unwrap();
        for expected in [
            "'echo'",
            "[service/probe/fn-echo]",
            "retry DELETE /v1/functions/echo",
        ] {
            assert!(message.contains(expected), "{error}");
        }
    };
    let removing = tokio::spawn(router.clone().oneshot(request(
        "DELETE",
        "/v1/functions/echo",
        "",
    )));
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .any(|request| request.method == "DELETE" && request.path() == SERVICE_PATH)
    })
    .await;
    let scaling = tokio::spawn(router.clone().oneshot(request(
        "PUT",
        "/v1/functions/echo/replicas",
        r#"{"replicas":3}"#,
    )));
    wait_for_serialized_waiters(&state, 2).await;
    assert!(!scaling.is_finished());
    gate.arrive_and_wait().await;
    assert_pending(removing.await.unwrap().unwrap()).await;
    assert_pending(scaling.await.unwrap().unwrap()).await;
    for (method, path, body, expected) in [
        ("PATCH", "/v1/functions/echo", r#"{"timeoutMs":4000}"#, 409),
        ("POST", "/v1/functions/echo:invoke", r#"{"input":1}"#, 409),
        ("POST", "/v1/functions/echo:enqueue", r#"{"input":1}"#, 409),
        (
            "POST",
            "/v1/functions",
            r#"{"name":"echo","image":"unused","executionMode":"DEPLOYMENT","maxRetries":0}"#,
            409,
        ),
        ("DELETE", "/v1/functions/echo", "", 204),
        ("GET", "/v1/functions/echo", "", 404),
    ] {
        let response = router
            .clone()
            .oneshot(request(method, path, body))
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), expected, "{method} {path}");
        if expected == 409 {
            assert_pending(response).await;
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
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.method == "POST" && request.path() == DEPLOYMENT_COLLECTION)
            .count(),
        1
    );
    assert!(!requests.iter().any(|request| request.path() == SCALE_PATH));
    drop(router);
    drop(state);
    Arc::try_unwrap(provider).ok().unwrap().shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn no_successful_kubernetes_delete_still_fences_pending_mutation_retries() {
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
    fixture.set_method_reply("GET", SCALE_PATH, Reply::Json(200, scale_json(1)));
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Status(403));
    fixture.push("PUT", SCALE_PATH, Reply::Status(403));
    for path in [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.set_method_reply("DELETE", path, Reply::Status(403));
    }

    let catalog_path = managed_catalog_path(&fixture, "failed-delete-with-pending-mutations");
    let config = persistent_managed_config(catalog_path.clone());
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    let router = crate::api::router(state.clone());
    let call = |method, path, body| {
        router.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
    };
    let patch = || call("PATCH", "/v1/functions/echo", r#"{"timeoutMs":40000}"#);
    let scale = || call("PUT", "/v1/functions/echo/replicas", r#"{"replicas":3}"#);
    let delete = || call("DELETE", "/v1/functions/echo", "");
    assert_eq!(patch().await.unwrap().status().as_u16(), 500);
    assert_eq!(scale().await.unwrap().status().as_u16(), 500);

    let before = fixture.requests().len();
    let refused = delete().await.unwrap();
    assert_eq!(refused.status().as_u16(), 409);
    let body = axum::body::to_bytes(refused.into_body(), 4096)
        .await
        .unwrap();
    let error: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(error["error"], "FUNCTION_REMOVAL_PENDING");
    let attempted: Vec<_> = fixture
        .requests()
        .into_iter()
        .skip(before)
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path().to_owned())
        .collect();
    assert_eq!(attempted, [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH]);

    let persisted = std::fs::read(&catalog_path).unwrap();
    let saved: Value = serde_json::from_slice(&persisted).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["timeoutMs"], 40_000);
    assert_eq!(
        saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        3
    );
    let before = resource_write_count(&fixture);
    #[cfg(unix)]
    let inode = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(&catalog_path).unwrap().ino()
    };
    assert_eq!(patch().await.unwrap().status().as_u16(), 409);
    assert_eq!(scale().await.unwrap().status().as_u16(), 409);
    assert_eq!(resource_write_count(&fixture), before);
    assert_eq!(std::fs::read(&catalog_path).unwrap(), persisted);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(std::fs::metadata(&catalog_path).unwrap().ino(), inode);
    }

    for path in [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.set_method_reply("DELETE", path, Reply::Status(200));
    }
    assert_eq!(delete().await.unwrap().status().as_u16(), 204);
    assert!(state.list_functions().is_empty());
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn completing_one_pending_removal_preserves_other_recovery_records() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let path = managed_catalog_path(&fixture, "two-pending-removals");
    let document = json!({"schemaVersion":1,"functions":[
        recovered_managed_record(&fixture, "alpha", 1),
        recovered_managed_record(&fixture, "zebra", 1)
    ]});
    std::fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
    let config = persistent_managed_config(path.clone());
    let external = resolve(
        external_spec_for("external"),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    let read_names = || {
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        saved["functions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| record["spec"]["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };

    for (name, resource) in [("alpha", "fn-alpha"), ("zebra", "fn-zebra")] {
        fixture.set_method_reply("DELETE", &hpa_path_for(resource), Reply::Status(404));
        fixture.set_method_reply("DELETE", &deployment_path_for(resource), Reply::Status(404));
        fixture.push("DELETE", &service_path_for(resource), Reply::Status(500));
        fixture.set_method_reply("DELETE", &service_path_for(resource), Reply::Status(200));
        assert!(matches!(
            state.remove_function(name).await,
            Err(MutationError::Registry(
                RegistryError::RemovalPending { .. }
            ))
        ));
        assert!(state.get_function(name).is_none());
    }
    assert_eq!(read_names(), ["alpha", "zebra"]);
    state.register_function(external).await.unwrap();
    assert_eq!(read_names(), ["alpha", "external", "zebra"]);

    state.remove_function("alpha").await.unwrap();
    assert_eq!(read_names(), ["external", "zebra"]);
    assert!(matches!(
        state.dispatch_lookup("zebra"),
        crate::registry::DispatchLookup::RemovalPending { .. }
    ));
    state.remove_function("zebra").await.unwrap();
    assert_eq!(read_names(), ["external"]);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    std::fs::remove_file(path).unwrap();
}

fn retry_rollout(fixture: &Fixture) {
    // The failed PATCH left the original template visible until the retry.
    for _ in 0..2 {
        fixture.push(
            "GET",
            DEPLOYMENT_PATH,
            Reply::Json(
                200,
                deployment_json(&spec(Some(1), Some(30_000)), 1, 1, 1, 1),
            ),
        );
    }
    let mut rolled = deployment_json(&spec(Some(1), Some(50_000)), 1, 1, 2, 2);
    rolled["status"] =
        json!({"replicas":1,"updatedReplicas":1,"availableReplicas":1,"observedGeneration":2});
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, rolled));
    fixture.push_contains("GET","pods?&labelSelector=function%3Decho",Reply::Json(200,json!({
        "apiVersion":"v1","kind":"PodList","metadata":{},"items":[{"metadata":{},"status":{"podIP":"10.0.0.2"}}]
    })));
}

#[tokio::test]
async fn api_template_failure_is_visible_on_get() {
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
    let request = Request::patch("/v1/functions/echo")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"env":{"REVISION":"two"}}"#))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status().as_u16(), 409);
    let get = Request::get("/v1/functions/echo")
        .body(Body::empty())
        .unwrap();
    let response = router.oneshot(get).await.unwrap();
    assert_eq!(response.headers()["X-Nanofaas-Update-Pending"], "true");
    assert_eq!(state.get_function(FUNCTION).unwrap().env["REVISION"], "two");
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
}

#[tokio::test]
async fn api_patch_replays_failed_application_once() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![slice_json(
            "slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.2"], Some(true))],
            "1",
        )],
        vec![],
        None,
    );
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
        if status == 200 && deployment_patches(&fixture) == 1 {
            retry_rollout(&fixture);
        }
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
    assert!(
        fixture
            .requests()
            .iter()
            .any(|r| r.path().contains("pods?&labelSelector=function%3Decho") && r.method == "GET")
    );
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn delete_of_restored_foreign_backend_never_calls_kubernetes() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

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
    const FUNCTION_PATH: &str = "/v1/functions/echo";
    const REPLICA_PATH: &str = "/v1/functions/echo/replicas";
    const RESOURCES_PATH: &str = "/v1/functions/echo/resources";
    let router = crate::api::router(state.clone());
    let list = router
        .clone()
        .oneshot(Request::get("/v1/functions").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(list.status(), 200);
    let list = axum::body::to_bytes(list.into_body(), 4096).await.unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&list).unwrap(), json!([]));
    for (method, path, body, status, code) in [
        ("GET", FUNCTION_PATH, "", 404, "FUNCTION_NOT_FOUND"),
        ("GET", REPLICA_PATH, "", 409, "FUNCTION_APPLICATION_PENDING"),
        (
            "GET",
            RESOURCES_PATH,
            "",
            409,
            "FUNCTION_APPLICATION_PENDING",
        ),
        (
            "PUT",
            RESOURCES_PATH,
            r#"{"limits":{"cpu":2}}"#,
            409,
            "FUNCTION_APPLICATION_PENDING",
        ),
        (
            "PUT",
            REPLICA_PATH,
            r#"{"replicas":2}"#,
            409,
            "FUNCTION_APPLICATION_PENDING",
        ),
        (
            "PATCH",
            FUNCTION_PATH,
            r#"{"timeoutMs":40000}"#,
            409,
            "FUNCTION_APPLICATION_PENDING",
        ),
        (
            "POST",
            "/v1/functions/echo:invoke",
            r#"{"input":1}"#,
            409,
            "FUNCTION_APPLICATION_PENDING",
        ),
        ("DELETE", FUNCTION_PATH, "", 503, "SERVICE_UNAVAILABLE"),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{method} {path}: {response:?}");
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["error"],
            code,
            "{method} {path}"
        );
    }
    assert!(fixture.requests().is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    std::fs::remove_file(path).unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn restored_deployments_without_a_backend_never_enter_managed_dispatch() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    let path = managed_catalog_path(&fixture, "missing-backend");
    let cases = [
        ("omitted-backend", None),
        ("null-backend", Some(Value::Null)),
        ("empty-backend", Some(json!(""))),
        ("blank-backend", Some(json!(" "))),
    ];
    let records: Vec<_> = cases
        .iter()
        .map(|(name, backend)| {
            let mut record = recovered_managed_record(&fixture, name, 0);
            record["spec"]["scalingConfig"] =
                json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":3});
            let metadata = record["deploymentMetadata"].as_object_mut().unwrap();
            match backend {
                Some(backend) => metadata.insert("deploymentBackend".into(), backend.clone()),
                None => metadata.remove("deploymentBackend"),
            };
            record
        })
        .collect();
    let bytes = serde_json::to_vec(&json!({"schemaVersion":1,"functions":records})).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let state = AppState::new_with_managed_provider(
        persistent_managed_config(path.clone()),
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    assert!(state.list_functions().is_empty());
    for (name, _) in cases {
        for (method, tail, body) in [
            ("POST", ":invoke", r#"{"input":1}"#),
            ("GET", "/replicas", ""),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(format!("/v1/functions/{name}{tail}"))
                        .header("content-type", "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                409,
                "{method} {name}{tail}: {response:?}"
            );
            let body = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let error: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(error["error"], "FUNCTION_APPLICATION_PENDING");
            assert!(error["message"].as_str().unwrap().contains(&format!(
                "No managed deployment provider available for function '{name}'"
            )));
        }
    }
    assert!(fixture.requests().is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    std::fs::remove_file(path).unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn ineligible_invocations_skip_kubernetes_wake_up() {
    use crate::http_pool_fixture::{Fixture as Backend, Mode};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let backend = Backend::from_listener(Mode::Normal, pod_listener().await);
    let fixture = Fixture::start().await;
    let path = managed_catalog_path(&fixture, "wake-eligibility");
    set_initial_view(
        &fixture,
        vec![slice_json(
            "internal-ready",
            "fn-internal",
            vec![endpoint(&[&backend.addr.ip().to_string()], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let mut hpa = recovered_managed_record(&fixture, "hpa", 0);
    hpa["spec"]["scalingConfig"] = json!({"strategy":"HPA","minReplicas":0,"maxReplicas":3});
    fixture.set_method_reply(
        "GET",
        &hpa_path_for("fn-hpa"),
        Reply::Json(200, json!({
            "apiVersion":"autoscaling/v2",
            "kind":"HorizontalPodAutoscaler",
            "metadata":{"name":"fn-hpa"},
            "spec":{"minReplicas":0,"maxReplicas":3,
                    "scaleTargetRef":{"apiVersion":"apps/v1","kind":"Deployment","name":"fn-hpa"}}
        })),
    );
    let mut internal = recovered_managed_record(&fixture, "internal", 1);
    internal["spec"]["scalingConfig"] =
        json!({"strategy":"INTERNAL","minReplicas":1,"maxReplicas":3});
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({"schemaVersion":1,"functions":[hpa,internal]})).unwrap(),
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(
        persistent_managed_config(path.clone()),
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    wait_for_watch(&fixture, 1).await;
    assert_eq!(state.list_functions().len(), 2);
    for spec in [
        json!({"name":"local","image":"fixture:latest","executionMode":"ECHO"}),
        json!({
            "name":"external","image":"fixture:latest","executionMode":"EXTERNAL",
            "endpointUrl":format!("http://{}/external", backend.addr),
        }),
    ] {
        let config = state.config();
        let resolved = resolve(
            serde_json::from_value(spec).unwrap(),
            config.function_defaults,
            config.max_lifetime,
        )
        .unwrap();
        state.register_function(resolved).await.unwrap();
    }
    let router = crate::api::router(state.clone());
    let invoke = |name| {
        router.clone().oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":1}"#))
                .unwrap(),
        )
    };

    let restored = fixture.requests().len();
    assert_eq!(invoke("internal").await.unwrap().status(), 200);
    let requests = fixture.requests();
    let initial_readiness = &requests[restored..];
    if cfg!(any(
        feature = "k8s-deployment-provider",
        feature = "autoscaler"
    )) {
        assert_eq!(initial_readiness.len(), 1);
        assert_eq!(initial_readiness[0].method, "GET");
        assert_eq!(
            initial_readiness[0].path(),
            deployment_path_for("fn-internal")
        );
    } else {
        assert!(initial_readiness.is_empty());
    }

    let warm_start = requests.len();
    let no_replica = invoke("hpa").await.unwrap();
    assert_eq!(no_replica.status(), 503);
    let body = axum::body::to_bytes(no_replica.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["error"]["code"],
        "RUNTIME_HANDLER_SATURATED",
    );
    assert_eq!(fixture.requests().len(), warm_start);

    assert_eq!(invoke("local").await.unwrap().status(), 200);
    assert_eq!(invoke("external").await.unwrap().status(), 200);
    assert_eq!(invoke("internal").await.unwrap().status(), 200);
    assert_eq!(invoke("internal").await.unwrap().status(), 200);
    assert_eq!(fixture.requests().len(), warm_start);
    assert_eq!(
        backend.paths(),
        ["/invoke", "/external", "/invoke", "/invoke"]
    );

    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    std::fs::remove_file(path).unwrap();
    fixture.shutdown().await;
    backend.shutdown().await;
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
async fn startup_reconciles_managed_entries_in_name_order_and_restores_external_capacity() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let path = managed_catalog_path(&fixture, "recovery-order");
    let document = json!({"schemaVersion":1,"functions":[
        recovered_managed_record(&fixture, "zebra", 2),
        {"spec":external_spec_for("external")},
        recovered_managed_record(&fixture, "alpha", 0)
    ]});
    std::fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();

    let state = AppState::new_with_managed_provider(
        persistent_managed_config(path.clone()),
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    let requests = fixture.requests();
    let deployment_reads: Vec<_> = requests
        .iter()
        .filter(|request| request.path().starts_with(DEPLOYMENT_COLLECTION))
        .map(|request| (request.method.as_str(), request.path()))
        .collect();
    assert_eq!(
        deployment_reads,
        [
            ("GET", deployment_path_for("fn-alpha").as_str()),
            ("GET", deployment_path_for("fn-zebra").as_str()),
        ]
    );
    assert!(
        requests
            .iter()
            .all(|request| !request.path().contains("fn-external"))
    );
    assert_eq!(resource_write_count(&fixture), 0);

    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["name"], "alpha");
    assert_eq!(
        saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        0
    );
    assert_eq!(saved["functions"][1]["spec"]["name"], "external");
    assert!(saved["functions"][1]["deploymentMetadata"]["desiredReplicas"].is_null());
    assert_eq!(saved["functions"][2]["spec"]["name"], "zebra");
    assert_eq!(
        saved["functions"][2]["deploymentMetadata"]["desiredReplicas"],
        2
    );
    assert!(state.get_function("external").is_some());
    assert!(
        state
            .invocation()
            .capacity()
            .active_generation("external")
            .is_some()
    );
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    std::fs::remove_file(path).unwrap();
}

fn recovered_managed_record(fixture: &Fixture, name: &str, replicas: i32) -> Value {
    let mut spec = spec(Some(1), Some(30_000));
    spec.name = Some(name.into());
    let resource = resource_name(&spec);
    fixture.set_method_reply(
        "GET",
        &deployment_path_for(&resource),
        Reply::Json(200, deployment_json(&spec, replicas, replicas, 1, 1)),
    );
    fixture.set_method_reply(
        "GET",
        &service_path_for(&resource),
        Reply::Json(200, service_json(&spec)),
    );
    fixture.set_method_reply("GET", &hpa_path_for(&resource), Reply::Status(404));
    json!({"spec":spec,"deploymentMetadata":{
        "requestedExecutionMode":"DEPLOYMENT","effectiveExecutionMode":"DEPLOYMENT",
        "deploymentBackend":"k8s","desiredReplicas":replicas,
        "deploymentObjects":{"namespace":NAMESPACE,"deployment":resource,"service":resource}
    }})
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn catalog_mutations_replace_one_snapshot_at_declared_sizes() {
    use std::{fs, path::PathBuf, time::Instant};

    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    for size in [10, 1, 100, 1_000] {
        for operation in ["register", "update", "remove", "desired-replicas"] {
            let fixture = Fixture::start().await;
            set_initial_view(&fixture, vec![], vec![], None);
            let scratch = Scratch(managed_catalog_path(&fixture, "mutation-cost"));
            fs::create_dir(&scratch.0).unwrap();
            let path = scratch.0.join("functions.json");
            let managed = operation == "desired-replicas";
            let local = |name| {
                let mut function = spec(Some(1), Some(1_000));
                function.name = Some(name);
                function.execution_mode = Some(ExecutionMode::Echo);
                function
            };
            let functions: Vec<_> = (0..size)
                .map(|index| {
                    let name = if index == 0 {
                        FUNCTION.into()
                    } else {
                        format!("entry-{index}")
                    };
                    if managed {
                        recovered_managed_record(&fixture, &name, 1)
                    } else {
                        json!({"spec":local(name)})
                    }
                })
                .collect();
            fs::write(
                &path,
                serde_json::to_vec(&json!({"schemaVersion":1,"functions":functions})).unwrap(),
            )
            .unwrap();
            let config = persistent_managed_config(path.clone());
            let registration = resolve(
                local("new-function".into()),
                config.function_defaults,
                config.max_lifetime,
            )
            .unwrap();
            let update = serde_json::from_value(json!({"timeoutMs":2_000})).unwrap();
            let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
                .await
                .unwrap();
            assert_eq!(
                state.list_functions().len(),
                size,
                "{operation} at {size} entries: {:?}",
                state.dispatch_lookup(FUNCTION)
            );
            if managed {
                fixture.push("GET", SCALE_PATH, Reply::Json(200, scale_json(1)));
                fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(2)));
                fixture.push(
                    "GET",
                    DEPLOYMENT_PATH,
                    Reply::Json(
                        200,
                        deployment_json(&spec(Some(1), Some(30_000)), 2, 2, 2, 2),
                    ),
                );
            }

            let mut observer = watch_catalog_replacements(&scratch.0);
            let started = Instant::now();
            match operation {
                "register" => {
                    state.register_function(registration).await.unwrap();
                }
                "update" => {
                    state.update_function(FUNCTION, update).await.unwrap();
                }
                "remove" => {
                    state.remove_function(FUNCTION).await.unwrap();
                }
                "desired-replicas" => state.scale_function(FUNCTION, 2).await.unwrap(),
                _ => unreachable!(),
            }
            let duration = started.elapsed();
            state.join_catalog_mutations().await.unwrap();
            assert_one_catalog_replacement(&mut observer);
            let bytes = fs::read(&path).unwrap();
            let snapshot: Value = serde_json::from_slice(&bytes).unwrap();
            let functions = snapshot["functions"].as_array().unwrap();
            let by_name = |name| functions.iter().find(|row| row["spec"]["name"] == name);
            match operation {
                "register" => {
                    assert_eq!(functions.len(), size + 1);
                    assert!(by_name("new-function").is_some());
                }
                "remove" => {
                    assert_eq!(functions.len(), size - 1);
                    assert!(by_name(FUNCTION).is_none());
                }
                "update" => {
                    assert_eq!(functions.len(), size);
                    assert_eq!(by_name(FUNCTION).unwrap()["spec"]["timeoutMs"], 2_000);
                }
                "desired-replicas" => {
                    assert_eq!(functions.len(), size);
                    assert_eq!(
                        by_name(FUNCTION).unwrap()["deploymentMetadata"]["desiredReplicas"],
                        2
                    );
                    let requests = fixture.requests();
                    let mut scales = requests
                        .iter()
                        .filter(|request| request.method == "PUT" && request.path() == SCALE_PATH);
                    assert_eq!(scales.next().unwrap().json()["spec"]["replicas"], 2);
                    assert!(scales.next().is_none());
                }
                _ => unreachable!(),
            }
            if size != 10 {
                println!(
                    "CATALOG_COST operation={operation} size={size} serializedBytes={} durationNanos={} publications=1",
                    bytes.len(),
                    duration.as_nanos()
                );
            }
            state.begin_shutdown();
            state.join_shutdown().await.unwrap();
            fixture.shutdown().await;
        }
    }
}

#[cfg(target_os = "linux")]
fn watch_catalog_replacements(path: &std::path::Path) -> std::fs::File {
    use std::{
        ffi::CString,
        fs::File,
        io,
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::ffi::OsStrExt,
        },
    };

    let path = CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: inotify_init1 takes flags and returns a fresh descriptor on success.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    assert!(fd >= 0, "inotify_init1: {}", io::Error::last_os_error());
    // SAFETY: the successful call returned a new descriptor owned by this test.
    let watcher = unsafe { File::from_raw_fd(fd) };
    // SAFETY: the descriptor stays open and path is NUL-terminated for the call.
    let watch =
        unsafe { libc::inotify_add_watch(watcher.as_raw_fd(), path.as_ptr(), libc::IN_MOVED_TO) };
    assert!(
        watch >= 0,
        "inotify_add_watch: {}",
        io::Error::last_os_error()
    );
    watcher
}

#[cfg(target_os = "linux")]
fn assert_one_catalog_replacement(watcher: &mut std::fs::File) {
    use std::{ffi::CStr, io::Read, mem::size_of};

    let mut buffer = [0u8; 4096];
    let count = watcher
        .read(&mut buffer)
        .expect("catalog publication event");
    let header = size_of::<libc::inotify_event>();
    assert!(count >= header);
    // SAFETY: the successful read initialized at least one full event header.
    let event = unsafe {
        buffer
            .as_ptr()
            .cast::<libc::inotify_event>()
            .read_unaligned()
    };
    assert_eq!(event.mask, libc::IN_MOVED_TO);
    assert_eq!(
        count,
        header + event.len as usize,
        "more than one publication event"
    );
    assert_eq!(
        CStr::from_bytes_until_nul(&buffer[header..count])
            .unwrap()
            .to_bytes(),
        b"functions.json"
    );
    assert_eq!(
        watcher.read(&mut buffer).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(unix)]
#[tokio::test]
async fn startup_fails_if_the_reconciled_catalog_cannot_be_saved() {
    use std::{fs, os::unix::fs::PermissionsExt};

    if unsafe { libc::geteuid() } == 0 {
        eprintln!("skipping: chmod-based save refusal is not meaningful as root");
        return;
    }
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let dir = managed_catalog_path(&fixture, "recovery-save-failure");
    fs::create_dir(&dir).unwrap();
    let path = dir.join("functions.json");
    let document = json!({"schemaVersion":1,"functions":[
        recovered_managed_record(&fixture, "echo", 0)
    ]});
    let saved = serde_json::to_vec(&document).unwrap();
    fs::write(&path, &saved).unwrap();

    fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
    let provider = Arc::new(provider(&fixture));
    let result = AppState::new_with_managed_provider(
        persistent_managed_config(path.clone()),
        Arc::clone(&provider),
    )
    .await;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    let error = match result {
        Err(crate::state::AppStateError::Catalog(error)) => error,
        Err(other) => panic!("expected a catalog error, got {other}"),
        Ok(_) => panic!("startup published state after a failed catalog write"),
    };
    assert!(
        error.starts_with("function catalog write failed before commit:"),
        "{error}"
    );
    let requests = fixture.requests();
    assert!(
        requests
            .iter()
            .any(|request| request.path() == DEPLOYMENT_PATH)
    );
    assert!(requests.iter().any(|request| request.path() == HPA_PATH));
    assert_eq!(resource_write_count(&fixture), 0);
    assert_eq!(fs::read(&path).unwrap(), saved);
    provider.shutdown().await;
    fixture.shutdown().await;
    fs::remove_file(path).unwrap();
    fs::remove_dir(dir).unwrap();
}

#[tokio::test]
async fn replica_routes_reject_missing_and_external_functions_without_provider_io() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    let path = managed_catalog_path(&fixture, "invalid-replica-target");
    let config = persistent_managed_config(path.clone());
    let external = resolve(
        external_spec_for("echo"),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(external).await.unwrap();
    let catalog = std::fs::read(&path).unwrap();
    let router = crate::api::router(state.clone());
    for (name, status, error, message) in [
        (
            "nonexistent",
            404,
            "FUNCTION_NOT_FOUND",
            "Function not found",
        ),
        (
            "echo",
            400,
            "BAD_REQUEST",
            "Function 'echo' is not in DEPLOYMENT mode",
        ),
    ] {
        for (method, body) in [("GET", ""), ("PUT", r#"{"replicas":3}"#)] {
            let uri = format!("/v1/functions/{name}/replicas");
            let request = Request::builder()
                .method(method)
                .uri(&uri)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status().as_u16(), status, "{method} {uri}");
            assert_eq!(response.headers()["content-type"], "application/json");
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes).unwrap(),
                json!({"error": error, "message": message}),
                "{method} {uri}"
            );
        }
    }
    assert_eq!(std::fs::read(&path).unwrap(), catalog);
    assert!(fixture.requests().is_empty());
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn replica_route_accepts_zero_and_persists_the_requested_count() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let initial = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &initial);
    let path = managed_catalog_path(&fixture, "replica-scale-zero");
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
    fixture.set_method_reply("GET", SCALE_PATH, Reply::Json(200, scale_json(1)));
    fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(0)));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 0, 0, 2, 2)),
    );

    let response = crate::api::router(state.clone())
        .oneshot(
            Request::put("/v1/functions/echo/replicas")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"replicas":0}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"function":"echo", "replicas":0})
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        0
    );
    let puts: Vec<_> = fixture
        .requests()
        .into_iter()
        .filter(|request| request.method == "PUT" && request.path() == SCALE_PATH)
        .collect();
    assert_eq!(puts.len(), 1);
    assert_eq!(puts[0].json()["spec"]["replicas"], 0);

    let remote_reads_and_writes = || {
        fixture
            .requests()
            .iter()
            .filter(|request| matches!(request.path(), SCALE_PATH | DEPLOYMENT_PATH))
            .count()
    };
    let requests_before = remote_reads_and_writes();
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    state.scale_function(FUNCTION, 0).await.unwrap();
    assert_eq!(remote_reads_and_writes(), requests_before);
    assert!(matches!(
        state.scale_function(FUNCTION, 1).await,
        Err(MutationError::SaveFailed(_))
    ));
    assert_eq!(remote_reads_and_writes(), requests_before);
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap(),
        saved
    );
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    std::fs::remove_file(path).unwrap();
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn wake_up_waits_for_downscale_and_rejects_an_old_sample_during_readiness() {
    use crate::http_pool_fixture::{Fixture as Backend, Mode};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let backend = Backend::from_listener(Mode::Normal, pod_listener().await);
    let fixture = Fixture::start().await;
    let address = backend.addr.ip().to_string();
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-pod",
            RESOURCE_NAME,
            vec![endpoint(&[&address], Some(true))],
            "1",
        )],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let mut initial = spec(Some(1), Some(30_000));
    initial.max_retries = Some(0);
    initial.scaling_config = Some(
        serde_json::from_value(json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":2}))
            .unwrap(),
    );
    provision_replies(&fixture, &initial);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    let path = managed_catalog_path(&fixture, "wake-after-downscale");
    let config = Config {
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        admission_profile: crate::config::AdmissionProfile::Direct,
        ..persistent_managed_config(path.clone())
    };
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
    fixture.push("GET", SCALE_PATH, Reply::Json(200, scale_json(0)));
    fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(1)));
    state.scale_function(FUNCTION, 1).await.unwrap();

    let old_sample = state.autoscale_target(FUNCTION).unwrap();
    let generation = old_sample.generation.clone();
    let catalog = state
        .invocation()
        .wake_up_catalog
        .get()
        .and_then(std::sync::Weak::upgrade)
        .unwrap();
    let before = fixture.requests().len();
    let written_replicas = || {
        fixture.requests()[before..]
            .iter()
            .filter(|r| r.method == "PUT" && r.path() == SCALE_PATH)
            .map(|r| r.json()["spec"]["replicas"].as_i64().unwrap())
            .collect::<Vec<_>>()
    };
    let held = Arc::new(Gate::new(2));
    fixture.push("GET", SCALE_PATH, Reply::Json(200, scale_json(1)));
    fixture.push(
        "PUT",
        SCALE_PATH,
        Reply::Gate {
            gate: Arc::clone(&held),
            response: Box::new(Reply::Json(200, scale_json(0))),
        },
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 0, 0, 2, 2)),
    );
    fixture.push("GET", SCALE_PATH, Reply::Json(200, scale_json(0)));
    fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(1)));

    let downscale_state = state.clone();
    let queued_sample = state.autoscale_target(FUNCTION).unwrap();
    let downscale =
        tokio::spawn(async move { downscale_state.autoscale(queued_sample, 0, false).await });
    wait_until(Duration::from_secs(2), || written_replicas() == [0]).await;

    let app = crate::api::router(state.clone());
    let invoke = || {
        app.clone().oneshot(
            Request::post("/v1/functions/echo:invoke")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":1}"#))
                .unwrap(),
        )
    };
    assert_eq!(invoke().await.unwrap().status(), 429);
    assert!(backend.paths().is_empty());

    let waking_catalog = Arc::clone(&catalog);
    let waking_generation = generation.clone();
    let waking = tokio::spawn(async move {
        waking_catalog
            .wake_up(
                &waking_generation,
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await
    });
    wait_for_serialized_waiters(&state, 2).await;
    assert!(!waking.is_finished());
    assert_eq!(written_replicas(), [0]);

    tokio::time::timeout(Duration::from_secs(2), held.arrive_and_wait())
        .await
        .expect("release the accepted downscale write");
    tokio::time::timeout(Duration::from_secs(2), async {
        downscale.await.unwrap().unwrap();
        waking.await.unwrap().unwrap();
    })
    .await
    .expect("both accepted scale transitions should drain");
    let (desired, readiness) = catalog.wake_up_target(&generation).unwrap();
    assert_eq!(desired, 1);
    assert!(readiness.unwrap().awaiting_ready());
    assert_eq!(written_replicas(), [0, 1]);
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(
        saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        1
    );

    assert!(matches!(
        state.autoscale(old_sample, 0, false).await,
        Err(MutationError::Provider)
    ));
    assert_eq!(written_replicas(), [0, 1]);
    assert!(backend.paths().is_empty());

    let response = tokio::time::timeout(Duration::from_secs(2), invoke())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), 200, "{response:?}");
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["status"],
        "success"
    );
    assert_eq!(catalog.wake_up_target(&generation), Some((1, None)));
    assert_eq!(backend.paths(), ["/invoke"]);
    assert_eq!(written_replicas(), [0, 1]);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    backend.shutdown().await;
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn wake_up_publication_rejects_a_captured_target_after_removal_or_shutdown() {
    for close in [false, true] {
        let fixture = Fixture::start().await;
        set_initial_view(&fixture, vec![], vec![], None);
        let mut initial = spec(Some(1), Some(30_000));
        initial.scaling_config = Some(
            serde_json::from_value(json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":2}))
                .unwrap(),
        );
        provision_replies(&fixture, &initial);
        let path = managed_catalog_path(&fixture, "retired-wake-publication");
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
        state.register_function(resolved.clone()).await.unwrap();
        let old_sample = state.autoscale_target(FUNCTION).unwrap();
        let old = old_sample.generation.clone();
        let capacity = state.invocation().capacity();
        let catalog = state
            .invocation()
            .wake_up_catalog
            .get()
            .and_then(std::sync::Weak::upgrade)
            .unwrap();
        assert_eq!(catalog.wake_up_target(&old), Some((0, None)));

        let (release, paused) = tokio::sync::oneshot::channel();
        let waking = async {
            paused.await.unwrap();
            catalog
                .wake_up(&old, tokio::time::Instant::now() + Duration::from_secs(5))
                .await
        };
        let mut waking = std::pin::pin!(waking);
        assert!(futures_util::poll!(&mut waking).is_pending());

        if close {
            state.begin_shutdown();
        } else {
            for resource in [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH] {
                fixture.push("DELETE", resource, Reply::Status(200));
            }
            state.remove_function(FUNCTION).await.unwrap();
            assert!(capacity.active_generation(FUNCTION).is_none());
        }

        let saved = std::fs::read(&path).unwrap();
        let requests_before = fixture.requests().len();
        release.send(()).unwrap();
        let result = waking.await;
        if close {
            assert!(matches!(result, Err(MutationError::Closed)));
        } else {
            assert!(matches!(result, Err(MutationError::Provider)));
            assert!(matches!(
                state.autoscale(old_sample, 0, false).await,
                Err(MutationError::Registry(RegistryError::NotFound))
            ));
        }
        assert_eq!(capacity.deployment_wake_up_metrics().tracked, 0);
        wait_for_serialized_waiters(&state, 0).await;
        assert_eq!(std::fs::read(&path).unwrap(), saved);
        assert!(
            fixture.requests()[requests_before..]
                .iter()
                .all(|r| r.path() != SCALE_PATH)
        );

        if !close {
            provision_replies(&fixture, &initial);
            state.register_function(resolved).await.unwrap();
            let replacement = capacity.active_generation(FUNCTION).unwrap();
            assert_ne!(replacement, old);
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            assert!(matches!(
                catalog.wake_up(&old, deadline).await,
                Err(MutationError::Provider)
            ));
            assert_eq!(catalog.wake_up_target(&replacement), Some((0, None)));
            fixture.push("GET", SCALE_PATH, Reply::Json(200, scale_json(0)));
            fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(1)));
            fixture.push(
                "GET",
                DEPLOYMENT_PATH,
                Reply::Json(200, deployment_json(&initial, 1, 0, 2, 1)),
            );
            catalog.wake_up(&replacement, deadline).await.unwrap();
            let writes: Vec<_> = fixture.requests()[requests_before..]
                .iter()
                .filter(|r| r.method == "PUT" && r.path() == SCALE_PATH)
                .map(|r| r.json()["spec"]["replicas"].clone())
                .collect();
            assert_eq!(writes, [json!(1)]);
            assert_eq!(capacity.deployment_wake_up_metrics().tracked, 0);
        }
        state.begin_shutdown();
        state.join_catalog_mutations().await.unwrap();
        state.join_shutdown().await.unwrap();
        fixture.shutdown().await;
        std::fs::remove_file(path).unwrap();
    }
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn queued_wake_up_checks_the_generation_after_a_serialized_removal() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let mut initial = spec(Some(1), Some(30_000));
    initial.scaling_config = Some(
        serde_json::from_value(json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":2}))
            .unwrap(),
    );
    provision_replies(&fixture, &initial);
    let path = managed_catalog_path(&fixture, "queued-wake-publication");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let unrelated = resolve(
        serde_json::from_value(
            json!({"name":"local","image":"local:fixture","executionMode":"ECHO"}),
        )
        .unwrap(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    let capacity = state.invocation().capacity();
    let old = capacity.active_generation(FUNCTION).unwrap();
    let catalog = state
        .invocation()
        .wake_up_catalog
        .get()
        .and_then(std::sync::Weak::upgrade)
        .unwrap();

    let pause = crate::catalog_coordinator::TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    let blocker = tokio::spawn({
        let state = state.clone();
        async move { state.register_function(unrelated).await }
    });
    for path in [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.set_method_reply("DELETE", path, Reply::Status(200));
    }
    let wait_for_admissions = |used| {
        let state = &state;
        async move {
            while state.catalog_available_admissions()
                != crate::catalog_coordinator::MAX_PENDING_MUTATIONS - used
            {
                tokio::task::yield_now().await;
            }
        }
    };
    let queued = tokio::time::timeout(Duration::from_secs(2), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
        let removal = tokio::spawn({
            let state = state.clone();
            async move { state.remove_function(FUNCTION).await }
        });
        wait_for_admissions(2).await;
        let wake = tokio::spawn({
            let catalog = Arc::clone(&catalog);
            let old = old.clone();
            async move {
                catalog
                    .wake_up(&old, tokio::time::Instant::now() + Duration::from_secs(5))
                    .await
            }
        });
        wait_for_admissions(3).await;
        (
            removal,
            wake,
            capacity.active_generation(FUNCTION),
            capacity.deployment_wake_up_metrics(),
        )
    })
    .await;
    pause.release();
    let (removal, wake, while_queued, pending) =
        queued.expect("DELETE and wake must be queued before the save resumes");
    assert_eq!(while_queued, Some(old));
    assert_eq!(pending.tracked, 0);
    blocker.await.unwrap().unwrap();
    removal.await.unwrap().unwrap();
    assert!(matches!(wake.await.unwrap(), Err(MutationError::Provider)));
    assert!(capacity.active_generation(FUNCTION).is_none());
    assert_eq!(capacity.deployment_wake_up_metrics().tracked, 0);
    assert!(
        fixture
            .requests()
            .iter()
            .all(|request| request.path() != SCALE_PATH)
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    std::fs::remove_file(path).unwrap();
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn deletion_waits_for_an_accepted_wake_scale_then_retires_before_cleanup() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let mut initial = spec(Some(2), Some(20_000));
    initial.max_retries = Some(0);
    initial.scaling_config = Some(
        serde_json::from_value(json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":2}))
            .unwrap(),
    );
    provision_replies(&fixture, &initial);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 0, 0, 1, 1)),
    );
    let path = managed_catalog_path(&fixture, "remove-during-wake-scale");
    let config = Config {
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        admission_profile: crate::config::AdmissionProfile::Direct,
        ..persistent_managed_config(path.clone())
    };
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
    let capacity = state.invocation().capacity();
    let generation = capacity.active_generation(FUNCTION).unwrap();
    let app = crate::api::router(state.clone());
    let invoke = |timeout| {
        app.clone().oneshot(
            Request::post("/v1/functions/echo:invoke")
                .header("content-type", "application/json")
                .header("X-Timeout-Ms", timeout)
                .body(Body::from(r#"{"input":1}"#))
                .unwrap(),
        )
    };

    let scale = Arc::new(Gate::new(2));
    let deletion = Arc::new(Gate::new(2));
    fixture.push("GET", SCALE_PATH, Reply::Json(200, scale_json(0)));
    fixture.push(
        "PUT",
        SCALE_PATH,
        Reply::Gate {
            gate: Arc::clone(&scale),
            response: Box::new(Reply::Json(200, scale_json(1))),
        },
    );
    let before = fixture.requests().len();
    fixture.push(
        "DELETE",
        HPA_PATH,
        Reply::Gate {
            gate: Arc::clone(&deletion),
            response: Box::new(Reply::Status(200)),
        },
    );
    for resource in [SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.push("DELETE", resource, Reply::Status(200));
    }

    let waking = tokio::spawn(invoke("5000"));
    let has_request = |method, path| {
        fixture.requests()[before..]
            .iter()
            .any(|request| request.method == method && request.path() == path)
    };
    wait_until(Duration::from_secs(2), || has_request("PUT", SCALE_PATH)).await;
    let remove = tokio::spawn(
        app.clone().oneshot(
            Request::delete("/v1/functions/echo")
                .body(Body::empty())
                .unwrap(),
        ),
    );
    wait_for_serialized_waiters(&state, 2).await;
    assert!(!remove.is_finished());
    assert!(!has_request("DELETE", HPA_PATH));
    assert_eq!(
        capacity.active_generation(FUNCTION),
        Some(generation.clone())
    );
    assert_eq!(capacity.deployment_wake_up_metrics().waiting, 1);
    assert_eq!(capacity.deployment_wake_up_metrics().tracked, 1);
    let waiting = invoke("300").await.unwrap();
    assert_eq!(waiting.status(), 408, "{waiting:?}");

    tokio::time::timeout(Duration::from_secs(2), scale.arrive_and_wait())
        .await
        .expect("release the accepted wake-up write");
    wait_until(Duration::from_secs(2), || has_request("DELETE", HPA_PATH)).await;
    assert!(!remove.is_finished());
    assert!(capacity.active_generation(FUNCTION).is_none());
    assert_eq!(capacity.deployment_wake_up_metrics().waiting, 0);
    assert_eq!(capacity.deployment_wake_up_metrics().tracked, 0);
    let rejected = invoke("300").await.unwrap();
    assert_eq!(rejected.status(), 404, "{rejected:?}");

    tokio::time::timeout(Duration::from_secs(2), deletion.arrive_and_wait())
        .await
        .expect("release the provider cleanup");
    let removed = tokio::time::timeout(Duration::from_secs(2), remove)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(removed.status(), 204, "{removed:?}");
    let waking = tokio::time::timeout(Duration::from_secs(2), waking)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let body = axum::body::to_bytes(waking.into_body(), 4096)
        .await
        .unwrap();
    let result: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["error"]["code"], "DEPLOYMENT_WAKE_UP_FAILED");
    wait_for_serialized_waiters(&state, 0).await;
    assert_eq!(state.invocation_snapshot().executions_global, 0);
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["functions"], json!([]));
    let requests = fixture.requests();
    let writes: Vec<_> = requests[before..]
        .iter()
        .filter(|request| request.method == "PUT" || request.method == "DELETE")
        .map(|request| (request.method.as_str(), request.path()))
        .collect();
    assert_eq!(
        writes,
        [
            ("PUT", SCALE_PATH),
            ("DELETE", HPA_PATH),
            ("DELETE", SERVICE_PATH),
            ("DELETE", DEPLOYMENT_PATH),
        ]
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn expired_managed_invocation_releases_its_input_without_losing_the_wake_transition() {
    expire_waiters_on_a_shared_wake_transition(false).await;
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn each_managed_invocation_deadline_releases_only_its_readiness_wait() {
    expire_waiters_on_a_shared_wake_transition(true).await;
}

#[cfg(feature = "autoscaler")]
async fn expire_waiters_on_a_shared_wake_transition(expire_successor: bool) {
    use crate::http_pool_fixture::{Fixture as Backend, Mode};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    const LIMIT: Duration = Duration::from_secs(5);
    let backend = Backend::from_listener(Mode::Normal, pod_listener().await);
    let kube = Fixture::start().await;
    let backend_ip = backend.addr.ip().to_string();
    set_initial_view(
        &kube,
        vec![slice_json(
            "echo-pod",
            RESOURCE_NAME,
            vec![endpoint(&[&backend_ip], Some(true))],
            "1",
        )],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let mut initial = spec(Some(2), Some(20_000));
    initial.max_retries = Some(0);
    initial.scaling_config = Some(
        serde_json::from_value(json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":2}))
            .unwrap(),
    );
    provision_replies(&kube, &initial);
    let path = managed_catalog_path(&kube, "expiry-during-readiness");
    let config = Config {
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        admission_profile: crate::config::AdmissionProfile::Direct,
        autoscaler_poll_interval: Duration::from_secs(3600),
        deployment_wake_up_poll_interval: Duration::from_millis(10),
        deployment_wake_up_timeout: Duration::from_secs(20),
        ..persistent_managed_config(path.clone())
    };
    let resolved = resolve(
        initial.clone(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&kube)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();

    // The cold status read succeeds at zero. The first readiness probe after
    // scale-up holds the connection until the originating invocation expires.
    let first_read_closed = Arc::new(AtomicUsize::new(0));
    let second_read = Arc::new(Gate::new(2));
    let second_read_closed = Arc::new(AtomicUsize::new(0));
    kube.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 0, 0, 1, 1)),
    );
    // The catalog's scale operation verifies the write with a Deployment GET.
    // Hold the invocation-owned probe after that verification returns.
    kube.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 0, 2, 1)),
    );
    kube.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::HoldWithCounter(Arc::clone(&first_read_closed)),
    );
    let held = if expire_successor {
        Reply::HoldWithCounter(Arc::clone(&second_read_closed))
    } else {
        Reply::Gate {
            gate: Arc::clone(&second_read),
            response: Box::new(Reply::Json(200, deployment_json(&initial, 1, 1, 2, 2))),
        }
    };
    kube.push("GET", DEPLOYMENT_PATH, held);
    kube.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 2, 2)),
    );
    kube.push("GET", SCALE_PATH, Reply::Json(200, scale_json(0)));
    kube.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(1)));

    let router = crate::api::router(state.clone());
    let invoke = |body: &'static str| {
        router.clone().oneshot(
            Request::post("/v1/functions/echo:invoke")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
    };
    let readiness_reads = || {
        kube.requests()
            .iter()
            .skip_while(|r| r.method != "PUT" || r.path() != SCALE_PATH)
            .filter(|r| r.method == "GET" && r.path() == DEPLOYMENT_PATH)
            .skip(1)
            .count()
    };
    let first = tokio::spawn(invoke(r#"{"input":11}"#));
    tokio::time::timeout(LIMIT, async {
        while readiness_reads() == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("first caller must wait inside the readiness GET");
    let first_owner = state.invocation_snapshot();
    assert!(first_owner.input_bytes_global > 0);

    let shared = state.invocation();
    let second = tokio::spawn(invoke(r#"{"input":22}"#));
    tokio::time::timeout(LIMIT, async {
        while {
            let snapshot = state.invocation_snapshot();
            snapshot.executions_global != 2
                || snapshot.input_references < 2 * first_owner.input_references
        } {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("both callers must reach the same wake transition");
    assert_eq!(readiness_reads(), 1);
    assert!(backend.paths().is_empty());
    let before = state.invocation_snapshot();
    assert_eq!(before.executions_global, 2);

    let expired = shared.sweep_at_first_execution_deadline_for_test();
    let after = state.invocation_snapshot();
    assert_eq!(after.executions_global, 1);
    assert_eq!(after.input_bytes_global, before.input_bytes_global);
    assert_eq!(first_read_closed.load(Ordering::SeqCst), 0);
    let first = tokio::time::timeout(LIMIT, first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.headers()["x-execution-id"], expired);
    let body = axum::body::to_bytes(first.into_body(), 4096).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "EXECUTION_EXPIRED");

    tokio::time::timeout(LIMIT, async {
        while first_read_closed.load(Ordering::SeqCst) != 1
            || readiness_reads() != 2
            || state.invocation_snapshot().input_bytes_global
                != before.input_bytes_global - first_owner.input_bytes_global
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected one surviving input and one replacement readiness read: closed={}, reads={}, first_bytes={}, before_bytes={}, current={:?}, second_finished={}",
            first_read_closed.load(Ordering::SeqCst),
            readiness_reads(),
            first_owner.input_bytes_global,
            before.input_bytes_global,
            state.invocation_snapshot(),
            second.is_finished(),
        )
    });
    assert!(!second.is_finished());
    assert!(backend.paths().is_empty());
    assert_eq!(shared.capacity().deployment_wake_up_metrics().waiting, 1);
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        1
    );

    let recovered = if expire_successor {
        assert_eq!(second_read_closed.load(Ordering::SeqCst), 0);
        let expired_successor = shared.sweep_at_first_execution_deadline_for_test();
        assert_ne!(expired, expired_successor);
        let second = tokio::time::timeout(LIMIT, second)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(second.headers()["x-execution-id"], expired_successor);
        let body = axum::body::to_bytes(second.into_body(), 4096)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], "EXECUTION_EXPIRED");
        wait_until(LIMIT, || {
            second_read_closed.load(Ordering::SeqCst) == 1
                && shared.capacity().deployment_wake_up_metrics().waiting == 0
                && state.invocation_snapshot().input_bytes_global == 0
        })
        .await;
        assert_eq!(first_read_closed.load(Ordering::SeqCst), 1);
        assert_eq!(readiness_reads(), 2);
        assert!(backend.paths().is_empty());
        let next = tokio::time::timeout(LIMIT, invoke(r#"{"input":33}"#))
            .await
            .unwrap()
            .unwrap();
        assert_ne!(next.headers()["x-execution-id"], expired_successor);
        next
    } else {
        tokio::time::timeout(LIMIT, second_read.arrive_and_wait())
            .await
            .unwrap();
        tokio::time::timeout(LIMIT, second)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    };
    assert_ne!(recovered.headers()["x-execution-id"], expired);
    let body = axum::body::to_bytes(recovered.into_body(), 4096)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["status"], "success", "{body}");
    assert_eq!(backend.paths(), ["/invoke"]);
    assert_eq!(
        kube.requests()
            .iter()
            .filter(|r| r.method == "PUT" && r.path() == SCALE_PATH)
            .count(),
        1
    );
    assert_eq!(readiness_reads(), if expire_successor { 3 } else { 2 });
    assert_eq!(shared.capacity().deployment_wake_up_metrics().waiting, 0);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    assert_eq!(state.invocation_snapshot().input_bytes_global, 0);
    kube.shutdown().await;
    backend.shutdown().await;
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn replica_status_and_dispatch_remain_available_during_scale() {
    let fixture = Fixture::start().await;
    let slice = slice_json(
        "echo-pod",
        RESOURCE_NAME,
        vec![endpoint(&["127.0.0.1"], Some(true))],
        "1",
    );
    set_initial_view(&fixture, vec![slice], vec![], None);
    let initial = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &initial);
    let path = managed_catalog_path(&fixture, "read-during-scale");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(
        initial.clone(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let provider = Arc::new(provider(&fixture));
    let state = AppState::new_with_managed_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();

    let gate = Arc::new(Gate::new(2));
    fixture.set_method_reply("GET", SCALE_PATH, Reply::Json(200, scale_json(1)));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    fixture.push(
        "PUT",
        SCALE_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, scale_json(3))),
        },
    );
    let scaling = {
        let state = state.clone();
        tokio::spawn(async move { state.scale_function(FUNCTION, 3).await })
    };
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .any(|request| request.method == "PUT" && request.path() == SCALE_PATH)
    })
    .await;
    let observed = tokio::time::timeout(
        Duration::from_secs(2),
        state.replica_counts(FUNCTION, crate::replica_reads::ReadPath::Freshness),
    )
    .await;
    let admitted = provider.acquire(FUNCTION).is_some_and(|mut lease| {
        let accepted = lease.mark_dispatched();
        lease.release();
        accepted
    });
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(!scaling.is_finished());
    gate.arrive_and_wait().await;
    assert_eq!(
        observed
            .expect("reads must not wait for the pending write")
            .unwrap(),
        (1, 1)
    );
    assert!(admitted, "the already ready replica stays dispatchable");
    assert_eq!(
        saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        3
    );
    scaling.await.unwrap().unwrap();

    #[cfg(all(unix, offload_one_shot))]
    {
        let target = state
            .invocation()
            .capacity()
            .active_generation(FUNCTION)
            .unwrap();
        let writes = resource_write_count(&fixture);
        assert!(matches!(
            state
                .prepare_one_shot_replicas(
                    target,
                    1,
                    0,
                    tokio::time::Instant::now() + Duration::from_secs(2)
                )
                .await,
            Err(MutationError::Provider)
        ));
        assert_eq!(resource_write_count(&fixture), writes);
        assert!(provider.acquire(FUNCTION).is_some());
    }

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    std::fs::remove_file(path).unwrap();
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn autoscaler_skips_an_unreadable_deployment_and_scales_its_healthy_sibling() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![
            slice_json(
                "echo-slice",
                RESOURCE_NAME,
                vec![endpoint(&["10.0.0.1"], Some(true))],
                "1",
            ),
            slice_json(
                "fallback-slice",
                "fn-fallback",
                vec![endpoint(&["10.0.0.2"], Some(true))],
                "2",
            ),
        ],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let config = Config {
        experimental_in_memory: true,
        autoscaler_poll_interval: Duration::from_millis(10),
        ..Config::default()
    };
    let state = AppState::new_with_managed_provider(config.clone(), Arc::new(provider(&fixture)))
        .await
        .unwrap();
    let unreadable = deployment_path_for("fn-unreadable");
    for (name, minimum, metrics) in [
        (FUNCTION, 1, json!([{"type": "queue_depth", "target": "5"}])),
        (
            "fallback",
            1,
            json!([{"type": "queue_depth", "target": null}]),
        ),
        ("unreadable", 2, json!([])),
    ] {
        let mut initial = spec_for(name, Some(4), Some(30_000));
        initial.scaling_config = Some(
            serde_json::from_value(json!({
                "strategy": "INTERNAL", "minReplicas": minimum, "maxReplicas": 10,
                "metrics": metrics
            }))
            .unwrap(),
        );
        provision_replies(&fixture, &initial);
        let resource = resource_name(&initial);
        fixture.set_method_reply(
            "GET",
            &deployment_path_for(&resource),
            Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
        );
        let scale_path = format!("{}/scale", deployment_path_for(&resource));
        let mut scale = scale_json(1);
        scale["metadata"]["name"] = json!(resource);
        fixture.set_method_reply("GET", &scale_path, Reply::Json(200, scale.clone()));
        fixture.set_method_reply("PUT", &scale_path, Reply::Json(200, scale));
        let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
        state.register_function(resolved).await.unwrap();
        state.scale_function(name, 1).await.unwrap();
        assert!(state.autoscale_target(name).is_some());
    }

    // Publish real reservations but keep them ineligible for dispatch while
    // the autoscaler samples the two queue depths from the Java fixture.
    let not_before = std::time::Instant::now() + Duration::from_secs(60);
    for (name, total) in [("fallback", 10), (FUNCTION, 15)] {
        assert_eq!(
            state
                .replica_counts(name, crate::replica_reads::ReadPath::Freshness)
                .await
                .unwrap(),
            (1, 1)
        );
        let generation = state
            .invocation()
            .capacity()
            .active_generation(name)
            .unwrap();
        for index in 0..total {
            let id = format!("{name}-{index}");
            let owner = Arc::new(
                state
                    .invocation()
                    .admit_execution(name, generation.id, 1)
                    .unwrap(),
            );
            let input = owner.retain_queued_input().unwrap();
            let (sender, _) = tokio::sync::mpsc::channel(1);
            let ticket = crate::queue::QueuedTicket::new(input, owner, sender);
            assert!(
                state
                    .queue()
                    .enqueue(&id, 1, generation.clone(), not_before, ticket, total)
                    .is_ok()
            );
        }
        assert_eq!(state.queue().reserved_counts()[name], total);
    }

    fixture.set_method_reply("GET", &unreadable, Reply::Status(403));
    fixture.set_method_reply("PUT", SCALE_PATH, Reply::Json(200, scale_json(3)));
    let before_start = fixture.requests().len();
    state.start_background();
    wait_until(Duration::from_secs(2), || {
        let requests = fixture.requests();
        let live = &requests[before_start..];
        live.iter()
            .filter(|request| request.method == "GET" && request.path() == unreadable)
            .count()
            >= 2
            && live
                .iter()
                .any(|request| request.method == "PUT" && request.path() == SCALE_PATH)
            && state
                .invocation()
                .capacity()
                .scaling_decision_snapshot()
                .contains_key("fallback")
    })
    .await;

    let decisions = state.invocation().capacity().scaling_decision_snapshot();
    assert_eq!(decisions[FUNCTION].desired_replicas, 3);
    assert_eq!(decisions[FUNCTION].max_ratio, 3.0);
    assert_eq!(decisions["fallback"].desired_replicas, 1);
    assert_eq!(decisions["fallback"].max_ratio, 0.2);
    assert!(!decisions.contains_key("unreadable"));
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    let requests = fixture.requests();
    let writes: Vec<_> = requests[before_start..]
        .iter()
        .filter(|request| request.method == "PUT" || request.method == "PATCH")
        .collect();
    assert_eq!(writes.len(), 1, "{writes:?}");
    assert_eq!(writes[0].path(), SCALE_PATH);
    assert_eq!(writes[0].json()["spec"]["replicas"], 3);
    fixture.shutdown().await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "concurrency-control"))]
#[tokio::test]
async fn static_governor_uses_ready_replicas_and_skips_a_failed_observation() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1", "10.0.0.2", "10.0.0.3"], Some(true))],
            "1",
        )],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let mut initial = spec(Some(8), Some(30_000));
    initial.scaling_config = Some(
        serde_json::from_value(json!({
            "strategy": "NONE",
            "concurrencyControl": {"mode": "STATIC_PER_POD", "targetInFlightPerPod": 2}
        }))
        .unwrap(),
    );
    let mut broken = initial.clone();
    broken.name = Some("broken".into());
    provision_replies(&fixture, &broken);
    provision_replies(&fixture, &initial);
    let broken_path = deployment_path_for(&resource_name(&broken));
    let closed = Arc::new(AtomicUsize::new(0));
    fixture.set_method_reply(
        "GET",
        &broken_path,
        Reply::HoldWithCounter(Arc::clone(&closed)),
    );
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 3, 3, 1, 1)),
    );
    let config = Config {
        experimental_in_memory: true,
        concurrency_control_poll_interval_ms: 50,
        metrics_profile: crate::config::MetricsProfile::Advanced,
        ..Config::default()
    };
    let broken = resolve(broken, config.function_defaults, config.max_lifetime).unwrap();
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(broken).await.unwrap();
    state.register_function(resolved).await.unwrap();
    state.start_background();
    let capacity = state.invocation().capacity();
    wait_until(Duration::from_secs(4), || {
        capacity.effective_concurrency(FUNCTION) == 6 && closed.load(Ordering::Acquire) > 0
    })
    .await;
    let decisions = capacity.controller_decision_snapshot();
    assert!(decisions.contains_key(FUNCTION));
    assert!(!decisions.contains_key("broken"));
    assert_eq!(capacity.effective_concurrency("broken"), 8);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
#[cfg(all(feature = "k8s-deployment-provider", feature = "concurrency-control"))]
async fn replica_route_overtakes_a_periodic_read_waiting_for_a_probe_slot() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    let target = "priority";
    let target_resource = "fn-priority";
    let target_path = deployment_path_for(target_resource);
    set_initial_view(
        &fixture,
        vec![slice_json(
            "priority-slice",
            target_resource,
            vec![endpoint(&["10.0.0.1", "10.0.0.2"], Some(true))],
            "1",
        )],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let config = Config {
        experimental_in_memory: true,
        concurrency_control_poll_interval_ms: 20,
        ..Config::default()
    };
    let state = AppState::new_with_managed_provider(config.clone(), Arc::new(provider(&fixture)))
        .await
        .unwrap();
    let closed = Arc::new(AtomicUsize::new(0));
    for name in (0..8)
        .map(|index| format!("held-{index}"))
        .chain([target.into()])
    {
        let spec = spec_for(&name, Some(4), Some(30_000));
        provision_replies(&fixture, &spec);
        state
            .register_function(
                resolve(spec.clone(), config.function_defaults, config.max_lifetime).unwrap(),
            )
            .await
            .unwrap();
        let path = deployment_path_for(&resource_name(&spec));
        let reply = if name == target {
            Reply::Json(200, deployment_json(&spec, 2, 2, 1, 1))
        } else {
            Reply::HoldWithCounter(Arc::clone(&closed))
        };
        fixture.set_method_reply("GET", &path, reply);
    }
    wait_for_watch(&fixture, 1).await;
    let mark = fixture.requests().len();
    let reads_since = || {
        fixture
            .requests()
            .into_iter()
            .skip(mark)
            .filter(|request| request.method == "GET" && request.path().contains("/deployments/"))
            .collect::<Vec<_>>()
    };
    state.start_background();
    wait_until(Duration::from_secs(2), || reads_since().len() >= 8).await;
    let held = reads_since();
    assert_eq!(held.len(), 8);
    assert!(
        held.iter()
            .all(|request| request.path().contains("/fn-held-"))
    );

    let response = tokio::time::timeout(
        Duration::from_millis(500),
        crate::api::router(state.clone()).oneshot(
            Request::get("/v1/functions/priority/replicas")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .expect("a management read must complete while the probes occupy their slots")
    .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"name":target,"desiredReplicas":2,"readyReplicas":2}),
    );
    assert_eq!(closed.load(Ordering::Acquire), 0);
    let after = reads_since();
    assert_eq!(after.len(), 9);
    assert_eq!(after.last().unwrap().path(), target_path);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn replica_route_cancels_a_management_read_at_the_public_deadline() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1", "10.0.0.2"], Some(true))],
            "1",
        )],
        vec![],
        None,
    );
    let initial = spec(Some(1), Some(30_000));
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolved = resolve(
        initial.clone(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    provision_replies(&fixture, &initial);
    let state =
        AppState::new_with_managed_provider(config, Arc::new(management_provider(&fixture)))
            .await
            .unwrap();
    state.register_function(resolved).await.unwrap();
    let app = crate::api::router(state.clone());
    let status_request = || {
        Request::get("/v1/functions/echo/replicas")
            .body(Body::empty())
            .unwrap()
    };

    let closed = Arc::new(AtomicUsize::new(0));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::HoldWithCounter(Arc::clone(&closed)),
    );
    // EndpointSlice watches reconnect independently of the replica-read budget.
    // Count all operations against this Deployment, including unexpected retries.
    let deployment_requests = || {
        fixture
            .requests()
            .into_iter()
            .filter(|r| r.path() == DEPLOYMENT_PATH)
            .collect::<Vec<_>>()
    };
    let before = deployment_requests().len();

    // Network I/O and the public deadline must advance on the same clock.
    let started = tokio::time::Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        app.clone().oneshot(status_request()),
    )
    .await
    .expect("the route must return before the test watchdog")
    .unwrap();
    let elapsed = started.elapsed();

    assert_eq!(response.status(), 500, "{response:?}");
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["error"],
        "INTERNAL_ERROR"
    );
    let requests = deployment_requests();
    let attempts = &requests[before..];
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert!(
        attempts
            .iter()
            .all(|r| r.method == "GET" && r.path() == DEPLOYMENT_PATH)
    );
    assert!(
        (Duration::from_secs(5)..Duration::from_secs(6)).contains(&elapsed),
        "public replica-read deadline took {elapsed:?}"
    );
    wait_until(Duration::from_secs(2), || {
        closed.load(Ordering::SeqCst) == attempts.len()
    })
    .await;

    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 3, 2, 1, 1)),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::StatusWithHeaders(429, vec![("Retry-After".into(), "1".into())]),
    );
    let before_retry = deployment_requests().len();
    let started = tokio::time::Instant::now();
    let fresh = app.oneshot(status_request()).await.unwrap();
    assert!((Duration::from_secs(1)..Duration::from_secs(5)).contains(&started.elapsed()));
    assert_eq!(deployment_requests().len() - before_retry, 2);
    assert_eq!(fresh.status(), 200);
    let body = axum::body::to_bytes(fresh.into_body(), 4096).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"name": FUNCTION, "desiredReplicas": 3, "readyReplicas": 2})
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn replica_route_discards_a_response_from_a_replaced_generation() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let initial = spec(Some(1), Some(30_000));
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolved = resolve(
        initial.clone(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    provision_replies(&fixture, &initial);
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved.clone()).await.unwrap();
    let old = state
        .invocation()
        .capacity()
        .active_generation(FUNCTION)
        .unwrap();
    let app = crate::api::router(state.clone());
    let status_request = || {
        Request::get("/v1/functions/echo/replicas")
            .body(Body::empty())
            .unwrap()
    };

    let before_read = fixture.requests().len();
    let gate = Arc::new(Gate::new(2));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, deployment_json(&initial, 9, 0, 1, 1))),
        },
    );
    let old_read = tokio::spawn(app.clone().oneshot(status_request()));
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .skip(before_read)
            .any(|request| request.method == "GET" && request.path() == DEPLOYMENT_PATH)
    })
    .await;

    for path in [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.set_method_reply("DELETE", path, Reply::Status(200));
    }
    let replacement = tokio::time::timeout(Duration::from_secs(2), async {
        state.remove_function(FUNCTION).await.unwrap();
        provision_replies(&fixture, &initial);
        state.register_function(resolved).await.unwrap();
    })
    .await;
    gate.arrive_and_wait().await;
    replacement.expect("catalog mutations must not wait on the status read");
    let old_response = old_read.await.unwrap().unwrap();
    let old_status = old_response.status();
    let old_body = axum::body::to_bytes(old_response.into_body(), 4096)
        .await
        .unwrap();

    let current = state
        .invocation()
        .capacity()
        .active_generation(FUNCTION)
        .unwrap();
    assert_ne!(old, current);
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 0, 2, 2)),
    );
    let fresh = app.oneshot(status_request()).await.unwrap();
    assert_eq!(fresh.status(), 200);
    let body = axum::body::to_bytes(fresh.into_body(), 4096).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"name": FUNCTION, "desiredReplicas": 1, "readyReplicas": 0})
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    assert_eq!(old_status, 500, "{}", String::from_utf8_lossy(&old_body));
    let error: Value = serde_json::from_slice(&old_body).unwrap();
    assert_eq!(
        error,
        json!({"error":"INTERNAL_ERROR","message":"An unexpected error occurred"})
    );
}

#[cfg(feature = "concurrency-control")]
#[tokio::test]
async fn managed_registration_reports_adaptive_profile_and_persists_it() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let control = json!({
        "mode": "ADAPTIVE_PER_POD",
        "targetInFlightPerPod": 3,
        "minTargetInFlightPerPod": 1,
        "maxTargetInFlightPerPod": 6,
        "upscaleCooldownMs": 20_000,
        "downscaleCooldownMs": 45_000,
        "highLoadThreshold": 0.85,
        "lowLoadThreshold": 0.35
    });
    let payload = json!({
        "name": FUNCTION,
        "image": "ghcr.io/example/echo:v2",
        "executionMode": "DEPLOYMENT",
        "concurrency": 12,
        "queueSize": 10,
        "maxRetries": 3,
        "scalingConfig": {
            "strategy": "INTERNAL",
            "minReplicas": 1,
            "maxReplicas": 4,
            "metrics": [{"type": "queue_depth", "target": "5"}],
            "concurrencyControl": control
        }
    });
    let spec = serde_json::from_value(payload.clone()).unwrap();
    provision_replies(&fixture, &spec);
    let path = managed_catalog_path(&fixture, "adaptive-registration");
    let state = AppState::new_with_managed_provider(
        persistent_managed_config(path.clone()),
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    let request = Request::post("/v1/functions")
        .header("content-type", "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap();
    let registered = crate::api::router(state.clone())
        .oneshot(request)
        .await
        .unwrap();
    let status = registered.status();
    let body = axum::body::to_bytes(registered.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(status, 201, "{}", String::from_utf8_lossy(&body));
    let response: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(response["name"], FUNCTION);
    assert_eq!(response["requestedExecutionMode"], "DEPLOYMENT");
    assert_eq!(response["effectiveExecutionMode"], "DEPLOYMENT");
    assert_eq!(response["deploymentBackend"], BACKEND_ID);
    let requests = fixture.requests();
    let mut deployments = requests
        .iter()
        .filter(|request| request.method == "POST" && request.path() == DEPLOYMENT_COLLECTION);
    let deployment: Value = serde_json::from_slice(
        &deployments
            .next()
            .expect("Kubernetes Deployment created")
            .body,
    )
    .unwrap();
    assert_eq!(deployment["metadata"]["name"], RESOURCE_NAME);
    assert!(
        deployments.next().is_none(),
        "exactly one Deployment created"
    );

    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let saved_control = &saved["functions"][0]["spec"]["scalingConfig"]["concurrencyControl"];
    let reported = &response["scalingConfig"]["concurrencyControl"];
    for (field, expected) in control.as_object().unwrap() {
        assert_eq!(&reported[field], expected, "HTTP field {field}");
        assert_eq!(&saved_control[field], expected, "catalog field {field}");
    }

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test]
async fn managed_body_timeout_and_dispatch_cancellation_release_one_replica_lease() {
    use crate::http_pool_fixture::{Fixture as Backend, Mode};
    use crate::invocation::dispatch_managed_attempt_for_test;
    use tokio::{sync::watch, time::timeout};

    const LIMIT: Duration = Duration::from_secs(3);
    let (stalled, mut response_started) = watch::channel(false);
    let runtime = Backend::from_listener(
        Mode::StallResponse {
            status: Some(200),
            stalled,
        },
        pod_listener().await,
    );
    let kube = Fixture::start().await;
    let replica = runtime.addr.ip().to_string();
    set_initial_view(
        &kube,
        vec![slice_json(
            "echo-pod",
            RESOURCE_NAME,
            vec![endpoint(&[&replica], Some(true))],
            "1",
        )],
        vec![],
        None,
    );
    let mut initial = spec(Some(1), Some(1_000));
    initial.max_retries = Some(0);
    provision_replies(&kube, &initial);
    let catalog_path = managed_catalog_path(&kube, "managed-cancel");
    let provider = Arc::new(provider(&kube));
    let state = AppState::new_with_managed_provider(
        persistent_managed_config(catalog_path.clone()),
        Arc::clone(&provider),
    )
    .await
    .unwrap();
    let resolved = resolve(
        initial.clone(),
        state.config().function_defaults,
        state.config().max_lifetime,
    )
    .unwrap();
    state.register_function(resolved).await.unwrap();
    kube.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    assert_eq!(
        state
            .replica_counts(FUNCTION, crate::replica_reads::ReadPath::Freshness)
            .await
            .unwrap(),
        (1, 1)
    );

    for (index, (id, cancel)) in [("body-timeout", false), ("dispatch-cancel", true)]
        .into_iter()
        .enumerate()
    {
        let mut attempt = Box::pin(dispatch_managed_attempt_for_test(&state, FUNCTION, id));
        tokio::select! {
            answer = &mut attempt => panic!("dispatch finished before HTTP body stalled: {:?}", answer.error),
            signal = timeout(LIMIT, response_started.changed()) => signal.unwrap().unwrap(),
        }
        assert_eq!(runtime.paths().len(), index + 1);
        assert!(provider.acquire(FUNCTION).is_none());
        if cancel {
            drop(attempt);
        } else {
            let answer = timeout(LIMIT, attempt).await.unwrap();
            assert_eq!(answer.status_code, Some(504));
            assert_eq!(
                answer.error.unwrap().code.as_deref(),
                Some("EXTERNAL_TIMEOUT")
            );
        }

        let replacement = provider
            .acquire(FUNCTION)
            .expect("one replica must become available");
        assert!(
            provider.acquire(FUNCTION).is_none(),
            "release must not grant a second slot"
        );
        timeout(LIMIT, async {
            while runtime.peer_disconnects() < index + 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{id}: expected {} peer disconnects, got {} ({} orderly)",
                index + 1,
                runtime.peer_disconnects(),
                runtime.eofs()
            )
        });
        assert_eq!(runtime.peer_disconnects(), index + 1);
        drop(replacement);
    }
    assert_eq!(runtime.paths(), ["/invoke", "/invoke"]);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
    kube.shutdown().await;
    std::fs::remove_file(catalog_path).unwrap();
}

#[tokio::test]
async fn managed_retry_dispatches_original_envelope_without_mutating_the_catalog() {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;

    let runtime = Fixture::from_listener(pod_listener().await);
    let fallback = Fixture::start().await;
    let fixture = Fixture::start().await;
    let replica = runtime.addr.ip().to_string();
    let slice = slice_json(
        "echo-pod",
        RESOURCE_NAME,
        vec![endpoint(&[&replica], Some(true))],
        "1",
    );
    set_initial_view(&fixture, vec![slice], vec![], None);
    let mut initial = spec(Some(1), Some(5_000));
    initial.endpoint_url = Some(format!("http://{}/invoke", fallback.addr));
    initial.max_retries = Some(1);
    provision_replies(&fixture, &initial);
    let catalog_path = managed_catalog_path(&fixture, "managed-retry-envelope");
    let state = AppState::new_with_managed_provider(
        persistent_managed_config(catalog_path.clone()),
        Arc::new(provider(&fixture)),
    )
    .await
    .unwrap();
    let app = crate::router(state.clone());
    let registration = Request::post("/v1/functions")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&initial).unwrap()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(registration).await.unwrap().status(),
        201
    );
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    let replicas = app
        .clone()
        .oneshot(
            Request::get("/v1/functions/echo/replicas")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replicas.status(), 200);
    let replicas: Value =
        serde_json::from_slice(&to_bytes(replicas.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(
        replicas,
        json!({"name":"echo", "desiredReplicas":1, "readyReplicas":1})
    );

    let saved = std::fs::read(&catalog_path).unwrap();
    let before = serde_json::to_value(state.get_function(FUNCTION).unwrap()).unwrap();
    let catalog: Value = serde_json::from_slice(&saved).unwrap();
    assert!(catalog["functions"][0]["spec"]["endpointUrl"].is_null());
    assert!(catalog["functions"][0]["deploymentMetadata"]["effectiveEndpointUrl"].is_null());

    runtime.push(
        "POST",
        "/invoke",
        Reply::Json(500, json!({"temporary": true})),
    );
    runtime.push(
        "POST",
        "/invoke",
        Reply::JsonWithHeaders(
            201,
            json!({"value": 7}),
            vec![
                ("X-NanoFaaS-Function-Status".into(), "true".into()),
                ("X-Cold-Start".into(), "true".into()),
            ],
        ),
    );
    let invocation = Request::post("/v1/functions/echo:invoke")
        .header("content-type", "application/json")
        .header("Idempotency-Key", "managed-retry")
        .header("X-Trace-Id", "managed-trace")
        .header("X-Envelope-Probe", "forwarded")
        .body(Body::from(
            r#"{"input":{"n":2.50},"metadata":{"version":"original"}}"#,
        ))
        .unwrap();
    let response = app.clone().oneshot(invocation).await.unwrap();
    let (response, body) = response.into_parts();
    let answer: Value = serde_json::from_slice(&to_bytes(body, 8192).await.unwrap()).unwrap();
    let requests = runtime.requests();
    assert_eq!(
        response.status,
        201,
        "answer: {answer}, requests: {:?}",
        requests
            .iter()
            .map(|request| (&request.method, &request.target))
            .collect::<Vec<_>>(),
    );
    assert_eq!(response.headers["x-nanofaas-function-status"], "true");
    assert_eq!(answer["status"], "success");
    assert_eq!(answer["output"], json!({"value": 7}));
    let execution_id = answer["executionId"].as_str().unwrap();

    assert_eq!(requests.len(), 2);
    for (index, request) in requests.iter().enumerate() {
        let header = |name| {
            request
                .headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        };
        assert_eq!(
            (request.method.as_str(), request.path()),
            ("POST", "/invoke")
        );
        assert_eq!(header("x-execution-id"), Some(execution_id));
        assert_eq!(
            header("x-dispatch-attempt"),
            Some(if index == 0 { "1" } else { "2" })
        );
        assert_eq!(header("x-trace-id"), Some("managed-trace"));
        assert_eq!(
            header("idempotency-key"),
            (index == 0).then_some("managed-retry")
        );
        let envelope = request.json();
        assert_eq!(envelope["metadata"], json!({"version": "original"}));
        assert_eq!(envelope["headers"]["x-envelope-probe"], "forwarded");
    }
    assert_eq!(requests[0].body, requests[1].body);
    assert!(
        std::str::from_utf8(&requests[0].body)
            .unwrap()
            .contains(r#""n":2.50"#)
    );
    assert!(fallback.requests().is_empty());

    let execution = app
        .oneshot(
            Request::get(format!("/v1/executions/{execution_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(execution.status(), 200);
    let execution: Value =
        serde_json::from_slice(&to_bytes(execution.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(execution["executionId"], execution_id);
    assert_eq!(execution["status"], "success");
    assert_eq!(execution["coldStart"], true);
    assert_eq!(std::fs::read(&catalog_path).unwrap(), saved);
    assert_eq!(
        serde_json::to_value(state.get_function(FUNCTION).unwrap()).unwrap(),
        before
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
    fallback.shutdown().await;
    fixture.shutdown().await;
    std::fs::remove_file(catalog_path).unwrap();
}

#[tokio::test]
async fn router_invokes_discovered_replica_over_http() {
    use crate::http_pool_fixture::{Fixture as Backend, Mode};
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    let backend = Backend::from_listener(Mode::Normal, pod_listener().await);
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
    let registered = router.clone().oneshot(registration).await.unwrap();
    assert_eq!(registered.status(), 201);
    let body = axum::body::to_bytes(registered.into_body(), 4096)
        .await
        .unwrap();
    let response: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(response["name"], FUNCTION);
    assert_eq!(response["requestedExecutionMode"], "DEPLOYMENT");
    assert_eq!(response["effectiveExecutionMode"], "DEPLOYMENT");
    assert_eq!(response["deploymentBackend"], BACKEND_ID);
    assert_eq!(response["deploymentObjects"], json!(objects()));
    assert!(response.get("endpointUrl").is_none());
    assert!(response.get("degradationReason").is_none());

    let saved: Value = serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
    let metadata = &saved["functions"][0]["deploymentMetadata"];
    for field in [
        "requestedExecutionMode",
        "effectiveExecutionMode",
        "deploymentBackend",
        "deploymentObjects",
    ] {
        assert_eq!(
            metadata[field], response[field],
            "catalog metadata for {field}"
        );
    }
    assert!(metadata["effectiveEndpointUrl"].is_null());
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
            assert_eq!(response.headers()["content-type"], "application/json");
            let body = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let error: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(error["error"], "SERVICE_UNAVAILABLE");
            assert!(
                error["message"]
                    .as_str()
                    .unwrap()
                    .starts_with("Function catalog could not be written: "),
                "{error}"
            );
            assert_eq!(std::fs::read(&catalog_path).unwrap(), original_catalog);
            assert!(!fixture.requests().iter().any(|r| r.path() == SCALE_PATH));
            continue;
        }
        let saved: Value = serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
        assert_eq!(
            saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
            3
        );
        if expected == 500 {
            fixture.push(
                "GET",
                DEPLOYMENT_PATH,
                Reply::Json(200, deployment_json(&initial, 4, 2, 2, 2)),
            );
            let before = fixture.requests().len();
            let status = router
                .clone()
                .oneshot(
                    Request::get("/v1/functions/echo/replicas")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(status.status(), 200);
            let body = axum::body::to_bytes(status.into_body(), 4096)
                .await
                .unwrap();
            // Only one of the replicas reported by the Deployment is routable.
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"name":"echo", "desiredReplicas":4, "readyReplicas":1})
            );
            assert!(
                fixture.requests()[before..]
                    .iter()
                    .any(|request| request.method == "GET" && request.path() == DEPLOYMENT_PATH)
            );
            state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
        }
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
    assert!(matches!(
        state.scale_function(FUNCTION, 4).await,
        Err(MutationError::SaveFailed(_))
    ));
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
    assert!(state.list_functions().is_empty());
    let during_teardown: Value =
        serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
    assert_eq!(during_teardown["functions"][0]["spec"]["name"], FUNCTION);
    let scaling = {
        let state = state.clone();
        tokio::spawn(async move { state.scale_function(FUNCTION, 4).await })
    };
    wait_for_serialized_waiters(&state, 2).await;
    let scale_requests = || {
        fixture
            .requests()
            .iter()
            .filter(|request| request.path() == SCALE_PATH)
            .count()
    };
    let before_scale = scale_requests();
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
    assert!(matches!(
        scaling.await.unwrap(),
        Err(MutationError::Registry(RegistryError::NotFound))
    ));
    assert_eq!(scale_requests(), before_scale);
    let after_teardown: Value =
        serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
    assert_eq!(after_teardown["functions"], json!([]));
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
        vec![slice_json(
            "slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.2"], Some(true))],
            "1",
        )],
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
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(unchanged.response.timeout_ms, 30_000);
    assert!(!unchanged.changed);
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
                ..Default::default()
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
    retry_rollout(&fixture);
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let reapplied = state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(50_000),
                max_retries: None,
                concurrency_control: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(reapplied.changed);
    assert_eq!(deployment_patches(&fixture), 2);
    assert_eq!(state.get_function(FUNCTION).unwrap().timeout_ms, 50_000);

    // A successful replay clears the marker, so the next identical PATCH is
    // local again.
    let before = fixture.requests().len();
    let generation = state.invocation().capacity().active_generation(FUNCTION);
    assert!(generation.is_some());
    let unchanged = state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(50_000),
                max_retries: None,
                concurrency_control: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!unchanged.changed);
    assert_eq!(fixture.requests().len(), before);
    assert_eq!(deployment_patches(&fixture), 2);
    assert_eq!(
        state.invocation().capacity().active_generation(FUNCTION),
        generation
    );
    let changed = state
        .update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(51_000),
                max_retries: None,
                concurrency_control: None,
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(changed, Err(MutationError::SaveFailed(_))));
    assert_eq!(fixture.requests().len(), before);
    assert_eq!(state.get_function(FUNCTION).unwrap().timeout_ms, 50_000);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    std::fs::remove_file(&path).ok();
    fixture.shutdown().await;
}

#[tokio::test]
async fn pending_patch_and_scale_replay_only_the_latest_durable_intent() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![slice_json(
            "slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.2"], Some(true))],
            "1",
        )],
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
    fixture.set_method_reply("GET", SCALE_PATH, Reply::Json(200, scale_json(1)));
    for (method, path) in [("PATCH", DEPLOYMENT_PATH), ("PUT", SCALE_PATH)] {
        fixture.push(method, path, Reply::Status(403));
        fixture.push(method, path, Reply::Status(403));
    }
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(
            200,
            deployment_json(&spec(Some(1), Some(50_000)), 1, 1, 1, 1),
        ),
    );
    fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(3)));

    let path = managed_catalog_path(&fixture, "latest-application-intent");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(initial, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    wait_for_watch(&fixture, 1).await;
    let update = |timeout_ms| {
        state.update_function(
            FUNCTION,
            FunctionUpdateRequest {
                concurrency: None,
                timeout_ms: Some(timeout_ms),
                max_retries: None,
                concurrency_control: None,
                ..Default::default()
            },
        )
    };
    for (timeout_ms, replicas) in [(40_000, 2), (50_000, 3)] {
        assert!(matches!(
            update(timeout_ms).await,
            Err(MutationError::Provider)
        ));
        assert!(matches!(
            state.scale_function(FUNCTION, replicas).await,
            Err(MutationError::Provider)
        ));
    }

    let durable = std::fs::read(&path).unwrap();
    let saved: Value = serde_json::from_slice(&durable).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["timeoutMs"], 50_000);
    assert_eq!(
        saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        3
    );

    // Both failed applications can be retried without saving the same intent again.
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    retry_rollout(&fixture);
    update(50_000).await.unwrap();
    state.scale_function(FUNCTION, 3).await.unwrap();
    let applied = fixture.requests();
    let timeouts: Vec<_> = applied
        .iter()
        .filter(|request| request.method == "PATCH" && request.path() == DEPLOYMENT_PATH)
        .map(|request| {
            let patch = request.json();
            let replacement = patch
                .as_array()
                .unwrap()
                .iter()
                .find(|operation| operation["path"] == "/spec/template/spec/containers/0/env")
                .unwrap();
            replacement["value"]
                .as_array()
                .unwrap()
                .iter()
                .find(|variable| variable["name"] == "TIMEOUT_MS")
                .unwrap()["value"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(timeouts, ["40000", "50000", "50000"]);
    let targets: Vec<_> = applied
        .iter()
        .filter(|request| request.method == "PUT" && request.path() == SCALE_PATH)
        .map(|request| request.json()["spec"]["replicas"].as_i64().unwrap())
        .collect();
    assert_eq!(targets, [2, 3, 3]);

    update(50_000).await.unwrap();
    state.scale_function(FUNCTION, 3).await.unwrap();
    assert_eq!(fixture.requests().len(), applied.len());
    assert!(matches!(
        update(51_000).await,
        Err(MutationError::SaveFailed(_))
    ));
    assert_eq!(fixture.requests().len(), applied.len());
    assert_eq!(std::fs::read(&path).unwrap(), durable);

    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    std::fs::remove_file(path).unwrap();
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
                ..Default::default()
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
                ..Default::default()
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
    let old = crate::execution_runtime_api::FunctionGeneration::new(FUNCTION, old_generation)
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
    let restored =
        crate::execution_runtime_api::FunctionGeneration::new(FUNCTION, restored_generation)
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
async fn same_name_delete_waits_for_provisioning_before_removing_the_committed_function() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let candidate = spec(Some(1), Some(30_000));
    let gate = Arc::new(Gate::new(2));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(201, deployment_json(&candidate, 1, 0, 1, 1))),
        },
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, service_json(&candidate)),
    );
    for resource in [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH] {
        fixture.set_method_reply("DELETE", resource, Reply::Status(200));
    }
    let path = managed_catalog_path(&fixture, "same-name-register-delete");
    let config = persistent_managed_config(path.clone());
    let resolved = resolve(candidate, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    let registration = {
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
    assert!(state.get_function(FUNCTION).is_none());
    assert!(state.list_functions().is_empty());
    assert!(!path.exists());

    let removing = {
        let state = state.clone();
        tokio::spawn(async move { state.remove_function(FUNCTION).await })
    };
    wait_for_serialized_waiters(&state, 2).await;
    assert!(!removing.is_finished());
    gate.arrive_and_wait().await;
    let registered = registration.await.unwrap().unwrap();
    assert_eq!(registered.name, FUNCTION);
    assert_eq!(registered.deployment_backend.as_deref(), Some(BACKEND_ID));
    assert_eq!(registered.deployment_objects["service"], RESOURCE_NAME);
    assert_eq!(registered.deployment_objects["namespace"], NAMESPACE);
    assert!(removing.await.unwrap().unwrap().is_some());
    assert!(state.get_function(FUNCTION).is_none());
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["functions"], json!([]));
    let requests = fixture.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.method == "POST" && request.path() == DEPLOYMENT_COLLECTION)
            .count(),
        1
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.method == "DELETE" && request.path() == DEPLOYMENT_PATH)
            .count(),
        1
    );
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
    std::fs::remove_file(path).unwrap();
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
    let (release, gate) = tokio::sync::watch::channel(false);
    let backend = Backend::from_listener(Mode::Hold(gate), pod_listener().await);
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

    // Phase 1: hold the managed Deployment create. An EXTERNAL register does
    // not wait for it, and the managed one must then commit against that
    // visible result, not a stale pre-provision clone.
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
    tokio::time::timeout(Duration::from_secs(2), external_register)
        .await
        .expect("another function does not wait")
        .expect("external register task")
        .expect("external register");
    assert_eq!(state.registry_stats().functions, 1);
    register_gate.arrive_and_wait().await;
    managed_register
        .await
        .expect("managed register task")
        .expect("managed register");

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
                        ..Default::default()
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
                        ..Default::default()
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
                        ..Default::default()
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
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    // Teardown succeeds, the precommit delete save fails, and reconcile then
    // fails on its first Deployment read.
    let gate = Arc::new(Gate::new(2));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Status(500)),
        },
    );
    let path = managed_catalog_path(&fixture, "rollback-reconcile-failed");
    let config = persistent_managed_config(path.clone());
    let defaults = config.function_defaults;
    let max_lifetime = config.max_lifetime;
    let resolved = resolve(spec.clone(), defaults, max_lifetime).unwrap();
    let state = AppState::new_with_managed_provider(config, Arc::new(provider(&fixture)))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();

    let reads_before = fixture
        .requests()
        .iter()
        .filter(|request| request.method == "GET" && request.path() == DEPLOYMENT_PATH)
        .count();
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let removing = {
        let state = state.clone();
        tokio::spawn(async move { state.remove_function(FUNCTION).await })
    };
    wait_until(Duration::from_secs(2), || {
        fixture
            .requests()
            .iter()
            .filter(|request| request.method == "GET" && request.path() == DEPLOYMENT_PATH)
            .count()
            > reads_before
    })
    .await;
    assert!(state.list_functions().is_empty());
    assert!(state.get_function(FUNCTION).is_none());
    assert!(!matches!(
        state.dispatch_lookup(FUNCTION),
        crate::registry::DispatchLookup::Available(..)
    ));
    gate.arrive_and_wait().await;
    let error = removing
        .await
        .unwrap()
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
    wait_for_watch(&fixture, 1).await;
    let assert_unavailable = |code: &'static str| {
        let (fixture, state) = (&fixture, &state);
        async move {
            let before = fixture.requests().len();
            let response = crate::api::router(state.clone())
                .oneshot(
                    Request::post("/v1/functions/echo:invoke")
                        .header("content-type", "application/json")
                        .body(Body::from(r#"{"input":1}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), 409);
            let body = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["error"],
                code
            );
            assert_eq!(fixture.requests().len(), before);
        }
    };
    assert_unavailable("FUNCTION_APPLICATION_PENDING").await;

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
                ..Default::default()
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

    // A failed retry keeps the original durable record available for cleanup.
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(500));
    let retry = state.remove_function(FUNCTION).await;
    assert!(matches!(
        retry,
        Err(MutationError::Registry(
            RegistryError::RemovalPending { .. }
        ))
    ));
    assert!(state.list_functions().is_empty());
    assert!(state.get_function(FUNCTION).is_none());
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap(),
        saved
    );
    assert_unavailable("FUNCTION_REMOVAL_PENDING").await;

    // A successful retry resumes cleanup and forgets the durable record.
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

    let backend = Backend::from_listener(Mode::Normal, pod_listener().await);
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
