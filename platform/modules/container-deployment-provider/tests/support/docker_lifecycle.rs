use super::{FakeDocker, ResponseSpec, version_response};
use crate::container_module::docker_engine::DockerEngineClient;
use crate::container_module::docker_provider::{DockerPlacement, DockerProviderError};
use crate::container_names::container_prefix;
use crate::container_readiness::ReadinessProbe;
use crate::docker_lifecycle::DockerLifecycle;
use crate::kubernetes_http_fixture::{Fixture, Reply};
use nanofaas_protocol::FunctionSpec;
use serde_json::{Value, json};

#[path = "docker_limits.rs"]
mod limits;
#[path = "docker_usage.rs"]
mod usage;

fn spec(function: &str, one_shot: bool) -> FunctionSpec {
    serde_json::from_value(json!({
        "name": function,
        "image": "img:latest",
        "command": ["java", "-jar", "app.jar"],
        "env": {"NANOFAAS_ONE_SHOT_PROFILE": if one_shot { "true" } else { "false" }},
        "resources": {
            "requests": {"cpu": 0.25, "memoryMiB": 256},
            "limits": {"cpu": 1, "memoryMiB": 512}
        },
        "timeoutMs": 1000,
        "executionMode": "DEPLOYMENT"
    }))
    .expect("function spec")
}

async fn manager(fake: &FakeDocker, runtime: &Fixture) -> DockerLifecycle {
    manager_with(fake, runtime, true).await
}

async fn manager_with(
    fake: &FakeDocker,
    runtime: &Fixture,
    strict_memory: bool,
) -> DockerLifecycle {
    let engine = DockerEngineClient::connect(fake.socket())
        .await
        .expect("connect Engine");
    let readiness = ReadinessProbe::loopback(runtime.addr.port()).expect("readiness");
    DockerLifecycle::new(
        engine,
        DockerPlacement::Network("nanofaas".to_owned()),
        None,
        readiness,
        Some("0-1".to_owned()),
        strict_memory,
    )
    .expect("lifecycle manager")
}

fn pull_response() -> ResponseSpec {
    ResponseSpec::json(200, r#"{"status":"Pulled"}"#)
}

#[cfg(feature = "p2p-membership-preview")]
#[tokio::test]
async fn image_inventory_collector_reports_a_docker_cache_snapshot() {
    use crate::p2p_node_collector::collect_images;
    use crate::p2p_node_information::{CategoryStatus, ImageStatus};
    use std::sync::Arc;

    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, r#"[{"Id":"sha256:abc","RepoTags":null}]"#),
        ResponseSpec::empty(500),
    ])
    .await;
    let runtime = Fixture::start().await;
    let state = crate::AppState::new_with_container_provider(
        crate::Config {
            experimental_in_memory: true,
            ..Default::default()
        },
        Arc::new(manager(&fake, &runtime).await),
    )
    .await
    .unwrap();

    let category = collect_images(&state).await;
    assert_eq!(category.status, CategoryStatus::Available);
    assert_eq!(category.source.as_deref(), Some("container-local"));
    assert_eq!(category.scope.as_deref(), Some("local-engine"));
    assert!(category.reason_code.is_none());
    let inventory = category.data.unwrap();
    assert_eq!(inventory.status, ImageStatus::Available);
    assert_eq!(category.collected_at, Some(inventory.collected_at));
    assert_eq!(inventory.entries.len(), 1);
    assert_eq!(inventory.entries[0].image_id.as_deref(), Some("sha256:abc"));
    assert!(inventory.entries[0].node_id.is_none());
    assert!(inventory.entries[0].references.is_empty());

    let failed = collect_images(&state).await;
    assert_eq!(failed.status, CategoryStatus::Unavailable);
    assert_eq!(failed.reason_code.as_deref(), Some("BACKEND_ERROR"));
    assert!(failed.data.is_none());
}

fn create_response(id: &str) -> ResponseSpec {
    ResponseSpec::json(201, format!(r#"{{"Id":"{id}"}}"#))
}

fn running_replica(id: &str, prefix: &str) -> ResponseSpec {
    ResponseSpec::json(
        200,
        json!([{"Id": id, "Names": [format!("{prefix}-r1")], "State": "running", "Ports": []}])
            .to_string(),
    )
}

struct CatalogFile(std::path::PathBuf);

impl Drop for CatalogFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[tokio::test]
async fn failed_catalog_save_after_delete_reconciles_before_restoring_availability() {
    use crate::catalog::test_hooks::FaultPoint;
    use crate::catalog_coordinator::MutationError;
    use crate::{AppState, Config};
    use std::sync::Arc;

    let prefix = container_prefix("echo", None);
    for recover in [true, false] {
        let mut replies = vec![
            version_response(),
            pull_response(),
            create_response("original-id"),
            ResponseSpec::empty(204),
            running_replica("original-id", &prefix),
            ResponseSpec::empty(204),
        ];
        if recover {
            replies.extend([
                ResponseSpec::json(200, "[]"),
                pull_response(),
                create_response("replacement-id"),
                ResponseSpec::empty(204),
            ]);
        } else {
            replies.push(ResponseSpec::json(
                500,
                r#"{"message":"inventory unavailable"}"#,
            ));
        }
        let fake = FakeDocker::start(replies).await;
        let runtime = Fixture::start().await;
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        if recover {
            runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        }
        let provider = Arc::new(manager(&fake, &runtime).await);
        let catalog = CatalogFile(fake.socket().with_extension("json"));
        let config = Config {
            catalog_path: catalog.0.clone(),
            ..Config::default()
        };
        let resolved = crate::resolve::resolve(
            spec("echo", false),
            config.function_defaults,
            config.max_lifetime,
        )
        .unwrap();
        let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
            .await
            .unwrap();
        state.register_function(resolved).await.unwrap();
        let stored_before: Value =
            serde_json::from_slice(&std::fs::read(&catalog.0).unwrap()).unwrap();

        state.arm_catalog_fault(FaultPoint::AfterFileSync);
        let result = state.remove_function("echo").await;
        assert!(
            matches!(result, Err(MutationError::SaveFailed(_))),
            "{result:?}"
        );
        let stored: Value = serde_json::from_slice(&std::fs::read(&catalog.0).unwrap()).unwrap();
        let previous = &stored_before["functions"][0]["deploymentMetadata"]["deploymentObjects"];
        let current = &stored["functions"][0]["deploymentMetadata"]["deploymentObjects"];
        assert_eq!(
            current["containerNamePrefix"],
            previous["containerNamePrefix"]
        );
        let requests = fake.requests();
        assert_eq!(requests[5].path, "/v1.44/containers/original-id?force=1");
        assert!(requests[6].path.starts_with("/v1.44/containers/json?"));
        if recover {
            assert_ne!(
                current["invocationTargetInstance"],
                previous["invocationTargetInstance"]
            );
            assert!(state.get_function("echo").is_some());
            assert_eq!(
                provider
                    .replica_status("echo", 1)
                    .await
                    .unwrap()
                    .ready_replicas,
                1
            );
            assert_eq!(requests[9].path, "/v1.44/containers/replacement-id/start");
        } else {
            assert_eq!(requests.len(), 7);
            assert!(state.get_function("echo").is_none());
            assert_eq!(
                provider
                    .replica_status("echo", 1)
                    .await
                    .unwrap()
                    .ready_replicas,
                0
            );
        }
        state.join_shutdown().await.unwrap();
        runtime.shutdown().await;
    }
}

#[cfg(feature = "container-deployment-provider")]
#[tokio::test]
async fn invalid_docker_startup_settings_are_rejected_before_engine_io() {
    use crate::config::ContainerLocalConfig;
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt, time::Duration};

    let fake = FakeDocker::start(vec![]).await;
    let host = format!("unix://{}", fake.socket().display());
    let mut settings = ContainerLocalConfig {
        runtime_adapter: "docker-java".to_owned(),
        network_name: Some("probe-network".to_owned()),
        namespace: Some("Invalid".to_owned()),
        ..ContainerLocalConfig::default()
    };
    assert!(matches!(
        crate::docker_lifecycle::from_config(&settings, Some(OsStr::new(&host))).await,
        Err(DockerProviderError::Identity(_))
    ));

    settings.namespace = None;
    settings.readiness_timeout = Duration::MAX;
    assert!(matches!(
        crate::docker_lifecycle::from_config(&settings, Some(OsStr::new(&host))).await,
        Err(DockerProviderError::InvalidSpec(message)) if message.contains("readiness-timeout")
    ));
    settings.readiness_timeout = Duration::from_secs(20);

    for bad_host in [
        OsStr::new("tcp://127.0.0.1:2375"),
        OsStr::new("unix://docker.sock"),
        OsStr::from_bytes(b"unix:///tmp/\xff.sock"),
    ] {
        assert!(matches!(
            crate::docker_lifecycle::from_config(&settings, Some(bad_host)).await,
            Err(DockerProviderError::InvalidSpec(message)) if message.contains("DOCKER_HOST")
        ));
    }
    settings.runtime_adapter = "/nonexistent/nanofaas-docker-test".to_owned();
    assert!(matches!(
        crate::docker_lifecycle::from_config(&settings, Some(OsStr::new(&host))).await,
        Err(DockerProviderError::InvalidSpec(message)) if message.contains("named network requires docker-java")
    ));
    assert!(fake.requests().is_empty());
}

#[tokio::test]
async fn local_http_registration_does_not_contact_the_configured_docker_engine() {
    use axum::{body::Body, http::Request};
    use std::sync::Arc;
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(500, r#"{"message":"managed image probe"}"#),
    ])
    .await;
    let runtime = Fixture::start().await;
    let state = crate::AppState::new_with_container_provider(
        crate::Config {
            experimental_in_memory: true,
            ..Default::default()
        },
        Arc::new(manager(&fake, &runtime).await),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let register = |name, image, mode| {
        router.clone().oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"name": name, "image": image, "executionMode": mode}).to_string(),
                ))
                .unwrap(),
        )
    };
    let before = fake.requests().len();
    let local = register("local", "local-must-not-pull:latest", "ECHO")
        .await
        .unwrap();
    assert_eq!(local.status(), 201);
    let body = axum::body::to_bytes(local.into_body(), 4096).await.unwrap();
    let local: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(local["effectiveExecutionMode"], "ECHO");
    assert!(local.get("deploymentBackend").is_none());
    assert_eq!(fake.requests().len(), before);

    let managed = register("managed", "managed-must-pull:latest", "DEPLOYMENT")
        .await
        .unwrap();
    assert!(managed.status().is_server_error());
    let requests = fake.requests();
    let [pull] = &requests[before..] else {
        panic!("managed registration must reach the pull endpoint exactly once");
    };
    assert_eq!(pull.method, "POST");
    assert!(
        pull.path
            .ends_with("/images/create?fromImage=managed-must-pull&tag=latest")
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_pull_failure_rolls_back_http_registration_and_allows_managed_retry() {
    use axum::{body::Body, http::Request};
    use std::sync::Arc;
    use tower::ServiceExt;

    for failure in [
        ResponseSpec::json(503, r#"{"message":"registry refused pull"}"#),
        ResponseSpec::json(200, "{\"error\":\"registry refused pull\"}\n"),
    ] {
        let fake = FakeDocker::start(vec![
            version_response(),
            failure,
            pull_response(),
            create_response("id-retried"),
            ResponseSpec::empty(204),
        ])
        .await;
        let runtime = Fixture::start().await;
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        let path = CatalogFile(fake.socket().with_extension("json"));
        let state = crate::AppState::new_with_container_provider(
            crate::Config {
                catalog_path: path.0.clone(),
                experimental_in_memory: false,
                ..Default::default()
            },
            Arc::new(manager(&fake, &runtime).await),
        )
        .await
        .unwrap();
        let router = crate::api::router(state.clone());
        let registration = || {
            router.clone().oneshot(
                Request::post("/v1/functions")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({
                        "name": "echo", "image": "example/echo:1", "executionMode": "DEPLOYMENT",
                        "resources": {"limits": {"memoryMiB": 256}},
                        "scalingConfig": {"minReplicas": 1}
                    }).to_string()))
                    .unwrap(),
            )
        };
        let before = fake.requests().len();
        let failed = registration().await.unwrap();
        assert_eq!(failed.status(), 503);
        let body = axum::body::to_bytes(failed.into_body(), 4096)
            .await
            .unwrap();
        let failed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(failed["error"], "IMAGE_REGISTRY_UNAVAILABLE");
        assert_eq!(
            failed["message"],
            "Unable to validate image in registry: example/echo:1 (container image pull failed)"
        );
        let requests = fake.requests();
        let [pull] = &requests[before..] else {
            panic!("a failed pull must not create or start a container");
        };
        assert_eq!(pull.method, "POST");
        assert!(
            pull.path
                .ends_with("/images/create?fromImage=example%2Fecho&tag=1")
        );
        assert!(state.list_functions().is_empty());
        assert!(!path.0.exists(), "pull failure must not write the catalog");

        let retried = registration().await.unwrap();
        let status = retried.status();
        let body = axum::body::to_bytes(retried.into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(status, 201, "{}", String::from_utf8_lossy(&body));
        let saved: Value = serde_json::from_slice(&std::fs::read(&path.0).unwrap()).unwrap();
        assert_eq!(saved["functions"][0]["spec"]["name"], "echo");

        state.begin_shutdown();
        state.join_catalog_mutations().await.unwrap();
        state.join_shutdown().await.unwrap();
        runtime.shutdown().await;
    }
}

#[tokio::test]
async fn ordinary_docker_releases_the_replica_before_returning_the_result() {
    use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata};
    use crate::kubernetes_http_fixture::Gate;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use nanofaas_protocol::ExecutionMode;
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;
    use tower::ServiceExt;

    let runtime = Fixture::start().await;
    runtime.set_method_reply("GET", "/health", Reply::Status(200));
    let prefix = container_prefix("echo", None);
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, json!([{
            "Id":"engine-id", "Names":[format!("/{prefix}-r1")], "State":"running",
            "Ports":[{"IP":"127.0.0.1", "PrivatePort":8080, "PublicPort":runtime.addr.port(), "Type":"tcp"}]
        }]).to_string()),
        ResponseSpec::inspected_timeout(5000),
    ]).await;
    let provider = Arc::new(
        DockerLifecycle::new(
            DockerEngineClient::connect(fake.socket()).await.unwrap(),
            DockerPlacement::Host {
                ip: std::net::Ipv4Addr::LOCALHOST.into(),
                ports: Default::default(),
            },
            None,
            ReadinessProbe::new().unwrap(),
            None,
            true,
        )
        .unwrap(),
    );

    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let mut function = spec("echo", false);
    function.concurrency = Some(1);
    function.max_retries = Some(0);
    function.timeout_ms = Some(5000);
    let mut metadata = DeploymentMetadata::non_managed(Some(ExecutionMode::Deployment), None);
    metadata.deployment_backend = Some("container-local".into());
    metadata.desired_replicas = Some(1);
    metadata
        .deployment_objects
        .insert("containerNamePrefix".into(), prefix);
    Catalog::new(&catalog.0)
        .save(
            &[CatalogEntry::new(function, Some(metadata))],
            CatalogLimits {
                max_functions: 10,
                max_bytes: 64 * 1024,
            },
        )
        .unwrap();
    let state = crate::AppState::new_with_container_provider(
        crate::Config {
            catalog_path: catalog.0.clone(),
            ..Default::default()
        },
        provider.clone(),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let invokes = || {
        runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/invoke")
            .count()
    };
    let before = fake.requests().len();

    for (http_status, api_status) in [(200, StatusCode::OK), (500, StatusCode::BAD_GATEWAY)] {
        let response_gate = Arc::new(Gate::new(2));
        runtime.push(
            "POST",
            "/invoke",
            Reply::Gate {
                gate: response_gate.clone(),
                response: Box::new(Reply::Json(http_status, json!({"value":7}))),
            },
        );
        let previous = invokes();
        let router = router.clone();
        let receiver = provider.clone();
        let invocation = tokio::spawn(async move {
            let response = router
                .oneshot(
                    Request::post("/v1/functions/echo:invoke")
                        .header("content-type", "application/json")
                        .body(Body::from(r#"{"input":{}}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            let released = receiver.acquire("echo", "after-result", 1).is_some();
            (response, released)
        });
        let bound = Duration::from_secs(2);
        timeout(bound, async {
            while invokes() == previous {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("runtime reached the response gate");
        assert!(provider.acquire("echo", "while-busy", 1).is_none());
        assert!(!invocation.is_finished());

        timeout(bound, response_gate.arrive_and_wait())
            .await
            .unwrap();
        let (response, released) = timeout(bound, invocation).await.unwrap().unwrap();
        assert_eq!(response.status(), api_status);
        assert!(released, "replica still held at HTTP completion");
        assert_eq!(invokes(), previous + 1);
    }
    assert_eq!(fake.requests().len(), before);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_patch_changes_admission_without_replacing_replicas() {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use std::sync::Arc;
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.set_method_reply("GET", "/health", Reply::Status(200));
    let path = CatalogFile(fake.socket().with_extension("json"));
    let lifecycle = Arc::new(manager(&fake, &runtime).await);
    let state = crate::AppState::new_with_container_provider(
        crate::Config {
            catalog_path: path.0.clone(),
            experimental_in_memory: false,
            ..Default::default()
        },
        lifecycle.clone(),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let function = json!({
        "name":"echo", "image":"example/echo:1", "executionMode":"DEPLOYMENT",
        "concurrency":1, "resources":{"limits":{"memoryMiB":256}},
        "scalingConfig":{"minReplicas":2}
    });
    let registered = router
        .clone()
        .oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(function.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(registered.status(), StatusCode::CREATED);
    let before = fake.requests().len();
    let stored = std::fs::read(&path.0).unwrap();
    let patch = |name| {
        Request::patch(format!("/v1/functions/{name}"))
            .header("content-type", "application/json")
            .body(Body::from(r#"{"concurrency":2}"#))
            .unwrap()
    };

    let missing = router.clone().oneshot(patch("missing")).await.unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(fake.requests().len(), before);
    assert_eq!(std::fs::read(&path.0).unwrap(), stored);

    let acquire = |id| lifecycle.acquire("echo", id, 1);
    let original = [
        acquire("original-a").unwrap(),
        acquire("original-b").unwrap(),
    ];
    assert_ne!(original[0].endpoint_url(), original[1].endpoint_url());
    assert!(acquire("over-limit-before").is_none());

    let updated = router.oneshot(patch("echo")).await.unwrap();
    assert_eq!(updated.status(), StatusCode::OK);
    let updated_bytes = std::fs::read(&path.0).unwrap();
    let saved: Value = serde_json::from_slice(&updated_bytes).unwrap();
    assert_eq!(saved["functions"][0]["spec"]["concurrency"], 2);

    let extra = [acquire("extra-a").unwrap(), acquire("extra-b").unwrap()];
    assert_ne!(extra[0].endpoint_url(), extra[1].endpoint_url());
    assert!(acquire("over-limit-after").is_none());
    assert_eq!(
        lifecycle
            .replica_status("echo", 2)
            .await
            .unwrap()
            .ready_replicas,
        2
    );
    assert_eq!(fake.requests().len(), before);

    drop((original, extra));
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_replica_status_stays_readable_during_another_registration() {
    use crate::kubernetes_http_fixture::Gate;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("ready-id"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("slow-id"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Status(200));
    let path = CatalogFile(fake.socket().with_extension("json"));
    let state = crate::AppState::new_with_container_provider(
        crate::Config {
            catalog_path: path.0.clone(),
            experimental_in_memory: false,
            ..Default::default()
        },
        Arc::new(manager(&fake, &runtime).await),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let registration = |name| {
        Request::post("/v1/functions")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "name": name, "image": format!("{name}:1"), "executionMode": "DEPLOYMENT",
                    "resources": {"limits": {"memoryMiB": 256}},
                    "scalingConfig": {"minReplicas": 1}
                })
                .to_string(),
            ))
            .unwrap()
    };
    let ready = router.clone().oneshot(registration("ready")).await.unwrap();
    assert_eq!(ready.status(), StatusCode::CREATED);

    let readiness = Arc::new(Gate::new(2));
    runtime.push(
        "GET",
        "/health",
        Reply::Gate {
            gate: Arc::clone(&readiness),
            response: Box::new(Reply::Status(200)),
        },
    );
    let slow = tokio::spawn(router.clone().oneshot(registration("slow")));
    let deadline = Duration::from_secs(2);
    timeout(deadline, async {
        while runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/health")
            .count()
            < 2
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("second registration reached its readiness probe");

    let response = timeout(
        deadline,
        router.oneshot(
            Request::get("/v1/functions/ready/replicas")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .expect("replica status returned before releasing the readiness probe")
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"name":"ready","desiredReplicas":1,"readyReplicas":1})
    );
    assert!(!slow.is_finished());
    timeout(deadline, readiness.arrive_and_wait())
        .await
        .unwrap();
    let registered = timeout(deadline, slow).await.unwrap().unwrap().unwrap();
    assert_eq!(registered.status(), StatusCode::CREATED);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_registration_rejects_image_pull_secrets_before_engine_io() {
    use crate::{AppState, catalog_coordinator::MutationError, config::Config};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-with-secret"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let lifecycle = std::sync::Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let mut function = spec("secret-probe", false);
    function.image_pull_secrets = Some(vec![Some("registry-secret".to_owned())]);
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(config, lifecycle)
        .await
        .unwrap();
    let before = fake.requests().len();

    let outcome = state.register_function(function).await;
    assert!(
        matches!(&outcome, Err(MutationError::Unsupported(message)) if message.contains("imagePullSecrets")),
        "unexpected registration outcome: {outcome:?}"
    );
    assert!(state.list_functions().is_empty());
    assert_eq!(fake.requests().len(), before);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn two_functions_share_one_engine_and_allocate_distinct_host_ports() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("id-b"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(
            200,
            json!({
                "schemaVersion": 1,
                "maxConcurrentHandlers": 1,
                "activeHandlers": 0,
                "physicalReleaseProof": true,
                "incarnation": "process-b"
            }),
        ),
    );
    let lifecycle = DockerLifecycle::new(
        DockerEngineClient::connect(fake.socket()).await.unwrap(),
        DockerPlacement::Host {
            ip: std::net::Ipv4Addr::LOCALHOST.into(),
            ports: Default::default(),
        },
        None,
        ReadinessProbe::loopback(runtime.addr.port()).unwrap(),
        Some("0-1".to_owned()),
        true,
    )
    .expect("host lifecycle manager");
    let ordinary = spec("echo-a", false);
    let one_shot = spec("echo-b", true);
    let prefix_b = lifecycle.prefix_for("echo-b");

    lifecycle
        .provision(&ordinary, 1)
        .await
        .expect("ordinary provision");
    let result_b = lifecycle
        .provision(&one_shot, 1)
        .await
        .expect("one-shot provision");
    assert_eq!(lifecycle.backend_id(), "container-local");
    assert_eq!(lifecycle.tracked_count(), 2);
    let before = fake.requests().len();
    assert!(lifecycle.provision(&ordinary, -1).await.is_err());
    assert_eq!(
        lifecycle.tracked_count(),
        2,
        "rejected mutation retains live owners"
    );
    assert_eq!(fake.requests().len(), before);
    assert_eq!(
        result_b
            .deployment_objects
            .get("containerNamePrefix")
            .map(String::as_str),
        Some(prefix_b.as_str())
    );

    let requests = fake.requests();
    let creates: Vec<Value> = requests
        .iter()
        .filter(|request| request.path.starts_with("/v1.44/containers/create?"))
        .map(|request| serde_json::from_slice(&request.body).expect("create body"))
        .collect();
    assert_eq!(creates.len(), 2);
    assert_eq!(creates[0]["Labels"]["io.nanofaas.function"], "echo-a");
    assert_eq!(creates[1]["Labels"]["io.nanofaas.function"], "echo-b");
    let mut ports = std::collections::HashSet::new();
    for create in &creates {
        assert_eq!(create["HostConfig"]["CpusetCpus"], "0-1");
        assert_eq!(create["HostConfig"]["Memory"], 536_870_912i64);
        assert_eq!(create["HostConfig"]["MemorySwap"], 536_870_912i64);
        let binding = &create["HostConfig"]["PortBindings"]["8080/tcp"][0];
        assert_eq!(binding["HostIp"], "127.0.0.1");
        assert!(ports.insert(binding["HostPort"].as_str().unwrap()));
    }
    assert_eq!(
        runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/runtime/status")
            .count(),
        1,
        "only the NANOFAAS_ONE_SHOT_PROFILE=true function gets an idle proof"
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn recovery_uses_the_persisted_name_prefix_and_rejects_identity_drift() {
    let expected_prefix = container_prefix("echo-b", None);
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-b"),
        ResponseSpec::empty(204),
        version_response(),
        running_replica("id-b", &expected_prefix),
        ResponseSpec::inspected_timeout(1000),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(
            200,
            json!({
                "schemaVersion": 1,
                "maxConcurrentHandlers": 1,
                "activeHandlers": 0,
                "physicalReleaseProof": true,
                "incarnation": "process-b"
            }),
        ),
    );
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(
            200,
            json!({
                "schemaVersion": 1,
                "maxConcurrentHandlers": 1,
                "activeHandlers": 0,
                "physicalReleaseProof": true,
                "incarnation": "process-b"
            }),
        ),
    );
    let one_shot = spec("echo-b", true);
    let (prefix, original_target) = {
        let first = manager(&fake, &runtime).await;
        let result = first
            .provision(&one_shot, 1)
            .await
            .expect("initial one-shot provision");
        (
            result.deployment_objects["containerNamePrefix"].clone(),
            result.deployment_objects["invocationTargetInstance"].clone(),
        )
    };
    assert_eq!(prefix, expected_prefix);

    let recovered = manager(&fake, &runtime).await;
    let result = recovered
        .reconcile(&one_shot, 1, &prefix)
        .await
        .expect("recover from persisted identity");
    assert_eq!(
        result
            .deployment_objects
            .get("containerNamePrefix")
            .map(String::as_str),
        Some(prefix.as_str())
    );
    assert_ne!(
        result.deployment_objects["invocationTargetInstance"],
        original_target
    );
    assert_eq!(recovered.tracked_count(), 1);
    assert_eq!(
        fake.requests()
            .iter()
            .filter(|request| request.path.contains("/containers/create"))
            .count(),
        1,
        "recovery adopts the persisted container instead of creating a replacement"
    );

    let before = fake.requests().len();
    let other_prefix = container_prefix("echo-a", None);
    for wrong_prefix in ["", " ", "nanofaas-echo-b", other_prefix.as_str()] {
        assert!(matches!(
            recovered.reconcile(&one_shot, 1, wrong_prefix).await,
            Err(DockerProviderError::Identity(_))
        ));
        assert!(matches!(
            recovered.deprovision(&one_shot, wrong_prefix).await,
            Err(DockerProviderError::Identity(_))
        ));
    }
    let mut missing_name = one_shot.clone();
    missing_name.name = None;
    assert!(matches!(
        recovered.deprovision(&missing_name, &prefix).await,
        Err(DockerProviderError::InvalidSpec(_))
    ));
    assert_eq!(recovered.tracked_count(), 1);
    assert_eq!(fake.requests().len(), before, "identity check precedes I/O");
    runtime.shutdown().await;
}

#[tokio::test]
async fn one_shot_registration_is_public_and_starts_the_release_observer() {
    use crate::{AppState, Config};
    use std::sync::Arc;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-b"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(
            200,
            json!({
                "schemaVersion": 1,
                "maxConcurrentHandlers": 1,
                "activeHandlers": 0,
                "physicalReleaseProof": true,
                "incarnation": "process-b"
            }),
        ),
    );
    let provider = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolved = crate::resolve::resolve(
        spec("echo-b", true),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    let registered = state.register_function(resolved).await.unwrap();
    assert_eq!(
        registered.deployment_backend.as_deref(),
        Some("container-local")
    );
    assert_eq!(
        {
            runtime.push("GET", "/health", Reply::Status(200));
            runtime.push(
                "GET",
                "/runtime/status",
                Reply::Json(200, one_shot_status("process-b", 0)),
            );
            provider
                .replica_status("echo-b", 1)
                .await
                .unwrap()
                .ready_replicas
        },
        1
    );
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn recovered_one_shot_slot_is_released_by_the_observer_after_dispatch() {
    let prefix = container_prefix("echo-b", None);
    let fake = FakeDocker::start(vec![
        version_response(),
        running_replica("id-b", &prefix),
        ResponseSpec::inspected_timeout(1000),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(
            200,
            json!({
                "schemaVersion": 1,
                "maxConcurrentHandlers": 1,
                "activeHandlers": 0,
                "physicalReleaseProof": true,
                "incarnation": "process-b"
            }),
        ),
    );
    let one_shot = spec("echo-b", true);
    let lifecycle = manager(&fake, &runtime).await;
    lifecycle
        .reconcile(&one_shot, 1, &prefix)
        .await
        .expect("recover one-shot identity");
    runtime.set_method_reply(
        "GET",
        "/runtime/executions/exec",
        Reply::Json(
            200,
            json!({
                "state": "RELEASED",
                "incarnation": "process-b",
                "executionId": "exec",
                "dispatchAttempt": 1,
                "handlerStarted": true,
                "occupancySeconds": 0.25
            }),
        ),
    );
    let mut lease = lifecycle.acquire("echo-b", "exec", 1).expect("admission");
    assert!(lease.mark_dispatched());
    drop(lease);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if lifecycle.acquire("echo-b", "exec", 2).is_some() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the recovery observer must reopen the slot"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    lifecycle.begin_shutdown();
    lifecycle.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn scale_up_preserves_the_hashed_identity_after_restart() {
    let prefix = "nanofaas-echo-092c79e8f80e559e";
    let fake = FakeDocker::start(vec![
        version_response(),
        running_replica("owned-id-1", prefix),
        ResponseSpec::inspected_timeout(1000),
        pull_response(),
        create_response("owned-id-2"),
        ResponseSpec::empty(204),
        version_response(),
        ResponseSpec::json(
            200,
            json!([
                {"Id":"owned-id-1","Names":["/nanofaas-echo-092c79e8f80e559e-r1"],"State":"running"},
                {"Id":"owned-id-2","Names":["/nanofaas-echo-092c79e8f80e559e-r2"],"State":"running"}
            ])
            .to_string(),
        ),
        ResponseSpec::inspected_timeout(1000),
        ResponseSpec::inspected_timeout(1000),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.set_method_reply("GET", "/health", Reply::Status(200));
    let lifecycle = manager(&fake, &runtime).await;
    let function = spec("echo", false);

    let original = lifecycle.reconcile(&function, 1, prefix).await.unwrap();
    let saved_prefix = &original.deployment_objects["containerNamePrefix"];
    assert_eq!(saved_prefix, prefix);
    lifecycle.set_replicas(&function, 2).await.unwrap();
    assert_eq!(
        lifecycle
            .replica_status("echo", 2)
            .await
            .unwrap()
            .ready_replicas,
        2
    );
    let requests = fake.requests();
    let mutations: Vec<_> = requests
        .iter()
        .filter(|request| request.method != "GET" && request.path.contains("/containers/"))
        .map(|request| (request.method.as_str(), request.path.as_str()))
        .collect();
    assert_eq!(
        mutations,
        [
            (
                "POST",
                "/v1.44/containers/create?name=nanofaas-echo-092c79e8f80e559e-r2"
            ),
            ("POST", "/v1.44/containers/owned-id-2/start"),
        ]
    );

    drop(lifecycle);
    let restarted = manager(&fake, &runtime).await;
    let recovered = restarted
        .reconcile(&function, 2, saved_prefix)
        .await
        .unwrap();
    assert_eq!(recovered.deployment_objects["containerNamePrefix"], prefix);
    assert_ne!(
        recovered.deployment_objects["invocationTargetInstance"],
        original.deployment_objects["invocationTargetInstance"]
    );
    assert_eq!(
        restarted
            .replica_status("echo", 2)
            .await
            .unwrap()
            .ready_replicas,
        2
    );
    let after_restart = fake.requests();
    let recovery_requests = &after_restart[requests.len()..];
    assert!(
        recovery_requests
            .iter()
            .any(|request| request.path.starts_with("/v1.44/containers/json?"))
    );
    assert!(
        recovery_requests
            .iter()
            .all(|request| request.method == "GET")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn restart_adopts_and_deletes_the_hashed_identity() {
    let prefix = "nanofaas-echo-092c79e8f80e559e";
    let fake = FakeDocker::start(vec![
        version_response(),
        running_replica("owned-id", prefix),
        ResponseSpec::inspected_timeout(1000),
        running_replica("owned-id", prefix),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let lifecycle = manager(&fake, &runtime).await;
    let mut function = spec("echo", false);
    function.execution_mode = None;

    let result = lifecycle.reconcile(&function, 1, prefix).await.unwrap();
    assert_eq!(
        result.effective_execution_mode,
        nanofaas_protocol::ExecutionMode::Deployment
    );
    assert_eq!(result.deployment_objects["containerNamePrefix"], prefix);
    lifecycle.deprovision(&function, prefix).await.unwrap();
    assert_eq!(lifecycle.tracked_count(), 0);

    let requests = fake.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[4].method, "DELETE");
    assert_eq!(requests[4].path, "/v1.44/containers/owned-id?force=1");
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_recovery_never_republishes_a_saved_deployment_as_external() {
    use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata};
    use nanofaas_protocol::ExecutionMode;
    use std::sync::Arc;

    let fake = FakeDocker::start(vec![version_response(), ResponseSpec::json(200, "[]")]).await;
    let runtime = Fixture::start().await;
    let provider = Arc::new(manager(&fake, &runtime).await);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let mut function = spec("echo", false);
    function.execution_mode = Some(ExecutionMode::External);
    let mut metadata = DeploymentMetadata::non_managed(Some(ExecutionMode::Deployment), None);
    metadata.deployment_backend = Some(provider.backend_id().into());
    metadata.desired_replicas = Some(0);
    metadata
        .deployment_objects
        .insert("containerNamePrefix".into(), container_prefix("echo", None));
    let mut healthy = spec("healthy", false);
    healthy.execution_mode = Some(ExecutionMode::Echo);
    Catalog::new(&catalog.0)
        .save(
            &[
                CatalogEntry::new(function, Some(metadata)),
                CatalogEntry::new(healthy, None),
            ],
            CatalogLimits {
                max_functions: 10,
                max_bytes: 64 * 1024,
            },
        )
        .unwrap();
    let saved = std::fs::read(&catalog.0).unwrap();
    let before = fake.requests().len();
    let state = crate::AppState::new_with_container_provider(
        crate::Config {
            catalog_path: catalog.0.clone(),
            ..Default::default()
        },
        provider,
    )
    .await
    .unwrap();
    assert!(state.get_function("echo").is_none());
    assert!(state.get_function("healthy").is_some());
    assert_eq!(std::fs::read(&catalog.0).unwrap(), saved);
    assert_eq!(fake.requests().len(), before);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn delete_with_a_busy_one_shot_replica_keeps_the_catalog_record_unavailable() {
    use axum::{body::Body, http::Request};
    use std::{sync::Arc, time::Duration};
    use tower::ServiceExt;

    let prefix = container_prefix("echo", None);
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("busy-id"),
        ResponseSpec::empty(204),
        running_replica("busy-id", &prefix),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    let provider = Arc::new(manager(&fake, &runtime).await);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let config = crate::Config {
        catalog_path: catalog.0.clone(),
        ..Default::default()
    };
    let resolved = crate::resolve::resolve(
        spec("echo", true),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = crate::AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    let saved = std::fs::read(&catalog.0).unwrap();
    let mut lease = provider.acquire("echo", "busy", 1).unwrap();
    assert!(lease.mark_dispatched());
    drop(lease);

    const RECEIPT: &str = "/runtime/executions/busy";
    runtime.push("GET", RECEIPT, Reply::Hold);
    let router = crate::api::router(state.clone());
    let call = |method, path: &str, body| {
        router.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
    };
    let before = fake.requests().len();
    let delete = tokio::spawn(call("DELETE", "/v1/functions/echo", ""));
    tokio::time::timeout(Duration::from_secs(2), async {
        while !runtime.requests().iter().any(|r| r.path() == RECEIPT) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DELETE must wait for the physical receipt");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    tokio::time::resume();

    let failed = delete.await.unwrap().unwrap();
    assert_eq!(fake.requests().len(), before);
    assert_eq!(std::fs::read(&catalog.0).unwrap(), saved);
    let assert_pending = |reply: axum::response::Response| async move {
        let status = reply.status();
        let body = axum::body::to_bytes(reply.into_body(), 4096).await.unwrap();
        assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
        let response: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(response["error"], "FUNCTION_REMOVAL_PENDING");
    };
    assert_pending(failed).await;
    for reply in [
        call("PATCH", "/v1/functions/echo", r#"{"timeoutMs":2000}"#)
            .await
            .unwrap(),
        call("PUT", "/v1/functions/echo/replicas", r#"{"replicas":2}"#)
            .await
            .unwrap(),
        call("POST", "/v1/functions/echo:invoke", r#"{"input":1}"#)
            .await
            .unwrap(),
        call(
            "POST",
            "/v1/functions",
            r#"{"name":"echo","image":"another:latest","executionMode":"DEPLOYMENT"}"#,
        )
        .await
        .unwrap(),
    ] {
        assert_pending(reply).await;
    }
    assert!(state.get_function("echo").is_none());
    assert_eq!(
        call("GET", "/v1/functions/echo", "")
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(fake.requests().len(), before);
    assert_eq!(std::fs::read(&catalog.0).unwrap(), saved);

    runtime.set_method_reply(
        "GET",
        RECEIPT,
        Reply::Json(
            200,
            json!({
                "state": "RELEASED", "incarnation": "process-a", "executionId": "busy",
                "dispatchAttempt": 1, "handlerStarted": true, "occupancySeconds": 0.1
            }),
        ),
    );
    let removed = call("DELETE", "/v1/functions/echo", "").await.unwrap();
    assert_eq!(removed.status(), 204);
    let requests = fake.requests();
    let deletes: Vec<_> = requests[before..]
        .iter()
        .filter(|r| r.method == "DELETE")
        .collect();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].path, "/v1.44/containers/busy-id?force=1");
    let after: Value = serde_json::from_slice(&std::fs::read(&catalog.0).unwrap()).unwrap();
    assert_eq!(after["functions"], json!([]));
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn delete_retries_the_same_identity_and_releases_only_confirmed_removals() {
    let prefix_a = container_prefix("echo-a", None);
    let prefix_b = container_prefix("echo-b", None);
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("id-b"),
        ResponseSpec::empty(204),
        running_replica("id-a", &prefix_a),
        ResponseSpec::json(500, r#"{"message":"remove failed"}"#),
        running_replica("id-a", &prefix_a),
        ResponseSpec::empty(204),
        running_replica("id-b", &prefix_b),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let lifecycle = manager(&fake, &runtime).await;
    let spec_a = spec("echo-a", false);
    let spec_b = spec("echo-b", false);
    lifecycle.provision(&spec_a, 1).await.expect("provision a");
    lifecycle.provision(&spec_b, 1).await.expect("provision b");

    let error = lifecycle
        .deprovision(&spec_a, &prefix_a)
        .await
        .expect_err("first delete fails");
    assert!(matches!(error, DockerProviderError::Cleanup(_)));
    assert_eq!(
        lifecycle.tracked_count(),
        2,
        "a retryable cleanup keeps the function handle"
    );

    lifecycle
        .deprovision(&spec_a, &prefix_a)
        .await
        .expect("retry removes the same persisted identity");
    assert_eq!(lifecycle.tracked_count(), 1);
    lifecycle
        .deprovision(&spec_b, &prefix_b)
        .await
        .expect("delete b");
    assert_eq!(lifecycle.tracked_count(), 0);

    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        vec![
            "/v1.44/containers/id-a?force=1",
            "/v1.44/containers/id-a?force=1",
            "/v1.44/containers/id-b?force=1",
        ]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn safe_failed_registration_releases_vacant_but_rollback_residue_is_retained() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-safe"),
        ResponseSpec::json(500, r#"{"message":"start failed"}"#),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("id-residual"),
        ResponseSpec::json(500, r#"{"message":"start failed"}"#),
        ResponseSpec::json(500, r#"{"message":"remove failed"}"#),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    let lifecycle = manager(&fake, &runtime).await;
    let spec_a = spec("echo-a", false);
    let spec_b = spec("echo-b", false);

    lifecycle
        .provision(&spec_a, 1)
        .await
        .expect_err("start failure without cleanup ownership");
    assert_eq!(
        lifecycle.tracked_count(),
        0,
        "a vacant failed registration leaves no function-map entry"
    );

    let error = lifecycle
        .provision(&spec_b, 1)
        .await
        .expect_err("failed rollback keeps residual ownership");
    assert!(matches!(
        error,
        DockerProviderError::Rollback { residual_ids, .. }
            if residual_ids == vec!["id-residual".to_owned()]
    ));
    assert_eq!(
        lifecycle.tracked_count(),
        1,
        "uncertain rollback retains its handle for retry"
    );

    lifecycle
        .deprovision(&spec_b, &lifecycle.prefix_for("echo-b"))
        .await
        .expect("retry cleans the residual identity");
    assert_eq!(lifecycle.tracked_count(), 0);
    runtime.shutdown().await;
}

fn one_shot_status(incarnation: &str, active: i32) -> Value {
    json!({
        "schemaVersion": 1,
        "maxConcurrentHandlers": 1,
        "activeHandlers": active,
        "physicalReleaseProof": true,
        "incarnation": incarnation
    })
}

fn generation_of(
    state: &crate::AppState,
    name: &str,
) -> crate::execution_runtime_api::FunctionGeneration {
    let crate::registry::DispatchLookup::Available(_, generation) = state.dispatch_lookup(name)
    else {
        panic!("registered function is not dispatchable");
    };
    crate::execution_runtime_api::FunctionGeneration::new(name, generation).unwrap()
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn autoscaler_fences_wake_up_and_scale_to_zero_against_live_work() {
    use crate::catalog_coordinator::TestPause;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};
    use tokio::time::Instant;

    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, "[]"),
        pull_response(),
        create_response("manual-one"),
        ResponseSpec::empty(204),
        create_response("manual-two"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        create_response("wake-one"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        create_response("wake-two"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..4 {
        runtime.push("GET", "/health", Reply::Status(200));
    }
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let resolve = || {
        let mut function = spec("echo", false);
        function.scaling_config = Some(
            serde_json::from_value(json!({
                "strategy": "INTERNAL", "minReplicas": 0, "maxReplicas": 3
            }))
            .unwrap(),
        );
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap()
    };
    let (function, replacement) = (resolve(), resolve());
    let other = serde_json::from_value(json!({
        "name": "other", "image": "unused", "executionMode": "ECHO"
    }))
    .unwrap();
    let other =
        crate::resolve::resolve(other, config.function_defaults, config.max_lifetime).unwrap();
    let state =
        AppState::new_with_container_provider(config, Arc::new(manager(&fake, &runtime).await))
            .await
            .unwrap();
    let catalog = state
        .invocation()
        .wake_up_catalog
        .get()
        .and_then(std::sync::Weak::upgrade)
        .unwrap();
    let deadline = || Instant::now() + Duration::from_secs(2);
    state.register_function(other).await.unwrap();
    state.register_function(function).await.unwrap();
    let old = generation_of(&state, "echo");
    assert_eq!(catalog.wake_up_target(&old), Some((0, None)));
    state.remove_function("echo").await.unwrap();
    state.register_function(replacement).await.unwrap();
    assert!(catalog.wake_up(&old, deadline()).await.is_err());
    assert_eq!(
        state
            .replica_counts("echo", crate::replica_reads::ReadPath::Freshness)
            .await
            .unwrap(),
        (0, 0)
    );
    assert_eq!(fake.requests().len(), 2);

    let current = generation_of(&state, "echo");
    state.scale_function("echo", 2).await.unwrap();
    catalog.wake_up(&current, deadline()).await.unwrap();
    assert_eq!(
        state
            .replica_counts("echo", crate::replica_reads::ReadPath::Freshness)
            .await
            .unwrap(),
        (2, 2)
    );
    assert_eq!(fake.requests().len(), 7);

    let invocation = state.invocation();
    let capacity = invocation.capacity();
    let execution = invocation.admit_execution("echo", current.id, 0).unwrap();
    let sample = state.autoscale_target("echo").unwrap();
    assert!(
        state.autoscale(sample, 0, false).await.is_err(),
        "queued work must prevent zero"
    );
    drop(execution);
    let dispatch = capacity.try_acquire_direct("echo", 2).unwrap();
    let sample = state.autoscale_target("echo").unwrap();
    assert!(
        state.autoscale(sample, 0, false).await.is_err(),
        "physical dispatch must prevent zero"
    );
    drop(dispatch);
    assert_eq!(fake.requests().len(), 7);

    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    let task = {
        let state = state.clone();
        let sample = state.autoscale_target("echo").unwrap();
        tokio::spawn(async move { state.autoscale(sample, 0, false).await })
    };
    let stopped_at_save = tokio::time::timeout(Duration::from_secs(2), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let blocked_dispatch = capacity.try_acquire(&current, || {}).is_none();
    let independent_dispatch = capacity
        .try_acquire(&generation_of(&state, "other"), || {})
        .is_some();
    let arrived_during_save = invocation.admit_execution("echo", current.id, 0);
    pause.release();
    stopped_at_save.unwrap();
    assert!(
        blocked_dispatch,
        "dispatch must wait while zero is being committed"
    );
    assert!(
        independent_dispatch,
        "another function can dispatch during the same commit"
    );
    let admitted = arrived_during_save.unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(
        state
            .replica_counts("echo", crate::replica_reads::ReadPath::Freshness)
            .await
            .unwrap(),
        (0, 0)
    );
    assert!(
        capacity.try_acquire_direct("echo", 2).is_some(),
        "accepted work can now dispatch through wake-up"
    );
    assert_eq!(fake.requests().len(), 9);
    drop(admitted);

    catalog.wake_up(&current, deadline()).await.unwrap();
    let first = catalog.wake_up_target(&current).unwrap().1.unwrap();
    assert!(first.awaiting_ready());
    // Two wakes of the same registration can have identical replica counts.
    state.scale_function("echo", 0).await.unwrap();
    catalog.wake_up(&current, deadline()).await.unwrap();
    let second = catalog.wake_up_target(&current).unwrap().1.unwrap();
    assert!(second.awaiting_ready());
    assert_ne!(first, second);
    catalog.confirm_wake_up(&current, first, || true);
    assert_eq!(catalog.wake_up_target(&current), Some((1, Some(second))));
    catalog.confirm_wake_up(&current, second, || false);
    assert_eq!(catalog.wake_up_target(&current), Some((1, Some(second))));
    catalog.confirm_wake_up(&current, second, || true);
    assert_eq!(catalog.wake_up_target(&current), Some((1, None)));
    assert_eq!(fake.requests().len(), 14);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

/// Eight registrations whose containers are being checked, and a ninth.
async fn nine_registrations() -> (
    crate::AppState,
    FakeDocker,
    Fixture,
    std::sync::Arc<crate::kubernetes_http_fixture::Gate>,
    Vec<tokio::task::JoinHandle<Result<(), crate::catalog_coordinator::MutationError>>>,
) {
    use crate::catalog_coordinator::MAX_PENDING_MUTATIONS;
    use crate::kubernetes_http_fixture::Gate;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};

    let names: Vec<String> = (0..9).map(|index| format!("function-{index}")).collect();
    let mut responses = vec![version_response()];
    for name in &names {
        responses.extend([
            pull_response(),
            create_response(name),
            ResponseSpec::empty(204),
        ]);
    }
    let fake = FakeDocker::start(responses).await;
    let runtime = Fixture::start().await;
    let ready = Arc::new(Gate::new(9));
    for _ in 0..8 {
        runtime.push(
            "GET",
            "/health",
            Reply::Gate {
                gate: ready.clone(),
                response: Box::new(Reply::Status(200)),
            },
        );
    }
    runtime.push("GET", "/health", Reply::Status(200));
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let state = AppState::new_with_container_provider(
        config.clone(),
        Arc::new(manager(&fake, &runtime).await),
    )
    .await
    .unwrap();
    let mut registrations = Vec::new();
    for (index, name) in names.iter().enumerate() {
        let function = crate::resolve::resolve(
            spec(name, false),
            config.function_defaults,
            config.max_lifetime,
        )
        .unwrap();
        registrations.push(tokio::spawn({
            let state = state.clone();
            async move { state.register_function(function).await.map(drop) }
        }));
        // One at a time, because the fake engine answers in a fixed order.
        tokio::time::timeout(Duration::from_secs(2), async {
            while runtime.requests().len() < (index + 1).min(8)
                || state.catalog_available_admissions() + index + 1 > MAX_PENDING_MUTATIONS
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the registration is accepted");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    (state, fake, runtime, ready, registrations)
}

#[tokio::test]
async fn a_registration_beyond_the_limit_waits_for_its_turn() {
    use std::time::Duration;
    use tokio::time::timeout;

    let (state, fake, runtime, ready, registrations) = nine_registrations().await;
    let bound = Duration::from_secs(2);

    assert_eq!(fake.requests().len(), 1 + 8 * 3, "the ninth starts nothing");
    let removal = timeout(bound, state.remove_function("absent")).await;
    assert!(removal.expect("a removal needs no turn").is_ok());

    timeout(bound, ready.arrive_and_wait()).await.unwrap();
    for registration in registrations {
        let result = timeout(bound, registration).await;
        result.expect("every one ends").unwrap().unwrap();
    }
    assert_eq!(fake.requests().len(), 1 + 9 * 3);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_registration_waiting_for_its_turn_does_not_delay_the_shutdown() {
    use crate::catalog_coordinator::MutationError;
    use std::time::Duration;
    use tokio::time::timeout;

    let (state, fake, runtime, ready, mut registrations) = nine_registrations().await;
    let bound = Duration::from_secs(2);

    state.begin_shutdown();
    let waiting = timeout(bound, registrations.pop().unwrap()).await;
    assert!(matches!(
        waiting.expect("it does not wait for the others").unwrap(),
        Err(MutationError::Closed)
    ));

    timeout(bound, ready.arrive_and_wait()).await.unwrap();
    for registration in registrations {
        let result = timeout(bound, registration).await;
        result.expect("what had started ends").unwrap().unwrap();
    }
    assert_eq!(
        fake.requests().len(),
        1 + 8 * 3,
        "the ninth started nothing"
    );
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_slow_registration_holds_up_only_its_own_name() {
    use crate::catalog_coordinator::MutationError;
    use crate::kubernetes_http_fixture::Gate;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("slow"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("quick"),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    let ready = Arc::new(Gate::new(2));
    runtime.push(
        "GET",
        "/health",
        Reply::Gate {
            gate: ready.clone(),
            response: Box::new(Reply::Status(200)),
        },
    );
    runtime.push("GET", "/health", Reply::Status(200));
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let state = AppState::new_with_container_provider(
        config.clone(),
        Arc::new(manager(&fake, &runtime).await),
    )
    .await
    .unwrap();
    let register = |name: &str| {
        let function = crate::resolve::resolve(
            spec(name, false),
            config.function_defaults,
            config.max_lifetime,
        )
        .unwrap();
        let state = state.clone();
        tokio::spawn(async move { state.register_function(function).await })
    };
    let bound = Duration::from_secs(2);

    let slow = register("slow");
    timeout(bound, async {
        while runtime.requests().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the slow function is being checked");
    let quick = timeout(bound, register("quick")).await;
    quick
        .expect("another function does not wait")
        .unwrap()
        .unwrap();

    // Whoever wants the same name waits: its containers belong to the first registration.
    let removal = tokio::spawn({
        let state = state.clone();
        async move { state.remove_function("slow").await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!removal.is_finished() && !slow.is_finished());
    timeout(bound, ready.arrive_and_wait()).await.unwrap();
    slow.await.unwrap().unwrap();
    removal.await.unwrap().unwrap();
    assert!(matches!(
        register("quick").await.unwrap(),
        Err(MutationError::Registry(_))
    ));
    assert_eq!(fake.requests().len(), 9);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

/// The registration of `slow`, whose container is up and waits at the gate for its check.
async fn slow_registration(
    config: crate::Config,
    later: Vec<ResponseSpec>,
) -> (
    crate::AppState,
    FakeDocker,
    Fixture,
    std::sync::Arc<crate::kubernetes_http_fixture::Gate>,
    tokio::task::JoinHandle<Result<(), crate::catalog_coordinator::MutationError>>,
) {
    use crate::kubernetes_http_fixture::Gate;
    use std::{sync::Arc, time::Duration};

    let mut responses = vec![
        version_response(),
        pull_response(),
        create_response("slow"),
        ResponseSpec::empty(204),
    ];
    responses.extend(later);
    let fake = FakeDocker::start(responses).await;
    let runtime = Fixture::start().await;
    let ready = Arc::new(Gate::new(2));
    runtime.push(
        "GET",
        "/health",
        Reply::Gate {
            gate: ready.clone(),
            response: Box::new(Reply::Status(200)),
        },
    );
    runtime.push("GET", "/health", Reply::Status(200));
    let state = crate::AppState::new_with_container_provider(
        config,
        Arc::new(manager(&fake, &runtime).await),
    )
    .await
    .unwrap();
    let slow = tokio::spawn({
        let state = state.clone();
        async move { register(&state, spec("slow", false)).await }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime.requests().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the slow function is being checked");
    (state, fake, runtime, ready, slow)
}

async fn register(
    state: &crate::AppState,
    function: FunctionSpec,
) -> Result<(), crate::catalog_coordinator::MutationError> {
    let config = crate::Config::default();
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    state.register_function(function).await.map(drop)
}

#[tokio::test]
async fn a_registration_that_loses_the_last_place_removes_its_containers() {
    use crate::catalog_coordinator::MutationError;
    use crate::kubernetes_http_fixture::Gate;
    use crate::registry::RegistryError;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("slow"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("quick"),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    let ready = Arc::new(Gate::new(2));
    runtime.push(
        "GET",
        "/health",
        Reply::Gate {
            gate: ready.clone(),
            response: Box::new(Reply::Status(200)),
        },
    );
    runtime.push("GET", "/health", Reply::Status(200));
    let config = Config {
        experimental_in_memory: true,
        max_functions: 1,
        ..Config::default()
    };
    let state = AppState::new_with_container_provider(
        config.clone(),
        Arc::new(manager(&fake, &runtime).await),
    )
    .await
    .unwrap();
    let register = |name: &str| {
        let function = crate::resolve::resolve(
            spec(name, false),
            config.function_defaults,
            config.max_lifetime,
        )
        .unwrap();
        let state = state.clone();
        tokio::spawn(async move { state.register_function(function).await })
    };

    let slow = register("slow");
    timeout(Duration::from_secs(2), async {
        while runtime.requests().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    register("quick").await.unwrap().unwrap();
    timeout(Duration::from_secs(2), ready.arrive_and_wait())
        .await
        .unwrap();
    assert!(matches!(
        slow.await.unwrap(),
        Err(MutationError::Registry(RegistryError::CountCapacity))
    ));
    let requests = fake.requests();
    assert_eq!(requests.len(), 9);
    assert_eq!(requests[8].method, "DELETE");
    assert!(requests[8].path.contains("/containers/slow?"));

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_registration_leaves_a_catalog_of_unknown_outcome_as_it_is() {
    use crate::catalog::test_hooks::FaultPoint;
    use crate::catalog_coordinator::MutationError;

    let catalog = CatalogFile(std::env::temp_dir().join(format!(
        "nanofaas-uncertain-registration-{}.json",
        std::process::id()
    )));
    let _ = std::fs::remove_file(&catalog.0);
    let config = crate::Config {
        catalog_path: catalog.0.clone(),
        ..crate::Config::default()
    };
    let later = vec![
        pull_response(),
        create_response("quick"),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::json(500, r#"{"message":"remove failed"}"#),
    ];
    let (state, fake, runtime, ready, slow) = slow_registration(config, later).await;

    state.arm_catalog_fault(FaultPoint::AfterRename);
    assert!(matches!(
        register(&state, spec("quick", false)).await,
        Err(MutationError::CommitUncertain(_))
    ));
    let written = std::fs::read_to_string(&catalog.0).unwrap();
    assert!(written.contains("quick"));

    ready.arrive_and_wait().await;
    assert!(matches!(
        slow.await.unwrap(),
        Err(MutationError::CommitUncertain(_))
    ));
    assert_eq!(
        fake.requests().len(),
        9,
        "its container could not be removed"
    );
    assert_eq!(std::fs::read_to_string(&catalog.0).unwrap(), written);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    let _ = state.join_shutdown().await;
    runtime.shutdown().await;
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn autoscaler_background_applies_a_positive_replica_target() {
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("first"),
        ResponseSpec::empty(204),
        create_response("second"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        create_response("third"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Status(200));
    }
    let config = Config {
        experimental_in_memory: true,
        autoscaler_poll_interval: Duration::from_millis(10),
        ..Config::default()
    };
    let mut function = spec("echo", false);
    function.scaling_config = Some(
        serde_json::from_value(json!({
            "strategy": "INTERNAL", "minReplicas": 2, "maxReplicas": 3
        }))
        .unwrap(),
    );
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state =
        AppState::new_with_container_provider(config, Arc::new(manager(&fake, &runtime).await))
            .await
            .unwrap();
    state.register_function(function).await.unwrap();
    state.scale_function("echo", 1).await.unwrap();
    assert_eq!(
        state
            .replica_counts("echo", crate::replica_reads::ReadPath::Freshness)
            .await
            .unwrap(),
        (1, 1)
    );
    state.start_background();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if state
                .replica_counts("echo", crate::replica_reads::ReadPath::Freshness)
                .await
                .unwrap()
                == (2, 2)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("periodic autoscaler should apply positive replica target");
    let requests = fake.requests();
    assert_eq!(requests.len(), 9);
    let pulls = requests
        .iter()
        .filter(|request| request.path.contains("/images/create"));
    assert_eq!(pulls.count(), 1, "later replicas reuse the image");
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(feature = "autoscaler")]
#[tokio::test]
async fn autoscaler_rejects_stale_catalog_observations_before_writing() {
    use crate::catalog_coordinator::{MAX_PENDING_MUTATIONS, MutationError, TestPause};
    use crate::registry::FunctionUpdateRequest;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("original"),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("replacement"),
        ResponseSpec::empty(204),
        create_response("extra"),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"temporary Engine failure"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        runtime.push("GET", "/health", Reply::Status(200));
    }
    let provider = Arc::new(manager(&fake, &runtime).await);
    let path = fake.socket().with_extension("json");
    let config = Config {
        catalog_path: path.clone(),
        ..Config::default()
    };
    let function = || {
        let mut function = spec("echo", false);
        function.scaling_config = Some(
            serde_json::from_value(json!({
                "strategy": "INTERNAL", "minReplicas": 1, "maxReplicas": 3
            }))
            .unwrap(),
        );
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap()
    };
    let (original, replacement) = (function(), function());
    let state = AppState::new_with_container_provider(config, provider)
        .await
        .unwrap();
    state.register_function(original).await.unwrap();

    let check_stale = |target, replicas| {
        let state = state.clone();
        let path = path.clone();
        let requests = fake.requests().len();
        let catalog = std::fs::read(&path).unwrap();
        async move {
            assert!(matches!(
                state.autoscale(target, replicas, replicas > 1).await,
                Err(MutationError::Provider)
            ));
            assert!(
                std::fs::read(path).unwrap() == catalog,
                "a stale decision changed the durable snapshot"
            );
            requests
        }
    };
    let before_delete = state.autoscale_target("echo").unwrap();
    state.remove_function("echo").await.unwrap();
    state.register_function(replacement).await.unwrap();
    // The replacement has the same inputs and a different generation.
    assert_eq!(check_stale(before_delete, 2).await, fake.requests().len());

    let before_patch = state.autoscale_target("echo").unwrap();
    let generation = generation_of(&state, "echo");
    state
        .update_function(
            "echo",
            FunctionUpdateRequest {
                concurrency: Some(3),
                timeout_ms: None,
                max_retries: None,
                concurrency_control: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(generation_of(&state, "echo"), generation);
    assert_eq!(check_stale(before_patch, 2).await, fake.requests().len());
    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    let manual = {
        let state = state.clone();
        tokio::spawn(async move { state.scale_function("echo", 2).await })
    };
    let saving = tokio::time::timeout(Duration::from_secs(2), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    if saving.is_err() {
        pause.release();
    }
    saving.unwrap();
    let stale = {
        let target = state.autoscale_target("echo").unwrap();
        let state = state.clone();
        tokio::spawn(async move { state.autoscale(target, 1, false).await })
    };
    let admitted = tokio::time::timeout(Duration::from_secs(2), async {
        while state.catalog_available_admissions() != MAX_PENDING_MUTATIONS - 2 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    pause.release();
    admitted.unwrap();
    manual.await.unwrap().unwrap();
    assert!(matches!(stale.await.unwrap(), Err(MutationError::Provider)));
    let desired_replicas = || {
        let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        stored["functions"][0]["deploymentMetadata"]["desiredReplicas"].as_i64()
    };
    assert_eq!(desired_replicas(), Some(2));

    let failed = state.autoscale_target("echo").unwrap();
    assert!(matches!(
        state.autoscale(failed, 1, false).await,
        Err(MutationError::Provider)
    ));
    assert_eq!(desired_replicas(), Some(1));
    let retry = state.autoscale_target("echo").unwrap();
    assert_eq!(retry.retry(), Some((1, false)));
    // Supersede the pending automatic removal while the replica still serves.
    state.scale_function("echo", 2).await.unwrap();
    assert_eq!(check_stale(retry, 1).await, fake.requests().len());

    let before_valid = fake.requests().len();

    let current = state.autoscale_target("echo").unwrap();
    state.autoscale(current, 1, false).await.unwrap();
    assert_eq!(desired_replicas(), Some(1));
    assert_eq!(fake.requests().len(), before_valid + 1);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(offload_one_shot)]
fn echo_auction(
    generation: u64,
    replicas: i32,
    epoch: i64,
    ends_at: i128,
) -> crate::offload_auction_state::AuctionState {
    local_auction(&[("echo", generation, replicas)], replicas, epoch, ends_at)
}

#[cfg(offload_one_shot)]
fn local_auction(
    loads: &[(&str, u64, i32)],
    capacity: i32,
    epoch: i64,
    ends_at: i128,
) -> crate::offload_auction_state::AuctionState {
    use crate::offload_auction_state::AuctionEpoch;
    make_test_auction(
        loads,
        capacity,
        AuctionEpoch {
            node: "edge".into(),
            incarnation: "edge-run".into(),
            epoch,
            start: 0,
            end: ends_at,
            revision: 1,
        },
        Default::default(),
    )
}

#[cfg(offload_one_shot)]
fn make_test_auction(
    loads: &[(&str, u64, i32)],
    capacity: i32,
    epoch: crate::offload_auction_state::AuctionEpoch,
    peers: std::collections::BTreeMap<String, String>,
) -> crate::offload_auction_state::AuctionState {
    use crate::offload_auction_state::{AuctionState, FunctionVersion};
    use crate::offload_solver::{Function, LocalProblem, LocalReplicaSolver, Model, SolveLimits};

    let problem = LocalProblem {
        model: Model::Lsp,
        memory_capacity_mib: i64::from(capacity),
        functions: loads
            .iter()
            .map(|&(name, _, load)| Function {
                id: name.into(),
                load: f64::from(load),
                demand_seconds: 1.0,
                utilization: 1.0,
                memory_mib: 1,
                alpha: 1.0,
                delta: 0.9,
                gamma: 0.1,
                price: 0.0,
                fixed_local: 0.0,
                fixed_offload: 0.0,
                inbound: 0.0,
            })
            .collect(),
    };
    let solver = LocalReplicaSolver::new(|| 0);
    let limits = SolveLimits::new(1_000, 10_000, 100).unwrap();
    let solution = solver.solve(&problem, &limits);
    AuctionState::open(
        epoch,
        peers.into(),
        problem,
        loads
            .iter()
            .map(|&(_, generation, _)| FunctionVersion {
                version: "v1".into(),
                generation: i64::try_from(generation).unwrap(),
            })
            .collect(),
        &solution,
    )
    .unwrap()
}

#[cfg(offload_one_shot)]
fn finalized_echo_auction(
    generation: u64,
    replicas: i32,
) -> (
    crate::offload_auction_state::AuctionState,
    crate::offload_readiness::Readiness,
) {
    use crate::offload_readiness::Readiness;
    use crate::offload_round_inbox::RoundEpoch;
    use crate::offload_solver::{LocalReplicaSolver, SolveLimits};

    let mut auction = echo_auction(generation, replicas, 1, 100);
    let solver = LocalReplicaSolver::new(|| 0);
    let limits = SolveLimits::new(1_000, 10_000, 100).unwrap();
    assert!(auction.finalize(&solver, &limits));
    let readiness = Readiness::new(
        auction.envelope("", ""),
        RoundEpoch {
            epoch: 1,
            starts_at: 0,
            ends_at: 100,
            quantum: 1.0,
            session: None,
            max_rounds: 1,
            deadline: 100,
        },
        auction.peers().clone(),
        Vec::new(),
    );
    (auction, readiness)
}

#[cfg(offload_one_shot)]
fn routes_from_observation(generation: u64, desired: i32, ready: i32) -> (f64, f64) {
    use crate::offload_routing_plan::{ReplicaObservation, prepare_local};
    use std::collections::BTreeMap;

    let (auction, readiness) = finalized_echo_auction(generation, desired);
    let observed = BTreeMap::from([(
        "echo",
        ReplicaObservation {
            ready,
            generation: i64::try_from(generation).unwrap(),
        },
    )]);
    let forecast = BTreeMap::from([("echo", f64::from(desired))]);
    let plan = prepare_local(&auction, &readiness, &observed, &forecast).unwrap();
    let route = &plan.local_plan().functions["echo"];
    (route.local_rate, route.cloud_rate)
}

#[cfg(offload_one_shot)]
fn negotiate_echo(
    generation: u64,
    replicas: i32,
    epoch: i64,
    session: &str,
    start: tokio::time::Instant,
    period: std::time::Duration,
) -> crate::offload_coordinator::EpochCoordinator {
    let ends_at = i128::try_from(period.as_nanos()).unwrap();
    negotiate_local(
        echo_auction(generation, replicas, epoch, ends_at),
        session,
        start,
    )
}

#[cfg(offload_one_shot)]
fn negotiate_local(
    auction: crate::offload_auction_state::AuctionState,
    session: &str,
    start: tokio::time::Instant,
) -> crate::offload_coordinator::EpochCoordinator {
    use crate::offload_coordinator::Progress;
    use crate::offload_solver::{LocalReplicaSolver, SolveLimits};
    let mut coordinator = open_test_logical_epoch(auction, session, start, 1);
    let solver = LocalReplicaSolver::new(|| i64::try_from(start.elapsed().as_nanos()).unwrap());
    let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
    for _ in 0..4 {
        assert_eq!(
            coordinator.advance(true, &solver, &limits),
            Progress::Advanced
        );
    }
    assert_eq!(
        coordinator.advance(true, &solver, &limits),
        Progress::Completed
    );
    coordinator
}

#[cfg(offload_one_shot)]
fn open_test_logical_epoch(
    auction: crate::offload_auction_state::AuctionState,
    session: &str,
    start: tokio::time::Instant,
    max_rounds: i32,
) -> crate::offload_coordinator::EpochCoordinator {
    use crate::offload_auction_state::SellerPrices;
    use crate::offload_bids::BidOptions;
    use crate::offload_coordinator::{EpochCoordinator, LogicalEpochStart};
    use crate::offload_round_inbox::RoundEpoch;
    let envelope = auction.envelope("", "");
    let inbox_capacity = (auction.peers().len() * 4).max(1);
    EpochCoordinator::open(
        auction,
        RoundEpoch {
            epoch: envelope.epoch,
            starts_at: envelope.start,
            ends_at: envelope.end,
            quantum: 1.0,
            session: Some(session.into()),
            max_rounds,
            deadline: i64::MAX,
        },
        inbox_capacity,
        BidOptions::new(0.01, 0.0, 0.0, false).unwrap(),
        SellerPrices::new(0.0, 0.0).unwrap(),
        Some(LogicalEpochStart {
            origin: start,
            started: start,
            activation_delay: std::time::Duration::from_secs(5),
            auction_budget: std::time::Duration::from_secs(1),
        }),
    )
    .unwrap()
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_installs_the_plan_before_opening_admission() {
    use crate::offload_actuation::EpochActuation;
    use crate::offload_router::{Origin, Route};
    use crate::{AppState, Config};
    use std::{collections::BTreeMap, sync::Arc, time::Duration};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"image unavailable"}"#),
        pull_response(),
        create_response("id-b"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for id in ["a", "b", "a", "b"] {
        installed_runtime(&runtime, &format!("process-{id}"));
    }
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let mut function = spec("echo", true);
    function.concurrency = Some(2);
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let provider = Arc::new(manager(&fake, &runtime).await);
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let generation = i64::try_from(target.id).unwrap();
    let capacity = state.invocation().capacity();
    let start = tokio::time::Instant::now();
    let period = Duration::from_secs(60);
    let drain_grace = Duration::from_secs(45);
    let deadline = start + Duration::from_secs(5) + period;
    let mut coordinator = negotiate_echo(target.id, 2, 1, "session", start, period);
    let mut epoch = EpochActuation::from_logical_auction(&mut coordinator, drain_grace).unwrap();
    assert!(EpochActuation::from_logical_auction(&mut coordinator, drain_grace).is_none());
    let auction = coordinator.auction();

    assert!(epoch.router().is_none());
    assert!(epoch.readiness().is_none());
    assert!(capacity.can_dispatch(&target));
    let forecasts = BTreeMap::from([("echo", 4.0)]);
    assert!(
        epoch
            .stage_local(&state, auction, &forecasts, false)
            .await
            .is_err()
    );
    assert!(epoch.router().is_none());
    assert!(epoch.readiness().is_none());
    assert!(!capacity.can_dispatch(&target));

    epoch
        .stage_local(&state, auction, &forecasts, false)
        .await
        .unwrap();
    assert_eq!(fake.requests().len(), 8);
    let router = epoch.router().unwrap();
    let route = |draw| router.route("echo", generation, -1, Origin::Original, draw, |_, _| false);
    assert_eq!(route(0.25), Ok(Route::Local));
    assert_eq!(route(0.75), Ok(Route::Cloud));
    assert!(!capacity.can_dispatch(&target));
    assert!(epoch.readiness().is_none());
    assert!(epoch.finish(&state, true).is_err());
    assert!(!capacity.can_dispatch(&target));

    epoch.open_local().await.unwrap();
    assert!(capacity.can_dispatch(&target));
    assert!(epoch.readiness().is_some());
    epoch.finish(&state, true).unwrap();
    let published = epoch.router().unwrap();
    assert_eq!(
        published.route("echo", generation, -1, Origin::Original, 0.75, |_, _| false),
        Ok(Route::Cloud)
    );
    let active = capacity.try_acquire_direct("echo", 2).unwrap();
    let occupied = provider.acquire("echo", "previous-epoch", 1).unwrap();
    tokio::time::pause();
    tokio::time::advance(deadline - tokio::time::Instant::now()).await;
    assert_eq!(
        published.route("echo", generation, -1, Origin::Original, 0.25, |_, _| false),
        Ok(Route::Local)
    );
    assert!(capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "during-grace", 1).is_some());
    tokio::time::advance(period / 2).await;
    assert_eq!(
        published.route("echo", generation, 0, Origin::Original, 0.25, |_, _| false),
        Ok(Route::Cloud)
    );
    assert!(epoch.router().is_none());
    assert!(!capacity.can_dispatch(&target));
    assert!(capacity.try_acquire_direct("echo", 2).is_none());
    assert!(provider.acquire("echo", "expired", 1).is_none());
    assert_eq!(capacity.generation_state(&target).unwrap().in_flight, 1);
    epoch.withdraw();
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 1, 2, lease_deadline())
            .await
            .is_err()
    );

    // Readiness uses real sockets. A paused clock jumps to the probe deadline
    // whenever the runtime is idle, before the answers arrive.
    tokio::time::resume();
    installed_runtime(&runtime, "process-a");
    installed_runtime(&runtime, "process-b");
    let successor = state
        .prepare_one_shot_replicas(target.clone(), 2, 2, lease_deadline())
        .await
        .unwrap();
    assert_eq!(successor.status.ready_replicas, 2);
    assert!(!capacity.can_dispatch(&target));
    assert_eq!(capacity.generation_state(&target).unwrap().in_flight, 1);

    epoch.retire(&state).await.unwrap();
    state.publish_one_shot_replicas(successor).await.unwrap();
    assert!(capacity.can_dispatch(&target));
    let other = provider.acquire("echo", "next-epoch", 1).unwrap();
    assert_ne!(other.endpoint_url(), occupied.endpoint_url());
    assert!(provider.acquire("echo", "no-idle-slot", 1).is_none());
    assert_eq!(fake.requests().len(), 8, "handoff reuses both containers");

    drop(other);
    drop(occupied);
    drop(active);
    assert_eq!(capacity.generation_state(&target).unwrap().in_flight, 0);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_prepares_and_activates_from_http() {
    exercise_one_shot_http(crate::config::ForecastProvider::Oracle, false).await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
fn one_shot_recipe_clock() -> crate::offload_epoch_lifecycle::ClockHealth {
    crate::offload_epoch_lifecycle::ClockHealth::new(
        jiff::SignedDuration::from_millis(100),
        jiff::SignedDuration::from_secs(300),
    )
    .unwrap()
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_ack_loss_and_recovery_are_published_by_the_activation_route() {
    use crate::offload_auction_codec::{LogicalBatch, Phase};
    use crate::offload_auction_state::AuctionEpoch;
    use crate::offload_coordinator::Progress;
    use crate::offload_epoch_lifecycle::{LogicalEpochService, LogicalEpochs, PeerContact};
    use crate::offload_inbound::InboundPeer;
    use crate::offload_round_inbox::{EpochTopic, Receipt};
    use crate::offload_solver::{LocalReplicaSolver, SolveLimits};
    use crate::{AppState, Config};
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tokio::{
        sync::{mpsc, oneshot},
        time::Instant,
    };
    use tower::ServiceExt;

    async fn pair_node(name: &str, second_ready: bool) -> (FakeDocker, Fixture, AppState) {
        let fake = FakeDocker::start(vec![
            version_response(),
            pull_response(),
            create_response(&format!("{name}-first")),
            ResponseSpec::empty(204),
            create_response(&format!("{name}-second")),
            ResponseSpec::empty(204),
            ResponseSpec::empty(204),
            ResponseSpec::empty(204),
        ])
        .await;
        let runtime = Fixture::start().await;
        let first = format!("{name}-runtime-first");
        let second = format!("{name}-runtime-second");
        for process in [&first, &second, &first] {
            installed_runtime(&runtime, process);
        }
        if second_ready {
            installed_runtime(&runtime, &second);
        } else {
            runtime.push("GET", "/health", Reply::Status(503));
        }
        let config = Config {
            catalog_path: fake.socket().with_extension("json"),
            ..Config::default()
        };
        let mut function = spec("f", true);
        function.concurrency = Some(2);
        let resolved =
            crate::resolve::resolve(function, config.function_defaults, config.max_lifetime)
                .unwrap();
        let state =
            AppState::new_with_container_provider(config, Arc::new(manager(&fake, &runtime).await))
                .await
                .unwrap();
        state.register_function(resolved).await.unwrap();
        (fake, runtime, state)
    }

    async fn deliver_readiness(
        target: mpsc::Sender<InboundPeer>,
        sender: &str,
        topic: EpochTopic,
        bytes: Arc<[u8]>,
    ) -> Option<Vec<u8>> {
        let (reply, result) = oneshot::channel();
        target
            .send(InboundPeer {
                topic,
                sender: sender.into(),
                bytes,
                reply,
            })
            .await
            .ok()?;
        Some(result.await.ok()?.wire().to_vec())
    }

    for lost_ack_replies in [0, 1, usize::MAX] {
        let permanent_loss = lost_ack_replies == usize::MAX;
        let (_fake, runtime, state) = pair_node("buyer", true).await;
        let (seller_engine, seller_runtime, seller_state) = pair_node("seller", false).await;
        let buyer_gen = generation_of(&state, "f").id;
        let seller_gen = generation_of(&seller_state, "f").id;

        let start = Instant::now();
        let node = |name: &str, peer: &str, generation, memory, load| {
            let auction = make_test_auction(
                &[("f", generation, load)],
                memory,
                AuctionEpoch {
                    node: name.into(),
                    incarnation: format!("{name}-run"),
                    epoch: 1,
                    start: 0,
                    end: 30_000_000_000,
                    revision: 1,
                },
                BTreeMap::from([(peer.to_owned(), format!("{peer}-run"))]),
            );
            open_test_logical_epoch(auction, "session", start, 2)
        };
        let mut buyer = node("buyer", "seller", buyer_gen, 2, 7);
        let mut seller = node("seller", "buyer", seller_gen, 2, 0);
        let solver = LocalReplicaSolver::new(|| 0);
        let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
        for step in 0..9 {
            for from_buyer in [true, false] {
                let (name, peer, sender, receiver) = if from_buyer {
                    ("buyer", "seller", &mut buyer, &mut seller)
                } else {
                    ("seller", "buyer", &mut seller, &mut buyer)
                };
                assert_eq!(sender.advance(true, &solver, &limits), Progress::Waiting);
                let position = sender.position();
                let bytes = sender.request(peer).unwrap().unwrap();
                let receipt = receiver.receive(name, &bytes, 0, true);
                assert_eq!(receipt, Receipt::Accepted, "{position:?} {name}");
                assert!(sender.acknowledge(peer, position, &receipt.wire()));
            }
            let expected = if step == 8 {
                Progress::Completed
            } else {
                Progress::Advanced
            };
            assert_eq!(buyer.advance(true, &solver, &limits), expected);
            assert_eq!(seller.advance(true, &solver, &limits), expected);
        }
        let [grant] = buyer.auction().assignments() else {
            panic!(
                "expected a single grant: {:?}",
                buyer.auction().assignments()
            );
        };
        assert_eq!(grant.quantity, 2);
        let grant_id = grant.id.clone();
        let (to_buyer, buyer_inbox) = mpsc::channel(1);
        let (to_seller, seller_inbox) = mpsc::channel(1);
        let ack_packets = Arc::new(Mutex::new(Vec::<Arc<[u8]>>::new()));
        let send_to_seller = {
            let ack_packets = Arc::clone(&ack_packets);
            move |topic, peer: String, bytes: Arc<[u8]>| {
                let ack_packets = Arc::clone(&ack_packets);
                let to_seller = to_seller.clone();
                async move {
                    assert_eq!(topic, EpochTopic::Readiness);
                    assert_eq!(peer, "seller");
                    let batch = LogicalBatch::decode(&bytes)
                        .unwrap()
                        .for_session("session", 2)
                        .unwrap();
                    let reply =
                        deliver_readiness(to_seller, "buyer", topic, Arc::clone(&bytes)).await;
                    assert_eq!(reply.as_deref(), Some([1].as_slice()));
                    if batch.position().1 == Phase::ReadyAck {
                        let mut packets = ack_packets.lock().unwrap();
                        packets.push(bytes);
                        if packets.len() <= lost_ack_replies {
                            return None;
                        }
                    }
                    reply
                }
            }
        };
        let send_to_buyer = move |topic, peer: String, bytes| {
            assert_eq!(topic, EpochTopic::Readiness);
            assert_eq!(peer, "buyer");
            deliver_readiness(to_buyer.clone(), "seller", topic, bytes)
        };
        let lifecycle = || {
            LogicalEpochs::new(
                "session".into(),
                Duration::from_secs(3),
                Duration::from_secs(2),
                Duration::from_millis(120),
            )
        };
        let mut service = LogicalEpochService::start(
            lifecycle(),
            state.clone(),
            buyer_inbox,
            send_to_seller,
            || true,
            one_shot_recipe_clock(),
            None,
        );
        let mut seller_service = LogicalEpochService::start(
            lifecycle(),
            seller_state.clone(),
            seller_inbox,
            send_to_buyer,
            || true,
            one_shot_recipe_clock(),
            None,
        );
        service
            .stage(buyer, BTreeMap::from([("f".into(), 7.0)]), false, None)
            .await
            .unwrap();
        seller_service
            .stage(seller, BTreeMap::from([("f".into(), 0.0)]), false, None)
            .await
            .unwrap();
        let admin = service.administrative_routes(
            PeerContact {
                incarnation: "buyer-run".into(),
                invocation_uri: None,
            },
            || Arc::new(BTreeMap::new()),
        );
        let activate = || {
            admin.clone().oneshot(
                Request::post("/v1/admin/offload/one-shot/sessions/session/epochs/1/activate")
                    .body(Body::empty())
                    .unwrap(),
            )
        };
        let (response, seller_outcome) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(activate(), seller_service.activate("session", 1))
        })
        .await
        .unwrap();
        let response = response.unwrap();
        let seller_outcome = seller_outcome.unwrap();
        assert_eq!(seller_outcome.desired_replicas["f"], 2);
        assert_eq!(seller_outcome.ready_replicas["f"], 1);
        let [inbound] = seller_outcome.plan.functions["f"].inbound.as_slice() else {
            panic!("seller must reserve a single inbound grant");
        };
        assert_eq!(inbound.quantity, 1);
        assert_eq!(inbound.id, grant_id);
        let seller_admin = seller_service.administrative_routes(
            PeerContact {
                incarnation: "seller-run".into(),
                invocation_uri: None,
            },
            || Arc::new(BTreeMap::new()),
        );
        let before_drain = seller_engine.requests().len();
        let drain = seller_admin
            .oneshot(
                Request::post("/v1/admin/offload/one-shot/drain-and-release")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(drain.status().as_u16(), 200);
        assert_eq!(
            to_bytes(drain.into_body(), 8192).await.unwrap().as_ref(),
            b"false"
        );
        assert_eq!(seller_engine.requests().len(), before_drain);
        let status = response.status();
        assert_eq!(response.headers()["content-type"], "application/json");
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(status.as_u16(), 200, "{body}");
        assert_eq!(body["status"], "DEGRADED");
        let function = &body["plan"]["functions"]["f"];
        assert_eq!(function["localRate"], 2.0);
        let outbound = function["outbound"].as_array().unwrap();
        let [diagnostic] = body["diagnostics"].as_array().unwrap().as_slice() else {
            panic!("expected exactly one diagnostic: {body}");
        };
        assert_eq!(diagnostic["assignmentId"], grant_id);
        assert_eq!(diagnostic["negotiatedQuantity"], 2);
        assert_eq!(diagnostic["readyReceived"], true);
        assert_eq!(diagnostic["ackSent"], true);
        assert_eq!(diagnostic["ackReceived"], false);
        assert_eq!(diagnostic["residualCloudRate"], function["cloudRate"]);
        if permanent_loss {
            assert!(outbound.is_empty());
            assert_eq!(function["cloudRate"], 5.0);
            assert_eq!(diagnostic["confirmedQuantity"], 0);
            assert_eq!(diagnostic["ackResponseReceived"], false);
            assert_eq!(diagnostic["reason"], "TIMEOUT");
        } else {
            assert_eq!(outbound.len(), 1);
            assert_eq!(outbound[0]["id"], grant_id);
            assert_eq!(outbound[0]["quantity"], 1);
            assert_eq!(function["cloudRate"], 4.0);
            assert_eq!(diagnostic["confirmedQuantity"], 1);
            assert_eq!(diagnostic["ackResponseReceived"], true);
            assert_eq!(diagnostic["reason"], "PARTIAL_READY");
        }
        let count = {
            let packets = ack_packets.lock().unwrap();
            if permanent_loss {
                assert!(packets.len() >= 2);
            } else {
                assert_eq!(packets.len(), lost_ack_replies + 1);
            }
            assert!(
                packets
                    .iter()
                    .all(|bytes| bytes.as_ref() == packets[0].as_ref())
            );
            packets.len()
        };
        let replay = activate().await.unwrap();
        assert_eq!(replay.status(), status);
        let replay: Value =
            serde_json::from_slice(&to_bytes(replay.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(replay, body);
        assert_eq!(ack_packets.lock().unwrap().len(), count);

        service.shutdown().await.unwrap();
        seller_service.shutdown().await.unwrap();
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
        seller_state.join_shutdown().await.unwrap();
        runtime.shutdown().await;
        seller_runtime.shutdown().await;
    }
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v2_catch_up_waits_for_physical_drain_before_freezing_inputs() {
    use crate::config::ForecastProvider;
    use crate::offload_epoch_lifecycle::{
        LogicalEpochService, LogicalEpochs, PeerContact, ScheduleTransport,
    };
    use crate::offload_settings::OneShotSettings;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{
        collections::BTreeMap,
        sync::{Arc, RwLock},
        time::Duration,
    };
    use tokio::{
        sync::{Notify, mpsc},
        time::{advance, pause, resume, timeout},
    };
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..2 {
        installed_runtime(&runtime, "process-a");
    }
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;
    let anchor = Timestamp::now();
    let end = anchor.checked_add(SignedDuration::from_secs(60)).unwrap();
    install_v1_forecast(&state, anchor, [(anchor, end)]);
    let mut document = v1_timing_config(&state, anchor, "PT60S", "PT4S");
    document["schemaVersion"] = 2.into();
    document["sessionId"] = "session".into();
    document["scheduled"] = true.into();
    document["negotiation"]["peerTimeout"] = "PT64S".into();
    let settings = OneShotSettings::decode(&serde_json::to_vec(&document).unwrap()).unwrap();
    let labels = settings.logical_labels(3).unwrap();
    state.configure_one_shot_inputs(0, settings, true).unwrap();

    let local = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let roster = Arc::new(RwLock::new(Arc::new(BTreeMap::new())));
    let scheduled_roster = Arc::clone(&roster);
    let scheduled_contact = local.clone();
    let status_entered = Arc::new(Notify::new());
    let release_status = Arc::new(Notify::new());
    let checked = Arc::clone(&status_entered);
    let allow = Arc::clone(&release_status);
    let transport = ScheduleTransport::new(
        move || Some(scheduled_contact.clone()),
        move || Arc::clone(&scheduled_roster.read().unwrap()),
        move |peer, request| {
            let checked = Arc::clone(&checked);
            let allow = Arc::clone(&allow);
            async move {
                assert_eq!(peer, "neighbor");
                let mut packet: Value = serde_json::from_slice(&request).unwrap();
                if packet["kind"] == "STATUS_REQUEST" {
                    checked.notify_one();
                    allow.notified().await;
                    packet["kind"] = "STATUS".into();
                    packet["senderId"] = "neighbor".into();
                    packet["incarnation"] = "neighbor-run".into();
                    return Some(serde_json::to_vec(&packet).unwrap());
                }
                assert_eq!(packet["kind"], "PROPOSE");
                Some(vec![1])
            }
        },
    );
    let (_wire, inbound) = mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ),
        state.clone(),
        inbound,
        |_, _, _| async { panic!("no auction should start during physical drain") },
        || true,
        one_shot_recipe_clock(),
        Some(transport),
    );
    let admin_roster = Arc::clone(&roster);
    let admin =
        service.administrative_routes(local, move || Arc::clone(&admin_roster.read().unwrap()));
    let call = |method, path: &str, body: Value| {
        admin.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
    };
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    assert_eq!(
        call(
            "POST",
            "sessions/session/start",
            json!({"firstEpoch": 0, "activationDelay": "PT2S"})
        )
        .await
        .unwrap()
        .status(),
        StatusCode::OK
    );
    timeout(Duration::from_secs(1), async {
        while data(call("GET", "status", Value::Null).await.unwrap()).await["state"] != "NEGOTIATED"
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    pause();
    advance(Duration::from_secs(2)).await;
    resume();
    timeout(Duration::from_secs(1), async {
        while data(call("GET", "status", Value::Null).await.unwrap()).await["activePlan"]["epoch"]
            != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let generation = generation_of(&state, "f");
    let provider = state.invocation().managed_container.as_ref().unwrap();
    let mut occupied = provider.acquire("f", "catch-up-held", 1).unwrap();
    let receipt_path = "/runtime/executions/catch-up-held";
    let receipt = |state| {
        Reply::Json(
            200,
            json!({
                "state": state, "incarnation": "process-a", "executionId": "catch-up-held",
                "dispatchAttempt": 1, "handlerStarted": true, "occupancySeconds": 0.1
            }),
        )
    };
    runtime.set_method_reply("GET", receipt_path, receipt("ACTIVE"));
    assert!(occupied.mark_dispatched());
    let before = fake.requests().len();
    let freezes = state.offload_input_freeze_count();
    *roster.write().unwrap() = Arc::new(BTreeMap::from([(
        "neighbor".into(),
        PeerContact {
            incarnation: "neighbor-run".into(),
            invocation_uri: None,
        },
    )]));
    let proposal = json!({
        "schemaVersion": 2, "kind": "PROPOSE", "sessionId": "session",
        "senderId": "neighbor", "incarnation": "neighbor-run", "epoch": 3,
        "startsAt": Timestamp::from_nanosecond(labels.0).unwrap().to_string(),
        "endsAt": Timestamp::from_nanosecond(labels.1).unwrap().to_string(),
        "activationDelay": "PT4S"
    });
    assert_eq!(
        service
            .receive_initiation(
                "neighbor".into(),
                serde_json::to_vec(&proposal).unwrap().into()
            )
            .await,
        [1]
    );
    timeout(Duration::from_secs(1), status_entered.notified())
        .await
        .unwrap();
    pause();
    advance(Duration::from_secs(61)).await;
    release_status.notify_one();
    resume();

    let capacity = state.invocation().capacity();
    timeout(Duration::from_secs(1), async {
        while !capacity.state("f").unwrap().replica_paused {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("catch-up reached physical drain after STATUS");
    assert!(!capacity.can_dispatch(&generation));
    assert_eq!(state.offload_input_freeze_count(), freezes);
    assert_eq!(fake.requests().len(), before);
    let during = data(call("GET", "status", Value::Null).await.unwrap()).await;
    assert_eq!(during["activePlan"], json!({}));
    assert_eq!(during["busy"], true);
    let competing = call(
        "POST",
        "sessions/session/epochs/3/prepare",
        json!({
            "startsAt": proposal["startsAt"], "endsAt": proposal["endsAt"], "activationDelay": "PT4S"
        }),
    );
    tokio::pin!(competing);
    assert!(futures_util::poll!(&mut competing).is_pending());
    pause();
    advance(Duration::from_secs(21)).await;
    resume();
    let rejected = timeout(Duration::from_secs(1), &mut competing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::CONFLICT);
    assert_eq!(state.offload_input_freeze_count(), freezes);
    assert_eq!(fake.requests().len(), before);
    let events = data(call("GET", "epochs/3/events", Value::Null).await.unwrap()).await;
    assert_eq!(events["entries"], json!([]));
    let failed = data(call("GET", "status", Value::Null).await.unwrap()).await;
    assert_eq!(failed["busy"], false);
    assert_eq!(failed["state"], "FAILED");

    runtime.set_method_reply("GET", receipt_path, receipt("RELEASED"));
    drop(occupied);
    service.shutdown().await.unwrap();
    let requests = fake.requests();
    assert_eq!(requests.len(), before + 1);
    assert_eq!(requests[before].method, "DELETE");
    assert!(requests[before].path.contains("/containers/id-a?"));
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v2_manual_history_hands_off_to_one_monotonic_activation() {
    use crate::config::ForecastProvider;
    use crate::offload_epoch_lifecycle::{
        LogicalEpochService, LogicalEpochs, PeerContact, ScheduleTransport,
    };
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{sync::Arc, time::Duration};
    use tokio::{
        sync::mpsc,
        time::{advance, pause, resume, timeout},
    };
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.set_method_reply("GET", "/health", Reply::Status(200));
    runtime.set_method_reply(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("process-a", 0)),
    );
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;
    let anchor = Timestamp::now();
    let label = |epoch: i64| {
        anchor
            .checked_add(SignedDuration::from_secs(60 * epoch))
            .unwrap()
    };
    install_v1_forecast(
        &state,
        anchor,
        (0..=20).map(|epoch| (label(epoch), label(epoch + 1))),
    );
    let mut settings = v1_timing_config(&state, anchor, "PT60S", "PT4S");
    settings["schemaVersion"] = 2.into();
    settings["sessionId"] = "session".into();

    let local = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let endpoint = local.clone();
    let transport = ScheduleTransport::new(
        move || Some(endpoint.clone()),
        Arc::default,
        |_, _| async { panic!("no remote schedule traffic") },
    );
    let (_wire, inbound) = mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ),
        state.clone(),
        inbound,
        |_, _, _| async { panic!("no remote auction traffic") },
        || true,
        one_shot_recipe_clock(),
        Some(transport),
    );
    let admin = service.administrative_routes(local, Arc::default);
    let call = |method, path: &str, body: Value, revision: i64| {
        admin.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .header("If-Match", revision.to_string())
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
    };
    let data = |response: axum::response::Response| async move {
        let status = response.status();
        let body = to_bytes(response.into_body(), 8192).await.unwrap();
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        serde_json::from_slice::<Value>(&body).unwrap()
    };
    let status = || call("GET", "status", Value::Null, 0);
    let events = || call("GET", "epochs/20/events", Value::Null, 0);
    assert_eq!(
        call("PUT", "config", settings.clone(), 0)
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    for epoch in 0..20 {
        let window = json!({
            "startsAt": label(epoch).to_string(),
            "endsAt": label(epoch + 1).to_string(),
            "activationDelay": "PT4S"
        });
        let path = format!("sessions/session/epochs/{epoch}");
        let prepared = call("POST", &format!("{path}/prepare"), window, 0)
            .await
            .unwrap();
        assert_eq!(data(prepared).await["status"], "NEGOTIATED");
        let activated = call("POST", &format!("{path}/activate"), Value::Null, 0)
            .await
            .unwrap();
        assert_eq!(data(activated).await["plan"]["epoch"], epoch);
    }

    settings["scheduled"] = true.into();
    assert_eq!(
        call("PUT", "config", settings.clone(), 1)
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let start = |epoch| {
        call(
            "POST",
            "sessions/session/start",
            json!({
                "firstEpoch": epoch, "activationDelay": "PT20S"
            }),
            0,
        )
    };
    assert_eq!(start(0).await.unwrap().status(), StatusCode::CONFLICT);
    let requests = fake.requests().len();
    let freezes = state.offload_input_freeze_count();
    pause();
    let armed = data(start(20).await.unwrap()).await;
    assert_eq!(armed["armed"], true);
    assert_eq!(data(start(20).await.unwrap()).await, armed);
    timeout(Duration::from_secs(1), async {
        while data(status().await.unwrap()).await["state"] != "NEGOTIATED" {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("scheduled preparation must complete before activation");
    advance(Duration::from_secs(19)).await;
    let waiting = data(status().await.unwrap()).await;
    assert_eq!(waiting["clockHealthy"], false);
    assert_eq!(waiting["activePlan"]["epoch"], 19);
    assert_eq!(fake.requests().len(), requests);
    assert_eq!(state.offload_input_freeze_count(), freezes + 1);
    let negotiated = data(events().await.unwrap()).await;
    assert_eq!(negotiated["entries"].as_array().unwrap().len(), 1);
    assert_eq!(negotiated["entries"][0]["event"]["status"], "NEGOTIATED");

    let metrics = service.metrics_reader().snapshot();
    assert!(metrics.epochs.contains(&("NEGOTIATED", 21)));
    assert!(metrics.epochs.contains(&("PREPARED", 20)));
    assert_eq!(metrics.solver.unwrap().count, 21);
    assert_eq!(metrics.operational.unwrap().count, 20);

    advance(Duration::from_secs(1)).await;
    resume();
    timeout(Duration::from_secs(1), async {
        while data(status().await.unwrap()).await["activePlan"]["epoch"] != 20 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    settings["scheduled"] = false.into();
    assert_eq!(
        call("PUT", "config", settings, 2).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(data(status().await.unwrap()).await["automaticArmed"], false);
    let activated = data(events().await.unwrap()).await;
    assert_eq!(activated["entries"].as_array().unwrap().len(), 2);
    assert_eq!(activated["entries"][1]["event"]["status"], "PREPARED");
    assert_eq!(state.offload_input_freeze_count(), freezes + 1);
    let metrics = service.metrics_reader().snapshot();
    assert!(metrics.epochs.contains(&("PREPARED", 21)));
    assert_eq!(metrics.operational.unwrap().count, 21);
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_uses_local_fallback_when_ewma_has_no_samples() {
    exercise_one_shot_http(crate::config::ForecastProvider::Ewma, false).await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_arms_activates_and_disarms_scheduled_v2() {
    exercise_one_shot_http(crate::config::ForecastProvider::Oracle, true).await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_auction_deadline_censors_the_failed_preparation() {
    let (schedule_status, revision) = exercise_v1_timing_sample(V1TimingSample::Expired, 19).await;
    assert_eq!(schedule_status, axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(revision, 1);
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_rejects_enabling_scheduling_during_manual_preparation() {
    let (schedule_status, revision) = exercise_v1_timing_sample(V1TimingSample::Expired, 20).await;
    assert_eq!(
        (schedule_status, revision),
        (axum::http::StatusCode::CONFLICT, 1)
    );
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_degraded_samples_do_not_qualify_but_prepared_samples_do() {
    use axum::http::StatusCode;

    assert_eq!(
        exercise_v1_timing_sample(V1TimingSample::Unready, 19).await,
        (StatusCode::BAD_REQUEST, 1)
    );
    assert_eq!(
        exercise_v1_timing_sample(V1TimingSample::Ready, 19).await,
        (StatusCode::OK, 2)
    );
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum V1TimingSample {
    Expired,
    Unready,
    Ready,
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offload_v1_shutdown_fences_a_tick_held_before_input_capture() {
    let (probes, event) = exercise_v1_shutdown_during_tick(false).await;
    assert_eq!(probes, 0, "{event}");
    assert_eq!(event["entries"], json!([]));
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offload_v1_shutdown_joins_a_tick_held_in_input_freeze_then_restarts() {
    let (probes, event) = exercise_v1_shutdown_during_tick(true).await;
    assert_eq!(probes, 0, "{event}");
    assert_eq!(event["entries"], json!([]));
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn exercise_v1_shutdown_during_tick(restart_after_freeze: bool) -> (usize, Value) {
    use crate::config::ForecastProvider;
    use crate::offload_epoch_lifecycle::{
        PeerContact, ScheduleTransport, legacy_timing_test_service,
    };
    use crate::offload_settings::OneShotSettings;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{
        future::pending,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::Duration,
    };
    use tokio::{sync::Notify, time::timeout};
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    installed_runtime(&runtime, "process-a");
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;

    let now = Timestamp::now();
    let (anchor_offset, period, period_label, lead_label) = if restart_after_freeze {
        (4, 6, "PT6S", "PT5S")
    } else {
        (8, 15, "PT15S", "PT10S")
    };
    let period = SignedDuration::from_secs(period);
    let anchor = now
        .checked_add(SignedDuration::from_secs(anchor_offset))
        .unwrap();
    let end = anchor.checked_add(period).unwrap();
    let next_end = end.checked_add(period).unwrap();
    install_v1_forecast(&state, now, [(anchor, end), (end, next_end)]);
    let mut config = v1_timing_config(&state, anchor, period_label, lead_label);
    if restart_after_freeze {
        config["negotiation"]["auctionBudget"] = "PT1S".into();
    }
    let initial = OneShotSettings::decode(&serde_json::to_vec(&config).unwrap()).unwrap();
    state.configure_one_shot_inputs(0, initial, true).unwrap();
    let contact = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let local = contact.clone();
    let lookups = AtomicUsize::new(0);
    let entered = Arc::new(Notify::new());
    let held = Arc::clone(&entered);
    let (release, proceed) = mpsc::channel();
    let proceed = Mutex::new(proceed);
    let transport = ScheduleTransport::new(
        move || {
            // The first lookup identifies the claim. The peer fence looks up
            // the endpoint again after setting busy and before freezing input.
            if lookups.fetch_add(1, Ordering::SeqCst) == 1 {
                held.notify_one();
                tokio::task::block_in_place(|| {
                    proceed
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(3))
                        .unwrap();
                });
            }
            Some(local.clone())
        },
        Arc::default,
        |_, _| pending(),
    );
    let (mut service, command_waiting) = legacy_timing_test_service(
        state.clone(),
        one_shot_recipe_clock(),
        transport,
        |_, _, _| async { panic!("no peer traffic on the local grid") },
        20,
    );
    let app = service.administrative_routes(contact, Arc::default);
    let put = |app: &axum::Router, path: &str, revision: i64, body: &Value| {
        app.clone().oneshot(
            Request::put(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .header("If-Match", revision.to_string())
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
    };
    let status = |app: &axum::Router| {
        let response = app.clone().oneshot(
            Request::get("/v1/admin/offload/one-shot/status")
                .body(Body::empty())
                .unwrap(),
        );
        async {
            let response = response.await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
                .unwrap()
        }
    };
    let probes = || {
        runtime
            .requests()
            .iter()
            .filter(|request| request.target == "/runtime/status")
            .count()
    };
    assert_eq!(
        put(
            &app,
            "clock-health",
            1,
            &json!({
                "offset": "PT0S", "measuredAt": now.to_string()
            })
        )
        .await
        .unwrap()
        .status(),
        StatusCode::OK
    );
    let before = probes();
    assert_eq!(before, 1, "registration probes readiness once");
    config["scheduled"] = true.into();
    assert_eq!(
        put(&app, "config", 1, &config).await.unwrap().status(),
        StatusCode::OK
    );
    timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("first peer fence check");
    assert_eq!(status(&app).await["busy"], true);
    assert_eq!(probes(), before, "held tick has not reached readiness");
    assert!(
        v1_epoch_events(&app, 0).await["entries"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let registry_hold = if restart_after_freeze {
        let hold = park_offload_registry(&state).await;
        release.send(()).unwrap();
        timeout(Duration::from_secs(1), async {
            while state.offload_input_freeze_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the tick reached the held registry inside input freeze");
        assert_eq!(probes(), before);
        Some(hold)
    } else {
        None
    };

    let stop = tokio::spawn(async move { service.shutdown().await });
    timeout(Duration::from_secs(1), async {
        while !command_waiting() {
            assert!(
                !stop.is_finished(),
                "shutdown finished during the held tick"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown reaches the owner before the input gate opens");
    if let Some((release_registry, holder)) = registry_hold {
        release_registry.send(()).unwrap();
        holder.await.unwrap();
    } else {
        release.send(()).unwrap();
    }
    timeout(Duration::from_secs(3), stop)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(status(&app).await["busy"], false);
    assert_eq!(status(&app).await["activePlan"], json!({}));
    assert_eq!(
        state.offload_input_freeze_count(),
        usize::from(restart_after_freeze)
    );
    let after = probes();
    let page = v1_epoch_events(&app, 0).await;
    assert_eq!(
        fake.requests().len(),
        4,
        "the stopped tick owns no new replicas"
    );
    if restart_after_freeze {
        let successor = PeerContact {
            incarnation: "edge-next".into(),
            invocation_uri: Some("http://edge:8080".parse().unwrap()),
        };
        let local = successor.clone();
        let transport =
            ScheduleTransport::new(move || Some(local.clone()), Arc::default, |_, _| pending());
        let (mut owner, _) = legacy_timing_test_service(
            state.clone(),
            one_shot_recipe_clock(),
            transport,
            |_, _, _| async { panic!("no peer traffic on the restarted grid") },
            20,
        );
        let current = owner.administrative_routes(successor, Arc::default);
        assert_eq!(status(&current).await["activePlan"], json!({}));
        assert_eq!(
            put(
                &current,
                "clock-health",
                2,
                &json!({"offset": "PT0S", "measuredAt": Timestamp::now().to_string()})
            )
            .await
            .unwrap()
            .status(),
            StatusCode::OK
        );
        // The successor must first reach the next window of the real UTC grid.
        let lead = SignedDuration::from_secs(5);
        let next_claim = end.checked_sub(lead).unwrap();
        while Timestamp::now() < next_claim {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            put(&current, "config", 2, &config).await.unwrap().status(),
            StatusCode::OK
        );
        assert_prepared_v1_epoch(&current, 1).await;
        assert_eq!(state.offload_input_freeze_count(), 2);
        assert_eq!(v1_epoch_events(&current, 0).await["entries"], json!([]));
        assert_eq!(v1_epoch_events(&app, 0).await, page);
        assert_eq!(status(&app).await["activePlan"], json!({}));
        assert_eq!(fake.requests().len(), 4, "the successor reuses id-a");
        owner.shutdown().await.unwrap();
        let requests = fake.requests();
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[4].method, "DELETE");
        assert!(requests[4].path.contains("/containers/id-a?"));
    }
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
    (after - before, page)
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_shutdown_cancels_an_automatic_auction_in_flight() {
    use crate::config::ForecastProvider;
    use crate::offload_epoch_lifecycle::{
        PeerContact, ScheduleTransport, legacy_timing_test_service,
    };
    use crate::offload_round_inbox::EpochTopic;
    use crate::offload_settings::OneShotSettings;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{
        collections::BTreeMap,
        future::pending,
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tokio::{
        sync::{Notify, oneshot},
        time::{pause, resume, timeout},
    };
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;
    let now = Timestamp::now();
    let anchor = now.checked_add(SignedDuration::from_secs(4)).unwrap();
    let end = anchor.checked_add(SignedDuration::from_secs(10)).unwrap();
    install_v1_forecast(&state, now, [(anchor, end)]);
    let mut config = v1_timing_config(&state, anchor, "PT10S", "PT5S");
    config["negotiation"]["peerTimeout"] = "PT3S".into();
    let initial = OneShotSettings::decode(&serde_json::to_vec(&config).unwrap()).unwrap();
    state.configure_one_shot_inputs(0, initial, true).unwrap();
    let contact = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let members = Arc::new(BTreeMap::from([(
        "peer".into(),
        PeerContact {
            incarnation: "peer-run".into(),
            invocation_uri: Some("http://peer:8080".parse().unwrap()),
        },
    )]));
    let local = contact.clone();
    let scheduler_members = Arc::clone(&members);
    let transport = ScheduleTransport::new(
        move || Some(local.clone()),
        move || Arc::clone(&scheduler_members),
        |_, _| pending(),
    );
    let outbound = Arc::new(Notify::new());
    let sending = Arc::clone(&outbound);
    let (guard, mut dropped) = oneshot::channel::<()>();
    let guard = Mutex::new(Some(guard));
    let (mut service, _) = legacy_timing_test_service(
        state.clone(),
        one_shot_recipe_clock(),
        transport,
        move |topic, peer, _| {
            assert_eq!(topic, EpochTopic::LegacyAuction);
            assert_eq!(peer, "peer");
            let guard = guard.lock().unwrap().take().expect("only one peer request");
            let sending = Arc::clone(&sending);
            async move {
                let _guard = guard;
                sending.notify_one();
                pending().await
            }
        },
        20,
    );
    let app = service.administrative_routes(contact, move || Arc::clone(&members));
    let put = |path: &str, body: Value| {
        app.clone().oneshot(
            Request::put(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .header("If-Match", "1")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
    };
    let status = || {
        let response = app.clone().oneshot(
            Request::get("/v1/admin/offload/one-shot/status")
                .body(Body::empty())
                .unwrap(),
        );
        async {
            let response = response.await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
                .unwrap()
        }
    };
    assert_eq!(
        put(
            "clock-health",
            json!({
                "offset": "PT0S", "measuredAt": now.to_string()
            })
        )
        .await
        .unwrap()
        .status(),
        StatusCode::OK
    );
    config["scheduled"] = true.into();
    assert_eq!(
        put("config", config).await.unwrap().status(),
        StatusCode::OK
    );
    timeout(Duration::from_secs(1), outbound.notified())
        .await
        .expect("auction contacted peer");
    assert_eq!(status().await["busy"], true);
    assert!(matches!(
        dropped.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));

    pause();
    timeout(Duration::from_millis(100), service.shutdown())
        .await
        .expect("shutdown must finish before the auction or peer deadline")
        .unwrap();
    assert!(matches!(
        dropped.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    resume();
    let event = v1_terminal_event(&app, 0).await;
    assert_eq!(event["censored"], true);
    let stopped = status().await;
    assert_eq!(stopped["busy"], false);
    assert_eq!(stopped["activePlan"], json!({}));
    assert_eq!(event["status"], "CANCELLED");
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_failed_automatic_claim_keeps_the_grid_across_disable_and_resume() {
    use crate::config::ForecastProvider;
    use crate::offload_epoch_lifecycle::{
        PeerContact, ScheduleTransport, legacy_timing_test_service,
    };
    use crate::offload_settings::OneShotSettings;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{future::pending, sync::Arc};
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    installed_runtime(&runtime, "process-a");
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;

    let now = Timestamp::now();
    let anchor = now.checked_add(SignedDuration::from_secs(4)).unwrap();
    let period = SignedDuration::from_secs(6);
    let next_start = anchor.checked_add(period).unwrap();
    let next_end = next_start.checked_add(period).unwrap();
    install_v1_forecast(&state, now, [(anchor, next_start), (next_start, next_end)]);
    let mut config = v1_timing_config(&state, anchor, "PT6S", "PT5S");
    config["negotiation"]["auctionBudget"] = "PT1S".into();
    let initial = OneShotSettings::decode(&serde_json::to_vec(&config).unwrap()).unwrap();
    state.configure_one_shot_inputs(0, initial, true).unwrap();
    let contact = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let local = contact.clone();
    let transport =
        ScheduleTransport::new(move || Some(local.clone()), Arc::default, |_, _| pending());
    let (mut service, _) = legacy_timing_test_service(
        state.clone(),
        one_shot_recipe_clock(),
        transport,
        |_, _, _| async { panic!("no peer traffic on the local grid") },
        20,
    );
    let app = service.administrative_routes(contact, Arc::default);
    let put = |path: &str, revision: i64, document: &Value| {
        app.clone().oneshot(
            Request::put(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .header("If-Match", revision.to_string())
                .body(Body::from(document.to_string()))
                .unwrap(),
        )
    };
    config["scheduled"] = true.into();
    assert_eq!(
        put("config", 1, &config).await.unwrap().status(),
        StatusCode::OK
    );
    // The automatic claim exists, but preparation has no healthy clock sample.
    let failed = v1_terminal_event(&app, 0).await;
    assert_eq!(failed["status"], "FAILED", "{failed}");
    assert_eq!(failed["censored"], true);
    let status = app
        .clone()
        .oneshot(
            Request::get("/v1/admin/offload/one-shot/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    let status: Value =
        serde_json::from_slice(&to_bytes(status.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(status["clockHealthy"], false);
    assert_eq!(status["revision"], 2);
    assert_eq!(status["activePlan"], json!({}));

    config["scheduled"] = false.into();
    assert_eq!(
        put("config", 2, &config).await.unwrap().status(),
        StatusCode::OK
    );
    let disabled = state.offload_inputs().snapshot().unwrap();
    assert_eq!(disabled.revision, 3);
    assert!(!disabled.settings.scheduled);
    let mut shifted = config.clone();
    shifted["anchor"] = anchor
        .checked_add(SignedDuration::from_secs(1))
        .unwrap()
        .to_string()
        .into();
    assert_eq!(
        put("config", 3, &shifted).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert!(Arc::ptr_eq(
        &disabled,
        &state.offload_inputs().snapshot().unwrap()
    ));

    let clock = put(
        "clock-health",
        3,
        &json!({
            "offset": "PT0S", "measuredAt": now.to_string()
        }),
    )
    .await
    .unwrap();
    assert_eq!(clock.status(), StatusCode::OK);
    let health: Value =
        serde_json::from_slice(&to_bytes(clock.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(health["healthy"], true);
    config["scheduled"] = true.into();
    assert_eq!(
        put("config", 3, &config).await.unwrap().status(),
        StatusCode::OK
    );
    let resumed = state.offload_inputs().snapshot().unwrap();
    assert_eq!(resumed.revision, 4);
    assert_eq!(resumed.settings.anchor, anchor);
    assert_eq!(resumed.settings.period, period);
    let prepared = v1_terminal_event(&app, 1).await;
    assert_eq!(prepared["status"], "PREPARED", "{prepared}");
    assert_eq!(prepared["censored"], false);
    let first_events = v1_epoch_events(&app, 0).await;
    assert_eq!(first_events["entries"].as_array().unwrap().len(), 1);
    assert_eq!(first_events["entries"][0]["event"], failed);
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_freezes_the_grid_and_resumes_at_the_next_automatic_epoch() {
    use crate::config::{Config, ForecastProvider};
    use crate::offload_epoch_lifecycle::{
        PeerContact, ScheduleTransport, legacy_timing_test_service,
    };
    use crate::offload_settings::OneShotSettings;
    use crate::state::AppState;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{future::pending, sync::Arc, time::Duration};
    use tokio::time::{pause, resume, sleep, timeout};
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    let readiness = Arc::new(crate::kubernetes_http_fixture::Gate::new(2));
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Gate {
            gate: Arc::clone(&readiness),
            response: Box::new(Reply::Json(200, one_shot_status("process-a", 0))),
        },
    );
    installed_runtime(&runtime, "process-a");
    installed_runtime(&runtime, "process-a");
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;

    let now = Timestamp::now();
    let original_anchor = now.checked_add(SignedDuration::from_secs(3)).unwrap();
    let starts_at = now.checked_add(SignedDuration::from_secs(4)).unwrap();
    let period = SignedDuration::from_secs(6);
    let next_start = starts_at.checked_add(period).unwrap();
    let next_end = next_start.checked_add(period).unwrap();
    let manual_end = next_end.checked_add(period).unwrap();
    install_v1_forecast(
        &state,
        now,
        [
            (starts_at, next_start),
            (next_start, next_end),
            (next_end, manual_end),
        ],
    );
    let mut config = v1_timing_config(&state, original_anchor, "PT7S", "PT5S");
    config["negotiation"]["auctionBudget"] = "PT1S".into();
    config["preparationBudget"] = "PT1S".into();
    let initial = OneShotSettings::decode(&serde_json::to_vec(&config).unwrap()).unwrap();
    state.configure_one_shot_inputs(0, initial, true).unwrap();
    let contact = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let local = contact.clone();
    let transport =
        ScheduleTransport::new(move || Some(local.clone()), Arc::default, |_, _| pending());
    let (mut service, command_waiting) = legacy_timing_test_service(
        state.clone(),
        one_shot_recipe_clock(),
        transport,
        |_, _, _| async { panic!("no peer traffic on the local grid") },
        20,
    );
    let app = service.administrative_routes(contact, Arc::default);
    let put = |path: &str, revision: i64, document: &Value| {
        app.clone().oneshot(
            Request::put(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .header("If-Match", revision.to_string())
                .body(Body::from(document.to_string()))
                .unwrap(),
        )
    };
    let clock = put(
        "clock-health",
        1,
        &json!({
            "offset": "PT0S", "measuredAt": now.to_string()
        }),
    )
    .await
    .unwrap();
    assert_eq!(clock.status(), StatusCode::OK);
    config["scheduled"] = true.into();
    let original = config.clone();
    config["anchor"] = starts_at.to_string().into();
    config["period"] = "PT6S".into();
    // Both anchors are within the UTC lead. Hold the monotonic timer until
    // both PUTs finish, keeping the runtime runnable while JSON is decoded.
    let updated = {
        pause();
        let mut updates = std::pin::pin!(async {
            assert_eq!(
                put("config", 1, &original).await.unwrap().status(),
                StatusCode::OK
            );
            assert!(
                v1_epoch_events(&app, 0).await["entries"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            put("config", 2, &config).await.unwrap()
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let std::task::Poll::Ready(response) = futures_util::poll!(&mut updates) {
                break response;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "configuration PUTs complete before the tick"
            );
            tokio::task::yield_now().await;
        }
    };
    resume();
    assert_eq!(updated.status(), StatusCode::OK);
    let changed = state.offload_inputs().snapshot().unwrap();
    assert_eq!(changed.revision, 3);
    assert_eq!(changed.settings.anchor, starts_at);
    assert_eq!(changed.settings.period, period);

    timeout(Duration::from_secs(2), async {
        while runtime
            .requests()
            .iter()
            .filter(|request| request.target == "/runtime/status")
            .count()
            < 2
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("first automatic preparation reached the held readiness probe");
    let mut competing = config.clone();
    competing["anchor"] = starts_at
        .checked_add(SignedDuration::from_secs(1))
        .unwrap()
        .to_string()
        .into();
    let update = tokio::spawn(put("config", 3, &competing));
    timeout(Duration::from_millis(500), async {
        while !command_waiting() && !update.is_finished() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("competing PUT reaches the router while preparation is held");
    assert!(Arc::ptr_eq(
        &changed,
        &state.offload_inputs().snapshot().unwrap()
    ));
    assert!(
        v1_epoch_events(&app, 0).await["entries"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    timeout(Duration::from_secs(2), readiness.arrive_and_wait())
        .await
        .unwrap();
    let conflict = timeout(Duration::from_secs(2), update)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert!(Arc::ptr_eq(
        &changed,
        &state.offload_inputs().snapshot().unwrap()
    ));

    assert_prepared_v1_epoch(&app, 0).await;

    for (field, value) in [
        (
            "anchor",
            starts_at
                .checked_add(SignedDuration::from_secs(1))
                .unwrap()
                .to_string(),
        ),
        ("period", "PT8S".into()),
    ] {
        let mut rejected = config.clone();
        rejected[field] = value.into();
        let response = put("config", 3, &rejected).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT, "{field}");
        assert!(Arc::ptr_eq(
            &changed,
            &state.offload_inputs().snapshot().unwrap()
        ));
    }

    config["cloudUri"] = "http://other-cloud:8080".into();
    assert_eq!(
        put("config", 3, &config).await.unwrap().status(),
        StatusCode::OK
    );
    config["scheduled"] = false.into();
    assert_eq!(
        put("config", 4, &config).await.unwrap().status(),
        StatusCode::OK
    );
    config["scheduled"] = true.into();
    assert_eq!(
        put("config", 5, &config).await.unwrap().status(),
        StatusCode::OK
    );
    let resumed = state.offload_inputs().snapshot().unwrap();
    assert_eq!(resumed.revision, 6);
    assert_eq!(resumed.settings.anchor, starts_at);
    assert_eq!(resumed.settings.period, changed.settings.period);
    assert_eq!(resumed.settings.cloud_uri, "http://other-cloud:8080");
    assert_prepared_v1_epoch(&app, 1).await;
    assert_eq!(
        v1_epoch_events(&app, 0).await["entries"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(Arc::ptr_eq(
        &resumed,
        &state.offload_inputs().snapshot().unwrap()
    ));

    // Let epoch 1 transfer from pending to active before submitting a manual
    // epoch beyond both the current automatic candidate and the active window.
    let await_active_plan = |epoch| {
        let app = app.clone();
        timeout(Duration::from_secs(8), async move {
            loop {
                let response = app
                    .clone()
                    .oneshot(
                        Request::get("/v1/admin/offload/one-shot/status")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let status: Value =
                    serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap())
                        .unwrap();
                let plan = &status["activePlan"];
                if plan["epoch"] == epoch {
                    break plan.clone();
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
    };
    let first = await_active_plan(0)
        .await
        .expect("first automatic plan is published");
    assert_eq!(first["revision"], 3);
    assert_eq!(first["startsAt"], starts_at.to_string());
    assert_eq!(first["endsAt"], next_start.to_string());
    let second = await_active_plan(1)
        .await
        .expect("second automatic plan is published");
    assert_eq!(second["revision"], 6);
    assert_eq!(second["startsAt"], next_start.to_string());
    assert_eq!(second["endsAt"], next_end.to_string());
    config["scheduled"] = false.into();
    assert_eq!(
        put("config", 6, &config).await.unwrap().status(),
        StatusCode::OK
    );
    let manual = state.offload_inputs().snapshot().unwrap();
    assert_eq!(manual.revision, 7);
    let preparation = app
        .clone()
        .oneshot(
            Request::post("/v1/admin/offload/one-shot/epochs/20/prepare")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "startsAt": next_end.to_string(), "endsAt": manual_end.to_string()
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(preparation.status(), StatusCode::OK);
    let report: Value =
        serde_json::from_slice(&to_bytes(preparation.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(report["status"], "PREPARED", "{report}");
    assert_eq!(report["plan"]["revision"], 7);
    assert_prepared_v1_epoch(&app, 20).await;
    config["scheduled"] = true.into();
    assert_eq!(
        put("config", 7, &config).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert!(Arc::ptr_eq(
        &manual,
        &state.offload_inputs().snapshot().unwrap()
    ));
    assert_eq!(
        v1_epoch_events(&app, 1).await["entries"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    for profile in [
        crate::config::MetricsProfile::Basic,
        crate::config::MetricsProfile::Advanced,
        crate::config::MetricsProfile::Soak,
    ] {
        let management_state = AppState::new(Config {
            experimental_in_memory: true,
            metrics_profile: profile,
            ..Config::default()
        })
        .await
        .unwrap();
        let metrics = service.metrics_reader();
        let scrape = crate::management::management_router_with(
            management_state,
            [Arc::new(crate::offload_runtime::OneShotSource(metrics)) as _].into(),
        )
        .oneshot(
            Request::get("/actuator/prometheus")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        let body = to_bytes(scrape.into_body(), 128 * 1024).await.unwrap();
        let scrape = std::str::from_utf8(&body).unwrap();
        for (sample, value) in [
            ("nanofaas_oneshot_epochs_total{status=\"PREPARED\"}", "3"),
            ("nanofaas_oneshot_operational_seconds_count", "3"),
            ("nanofaas_oneshot_solver_seconds_count", "3"),
            (
                "nanofaas_oneshot_auction_seconds_count{status=\"FIXED_ROUNDS_COMPLETED\"}",
                "3",
            ),
        ] {
            assert!(
                scrape
                    .lines()
                    .any(|line| line == format!("{sample} {value}")),
                "missing {sample} in {profile:?}"
            );
        }
        for prefix in [
            "nanofaas_oneshot_solver_seconds",
            "nanofaas_oneshot_operational_seconds",
            "nanofaas_oneshot_auction_seconds",
        ] {
            assert!(scrape.contains(&format!("# TYPE {prefix} summary\n")));
            assert!(scrape.contains(&format!("{prefix}_sum")));
            assert!(scrape.contains(&format!("# TYPE {prefix}_max gauge\n")));
            assert!(!scrape.contains(&format!("{prefix}_bucket")));
        }
    }
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn v1_epoch_events(app: &axum::Router, epoch: i64) -> Value {
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;

    let response = app
        .clone()
        .oneshot(
            Request::get(format!("/v1/admin/offload/one-shot/epochs/{epoch}/events"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap()
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn v1_terminal_event(app: &axum::Router, epoch: i64) -> Value {
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    timeout(Duration::from_secs(8), async {
        loop {
            let page = v1_epoch_events(app, epoch).await;
            let entries = page["entries"].as_array().unwrap();
            if let [entry] = entries.as_slice() {
                return entry["event"].clone();
            }
            assert!(
                entries.is_empty(),
                "unexpected repeated events for epoch {epoch}: {page}"
            );
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("epoch {epoch} did not record an event"))
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn assert_prepared_v1_epoch(app: &axum::Router, epoch: i64) {
    let event = v1_terminal_event(app, epoch).await;
    assert_eq!(event["status"], "PREPARED", "{event}");
    assert_eq!(event["censored"], false);
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn exercise_v1_timing_sample(
    sample: V1TimingSample,
    samples: usize,
) -> (axum::http::StatusCode, i64) {
    use crate::config::ForecastProvider;
    use crate::offload_epoch_lifecycle::{
        PeerContact, ScheduleTransport, legacy_timing_test_service,
    };
    use crate::offload_round_inbox::EpochTopic;
    use crate::offload_settings::OneShotSettings;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{collections::BTreeMap, future::pending, sync::Arc, time::Duration};
    use tokio::{
        sync::Notify,
        time::{advance, pause, resume, timeout},
    };
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;
    match sample {
        V1TimingSample::Unready => runtime.push("GET", "/health", Reply::Status(503)),
        V1TimingSample::Ready => installed_runtime(&runtime, "process-a"),
        V1TimingSample::Expired => {}
    }
    let observed = Timestamp::now();
    let starts_at = observed.checked_add(SignedDuration::from_secs(10)).unwrap();
    let ends_at = starts_at
        .checked_add(SignedDuration::from_secs(10))
        .unwrap();
    install_v1_forecast(&state, observed, [(starts_at, ends_at)]);
    let contact = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let mut members = BTreeMap::new();
    if sample == V1TimingSample::Expired {
        members.insert(
            "peer".into(),
            PeerContact {
                incarnation: "peer-run".into(),
                invocation_uri: Some("http://peer:8080".parse().unwrap()),
            },
        );
    }
    let members = Arc::new(members);
    let mut config = v1_timing_config(&state, starts_at, "PT10S", "PT4S");
    let installed = OneShotSettings::decode(&serde_json::to_vec(&config).unwrap()).unwrap();
    state.configure_one_shot_inputs(0, installed, true).unwrap();
    // The automatic candidate must be ahead of the manual attempt's epoch zero.
    // With this anchor the next eligible epoch is one, even after the auction times out.
    config["anchor"] = observed.to_string().into();
    config["scheduled"] = true.into();

    let outbound = Arc::new(Notify::new());
    let signal = Arc::clone(&outbound);
    let scheduler_members = Arc::clone(&members);
    let scheduler_contact = contact.clone();
    let transport = ScheduleTransport::new(
        move || Some(scheduler_contact.clone()),
        move || Arc::clone(&scheduler_members),
        |_, _| pending(),
    );
    let (mut service, _) = legacy_timing_test_service(
        state.clone(),
        one_shot_recipe_clock(),
        transport,
        move |topic, peer, _| {
            assert!(
                sample == V1TimingSample::Expired,
                "local auction has no peers"
            );
            assert!(matches!(topic, EpochTopic::LegacyAuction));
            assert_eq!(peer, "peer");
            signal.notify_one();
            pending()
        },
        samples,
    );
    let app = service.administrative_routes(contact, move || Arc::clone(&members));
    let call = |method: &str, path: &str, document: Value| {
        app.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .header("If-Match", "1")
                .body(Body::from(document.to_string()))
                .unwrap(),
        )
    };
    assert_eq!(
        call(
            "PUT",
            "clock-health",
            json!({
                "offset": "PT0S", "measuredAt": observed.to_string()
            })
        )
        .await
        .unwrap()
        .status(),
        StatusCode::OK
    );

    let work = tokio::spawn(call(
        "POST",
        "epochs/0/prepare",
        json!({
            "startsAt": starts_at.to_string(), "endsAt": ends_at.to_string()
        }),
    ));
    let (result, schedule) = if sample == V1TimingSample::Expired {
        timeout(Duration::from_secs(1), outbound.notified())
            .await
            .expect("auction contacted peer");
        assert!(!work.is_finished());
        let concurrent_schedule = if samples == 20 {
            Some(
                timeout(
                    Duration::from_millis(750),
                    call("PUT", "config", config.clone()),
                )
                .await
                .expect("configuration was rejected before the auction expired")
                .unwrap(),
            )
        } else {
            None
        };
        assert_eq!(state.offload_inputs().snapshot().unwrap().revision, 1);
        assert!(!work.is_finished());
        pause();
        advance(Duration::from_secs(2)).await;
        let result = timeout(Duration::from_secs(1), work)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        resume();
        let schedule = match concurrent_schedule {
            Some(response) => response,
            None => call("PUT", "config", config.clone()).await.unwrap(),
        };
        (result, schedule)
    } else {
        let result = timeout(Duration::from_secs(3), work)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(state.offload_inputs().snapshot().unwrap().revision, 1);
        let schedule = call("PUT", "config", config.clone()).await.unwrap();
        (result, schedule)
    };
    assert_eq!(result.status(), StatusCode::OK);
    let report: Value =
        serde_json::from_slice(&to_bytes(result.into_body(), 8192).await.unwrap()).unwrap();
    let status = match sample {
        V1TimingSample::Expired => {
            assert_eq!(report["reason"], "AUCTION_EXPIRED");
            assert!(report["plan"].is_null());
            "FAILED"
        }
        V1TimingSample::Unready => {
            assert_eq!(report["desiredReplicas"]["f"], 1, "{report}");
            assert_eq!(report["readyReplicas"]["f"], 0, "{report}");
            "DEGRADED"
        }
        V1TimingSample::Ready => {
            assert_eq!(report["desiredReplicas"]["f"], 1, "{report}");
            assert_eq!(report["readyReplicas"]["f"], 1, "{report}");
            "PREPARED"
        }
    };
    assert_eq!(report["status"], status, "{report}");

    let event_page = call("GET", "epochs/0/events", Value::Null).await.unwrap();
    assert_eq!(event_page.status(), StatusCode::OK);
    let page: Value =
        serde_json::from_slice(&to_bytes(event_page.into_body(), 8192).await.unwrap()).unwrap();
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["event"]["status"], status);
    assert_eq!(
        entries[0]["event"]["censored"],
        sample != V1TimingSample::Ready
    );
    let metrics = service.metrics_reader().snapshot();
    assert!(metrics.epochs.contains(&(status, 1)));
    assert_eq!(metrics.solver.unwrap().count, 1);
    let auction_status = if sample == V1TimingSample::Expired {
        "DEADLINE"
    } else {
        "FIXED_ROUNDS_COMPLETED"
    };
    let auction = metrics
        .auctions
        .into_iter()
        .find_map(|(status, timer)| {
            if status == auction_status {
                timer
            } else {
                None
            }
        })
        .expect("the negotiation records its result");
    assert_eq!(auction.count, 1);
    assert_eq!(
        metrics.operational.map(|timer| timer.count),
        (sample == V1TimingSample::Ready).then_some(1)
    );

    let revision = state.offload_inputs().snapshot().unwrap().revision;
    let schedule_status = schedule.status();
    if samples == 20 && sample == V1TimingSample::Expired {
        let retry = call("PUT", "config", config).await.unwrap();
        assert_eq!(retry.status(), StatusCode::OK);
        assert_eq!(state.offload_inputs().snapshot().unwrap().revision, 2);
    }
    if samples == 19 && sample != V1TimingSample::Ready {
        let body: Value =
            serde_json::from_slice(&to_bytes(schedule.into_body(), 8192).await.unwrap()).unwrap();
        assert!(
            body["message"]
                .as_str()
                .unwrap()
                .contains("20 complete timing samples")
        );
    }
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
    (schedule_status, revision)
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_shutdown_closes_the_old_auction_inbox_and_allows_a_successor() {
    use crate::config::ForecastProvider;
    use crate::offload_auction_codec::Batch;
    use crate::offload_epoch_lifecycle::{LogicalEpochService, LogicalEpochs, PeerContact};
    use crate::offload_inbound::InboundPeer;
    use crate::offload_round_inbox::{EpochTopic, Receipt};
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{collections::BTreeMap, future::pending, sync::Arc, time::Duration};
    use tokio::{
        sync::{mpsc, oneshot},
        time::{pause, resume, timeout},
    };
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    installed_runtime(&runtime, "process-a");
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;
    let observed = Timestamp::now();
    let starts = observed.checked_add(SignedDuration::from_secs(20)).unwrap();
    let ends = starts.checked_add(SignedDuration::from_secs(10)).unwrap();
    install_v1_forecast(&state, observed, [(starts, ends)]);
    let mut config = v1_timing_config(&state, starts, "PT10S", "PT4S");
    config["negotiation"]["maxRounds"] = 10.into();
    let settings =
        crate::offload_settings::OneShotSettings::decode(&serde_json::to_vec(&config).unwrap())
            .unwrap();
    state.configure_one_shot_inputs(0, settings, true).unwrap();
    let local = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let missing = Arc::new(BTreeMap::from([(
        "missing".into(),
        PeerContact {
            incarnation: "missing-run".into(),
            invocation_uri: Some("http://missing:8080".parse().unwrap()),
        },
    )]));
    let lifecycle = || {
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
    };
    let (retained, inbound) = mpsc::channel(8);
    let (outbound, mut hello) = mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        lifecycle(),
        state.clone(),
        inbound,
        move |topic, peer, bytes| {
            assert_eq!(topic, EpochTopic::LegacyAuction);
            assert_eq!(peer, "missing");
            let _ = outbound.try_send(bytes);
            pending::<Option<Vec<u8>>>()
        },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let old_routes = service.administrative_routes(local.clone(), move || Arc::clone(&missing));
    let call = |routes: &axum::Router, method, path: &str, body: Value| {
        routes.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
    };
    let clock = || json!({"offset": "PT0S", "measuredAt": observed.to_string()});
    let window = || json!({"startsAt": starts.to_string(), "endsAt": ends.to_string()});
    assert_eq!(
        call(&old_routes, "PUT", "clock-health", clock())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let old_work = tokio::spawn(call(&old_routes, "POST", "epochs/1/prepare", window()));
    let wire = timeout(Duration::from_secs(1), hello.recv())
        .await
        .unwrap()
        .unwrap();
    let mut old_hello: Value = serde_json::from_slice(&wire).unwrap();
    assert_eq!(old_hello["phase"], "HELLO");
    assert_eq!(old_hello["epoch"], 1);
    old_hello["senderId"] = "missing".into();
    old_hello["incarnation"] = "missing-run".into();
    let bytes: Arc<[u8]> = serde_json::to_vec(&old_hello).unwrap().into();
    assert!(Batch::decode(&bytes).is_ok());

    pause();
    timeout(Duration::from_millis(100), service.shutdown())
        .await
        .expect("the cancelled auction must not hold shutdown until its deadline")
        .unwrap();
    resume();
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    let failed = data(old_work.await.unwrap().unwrap()).await;
    assert_eq!(failed["status"], "FAILED");
    assert_eq!(failed["reason"], "AUCTION_CANCELLED");
    assert!(failed["plan"].is_null());

    let replay = || {
        let (reply, result) = oneshot::channel::<Receipt>();
        let rejected = retained.try_send(InboundPeer {
            topic: EpochTopic::LegacyAuction,
            sender: "missing".into(),
            bytes: Arc::clone(&bytes),
            reply,
        });
        assert!(matches!(
            rejected,
            Err(mpsc::error::TrySendError::Closed(_))
        ));
        drop(rejected);
        result
    };
    assert!(replay().await.is_err());
    let retired = data(
        call(&old_routes, "GET", "status", Value::Null)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(retired["activePlan"], json!({}));

    let (successor_inbox, inbound) = mpsc::channel(8);
    let mut successor = LogicalEpochService::start(
        lifecycle(),
        state.clone(),
        inbound,
        |_, _, _| async { panic!("no peer traffic in the successor auction") },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let current = successor.administrative_routes(local, || Arc::new(BTreeMap::new()));
    assert_eq!(
        call(&current, "PUT", "clock-health", clock())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let completed = data(
        call(&current, "POST", "epochs/2/prepare", window())
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(completed["status"], "PREPARED", "{completed}");
    assert_eq!(completed["plan"]["epoch"], 2);
    assert!(replay().await.is_err());
    let (reply, result) = oneshot::channel();
    assert!(
        successor_inbox
            .try_send(InboundPeer {
                topic: EpochTopic::LegacyAuction,
                sender: "missing".into(),
                bytes,
                reply,
            })
            .is_ok()
    );
    assert_eq!(
        timeout(Duration::from_secs(1), result)
            .await
            .unwrap()
            .unwrap(),
        Receipt::Rejected
    );
    successor.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v2_rejects_a_preparation_retired_during_peer_snapshot() {
    use crate::offload_epoch_lifecycle::{LogicalEpochService, LogicalEpochs, PeerContact};
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use std::{
        collections::BTreeMap,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };
    use tokio::sync::{mpsc, watch};
    use tower::ServiceExt;

    let (fake, runtime, state, window) = v2_preparation_fixture().await;
    installed_runtime(&runtime, "process-a");

    let retired = PeerContact {
        incarnation: "old-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let replacement = PeerContact {
        incarnation: "new-run".into(),
        ..retired.clone()
    };
    let (endpoint_owner, endpoint) = watch::channel(Some(retired));
    let replace_in_snapshot = Arc::new(AtomicBool::new(false));
    let armed = Arc::clone(&replace_in_snapshot);
    let (_wire, inbound) = mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ),
        state.clone(),
        inbound,
        |_, _, _| async { panic!("no peer traffic") },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let admin = service.administrative_routes_with_active_endpoint(
        move || {
            let snapshot = Arc::new(BTreeMap::new());
            if armed.swap(false, Ordering::Relaxed) {
                endpoint_owner.send_replace(Some(replacement.clone()));
            }
            snapshot
        },
        move || endpoint.borrow().clone(),
    );
    let post = |operation, body: Value| {
        admin.clone().oneshot(
            Request::post(format!(
                "/v1/admin/offload/one-shot/sessions/session/epochs/0/{operation}"
            ))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        )
    };
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };

    let before = fake.requests().len();
    replace_in_snapshot.store(true, Ordering::Relaxed);
    let failed = data(post("prepare", window.clone()).await.unwrap()).await;
    assert!(!replace_in_snapshot.load(Ordering::Relaxed));
    assert_eq!(failed["status"], "FAILED");
    assert_eq!(failed["reason"], "PEER_CHANGED");
    assert!(failed["plan"].is_null());
    assert_eq!(state.offload_input_freeze_count(), 0);
    assert_eq!(fake.requests().len(), before);
    assert_eq!(service.route_view().with_no_plan(None, || ()), Some(()));
    assert_eq!(
        post("activate", Value::Null).await.unwrap().status(),
        StatusCode::CONFLICT
    );

    let successor = data(post("prepare", window).await.unwrap()).await;
    assert_eq!(successor["status"], "NEGOTIATED", "{successor}");
    assert_eq!(state.offload_input_freeze_count(), 1);
    let activated = data(post("activate", Value::Null).await.unwrap()).await;
    assert_eq!(activated["status"], "PREPARED", "{activated}");
    assert!(
        service
            .route_view()
            .active_router(("edge", "old-run"))
            .is_none()
    );
    let route = service
        .route_view()
        .active_router(("edge", "new-run"))
        .unwrap();
    assert_eq!(route.plan().local.epoch, 0);
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v2_shutdown_drains_a_preparation_held_in_input_freeze() {
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use std::{future::ready, time::Duration};
    use tokio::time::timeout;
    use tower::ServiceExt;

    let (fake, runtime, state, window) = v2_preparation_fixture().await;
    installed_runtime(&runtime, "process-a");
    let post = |admin: axum::Router, operation, body: Value| {
        admin.oneshot(
            Request::post(format!(
                "/v1/admin/offload/one-shot/sessions/session/epochs/0/{operation}"
            ))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        )
    };
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    let (mut owner, admin) = start_manual_v2_owner(&state, "old-run");
    let retired_routes = owner.route_view();
    let (release, held) = park_offload_registry(&state).await;
    let before = fake.requests().len();
    let prepare = tokio::spawn(post(admin, "prepare", window.clone()));
    timeout(Duration::from_secs(1), async {
        while state.offload_input_freeze_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("preparation reached input freeze while the registry is held");
    assert_eq!(state.offload_input_freeze_count(), 1);
    assert!(!prepare.is_finished());
    assert_eq!(retired_routes.with_no_plan(None, || ()), Some(()));
    let (mut successor, admin) = {
        let stop = owner.shutdown();
        tokio::pin!(stop);
        tokio::select! {
            biased;
            result = &mut stop => panic!("shutdown finished while freeze was held: {result:?}"),
            () = ready(()) => {}
        }
        assert!(retired_routes.with_no_plan(None, || ()).is_none());
        let (successor, admin) = start_manual_v2_owner(&state, "new-run");
        let response = timeout(
            Duration::from_secs(1),
            post(admin.clone(), "activate", Value::Null),
        )
        .await
        .expect("the successor is live while the old freeze is held")
        .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert!(
            successor
                .route_view()
                .active_router(("edge", "new-run"))
                .is_none()
        );
        assert!(!prepare.is_finished());
        release.send(()).unwrap();
        timeout(Duration::from_secs(2), &mut stop)
            .await
            .unwrap()
            .unwrap();
        (successor, admin)
    };
    held.await.unwrap();
    let old_report = data(prepare.await.unwrap().unwrap()).await;
    assert_eq!(old_report["status"], "FAILED");
    assert_eq!(old_report["reason"], "PREPARATION_STOPPED");
    assert!(old_report["plan"].is_null());
    assert!(retired_routes.active_router(("edge", "old-run")).is_none());
    assert_eq!(fake.requests().len(), before);

    let activation_without_preparation =
        post(admin.clone(), "activate", Value::Null).await.unwrap();
    assert_eq!(
        activation_without_preparation.status(),
        StatusCode::CONFLICT
    );
    let prepared = data(post(admin.clone(), "prepare", window).await.unwrap()).await;
    assert_eq!(prepared["status"], "NEGOTIATED");
    assert_eq!(state.offload_input_freeze_count(), 2);
    let activated = data(post(admin, "activate", Value::Null).await.unwrap()).await;
    assert_eq!(activated["status"], "PREPARED", "{activated}");
    let routes = successor.route_view();
    assert!(routes.active_router(("edge", "old-run")).is_none());
    let router = routes.active_router(("edge", "new-run")).unwrap();
    assert_eq!(router.plan().local.epoch, 0);
    successor.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v2_shutdown_joins_an_activation_held_at_readiness() {
    use crate::kubernetes_http_fixture::Gate;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;
    use tower::ServiceExt;

    let (fake, runtime, state, window) = v2_preparation_fixture().await;
    let readiness = Arc::new(Gate::new(2));
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Gate {
            gate: Arc::clone(&readiness),
            response: Box::new(Reply::Json(200, one_shot_status("process-a", 0))),
        },
    );
    let post = |admin: axum::Router, operation, body: Value| {
        admin.oneshot(
            Request::post(format!(
                "/v1/admin/offload/one-shot/sessions/session/epochs/0/{operation}"
            ))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        )
    };
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    let (mut owner, admin) = start_manual_v2_owner(&state, "old-run");
    let old_routes = owner.route_view();
    assert_eq!(
        data(post(admin.clone(), "prepare", window).await.unwrap()).await["status"],
        "NEGOTIATED"
    );
    let probes = || {
        runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/runtime/status")
            .count()
    };
    let before = probes();
    let activate = tokio::spawn(post(admin, "activate", Value::Null));
    timeout(Duration::from_secs(1), async {
        while probes() == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("activation reached the held runtime readiness response");
    assert!(!activate.is_finished());
    assert!(old_routes.active_router(("edge", "old-run")).is_none());
    let stop = owner.shutdown();
    tokio::pin!(stop);
    assert!(futures_util::poll!(&mut stop).is_pending());
    timeout(Duration::from_secs(1), readiness.arrive_and_wait())
        .await
        .unwrap();
    let report = data(
        timeout(Duration::from_secs(2), activate)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    )
    .await;
    assert_eq!(report["status"], "FAILED");
    assert_eq!(report["reason"], "ACTIVATION_FAILED");
    assert!(report["plan"].is_null());
    timeout(Duration::from_secs(2), &mut stop)
        .await
        .unwrap()
        .unwrap();
    assert!(old_routes.active_router(("edge", "old-run")).is_none());
    let requests = fake.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[4].method, "DELETE");
    assert!(requests[4].path.contains("/containers/id-a?"));

    let (mut successor, successor_admin) = start_manual_v2_owner(&state, "new-run");
    let successor_routes = successor.route_view();
    assert!(
        successor_routes
            .active_router(("edge", "new-run"))
            .is_none()
    );
    assert_eq!(
        post(successor_admin, "activate", Value::Null)
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert!(old_routes.active_router(("edge", "old-run")).is_none());
    assert_eq!(fake.requests().len(), requests.len());
    successor.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
fn start_manual_v2_owner(
    state: &crate::AppState,
    incarnation: &str,
) -> (
    crate::offload_epoch_lifecycle::LogicalEpochService,
    axum::Router,
) {
    use crate::offload_epoch_lifecycle::{LogicalEpochService, LogicalEpochs, PeerContact};
    use std::{sync::Arc, time::Duration};

    let (_wire, inbound) = tokio::sync::mpsc::channel(1);
    let service = LogicalEpochService::start(
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ),
        state.clone(),
        inbound,
        |_, _, _| async { panic!("no peer traffic") },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let admin = service.administrative_routes(
        PeerContact {
            incarnation: incarnation.into(),
            invocation_uri: Some("http://edge:8080".parse().unwrap()),
        },
        Arc::default,
    );
    (service, admin)
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn park_offload_registry(
    state: &crate::AppState,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    use std::time::Duration;
    use tokio::{sync::oneshot, time::timeout};

    let (locked, registry_locked) = oneshot::channel();
    let (release, permit) = std::sync::mpsc::channel();
    let state = state.clone();
    let holder = tokio::task::spawn_blocking(move || {
        state.hold_registry_for_offload_test(|| {
            locked.send(()).unwrap();
            permit.recv_timeout(Duration::from_secs(3)).unwrap();
        });
    });
    timeout(Duration::from_secs(1), registry_locked)
        .await
        .unwrap()
        .unwrap();
    (release, holder)
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v2_activation_retries_after_a_conflicting_prepare_failure() {
    use crate::offload_epoch_lifecycle::{LogicalEpochService, LogicalEpochs, PeerContact};
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{sync::Arc, time::Duration};
    use tokio::{sync::mpsc, time::timeout};
    use tower::ServiceExt;

    let (fake, runtime, state, window) = v2_preparation_fixture().await;
    installed_runtime(&runtime, "process-a");
    let (_wire, inbound) = mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ),
        state.clone(),
        inbound,
        |_, _, _| async { panic!("no peer traffic") },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let admin = service.administrative_routes(
        PeerContact {
            incarnation: "edge-run".into(),
            invocation_uri: Some("http://edge:8080".parse().unwrap()),
        },
        Arc::default,
    );
    let post = |epoch, operation, body: Value| {
        admin.clone().oneshot(
            Request::post(format!(
                "/v1/admin/offload/one-shot/sessions/session/epochs/{epoch}/{operation}"
            ))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        )
    };
    let get = |path| {
        admin.clone().oneshot(
            Request::get(format!("/v1/admin/offload/one-shot/{path}"))
                .body(Body::empty())
                .unwrap(),
        )
    };
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    let end: Timestamp = window["endsAt"].as_str().unwrap().parse().unwrap();
    let next_end = end.checked_add(SignedDuration::from_secs(10)).unwrap();
    let next = json!({
        "startsAt": end.to_string(), "endsAt": next_end.to_string(), "activationDelay": "PT3S"
    });
    let staged = data(post(0, "prepare", window).await.unwrap()).await;
    assert_eq!(staged["status"], "NEGOTIATED");
    assert_eq!(state.offload_input_freeze_count(), 1);
    let before = fake.requests().len();

    let (release, held) = park_offload_registry(&state).await;
    let preparing = tokio::spawn(post(1, "prepare", next));
    timeout(Duration::from_secs(1), async {
        while state.offload_input_freeze_count() == 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("successor reached input freeze");
    assert_eq!(state.offload_input_freeze_count(), 2);
    assert!(!preparing.is_finished());
    let conflict = timeout(Duration::from_millis(750), post(0, "activate", Value::Null))
        .await
        .expect("activation must be rejected while prepare is held")
        .unwrap();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert!(!preparing.is_finished());
    assert_eq!(fake.requests().len(), before);
    release.send(()).unwrap();
    held.await.unwrap();

    let failed = timeout(Duration::from_secs(1), preparing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(failed.status(), StatusCode::BAD_REQUEST);
    let body: Value =
        serde_json::from_slice(&to_bytes(failed.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(
        body["message"],
        "incompatible calibration or unavailable forecast"
    );
    let routes = service.route_view();
    assert!(routes.active_router(("edge", "edge-run")).is_none());
    let activated = data(
        timeout(Duration::from_secs(2), post(0, "activate", Value::Null))
            .await
            .unwrap()
            .unwrap(),
    )
    .await;
    assert_eq!(activated["status"], "PREPARED", "{activated}");
    assert_eq!(activated["plan"]["epoch"], 0);
    let page = data(get("epochs/0/events").await.unwrap()).await;
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["event"]["status"], "NEGOTIATED");
    assert_eq!(entries[1]["event"]["status"], "PREPARED");
    assert_eq!(
        data(post(0, "activate", Value::Null).await.unwrap()).await,
        activated
    );
    assert_eq!(data(get("epochs/0/events").await.unwrap()).await, page);
    let status = data(get("status").await.unwrap()).await;
    assert_eq!(status["busy"], false);
    assert_eq!(status["activePlan"]["epoch"], 0);
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v2_http_activation_reports_work_without_the_wait_after_prepare() {
    use crate::kubernetes_http_fixture::Gate;
    use crate::offload_epoch_lifecycle::{LogicalEpochService, LogicalEpochs, PeerContact};
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use std::{sync::Arc, time::Duration};
    use tokio::{
        sync::mpsc,
        time::{Instant, advance, pause, resume, timeout},
    };
    use tower::ServiceExt;

    let (fake, runtime, state, mut window) = v2_preparation_fixture().await;
    window["activationDelay"] = "PT20S".into();
    let ready = Arc::new(Gate::new(2));
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Gate {
            gate: Arc::clone(&ready),
            response: Box::new(Reply::Json(200, one_shot_status("process-a", 0))),
        },
    );
    let (_wire, inbound) = mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ),
        state.clone(),
        inbound,
        |_, _, _| async { panic!("no peer traffic") },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let admin = service.administrative_routes(
        PeerContact {
            incarnation: "edge-run".into(),
            invocation_uri: Some("http://edge:8080".parse().unwrap()),
        },
        Arc::default,
    );
    let post = |epoch, operation, body: Value| {
        admin.clone().oneshot(
            Request::post(format!(
                "/v1/admin/offload/one-shot/sessions/session/epochs/{epoch}/{operation}"
            ))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        )
    };
    let get = |path| {
        admin.clone().oneshot(
            Request::get(format!("/v1/admin/offload/one-shot/{path}"))
                .body(Body::empty())
                .unwrap(),
        )
    };
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    let probes = || {
        runtime
            .requests()
            .iter()
            .filter(|request| request.target == "/runtime/status")
            .count()
    };
    let before_prepare = probes();
    let requests_before_prepare = fake.requests().len();
    let ends_at = window["endsAt"]
        .as_str()
        .unwrap()
        .parse::<jiff::Timestamp>()
        .unwrap();
    let next_end = ends_at
        .checked_add(jiff::SignedDuration::from_secs(10))
        .unwrap();
    let next = json!({
        "startsAt": ends_at.to_string(), "endsAt": next_end.to_string(), "activationDelay": "PT20S"
    });
    let negotiated = data(post(0, "prepare", window).await.unwrap()).await;
    assert_eq!(negotiated["status"], "NEGOTIATED");
    assert!(negotiated["plan"].is_null());
    assert_eq!(state.offload_input_freeze_count(), 1);
    let prepared_page = data(get("epochs/0/events").await.unwrap()).await;
    let entries = prepared_page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["event"]["status"], "NEGOTIATED");
    let preparation_nanos = u128::from(entries[0]["operationalNanos"].as_u64().unwrap());

    let idle = Duration::from_secs(15);
    pause();
    advance(idle).await;
    resume();
    assert_eq!(probes(), before_prepare);
    assert_eq!(fake.requests().len(), requests_before_prepare);
    let waiting = data(get("status").await.unwrap()).await;
    assert_eq!(waiting["clockHealthy"], false);
    assert_eq!(waiting["activePlan"], json!({}));

    let called_at = Instant::now();
    let activate = tokio::spawn(post(0, "activate", Value::Null));
    timeout(Duration::from_secs(1), async {
        while probes() == before_prepare {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("activation reached runtime readiness");
    assert!(!activate.is_finished());
    activate.abort();
    assert!(activate.await.unwrap_err().is_cancelled());
    let conflict = timeout(Duration::from_secs(1), post(1, "prepare", next))
        .await
        .expect("prepare must be rejected while activation is held")
        .unwrap();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(state.offload_input_freeze_count(), 1);
    let replay = post(0, "activate", Value::Null);
    tokio::pin!(replay);
    assert!(futures_util::poll!(&mut replay).is_pending());
    let held_work = Duration::from_millis(250);
    pause();
    advance(held_work).await;
    resume();
    timeout(Duration::from_secs(1), ready.arrive_and_wait())
        .await
        .unwrap();
    let activated = data(
        timeout(Duration::from_secs(1), &mut replay)
            .await
            .unwrap()
            .unwrap(),
    )
    .await;
    let maximum_activation_nanos = called_at.elapsed().as_nanos();
    assert_eq!(activated["status"], "PREPARED", "{activated}");
    assert_eq!(probes(), before_prepare + 1);
    let completed_page = data(get("epochs/0/events").await.unwrap()).await;
    let entries = completed_page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1]["event"]["status"], "PREPARED");
    let total_nanos = u128::from(entries[1]["operationalNanos"].as_u64().unwrap());
    let activation_nanos = total_nanos.checked_sub(preparation_nanos).unwrap();
    assert!(activation_nanos >= held_work.as_nanos());
    assert!(activation_nanos <= maximum_activation_nanos);
    assert!(activation_nanos < idle.as_nanos());
    assert_eq!(
        data(post(0, "activate", Value::Null).await.unwrap()).await,
        activated
    );
    assert_eq!(
        data(get("epochs/0/events").await.unwrap()).await,
        completed_page
    );
    assert_eq!(probes(), before_prepare + 1);
    assert_eq!(data(get("status").await.unwrap()).await["busy"], false);
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn v2_preparation_fixture() -> (FakeDocker, Fixture, crate::AppState, Value) {
    use crate::config::ForecastProvider;
    use crate::offload_settings::OneShotSettings;
    use jiff::{SignedDuration, Timestamp};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;
    let start = Timestamp::now();
    let end = start.checked_add(SignedDuration::from_secs(10)).unwrap();
    install_v1_forecast(&state, start, [(start, end)]);
    let mut config = v1_timing_config(&state, start, "PT10S", "PT4S");
    config["schemaVersion"] = 2.into();
    config["sessionId"] = "session".into();
    let settings = OneShotSettings::decode(&serde_json::to_vec(&config).unwrap()).unwrap();
    state.configure_one_shot_inputs(0, settings, true).unwrap();
    let window = json!({
        "startsAt": start.to_string(), "endsAt": end.to_string(), "activationDelay": "PT3S"
    });
    (fake, runtime, state, window)
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_http_prepares_the_next_fractional_window_from_the_first_result() {
    use crate::config::ForecastProvider;
    use crate::offload_epoch_lifecycle::{LogicalEpochService, LogicalEpochs, PeerContact};
    use crate::offload_settings::OneShotSettings;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{sync::Arc, time::Duration};
    use tokio::{
        sync::mpsc,
        time::{sleep, timeout},
    };
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..3 {
        installed_runtime(&runtime, "process-a");
    }
    let state = registered_one_shot_app(&fake, &runtime, ForecastProvider::Oracle).await;
    let observed = Timestamp::now();
    let start = Timestamp::from_nanosecond(
        (i128::from(observed.as_second()) + 3) * 1_000_000_000 + 123_456,
    )
    .unwrap();
    let period = SignedDuration::from_nanos(3_000_500_000);
    let boundary = start.checked_add(period).unwrap();
    let end = boundary.checked_add(period).unwrap();
    install_v1_forecast(&state, observed, [(start, boundary), (boundary, end)]);
    let mut config = v1_timing_config(&state, start, "PT3.0005S", "PT1.5S");
    config["negotiation"]["auctionBudget"] = "PT0.5S".into();
    config["negotiation"]["solverBudget"] = "PT0.1S".into();
    config["negotiation"]["maxRounds"] = 10.into();
    let settings = OneShotSettings::decode(&serde_json::to_vec(&config).unwrap()).unwrap();
    state.configure_one_shot_inputs(0, settings, true).unwrap();

    let (_wire, inbound) = mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ),
        state.clone(),
        inbound,
        |_, _, _| async { panic!("no peer traffic") },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let admin = service.administrative_routes(
        PeerContact {
            incarnation: "edge-run".into(),
            invocation_uri: Some("http://edge:8080".parse().unwrap()),
        },
        Arc::default,
    );
    let call = |method, path: &str, body: Value| {
        admin.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(format!("/v1/admin/offload/one-shot/{path}"))
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
    };
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    let window = |start: Timestamp, end: Timestamp| json!({"startsAt": start.to_string(), "endsAt": end.to_string()});
    let clock = data(
        call(
            "PUT",
            "clock-health",
            json!({"offset": "PT0S", "measuredAt": observed.to_string()}),
        )
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(clock["healthy"], true);
    let active_at = |epoch| async move {
        timeout(Duration::from_secs(4), async {
            loop {
                let status = data(call("GET", "status", Value::Null).await.unwrap()).await;
                let plan = &status["activePlan"];
                if plan["epoch"] == epoch {
                    return plan.clone();
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("epoch {epoch} did not become active"))
    };

    let before = fake.requests().len();
    let first = data(
        call("POST", "epochs/1/prepare", window(start, boundary))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(first["status"], "PREPARED", "{first}");
    assert_eq!(first["readyReplicas"]["f"], 1);
    assert_eq!(
        data(call("GET", "status", Value::Null).await.unwrap()).await["activePlan"],
        json!({})
    );
    let first_active = active_at(1).await;
    assert_eq!(first_active["startsAt"], start.to_string());
    assert_eq!(first_active["endsAt"], boundary.to_string());

    let second = data(
        call("POST", "epochs/2/prepare", window(boundary, end))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(second["status"], "PREPARED", "{second}");
    assert_eq!(second["readyReplicas"]["f"], 1);
    assert_eq!(
        data(call("GET", "status", Value::Null).await.unwrap()).await["activePlan"],
        first_active
    );
    let second_active = active_at(2).await;
    assert_eq!(second_active["startsAt"], first_active["endsAt"]);
    assert_eq!(second_active["endsAt"], end.to_string());
    assert_eq!(state.offload_input_freeze_count(), 2);
    assert_eq!(
        fake.requests().len(),
        before,
        "the handoff reuses the installed replica"
    );
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
fn v1_timing_config(
    state: &crate::AppState,
    anchor: jiff::Timestamp,
    period: &str,
    lead: &str,
) -> Value {
    let mut config: Value = serde_json::from_str(include_str!(
        "../../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
    ))
    .unwrap();
    config["anchor"] = anchor.to_string().into();
    config["period"] = period.into();
    config["leadTime"] = lead.into();
    config["preparationBudget"] = "PT0.5S".into();
    config["maxOperationalFraction"] = 0.5.into();
    config["negotiation"]["auctionBudget"] = "PT2S".into();
    config["negotiation"]["maxAuctionFraction"] = 0.25.into();
    config["memoryCapacityMiB"] = 8.into();
    config["flowQuantum"] = 0.1.into();
    config["functions"]["f"]["generation"] = generation_of(state, "f").id.into();
    config
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
fn install_v1_forecast(
    state: &crate::AppState,
    observed: jiff::Timestamp,
    windows: impl IntoIterator<Item = (jiff::Timestamp, jiff::Timestamp)>,
) {
    use crate::forecast_oracle::{OracleEntry, OracleTrace};

    state
        .forecast_oracle()
        .unwrap()
        .replace(
            0,
            OracleTrace {
                schema_version: 1,
                node_id: "edge".into(),
                revision: 1,
                provider: "oracle".into(),
                produced_at: observed.as_nanosecond(),
                entries: windows
                    .into_iter()
                    .map(|(starts_at, ends_at)| OracleEntry {
                        function: "f".into(),
                        generation: generation_of(state, "f").id,
                        start: starts_at.as_nanosecond(),
                        end: ends_at.as_nanosecond(),
                        rate: 0.4,
                        unit: "requests/s".into(),
                    })
                    .collect(),
            },
        )
        .unwrap();
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn registered_one_shot_app(
    fake: &FakeDocker,
    runtime: &Fixture,
    forecast_provider: crate::config::ForecastProvider,
) -> crate::AppState {
    use crate::config::ForecastingConfig;
    use crate::service_profiles::content_hash;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};

    let provider = Arc::new(manager(fake, runtime).await);
    let config = Config {
        experimental_in_memory: true,
        forecasting: ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            provider: forecast_provider,
            window: Duration::from_secs(1),
            max_age: Duration::from_secs(60),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut profile: Value = serde_json::from_str(include_str!(
        "../../../../../tools/java-oracles/one-shot-service-profiles/profile.json"
    ))
    .unwrap();
    profile["functions"][0]["backend"] = provider.backend_id().into();
    let image = profile["functions"][0]["imageDigest"].as_str().unwrap();
    let function: FunctionSpec = serde_json::from_value(json!({
        "name":"f","image":format!("runner@{image}"),"executionMode":"DEPLOYMENT",
        "runtimeMode":"HTTP","concurrency":8,"timeoutMs":1000,
        "env":{"NANOFAAS_MAX_CONCURRENT_HANDLERS":"1","NANOFAAS_ONE_SHOT_PROFILE":"true"},
        "resources":{"requests":{"cpu":1,"memoryMiB":1},"limits":{"cpu":1,"memoryMiB":1}},
        "scalingConfig":{"concurrencyControl":{"mode":"STATIC_PER_POD","targetInFlightPerPod":1}}
    }))
    .unwrap();
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(config, provider)
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let profile_bytes = serde_json::to_vec(&profile).unwrap();
    state
        .offload_profiles()
        .replace("profile", 0, &content_hash(&profile_bytes), &profile_bytes)
        .unwrap();

    state
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
async fn exercise_one_shot_http(
    forecast_provider: crate::config::ForecastProvider,
    scheduled: bool,
) {
    use crate::config::ForecastProvider;
    use crate::forecast_oracle::{OracleEntry, OracleTrace};
    use crate::offload_epoch_lifecycle::{
        LogicalEpochService, LogicalEpochs, PeerContact, ScheduleTransport,
    };
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use std::{
        collections::BTreeMap,
        sync::{Arc, RwLock},
        time::Duration,
    };
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    let ready_gate = if scheduled {
        let gate = Arc::new(crate::kubernetes_http_fixture::Gate::new(2));
        runtime.push("GET", "/health", Reply::Status(200));
        runtime.push(
            "GET",
            "/runtime/status",
            Reply::Gate {
                gate: Arc::clone(&gate),
                response: Box::new(Reply::Json(200, one_shot_status("process-a", 0))),
            },
        );
        Some(gate)
    } else {
        installed_runtime(&runtime, "process-a");
        None
    };
    let state = registered_one_shot_app(&fake, &runtime, forecast_provider).await;
    let generation = generation_of(&state, "f").id;

    let anchor = jiff::Timestamp::now();
    let period = 2_000_000_000;
    let labels = |epoch| {
        let start = anchor.as_nanosecond() + epoch * period;
        (start, start + period)
    };
    state
        .forecast_oracle()
        .unwrap()
        .replace(
            0,
            OracleTrace {
                schema_version: 1,
                node_id: "edge".into(),
                revision: 1,
                provider: "oracle".into(),
                produced_at: anchor.as_nanosecond(),
                entries: [0, 1]
                    .into_iter()
                    .map(|epoch| {
                        let (start, end) = labels(epoch);
                        OracleEntry {
                            function: "f".into(),
                            generation,
                            start,
                            end,
                            rate: 0.4,
                            unit: "requests/s".into(),
                        }
                    })
                    .collect(),
            },
        )
        .unwrap();
    let scope = Arc::new(RwLock::new(Arc::new(BTreeMap::new())));
    let local = PeerContact {
        incarnation: "edge-run".into(),
        invocation_uri: Some("http://edge:8080".parse().unwrap()),
    };
    let (endpoint_owner, endpoint) = tokio::sync::watch::channel(Some(local.clone()));
    let status_requested = Arc::new(tokio::sync::Notify::new());
    let release_status = Arc::new(tokio::sync::Notify::new());
    let schedule = scheduled.then(|| {
        let scope = Arc::clone(&scope);
        let status_requested = Arc::clone(&status_requested);
        let release_status = Arc::clone(&release_status);
        let scheduled_endpoint = endpoint.clone();
        ScheduleTransport::new(
            move || scheduled_endpoint.borrow().clone(),
            move || Arc::clone(&scope.read().unwrap()),
            move |peer, request| {
                let status_requested = Arc::clone(&status_requested);
                let release_status = Arc::clone(&release_status);
                async move {
                    let mut packet: Value = serde_json::from_slice(&request).ok()?;
                    if packet["kind"] != "STATUS_REQUEST" {
                        return None;
                    }
                    assert_eq!(peer, "neighbor");
                    status_requested.notify_one();
                    release_status.notified().await;
                    packet["kind"] = "STATUS".into();
                    packet["senderId"] = "neighbor".into();
                    packet["incarnation"] = "neighbor-run".into();
                    serde_json::to_vec(&packet).ok()
                }
            },
        )
    });
    let (_peer_sender, inbox) = tokio::sync::mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        LogicalEpochs::unclaimed(
            Duration::from_secs(5),
            Duration::from_secs(5),
            Duration::from_secs(5),
        ),
        state.clone(),
        inbox,
        |_, _, _| std::future::ready(None),
        || true,
        one_shot_recipe_clock(),
        schedule,
    );
    let peer_scope = Arc::clone(&scope);
    let admin = service.administrative_routes_with_active_endpoint(
        move || Arc::clone(&peer_scope.read().unwrap()),
        move || endpoint.borrow().clone(),
    );
    let mut settings: Value = serde_json::from_str(include_str!(
        "../../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
    ))
    .unwrap();
    settings["schemaVersion"] = 2.into();
    settings["sessionId"] = "session".into();
    settings["period"] = "PT2S".into();
    settings["anchor"] = anchor.to_string().into();
    settings["leadTime"] = "PT1S".into();
    settings["preparationBudget"] = "PT0.5S".into();
    settings["negotiation"]["auctionBudget"] = "PT0.5S".into();
    settings["negotiation"]["maxAuctionFraction"] = 0.25.into();
    settings["negotiation"]["maxRounds"] = 2.into();
    settings["maxOperationalFraction"] = 0.5.into();
    let local_fallback = forecast_provider == ForecastProvider::Ewma;
    settings["memoryCapacityMiB"] = if local_fallback { 1 } else { 8 }.into();
    settings["flowQuantum"] = 0.1.into();
    settings["functions"]["f"]["generation"] = generation.into();
    let get_events = |suffix: &str| {
        admin.clone().oneshot(
            Request::get(format!("/v1/admin/offload/one-shot/epochs/{suffix}"))
                .body(Body::empty())
                .unwrap(),
        )
    };
    let get_status = || {
        admin.clone().oneshot(
            Request::get("/v1/admin/offload/one-shot/status")
                .body(Body::empty())
                .unwrap(),
        )
    };
    let release = || {
        admin.clone().oneshot(
            Request::post("/v1/admin/offload/one-shot/drain-and-release")
                .body(Body::empty())
                .unwrap(),
        )
    };
    let put_config = |expected: i64, settings: &Value| {
        admin.clone().oneshot(
            Request::put("/v1/admin/offload/one-shot/config")
                .header("Content-Type", "application/json")
                .header("If-Match", expected.to_string())
                .body(Body::from(settings.to_string()))
                .unwrap(),
        )
    };

    let post_session = |session: &str, epoch, operation: &str, body: Value| {
        admin.clone().oneshot(
            Request::post(format!(
                "/v1/admin/offload/one-shot/sessions/{session}/epochs/{epoch}/{operation}"
            ))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        )
    };
    let post = |epoch, operation, body| post_session("session", epoch, operation, body);
    let window = |epoch| {
        let (start, end) = labels(epoch);
        json!({
            "startsAt":jiff::Timestamp::from_nanosecond(start).unwrap().to_string(),
            "endsAt":jiff::Timestamp::from_nanosecond(end).unwrap().to_string(),
            "activationDelay":"PT2S"
        })
    };
    let data = |response: axum::response::Response| async move {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    let initial = data(get_status().await.unwrap()).await;
    assert_eq!(initial["state"], "UNCONFIGURED");
    assert_eq!(initial["schemaVersion"], 1);
    assert_eq!(initial["revision"], 0);
    assert!(initial.get("sessionId").is_none());
    assert_eq!(initial["catalogGenerations"]["f"], generation);
    assert_eq!(initial["clockHealthy"], false);
    let report_clock = |offset, measured_at: jiff::Timestamp| {
        admin.clone().oneshot(
            Request::put("/v1/admin/offload/one-shot/clock-health")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"offset": offset, "measuredAt": measured_at.to_string()}).to_string(),
                ))
                .unwrap(),
        )
    };
    let measured_at = jiff::Timestamp::now();
    assert_eq!(
        data(report_clock("PT0.1S", measured_at).await.unwrap()).await,
        json!({"healthy": true})
    );
    assert_eq!(
        data(get_status().await.unwrap()).await["clockHealthy"],
        true
    );
    let older = measured_at
        .checked_sub(jiff::SignedDuration::from_secs(1))
        .unwrap();
    let future = measured_at
        .checked_add(jiff::SignedDuration::from_secs(60))
        .unwrap();
    for rejected in [older, future] {
        assert_eq!(
            report_clock("PT0S", rejected).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            data(get_status().await.unwrap()).await["clockHealthy"],
            true
        );
    }
    assert_eq!(
        data(report_clock("-PT0.100000001S", measured_at).await.unwrap()).await,
        json!({"healthy": false})
    );
    assert_eq!(
        data(get_status().await.unwrap()).await["clockHealthy"],
        false
    );
    assert_eq!(initial["automaticArmed"], false);
    assert_eq!(
        initial["localEndpoint"]["invocationUri"],
        "http://edge:8080/"
    );
    let mut tentative = settings.clone();
    tentative["sessionId"] = "tentative".into();
    let first_revision = if scheduled {
        let mut legacy = settings.clone();
        legacy["schemaVersion"] = 1.into();
        legacy["scheduled"] = true.into();
        legacy.as_object_mut().unwrap().remove("sessionId");
        let rejected = put_config(0, &legacy).await.unwrap();
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        let body: Value =
            serde_json::from_slice(&to_bytes(rejected.into_body(), 8192).await.unwrap()).unwrap();
        assert!(body["message"].as_str().unwrap().contains("timing samples"));
        assert_eq!(data(get_status().await.unwrap()).await["revision"], 0);
        assert_eq!(
            put_config(0, &settings).await.unwrap().status(),
            StatusCode::OK
        );
        1
    } else {
        assert_eq!(
            put_config(0, &tentative).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            post_session("tentative", 0, "prepare", window(1))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            put_config(1, &settings).await.unwrap().status(),
            StatusCode::OK
        );
        2
    };
    if scheduled {
        settings["scheduled"] = true.into();
        settings["negotiation"]["peerTimeout"] = "PT3S".into();
        assert_eq!(
            put_config(1, &settings).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(state.offload_input_freeze_count(), 0);
        let start = |session, epoch, delay| {
            admin.clone().oneshot(
                Request::post(format!(
                    "/v1/admin/offload/one-shot/sessions/{session}/start"
                ))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"firstEpoch": epoch, "activationDelay": delay}).to_string(),
                ))
                .unwrap(),
            )
        };
        assert_eq!(
            start("wrong", 0, "PT2S").await.unwrap().status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            start("session", 0, "PT0S").await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            post(0, "prepare", window(0)).await.unwrap().status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            service
                .receive_initiation("unknown".into(), Arc::from(vec![b' '; 8193]))
                .await,
            [0],
        );
        assert_eq!(
            service
                .receive_initiation("unknown".into(), Arc::from(&b"{}"[..]))
                .await,
            [0],
        );
        let before = fake.requests().len();
        let reply = data(start("session", 0, "PT2S").await.unwrap()).await;
        assert_eq!(
            reply,
            json!({"schemaVersion": 2, "sessionId": "session", "firstEpoch": 0, "armed": true})
        );
        assert_eq!(
            data(start("session", 0, "PT2S").await.unwrap()).await,
            reply
        );
        assert_eq!(
            start("session", 1, "PT2S").await.unwrap().status(),
            StatusCode::CONFLICT
        );
        let mut changed = settings.clone();
        changed["leadTime"] = "PT0.9S".into();
        assert_eq!(
            put_config(2, &changed).await.unwrap().status(),
            StatusCode::CONFLICT
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let state = data(get_status().await.unwrap()).await;
                assert_eq!(state["automaticArmed"], true);
                if state["state"] == "NEGOTIATED" {
                    assert_eq!(state["activePlan"], json!({}));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(fake.requests().len(), before);
        let before_probe = runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/runtime/status")
            .count();
        tokio::time::timeout(Duration::from_secs(3), async {
            while runtime
                .requests()
                .iter()
                .filter(|request| request.path() == "/runtime/status")
                .count()
                <= before_probe
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("activation must reach its held readiness probe");
        *scope.write().unwrap() = Arc::new(BTreeMap::from([(
            "neighbor".into(),
            PeerContact {
                incarnation: "neighbor-run".into(),
                invocation_uri: None,
            },
        )]));
        let packet = |kind, epoch| {
            let (start, end) = labels(epoch);
            serde_json::to_vec(&json!({
                "schemaVersion": 2, "kind": kind, "sessionId": "session",
                "senderId": "neighbor", "incarnation": "neighbor-run", "epoch": epoch,
                "startsAt": jiff::Timestamp::from_nanosecond(start).unwrap().to_string(),
                "endsAt": jiff::Timestamp::from_nanosecond(end).unwrap().to_string(),
                "activationDelay": "PT1S",
            }))
            .unwrap()
            .into()
        };
        let observed = tokio::time::timeout(Duration::from_millis(250), async {
            let reply = service
                .receive_initiation("neighbor".into(), packet("STATUS_REQUEST", 0))
                .await;
            let duplicate = service
                .receive_initiation("neighbor".into(), packet("PROPOSE", 0))
                .await;
            let next = service
                .receive_initiation("neighbor".into(), packet("PROPOSE", 1))
                .await;
            (reply, duplicate, next)
        })
        .await;
        *scope.write().unwrap() = Arc::default();
        ready_gate
            .expect("scheduled fixture gate")
            .arrive_and_wait()
            .await;
        let (reply, duplicate, next) = observed.unwrap();
        let status: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(status["kind"], "STATUS");
        assert_eq!(status["epoch"], 0);
        assert_eq!(duplicate, [1]);
        assert_eq!(next, [0]);

        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let state = data(get_status().await.unwrap()).await;
                if state["state"] == "PREPARED" {
                    assert_eq!(state["activePlan"]["epoch"], 0);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let events = data(get_events("0/events").await.unwrap()).await;
        assert_eq!(events["entries"][0]["event"]["status"], "NEGOTIATED");
        assert_eq!(events["entries"][1]["event"]["status"], "PREPARED");
        *scope.write().unwrap() = Arc::new(BTreeMap::from([(
            "neighbor".into(),
            PeerContact {
                incarnation: "neighbor-run".into(),
                invocation_uri: None,
            },
        )]));
        endpoint_owner.send_replace(None);
        assert_eq!(
            service
                .receive_initiation("neighbor".into(), packet("PROPOSE", 3))
                .await,
            [0],
        );
        endpoint_owner.send_replace(Some(local.clone()));
        assert_eq!(
            service
                .receive_initiation("neighbor".into(), packet("PROPOSE", 3))
                .await,
            [1],
        );
        tokio::time::timeout(Duration::from_millis(500), status_requested.notified())
            .await
            .unwrap();
        assert_eq!(
            data(get_events("3/events").await.unwrap()).await["entries"],
            json!([])
        );
        // A STATUS response started by the old session must not claim epoch 3.
        endpoint_owner.send_replace(Some(PeerContact {
            incarnation: "edge-next".into(),
            ..local.clone()
        }));
        release_status.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                assert_eq!(
                    service
                        .receive_initiation("neighbor".into(), packet("PROPOSE", 3))
                        .await,
                    [1],
                );
                tokio::select! {
                    () = status_requested.notified() => break,
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
        })
        .await
        .expect("the new session must request a fresh STATUS");
        assert_eq!(
            data(get_events("3/events").await.unwrap()).await["entries"],
            json!([])
        );
        // The new reply is held until the old commitment can drain.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(2)).await;
        release_status.notify_one();
        tokio::time::resume();
        let recovered = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let page = data(get_events("3/events").await.unwrap()).await;
                if let Some(first) = page["entries"].as_array().unwrap().first() {
                    break first.clone();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(recovered["event"]["status"], "CATCH_UP_SKIPPED_2");
        assert_eq!(recovered["event"]["correlationId"], "unbound:3");
        assert_eq!(recovered["event"]["censored"], true);
        assert_eq!(recovered["operationalNanos"], 0);
        assert_eq!(
            data(get_status().await.unwrap()).await["activePlan"],
            json!({})
        );
        settings["scheduled"] = false.into();
        assert_eq!(
            put_config(2, &tentative).await.unwrap().status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            put_config(2, &settings).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            data(get_status().await.unwrap()).await["automaticArmed"],
            false
        );
        assert_eq!(
            start("session", 1, "PT2S").await.unwrap().status(),
            StatusCode::CONFLICT
        );
        service.shutdown().await.unwrap();
        state.join_shutdown().await.unwrap();
        runtime.shutdown().await;
        return;
    }
    let canonical = window(0);
    let mut legacy_window = canonical.clone();
    legacy_window
        .as_object_mut()
        .unwrap()
        .remove("activationDelay");
    let old_protocol = admin
        .clone()
        .oneshot(
            Request::post("/v1/admin/offload/one-shot/epochs/0/prepare")
                .header("Content-Type", "application/json")
                .body(Body::from(legacy_window.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(old_protocol.status(), StatusCode::CONFLICT);
    assert_eq!(state.offload_input_freeze_count(), 0);

    let wrong_session = post_session("tentative", 0, "prepare", canonical.clone())
        .await
        .unwrap();
    assert_eq!(wrong_session.status(), StatusCode::CONFLICT);
    assert_eq!(state.offload_input_freeze_count(), 0);

    let (start, end) = labels(0);
    let shift = |nanos| {
        jiff::Timestamp::from_nanosecond(nanos + 1_000_000_000)
            .unwrap()
            .to_string()
    };
    let mut shifted = canonical.clone();
    shifted["startsAt"] = shift(start).into();
    shifted["endsAt"] = shift(end).into();
    let changed_labels = post(0, "prepare", shifted).await.unwrap();
    assert_eq!(changed_labels.status(), StatusCode::BAD_REQUEST);
    assert_eq!(state.offload_input_freeze_count(), 0);

    let before = fake.requests().len();
    let staged = data(post(0, "prepare", canonical).await.unwrap()).await;
    assert_eq!(staged["status"], "NEGOTIATED");
    assert_eq!(state.offload_input_freeze_count(), 1);
    assert_eq!(
        put_config(first_revision, &tentative)
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        post_session("tentative", 0, "activate", Value::Null)
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        post_session("tentative", 1, "prepare", window(1))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(state.offload_input_freeze_count(), 1);
    assert_eq!(staged["desiredReplicas"]["f"], 1);
    assert!(staged["plan"].is_null());
    let negotiated = data(get_status().await.unwrap()).await;
    assert_eq!(negotiated["state"], "NEGOTIATED");
    assert_eq!(negotiated["sessionId"], "session");
    assert_eq!(negotiated["schemaVersion"], 2);
    assert_eq!(negotiated["busy"], false);
    assert_eq!(negotiated["activePlan"], json!({}));
    assert_eq!(fake.requests().len(), before);
    assert_eq!(
        post(0, "prepare", window(0)).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert_eq!(state.offload_input_freeze_count(), 1);
    assert_eq!(fake.requests().len(), before);
    let activated = data(post(0, "activate", Value::Null).await.unwrap()).await;
    assert_eq!(activated["status"], "PREPARED");
    assert_eq!(activated["plan"]["revision"], first_revision);
    assert_eq!(activated["plan"]["localFallback"], local_fallback);
    assert_eq!(activated["readyReplicas"]["f"], 1);
    let page = get_events("0/events?limit=1").await.unwrap();
    assert_eq!(page.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(page.into_body(), 8192).await.unwrap();
    let raw: BTreeMap<String, Box<serde_json::value::RawValue>> =
        serde_json::from_slice(&bytes).unwrap();
    let digest =
        aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, raw["entries"].get().as_bytes());
    let expected_hash = format!(
        "sha256:{}",
        digest
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    );
    let page: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(page["schemaVersion"], 1);
    assert_eq!(page["contentHash"], expected_hash);
    let negotiated = &page["entries"][0];
    assert_eq!(negotiated["cursor"], 1);
    assert_eq!(negotiated["event"]["status"], "NEGOTIATED");
    assert_eq!(negotiated["event"]["censored"], true);
    assert_eq!(negotiated["event"]["nodeId"], "edge");
    assert_eq!(negotiated["event"]["incarnation"], "edge-run");
    assert_eq!(negotiated["event"]["correlationId"], "edge:0");
    assert_eq!(
        negotiated["operationalNanos"],
        negotiated["event"]["monotonicOffsetNanos"]
    );
    let next = data(get_events("0/events?after=1").await.unwrap()).await;
    assert_eq!(next["entries"][0]["cursor"], 2);
    assert_eq!(next["entries"][0]["event"]["status"], "PREPARED");
    assert_eq!(next["entries"][0]["event"]["censored"], false);
    assert_eq!(
        data(post(0, "activate", Value::Null).await.unwrap()).await,
        activated
    );
    assert_eq!(
        data(get_events("0/events?after=1").await.unwrap()).await,
        next
    );
    assert_eq!(
        data(get_events("1/events").await.unwrap()).await["entries"],
        json!([])
    );
    assert_eq!(
        get_events("0/events?limit=1001").await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        get_events("0/events?after=-1").await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    if local_fallback {
        assert_eq!(
            service.route_view().select(
                "f",
                i64::try_from(generation).unwrap(),
                crate::offload_router::Origin::Original,
                0.0,
                |_, _| false,
                Some((first_revision, ("edge", "edge-run"))),
            ),
            Ok(Some(
                crate::offload_epoch_lifecycle::InvocationRoute::LocalThenCloud(0)
            ))
        );
    }

    let live = data(get_status().await.unwrap()).await;
    assert_eq!(live["state"], "PREPARED");
    assert_eq!(live["activePlan"], activated["plan"]);
    endpoint_owner.send_replace(Some(PeerContact {
        incarnation: "edge-next".into(),
        ..local.clone()
    }));
    assert_eq!(
        data(get_status().await.unwrap()).await["activePlan"],
        json!({})
    );
    endpoint_owner.send_replace(Some(local.clone()));
    let before_release = fake.requests().len();
    assert_eq!(data(release().await.unwrap()).await, false);
    assert_eq!(fake.requests().len(), before_release);
    assert_eq!(
        data(get_status().await.unwrap()).await["activePlan"],
        activated["plan"]
    );
    assert_eq!(
        put_config(first_revision, &settings)
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let revised = data(get_status().await.unwrap()).await;
    assert_eq!(revised["revision"], first_revision + 1);
    assert_eq!(revised["activePlan"]["revision"], first_revision);

    let advertised_neighbor = BTreeMap::from([(
        "neighbor".into(),
        PeerContact {
            incarnation: "new-run".into(),
            invocation_uri: Some("https://neighbor:8080".parse().unwrap()),
        },
    )]);
    *scope.write().unwrap() = Arc::new(advertised_neighbor.clone());
    let observe_busy = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let status = data(get_status().await.unwrap()).await;
                if status["busy"] == true {
                    assert_eq!(status["activePlan"]["epoch"], 0);
                    assert_eq!(release().await.unwrap().status(), StatusCode::CONFLICT);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if local_fallback {
            endpoint_owner.send_replace(None);
        } else {
            *scope.write().unwrap() = Arc::default();
        }
    };
    let (interrupted, ()) = tokio::join!(post(1, "prepare", window(1)), observe_busy);
    let interrupted = data(interrupted.unwrap()).await;
    assert_eq!(interrupted["status"], "FAILED");
    assert_eq!(interrupted["reason"], "PEER_CHANGED");
    endpoint_owner.send_replace(Some(local.clone()));
    *scope.write().unwrap() = Arc::default();
    let failed = data(get_events("1/events").await.unwrap()).await;
    assert_eq!(failed["entries"][0]["cursor"], 3);
    assert_eq!(failed["entries"][0]["event"]["status"], "FAILED");
    assert_eq!(failed["entries"][0]["event"]["censored"], true);

    let freezes_before_successor = state.offload_input_freeze_count();
    let staged = data(post(1, "prepare", window(1)).await.unwrap()).await;
    assert_eq!(staged["status"], "NEGOTIATED");
    assert_eq!(
        state.offload_input_freeze_count(),
        freezes_before_successor + 1
    );
    if local_fallback {
        endpoint_owner.send_replace(Some(PeerContact {
            incarnation: "edge-next".into(),
            ..local.clone()
        }));
    } else {
        *scope.write().unwrap() = Arc::new(advertised_neighbor.clone());
    }
    let before = fake.requests().len();
    let failed_epochs = || {
        service
            .metrics_reader()
            .snapshot()
            .epochs
            .into_iter()
            .find_map(|(status, count)| (status == "FAILED").then_some(count))
            .unwrap()
    };
    let failed_before_activation = failed_epochs();
    let refused = data(post(1, "activate", Value::Null).await.unwrap()).await;
    assert_eq!(refused["status"], "FAILED");
    assert_eq!(failed_epochs(), failed_before_activation + 1);
    assert_eq!(
        data(post(1, "activate", Value::Null).await.unwrap()).await,
        refused
    );
    assert_eq!(failed_epochs(), failed_before_activation + 1);
    assert_eq!(fake.requests().len(), before);
    if local_fallback {
        assert_eq!(
            data(get_status().await.unwrap()).await["activePlan"],
            json!({})
        );
        endpoint_owner.send_replace(Some(local));
        *scope.write().unwrap() = Arc::new(advertised_neighbor);
    }
    let after_refusal = data(get_status().await.unwrap()).await;
    assert_eq!(after_refusal["state"], "FAILED");
    assert_eq!(after_refusal["activePlan"]["epoch"], 0);
    assert_eq!(
        after_refusal["peerEndpoints"][0]["invocationUri"],
        "https://neighbor:8080/"
    );
    let capacity = state.invocation().capacity();
    let occupied = capacity.try_acquire_direct("f", 1).unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(8)).await;
    tokio::time::resume();
    let expired = data(get_status().await.unwrap()).await;
    assert_eq!(expired["activePlan"], json!({}));
    assert_eq!(expired["revision"], first_revision + 1);
    assert_eq!(data(release().await.unwrap()).await, false);
    assert_eq!(fake.requests().len(), before);
    assert_eq!(service.route_view().with_no_plan(None, || ()), None);
    drop(occupied);
    assert_eq!(data(release().await.unwrap()).await, true);
    assert_eq!(service.route_view().with_no_plan(None, || ()), Some(()));
    let after_release = fake.requests().len();
    assert!(after_release > before);
    assert_eq!(data(release().await.unwrap()).await, true);
    assert_eq!(fake.requests().len(), after_release);
    assert_eq!(
        post(1, "activate", Value::Null).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        post(1, "prepare", window(1)).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        data(get_status().await.unwrap()).await["revision"],
        first_revision + 1
    );
    let released_events = data(get_events("1/events?after=4").await.unwrap()).await;
    assert_eq!(released_events["entries"][0]["cursor"], 5);
    assert_eq!(released_events["entries"][0]["event"]["status"], "FAILED");
    assert_eq!(released_events["entries"][0]["event"]["censored"], true);
    service.shutdown().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(all(feature = "forecasting", offload_one_shot))]
#[cfg(offload_one_shot)]
async fn docker_one_shot_freezes_uploaded_profile_and_app_forecast() {
    use crate::config::{ForecastProvider, ForecastingConfig};
    use crate::forecast_oracle::{OracleEntry, OracleTrace};
    use crate::offload_actuation::ActivationStatus;
    use crate::offload_configured_epoch::{ConfiguredEpoch, StartError};
    use crate::offload_coordinator::Progress;
    use crate::offload_epoch_input::InputError;
    use crate::offload_epoch_lifecycle::{InvocationRoute, LogicalEpochService, LogicalEpochs};
    use crate::offload_inbound::InboundPeer;
    use crate::offload_p2p_ingress::AuctionIngress;
    use crate::offload_round_inbox::EpochTopic;
    use crate::offload_runtime::auction_route;
    const TOPIC: &str = EpochTopic::Auction.wire();
    const READY_TOPIC: &str = EpochTopic::Readiness.wire();
    use crate::offload_round_inbox::Receipt;
    use crate::offload_router::{Origin, Route};
    use crate::offload_settings::{OneShotSettings, SettingsError};
    use crate::offload_solver::SolveStatus;
    use crate::p2p_membership_service::{ApplicationResponder, MembershipService};
    use crate::p2p_membership_sync::Member;
    use crate::{AppState, Config};
    use aws_lc_rs::digest::{SHA256, digest};
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use std::{
        collections::BTreeMap,
        sync::Arc,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    use tokio::time::Instant;
    use tower::ServiceExt;

    let memory = |limit: i64| {
        let stats = json!({"memory_stats": {"limit": limit << 20, "usage": 1 << 20}});
        ResponseSpec::json(200, stats.to_string())
    };
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, r#"{"NCPU":8}"#),
        memory(8),
        ResponseSpec::json(200, "{}"),
        ResponseSpec::json(200, r#"{"NCPU":8}"#),
        memory(8),
        ResponseSpec::json(200, "{}"),
        ResponseSpec::json(200, r#"{"NCPU":8}"#),
        memory(16),
        memory(16),
        ResponseSpec::json(200, "{}"),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    installed_runtime(&runtime, "process-a");
    let provider = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        experimental_in_memory: true,
        forecasting: ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            provider: ForecastProvider::Oracle,
            max_age: Duration::from_secs(60),
            window: Duration::from_secs(1),
            ..Default::default()
        },
        ..Config::default()
    };
    let mut profile: Value = serde_json::from_str(include_str!(
        "../../../../../tools/java-oracles/one-shot-service-profiles/profile.json"
    ))
    .unwrap();
    let expected_input_hash =
        "sha256:43258cff783fe7036d8a43033f830adfc60ec037382473548ac742b888292777";
    profile["functions"][0]["inputHash"] = expected_input_hash.into();
    profile["functions"][0]["memoryMiB"] = 8.into();
    let image = profile["functions"][0]["imageDigest"].as_str().unwrap();
    let function: FunctionSpec = serde_json::from_value(json!({
        "name": "f", "image": format!("runner@{image}"), "executionMode": "DEPLOYMENT",
        "runtimeMode": "HTTP", "concurrency": 8, "timeoutMs": 1000,
        "env": {"NANOFAAS_MAX_CONCURRENT_HANDLERS": "1", "NANOFAAS_ONE_SHOT_PROFILE": "true"},
        "resources": {"requests": {"cpu": 1, "memoryMiB": 8}, "limits": {"cpu": 1, "memoryMiB": 8}},
        "scalingConfig": {"concurrencyControl": {"mode": "STATIC_PER_POD", "targetInFlightPerPod": 1}}
    })).unwrap();
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "f");
    let app = crate::router(state.clone());
    let profile_api = crate::offload_profile_http::routes(Arc::clone(state.offload_profiles()));
    let upload = |revision: &'static str, profile: &Value| {
        let body = serde_json::to_vec(profile).unwrap();
        let hash: String = digest(&SHA256, &body)
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        profile_api.clone().oneshot(
            Request::put("/v1/admin/offload/one-shot/profiles/profile")
                .header("Content-Type", "application/json")
                .header("If-Match", revision)
                .header("X-Content-SHA256", format!("sha256:{hash}"))
                .body(Body::from(body))
                .unwrap(),
        )
    };
    assert_eq!(
        upload("0", &profile).await.unwrap().status(),
        StatusCode::OK
    );
    let start = i128::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    let end = start + 2_000_000_000;
    let settings = |logical: bool, generation: u64| {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap();
        if logical {
            body["schemaVersion"] = 2.into();
            body["sessionId"] = "session".into();
        }
        body["period"] = "PT2S".into();
        body["anchor"] = jiff::Timestamp::from_nanosecond(start)
            .unwrap()
            .to_string()
            .into();
        body["leadTime"] = "PT0.75S".into();
        body["preparationBudget"] = "PT0.5S".into();
        body["negotiation"]["auctionBudget"] = "PT0.5S".into();
        body["negotiation"]["maxAuctionFraction"] = 0.25.into();
        body["negotiation"]["maxRounds"] = 2.into();
        body["negotiation"]["parallelism"] = 1.into();
        body["maxOperationalFraction"] = 0.5.into();
        body["memoryCapacityMiB"] = 64.into();
        body["flowQuantum"] = 0.1.into();
        body["functions"]["f"]["generation"] = generation.into();
        body["functions"]["f"]["inputHash"] = expected_input_hash.into();
        body["functions"]["f"]["utilization"] = 1.0.into();
        OneShotSettings::decode(&serde_json::to_vec(&body).unwrap()).unwrap()
    };
    assert_eq!(
        state.configure_one_shot_inputs(0, settings(true, target.id), true),
        Err(InputError::IncompatibleFunction("f".into()))
    );
    profile["functions"][0]["backend"] = provider.backend_id().into();
    assert_eq!(
        upload("1", &profile).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        state.configure_one_shot_inputs(0, settings(false, target.id), true),
        Err(InputError::Settings(SettingsError::Invalid))
    );
    assert_eq!(
        state.configure_one_shot_inputs(0, settings(true, target.id), false),
        Err(InputError::Settings(SettingsError::Invalid))
    );
    let over_budget = || {
        let mut settings = settings(true, target.id);
        settings.max_operational_fraction = 0.49;
        settings
    };
    // The profile was measured at one CPU and 8 MiB: it holds only while the
    // replicas run with those limits, whatever the function declares.
    for (limits, expected) in [
        (
            json!({"cpu": 2}),
            InputError::IncompatibleFunction("f".into()),
        ),
        (
            json!({"cpu": 1, "memoryMiB": 16}),
            InputError::IncompatibleFunction("f".into()),
        ),
        (
            json!({"memoryMiB": 8}),
            InputError::Settings(SettingsError::Invalid),
        ),
    ] {
        let limits = serde_json::from_value(limits).unwrap();
        state.set_function_resources("f", limits).await.unwrap();
        assert_eq!(
            state.configure_one_shot_inputs(0, over_budget(), true),
            Err(expected)
        );
    }
    let (_peer_sender, peer_inbox) = tokio::sync::mpsc::channel(1);
    let mut administration = LogicalEpochService::start(
        LogicalEpochs::new(
            "session".into(),
            Duration::from_secs(30),
            Duration::from_millis(500),
            Duration::from_millis(100),
        ),
        state.clone(),
        peer_inbox,
        |_, _, _| async { None },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let admin = administration.administrative_routes(
        crate::offload_epoch_lifecycle::PeerContact {
            incarnation: "edge-run".into(),
            invocation_uri: None,
        },
        Arc::default,
    );
    let replace = |revision, body| {
        admin.clone().oneshot(
            Request::put("/v1/admin/offload/one-shot/config")
                .header("Content-Type", "application/json")
                .header("If-Match", revision)
                .body(body)
                .unwrap(),
        )
    };
    let mut scheduled = settings(true, target.id);
    scheduled.scheduled = true;
    let invalid = replace("0", Body::from(serde_json::to_vec(&scheduled).unwrap()))
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let configuration = serde_json::to_vec(&settings(true, target.id)).unwrap();
    let installed = replace("0", Body::from(configuration.clone()))
        .await
        .unwrap();
    assert_eq!(installed.status(), StatusCode::OK);
    let installed: Value = serde_json::from_slice(
        &axum::body::to_bytes(installed.into_body(), 8192)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(installed["revision"], 1);
    let selected = state.offload_inputs().snapshot().unwrap();
    assert_eq!(
        OneShotSettings::decode(&serde_json::to_vec(&installed["settings"]).unwrap()).unwrap(),
        selected.settings
    );
    for pointer in [
        "/schemaVersion",
        "/functions/f/generation",
        "/negotiation/maxRounds",
        "/memoryCapacityMiB",
    ] {
        let mut malformed = installed["settings"].clone();
        let field = malformed.pointer_mut(pointer).unwrap();
        *field = Value::from(field.as_i64().unwrap() as f64 + 0.9);
        let rejected = replace("1", Body::from(serde_json::to_vec(&malformed).unwrap()))
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST, "{pointer}");
        let error: Value = serde_json::from_slice(
            &axum::body::to_bytes(rejected.into_body(), 8192)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(error["error"], "INVALID_ONE_SHOT_INPUT", "{pointer}");
        assert_eq!(
            error["message"], "invalid one-shot configuration",
            "{pointer}"
        );
        assert!(Arc::ptr_eq(
            &state.offload_inputs().snapshot().unwrap(),
            &selected
        ));
    }
    let conflict = replace("0", Body::from(configuration)).await.unwrap();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    let oversized = replace(
        "1",
        Body::from(vec![b' '; crate::offload_settings::MAX_BYTES + 1]),
    )
    .await
    .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
    administration.shutdown().await.unwrap();
    assert_eq!(state.offload_inputs().snapshot().unwrap().revision, 1);
    state
        .forecast_oracle()
        .unwrap()
        .replace(
            0,
            OracleTrace {
                schema_version: 1,
                node_id: "edge".into(),
                revision: 1,
                provider: "oracle".into(),
                produced_at: start,
                entries: vec![OracleEntry {
                    function: "f".into(),
                    generation: target.id,
                    start,
                    end,
                    rate: 0.4,
                    unit: "requests/s".into(),
                }],
            },
        )
        .unwrap();
    assert_eq!(
        state.configure_one_shot_inputs(1, settings(true, target.id + 1), true),
        Err(InputError::IncompatibleFunction("f".into()))
    );
    assert_eq!(
        state.configure_one_shot_inputs(0, settings(true, target.id + 1), true),
        Err(InputError::Settings(SettingsError::RevisionConflict))
    );
    let calibrated = &selected.settings.functions["f"];
    assert_eq!(
        calibrated.matches_calibrated_input(serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap()),
        Ok(true)
    );
    assert_eq!(
        calibrated.matches_calibrated_input(serde_json::from_str(r#"{"a":1,"b":3}"#).unwrap()),
        Ok(false)
    );
    let capture = |snapshot: &crate::offload_settings::Snapshot| {
        state
            .freeze_one_shot_inputs(snapshot, "edge", start, end)
            .unwrap()
    };
    let begin = |snapshot: &Arc<_>, epoch, started| {
        ConfiguredEpoch::begin(
            capture(snapshot),
            snapshot,
            epoch,
            "edge-run".into(),
            Arc::default(),
            started,
            Duration::from_secs(5),
        )
    };
    assert!(matches!(
        begin(&selected, 1, Instant::now()),
        Err(StartError::Invalid)
    ));
    assert!(matches!(
        begin(&selected, 0, Instant::now() - Duration::from_secs(1)),
        Err(StartError::Expired)
    ));
    let mut tiny = settings(true, target.id);
    tiny.max_solver_bytes = 1;
    let limited = state.configure_one_shot_inputs(1, tiny, true).unwrap();
    assert!(matches!(
        begin(&limited, 0, Instant::now()),
        Err(StartError::Solver(SolveStatus::SizeLimit, _))
    ));
    let member = |id: &str| Member {
        id: id.into(),
        alias: None,
        address: String::new(),
        namespace: "default".into(),
    };
    let bind = "127.0.0.1:0".parse().unwrap();
    let peer_timeout = Duration::from_nanos(
        u64::try_from(selected.settings.negotiation.peer_timeout.as_nanos()).unwrap(),
    );
    let edge_ingress = AuctionIngress::new();
    let edge_readiness = AuctionIngress::new();
    let edge = MembershipService::start_with_host(
        bind,
        member("edge"),
        vec![],
        8,
        None,
        Some(ApplicationResponder::new(vec![
            auction_route(
                edge_ingress.replies(),
                EpochTopic::Auction,
                |p| p.id == "neighbor",
                peer_timeout,
            ),
            auction_route(
                edge_readiness.replies(),
                EpochTopic::Readiness,
                |p| p.id == "neighbor",
                peer_timeout,
            ),
        ])),
    )
    .await
    .unwrap();
    let neighbor_ingress = AuctionIngress::new();
    let neighbor_readiness = AuctionIngress::new();
    let neighbor_service = MembershipService::start_with_host(
        bind,
        member("neighbor"),
        vec![edge.address().to_string()],
        8,
        None,
        Some(ApplicationResponder::new(vec![
            auction_route(
                neighbor_ingress.replies(),
                EpochTopic::Auction,
                |p| p.id == "edge",
                peer_timeout,
            ),
            auction_route(
                neighbor_readiness.replies(),
                EpochTopic::Readiness,
                |p| p.id == "edge",
                peer_timeout,
            ),
        ])),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        let _ = edge
            .subscribe()
            .wait_for(|peers| peers.iter().any(|p| p.id == "neighbor"))
            .await
            .unwrap();
        let _ = neighbor_service
            .subscribe()
            .wait_for(|peers| peers.iter().any(|p| p.id == "edge"))
            .await
            .unwrap();
    })
    .await
    .expect("auction peers joined each other");
    let started = Instant::now();
    let prepared = capture(&selected);
    assert_eq!(prepared.profile_revision, 2);
    assert_eq!(prepared.configuration_revision, 1);
    assert_eq!(prepared.oracle_revision, Some(1));
    assert_eq!(prepared.identities[0].generation, target);
    assert_eq!(prepared.identities[0].forecast_rate, 0.4);
    let image = prepared.identities[0].image_digest.clone();
    let mut neighbor_input = capture(&selected);
    // The local application supplied the real forecast above. The other
    // participant simulates a detached input from the peer's application.
    neighbor_input.forecast_node = "neighbor".into();
    let mut configured = ConfiguredEpoch::begin(
        prepared,
        &selected,
        0,
        "edge-run".into(),
        Arc::new(BTreeMap::from([("neighbor".into(), "neighbor-run".into())])),
        started,
        Duration::from_secs(5),
    )
    .unwrap();
    let mut neighbor = ConfiguredEpoch::begin(
        neighbor_input,
        &selected,
        0,
        "neighbor-run".into(),
        Arc::new(BTreeMap::from([("edge".into(), "edge-run".into())])),
        started,
        Duration::from_secs(5),
    )
    .unwrap();
    let (to_edge, mut edge_inbox) = configured.inbound_channel();
    let (to_neighbor, mut neighbor_inbox) = neighbor.inbound_channel();
    edge_ingress.publish(Some(to_edge));
    neighbor_ingress.publish(Some(to_neighbor));
    let edge_client = edge.application_client();
    let neighbor_client = neighbor_service.application_client();
    let captured = std::sync::Mutex::new(Vec::new());
    let send_to_edge = |peer: String, bytes: Arc<[u8]>| {
        let captured = &captured;
        let client = &neighbor_client;
        async move {
            assert_eq!(peer, "edge");
            let drop_reply = {
                let mut captured = captured.lock().unwrap();
                captured.push(Arc::clone(&bytes));
                captured.len() == 2
            };
            let receipt = client
                .request(&peer, TOPIC, bytes.to_vec(), peer_timeout)
                .await
                .ok()?;
            (!drop_reply).then_some(receipt)
        }
    };
    let send_to_neighbor = |peer: String, bytes: Arc<[u8]>| {
        let client = &edge_client;
        async move {
            assert_eq!(peer, "neighbor");
            client
                .request(&peer, TOPIC, bytes.to_vec(), peer_timeout)
                .await
                .ok()
        }
    };
    let reject = |incoming: InboundPeer| {
        let _ = incoming.reply.send(Receipt::Rejected);
    };
    let (edge_outcome, neighbor_outcome) = tokio::join!(
        configured.drive(&mut edge_inbox, &send_to_neighbor, || true, reject),
        neighbor.drive(&mut neighbor_inbox, &send_to_edge, || true, reject),
    );
    assert_eq!(edge_outcome, Progress::Completed);
    assert_eq!(neighbor_outcome, Progress::Completed);
    edge_ingress.publish(None);
    neighbor_ingress.publish(None);
    let captured = captured.into_inner().unwrap();
    assert_eq!(captured.len(), 10);
    assert!(Arc::ptr_eq(&captured[1], &captured[2]));
    let last_request = captured.last().unwrap();
    let (mut neighbor_coordinator, _, _) = neighbor.into_activation();
    let mut neighbor_ready = neighbor_coordinator.take_readiness(None).unwrap();
    assert!(neighbor_ready.install_local(&BTreeMap::new()));
    let neighbor_packet: Arc<[u8]> = neighbor_ready
        .request("edge", crate::offload_auction_codec::Phase::Ready)
        .unwrap()
        .unwrap()
        .into();
    let (coordinator, forecasts, configuration) = configured.into_activation();
    assert_eq!(coordinator.auction().envelope("", "").revision, 1);
    let allocation = coordinator.auction().final_allocations().next().unwrap();
    assert_eq!(allocation.identity.version, image);
    assert_eq!(
        u64::try_from(allocation.identity.generation).unwrap(),
        target.id
    );
    assert_eq!(allocation.local_units, 4.0);
    let peer_timeout = Duration::from_nanos(
        u64::try_from(selected.settings.negotiation.peer_timeout.as_nanos()).unwrap(),
    );
    let mut lifecycle = LogicalEpochs::new(
        "session".into(),
        Duration::from_secs(30),
        Duration::from_nanos(
            u64::try_from(selected.settings.preparation_budget.as_nanos()).unwrap(),
        ),
        peer_timeout,
    );
    lifecycle
        .stage(&state, coordinator, forecasts, false, Some(configuration))
        .await
        .unwrap();
    assert_eq!(
        lifecycle.replay_auction_receipt("neighbor", last_request, true),
        Receipt::Accepted
    );
    let mut changed = last_request.to_vec();
    changed.push(b' ');
    assert_eq!(
        lifecycle.replay_auction_receipt("neighbor", &changed, true),
        Receipt::Rejected
    );
    assert_eq!(
        lifecycle.replay_auction_receipt("neighbor", last_request, false),
        Receipt::Rejected
    );
    let routes = lifecycle.route_view();
    let select = || {
        routes.select(
            "f",
            i64::try_from(target.id).unwrap(),
            Origin::Original,
            0.0,
            |_, _| false,
            None,
        )
    };
    let (to_readiness, mut readiness_inbox) = tokio::sync::mpsc::channel(1);
    let (to_neighbor_ready, mut neighbor_ready_inbox) = tokio::sync::mpsc::channel(1);
    let send_started = std::cell::Cell::new(false);
    let stalled_send = |_, _| {
        send_started.set(true);
        std::future::pending()
    };
    {
        let activation = lifecycle.activate(
            &state,
            "session",
            0,
            &mut readiness_inbox,
            &stalled_send,
            || true,
        );
        tokio::pin!(activation);
        tokio::select! {
            result = &mut activation => panic!("activation ended while confirmation was stalled: {}", result.is_ok()),
            () = async {
                while !send_started.get() {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    }
    assert!(lifecycle.router().is_some());
    assert_eq!(select(), Ok(Some(InvocationRoute::Local(0))));
    edge_readiness.publish(Some(to_readiness));
    neighbor_readiness.publish(Some(to_neighbor_ready));
    let send_ready = |peer: String, packet: Arc<[u8]>| {
        let client = &edge_client;
        async move {
            client
                .request(&peer, READY_TOPIC, packet.to_vec(), peer_timeout)
                .await
                .ok()
        }
    };
    let (report, held_receipt) = tokio::join!(
        lifecycle.activate(
            &state,
            "session",
            0,
            &mut readiness_inbox,
            &send_ready,
            || true
        ),
        async {
            let announce = neighbor_client.request(
                "edge",
                READY_TOPIC,
                neighbor_packet.to_vec(),
                peer_timeout,
            );
            let deliver_without_reply = async {
                let ready = tokio::time::timeout(peer_timeout, neighbor_ready_inbox.recv())
                    .await
                    .expect("edge READY reached the peer")
                    .unwrap();
                let now = i64::try_from(started.elapsed().as_nanos()).unwrap_or(i64::MAX);
                let current = |name: &str, generation: i64| {
                    name == "f" && u64::try_from(generation) == Ok(target.id)
                };
                assert_eq!(
                    neighbor_ready.receive(&ready.sender, &ready.bytes, now, true, current),
                    Receipt::Accepted
                );
                ready.reply
            };
            let (receipt, held) = tokio::join!(announce, deliver_without_reply);
            assert_eq!(receipt.unwrap(), [1]);
            held
        },
    );
    drop(held_receipt);
    let report = report.unwrap();
    edge_readiness.publish(None);
    neighbor_readiness.publish(None);
    edge.close().await.unwrap();
    neighbor_service.close().await.unwrap();
    assert_eq!(report.status, ActivationStatus::Degraded);
    assert_eq!(report.desired_replicas, report.ready_replicas);
    assert_eq!(report.ready_replicas["f"], 1);
    let endpoint =
        Arc::new(crate::p2p_api::Endpoint::new("edge", "edge-run", "http://edge").unwrap());
    state.attach_offload_ingress(crate::offload_invocation::OffloadIngress::new(
        Arc::clone(state.offload_inputs()),
        lifecycle.route_view(),
        move || Some(Arc::clone(&endpoint)),
    ));
    let crate::offload_invocation::IngressRoute::Local(fence) = state
        .offload_ingress()
        .unwrap()
        .select(
            "f",
            target.id,
            serde_json::from_str(r#"{"a":1,"b":2}"#).unwrap(),
            &axum::http::HeaderMap::new(),
        )
        .unwrap()
        .unwrap()
    else {
        panic!("expected a local route")
    };
    runtime.push(
        "POST",
        "/invoke",
        Reply::Json(200, json!({"output": {"served": true}})),
    );
    let invoke = |payload: &'static str| {
        app.clone().oneshot(
            Request::post("/v1/functions/f:invoke")
                .header("Content-Type", "application/json")
                .body(Body::from(payload))
                .unwrap(),
        )
    };
    let response = invoke(r#"{"input":{"b":2,"a":1}}"#).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = invoke(r#"{"input":{"a":1,"b":3}}"#).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/invoke")
            .count(),
        1
    );

    assert_eq!(
        lifecycle.replay_auction_receipt("neighbor", last_request, true),
        Receipt::Accepted
    );
    assert_eq!(
        lifecycle.router().unwrap().route(
            "f",
            i64::try_from(target.id).unwrap(),
            -1,
            Origin::Original,
            0.0,
            |_, _| false
        ),
        Ok(Route::Local),
    );
    let replay_readiness = |lifecycle: &mut LogicalEpochs| {
        let (reply, result) = tokio::sync::oneshot::channel();
        lifecycle.receive_readiness(
            &state,
            "session",
            0,
            InboundPeer {
                topic: crate::offload_round_inbox::EpochTopic::Readiness,
                sender: "neighbor".into(),
                bytes: Arc::clone(&neighbor_packet),
                reply,
            },
            true,
        );
        result
    };
    tokio::time::pause();
    tokio::time::advance(started + Duration::from_secs(1) - Instant::now()).await;
    assert_eq!(
        replay_readiness(&mut lifecycle).await.unwrap(),
        Receipt::Accepted
    );
    assert_eq!(
        lifecycle.replay_auction_receipt("neighbor", last_request, true),
        Receipt::Accepted
    );
    tokio::time::advance(started + Duration::from_secs(5) - Instant::now()).await;
    assert_eq!(
        lifecycle.replay_auction_receipt("neighbor", last_request, true),
        Receipt::Rejected
    );
    assert!(lifecycle.router().is_some());
    tokio::time::advance(started + Duration::from_secs(7) - Instant::now()).await;
    assert_eq!(
        replay_readiness(&mut lifecycle).await.unwrap(),
        Receipt::Rejected
    );
    assert!(lifecycle.router().is_some());
    let unexpected_send = |_, _| -> std::future::Ready<Option<Vec<u8>>> {
        panic!("activation replay sent a peer packet")
    };
    let replay = lifecycle
        .activate(
            &state,
            "session",
            0,
            &mut readiness_inbox,
            &unexpected_send,
            || false,
        )
        .await
        .unwrap();
    assert_eq!(replay.status, report.status);
    assert_eq!(replay.ready_replicas, report.ready_replicas);
    assert!(Arc::ptr_eq(&report.plan, &replay.plan));
    assert_eq!(fake.requests().len(), 14);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(select(), Ok(None));
    assert!(!fence.admit(&target, || panic!("expired route sent an invocation")));
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn offload_v1_degraded_plan_uses_ready_capacity_and_rejects_a_replacement_generation() {
    use crate::offload_actuation::ActivationStatus;
    use crate::offload_auction_state::SellerPrices;
    use crate::offload_bids::BidOptions;
    use crate::offload_configured_epoch::LegacyWindow;
    use crate::offload_coordinator::{EpochCoordinator, Progress};
    use crate::offload_epoch_lifecycle::{
        InvocationRoute, LogicalEpochService, LogicalEpochs, PeerContact,
    };
    use crate::offload_round_inbox::RoundEpoch;
    use crate::offload_router::{Origin, RouteError};
    use crate::offload_solver::{LocalReplicaSolver, SolveLimits};
    use crate::{AppState, Config};
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use jiff::Timestamp;
    use std::{collections::BTreeMap, sync::Arc, time::Duration};
    use tokio::{
        sync::{mpsc, watch},
        time::{Instant, advance, pause, resume},
    };
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        create_response("id-b"),
        ResponseSpec::empty(204),
        create_response("id-c"),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("id-new"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for process in ["process-a", "process-b", "process-c", "process-a"] {
        installed_runtime(&runtime, process);
    }
    for _ in 0..2 {
        runtime.push("GET", "/health", Reply::Status(503));
    }
    let mut config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    config.forecasting.node_id = "edge".into();
    let mut function = spec("echo", true);
    function.concurrency = Some(3);
    let resolved =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let provider = Arc::new(manager(&fake, &runtime).await);
    let state = AppState::new_with_container_provider(config, provider)
        .await
        .unwrap();
    state.register_function(resolved.clone()).await.unwrap();
    let original = generation_of(&state, "echo");

    let origin = Instant::now();
    let period = Duration::from_secs(60);
    let labels_end = period.as_nanos() as i128;
    let window = LegacyWindow {
        origin,
        starts_at: origin + Duration::from_secs(5),
        ends_at: origin + Duration::from_secs(5) + period,
    };
    let mut auction = EpochCoordinator::open_timed(
        echo_auction(original.id, 3, 1, labels_end),
        RoundEpoch {
            epoch: 1,
            starts_at: 0,
            ends_at: labels_end,
            quantum: 1.0,
            session: None,
            max_rounds: 1,
            deadline: i64::MAX,
        },
        1,
        BidOptions::new(0.01, 0.0, 0.0, false).unwrap(),
        SellerPrices::new(0.0, 0.0).unwrap(),
        None,
    )
    .unwrap();
    let solver = LocalReplicaSolver::new(|| 0);
    let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
    for _ in 0..4 {
        assert_eq!(auction.advance(true, &solver, &limits), Progress::Advanced);
    }
    assert_eq!(auction.advance(true, &solver, &limits), Progress::Completed);

    let before = Timestamp::from_nanosecond(-1).unwrap();
    let (observed, utc) = watch::channel(Some(before));
    let clock: Arc<dyn Fn() -> Option<Timestamp> + Send + Sync> = Arc::new(move || *utc.borrow());
    let mut lifecycle = LogicalEpochs::unclaimed(
        Duration::ZERO,
        Duration::from_secs(2),
        Duration::from_secs(1),
    );
    lifecycle
        .stage_v1(
            &state,
            auction,
            BTreeMap::from([("echo".into(), 3.0)]),
            false,
            None,
            window,
            before,
        )
        .await
        .unwrap();
    let (_sender, mut inbound) = mpsc::channel(1);
    let ready = lifecycle
        .confirm_v1(
            &state,
            1,
            &mut inbound,
            &|_, _| async { panic!("no peer traffic") },
            || true,
        )
        .await
        .unwrap();
    assert_eq!(ready.status, ActivationStatus::Degraded);
    assert_eq!(ready.desired_replicas["echo"], 3);
    assert_eq!(ready.ready_replicas["echo"], 1);
    assert_eq!(
        fake.requests()
            .iter()
            .filter(|request| request.method == "POST" && request.path.ends_with("/start"))
            .count(),
        3
    );
    let function = &ready.plan.functions["echo"];
    assert_eq!((function.local_rate, function.cloud_rate), (1.0, 2.0));

    let local = ("edge", "edge-run");
    let routes = lifecycle.route_view();
    assert!(routes.active_router(local).is_none());
    pause();
    advance(window.starts_at.saturating_duration_since(Instant::now())).await;
    observed.send_replace(Some(Timestamp::UNIX_EPOCH));
    assert!(lifecycle.activate_v1(&clock));
    resume();
    let select = |generation, draw| {
        routes.select(
            "echo",
            generation,
            Origin::Original,
            draw,
            |_, _| false,
            Some((1, local)),
        )
    };
    let generation = i64::try_from(original.id).unwrap();
    assert_eq!(select(generation, 0.0), Ok(Some(InvocationRoute::Local(1))));
    assert_eq!(select(generation, 0.9), Ok(Some(InvocationRoute::Cloud(1))));

    let (_wire, inbound) = mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        lifecycle,
        state.clone(),
        inbound,
        |_, _, _| async { panic!("the status read must not contact a peer") },
        || true,
        one_shot_recipe_clock(),
        None,
    );
    let admin = service.administrative_routes(
        PeerContact {
            incarnation: local.1.into(),
            invocation_uri: None,
        },
        Arc::default,
    );
    let status = || async {
        let response = admin
            .clone()
            .oneshot(
                Request::get("/v1/admin/offload/one-shot/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
            .unwrap()
    };
    let before = status().await;
    assert_eq!(before["catalogGenerations"]["echo"], original.id);
    assert_eq!(
        before["activePlan"]["functions"]["echo"]["generation"],
        generation
    );

    state.remove_function("echo").await.unwrap().unwrap();
    installed_runtime(&runtime, "process-new");
    state.register_function(resolved).await.unwrap();
    let replacement = generation_of(&state, "echo");
    assert_ne!(replacement, original);
    assert_eq!(
        select(i64::try_from(replacement.id).unwrap(), 0.0),
        Err(RouteError::FunctionGeneration)
    );
    let after = status().await;
    assert_eq!(after["catalogGenerations"]["echo"], replacement.id);
    assert_eq!(after["activePlan"], json!({}));
    let before_drain = fake.requests().len();
    service.shutdown().await.unwrap();
    assert_eq!(fake.requests().len(), before_drain);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_v1_handoff_keeps_the_reserved_window_and_protocol() {
    use crate::offload_auction_state::SellerPrices;
    use crate::offload_bids::BidOptions;
    use crate::offload_configured_epoch::LegacyWindow;
    use crate::offload_coordinator::{EpochCoordinator, Progress};
    use crate::offload_epoch_lifecycle::{InvocationRoute, LogicalEpochs};
    use crate::offload_round_inbox::RoundEpoch;
    use crate::offload_router::Origin;
    use crate::offload_solver::{LocalReplicaSolver, SolveLimits};
    use crate::{AppState, Config};
    use std::{collections::BTreeMap, sync::Arc, time::Duration};
    use tokio::time::Instant;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    installed_runtime(&runtime, "process-a");
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let function = crate::resolve::resolve(
        spec("echo", true),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let provider = Arc::new(manager(&fake, &runtime).await);
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let period = Duration::from_secs(60);
    let until = i128::try_from(period.as_nanos()).unwrap();
    let starts_at = jiff::Timestamp::UNIX_EPOCH;
    let before = jiff::Timestamp::from_nanosecond(-1).unwrap();
    let ends_at = jiff::Timestamp::from_nanosecond(until).unwrap();
    let origin = Instant::now();
    let window = LegacyWindow {
        origin,
        starts_at: origin + Duration::from_secs(10),
        ends_at: origin + Duration::from_secs(10) + period,
    };
    let prepare_auction = |epoch| {
        let mut coordinator = EpochCoordinator::open_timed(
            echo_auction(target.id, 1, epoch, until),
            RoundEpoch {
                epoch,
                starts_at: 0,
                ends_at: until,
                quantum: 1.0,
                session: None,
                max_rounds: 1,
                deadline: i64::MAX,
            },
            1,
            BidOptions::new(0.01, 0.0, 0.0, false).unwrap(),
            SellerPrices::new(0.0, 0.0).unwrap(),
            None,
        )
        .unwrap();
        let solver = LocalReplicaSolver::new(|| 0);
        let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
        for _ in 0..4 {
            assert_eq!(
                coordinator.advance(true, &solver, &limits),
                Progress::Advanced
            );
        }
        assert_eq!(
            coordinator.advance(true, &solver, &limits),
            Progress::Completed
        );
        coordinator
    };
    let mut lifecycle = LogicalEpochs::unclaimed(
        Duration::ZERO,
        Duration::from_secs(5),
        Duration::from_secs(1),
    );
    let forecasts = BTreeMap::from([("echo".to_owned(), 1.0)]);
    lifecycle
        .stage_v1(
            &state,
            prepare_auction(1),
            forecasts.clone(),
            false,
            None,
            window,
            before,
        )
        .await
        .unwrap();
    let (clock_owner, clock_state) = tokio::sync::watch::channel(Some(before));
    let clock: Arc<dyn Fn() -> Option<jiff::Timestamp> + Send + Sync> =
        Arc::new(move || *clock_state.borrow());
    let routes = lifecycle.route_view();
    let local = ("edge", "edge-run");
    let generation = target.id as i64;
    let select = || {
        routes.select(
            "echo",
            generation,
            Origin::Original,
            0.0,
            |_, _| false,
            Some((1, local)),
        )
    };
    assert!(!lifecycle.activate_v1(&clock));
    let (_keep_open, mut readiness_inbox) = tokio::sync::mpsc::channel(1);
    let no_peer = |_, _| -> std::future::Ready<Option<Vec<u8>>> {
        panic!("a solo V1 auction has no readiness destinations")
    };
    assert!(
        lifecycle
            .confirm_v1(&state, 1, &mut readiness_inbox, &no_peer, || false)
            .await
            .is_err()
    );
    assert!(lifecycle.legacy_publication_window().is_none());
    let outcome = lifecycle
        .confirm_v1(&state, 1, &mut readiness_inbox, &no_peer, || true)
        .await
        .unwrap();
    assert_eq!(outcome.status.as_str(), "PREPARED");
    assert_eq!(outcome.ready_replicas["echo"], 1);
    assert_eq!(
        lifecycle.legacy_publication_window(),
        Some((window.starts_at, window.ends_at))
    );
    assert!(lifecycle.router().is_none());
    assert!(
        lifecycle
            .stage_v1(
                &state,
                prepare_auction(2),
                forecasts.clone(),
                false,
                None,
                window,
                before,
            )
            .await
            .is_err(),
        "unfinished window must retain the prepared successor"
    );

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(!lifecycle.activate_v1(&clock));
    clock_owner.send_replace(None);
    assert!(!lifecycle.activate_v1(&clock));
    clock_owner.send_replace(Some(ends_at));
    assert!(!lifecycle.activate_v1(&clock));
    clock_owner.send_replace(Some(starts_at));
    assert!(lifecycle.activate_v1(&clock));
    assert!(lifecycle.router().is_some());
    assert!(!lifecycle.activate_v1(&clock));
    assert_eq!(select(), Ok(Some(InvocationRoute::Local(1))));
    assert_eq!(
        routes.with_active("echo", generation, 1, 1, local, || ()),
        Some(())
    );
    assert!(routes.active_router(local).is_some());
    clock_owner.send_replace(None);
    assert_eq!(select(), Ok(None));
    assert_eq!(
        routes.with_active("echo", generation, 1, 1, local, || ()),
        None
    );
    assert_eq!(routes.with_no_plan(Some(local), || ()), Some(()));
    assert!(routes.active_router(local).is_none());
    clock_owner.send_replace(Some(ends_at));
    assert_eq!(select(), Ok(None));
    assert_eq!(
        routes.with_active("echo", generation, 1, 1, local, || ()),
        None
    );
    assert!(
        lifecycle
            .stage_v1(
                &state,
                prepare_auction(2),
                forecasts.clone(),
                false,
                None,
                window,
                before,
            )
            .await
            .is_err(),
        "active window must reject an overlapping successor"
    );
    tokio::time::resume();
    lifecycle.drain(&state).await.unwrap();
    assert!(
        lifecycle
            .stage(
                &state,
                negotiate_echo(target.id, 1, 2, "v2-session", Instant::now(), period),
                forecasts,
                false,
                None,
            )
            .await
            .is_err(),
        "drain must preserve the V1 protocol fence"
    );
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_transfers_memory_only_after_the_previous_function_drains() {
    use crate::offload_epoch_lifecycle::LogicalEpochs;
    use crate::{AppState, Config};
    use std::{collections::BTreeMap, sync::Arc, time::Duration};
    use tokio::time::Instant;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("previous"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("bootstrap"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"cannot remove the old replica"}"#),
        ResponseSpec::empty(204),
        create_response("successor"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for replica in [
        "previous-runtime",
        "bootstrap-runtime",
        "previous-runtime",
        "successor-runtime",
        "successor-runtime",
    ] {
        installed_runtime(&runtime, replica);
    }
    let provider = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let state = AppState::new_with_container_provider(config.clone(), provider)
        .await
        .unwrap();
    // The growing function sorts before the shrinking one.
    for name in ["z-shrink", "a-grow"] {
        let function = crate::resolve::resolve(
            spec(name, true),
            config.function_defaults,
            config.max_lifetime,
        )
        .unwrap();
        state.register_function(function).await.unwrap();
    }
    // Docker registration provisions one replica. Establish the initial
    // one-slot allocation before measuring either offload epoch.
    state.scale_function("a-grow", 0).await.unwrap();
    assert_eq!(fake.requests().len(), 8);
    let grow = generation_of(&state, "a-grow");
    let shrink = generation_of(&state, "z-shrink");
    let mut epochs = LogicalEpochs::new(
        "session".into(),
        Duration::from_secs(30),
        Duration::from_secs(10),
        Duration::from_secs(1),
    );
    for (epoch, new_load, old_load) in [(1, 0, 1), (2, 1, 0)] {
        let auction = local_auction(
            &[
                ("a-grow", grow.id, new_load),
                ("z-shrink", shrink.id, old_load),
            ],
            1,
            epoch,
            60_000_000_000,
        );
        let forecasts = BTreeMap::from([
            ("a-grow".into(), f64::from(new_load)),
            ("z-shrink".into(), f64::from(old_load)),
        ]);
        let negotiation = negotiate_local(auction, "session", Instant::now());
        epochs
            .stage(&state, negotiation, forecasts, false, None)
            .await
            .unwrap();

        if epoch == 2 {
            assert_eq!(epochs.router().unwrap().plan().local.epoch, 1);
            assert_eq!(fake.requests().len(), 8);
            assert!(epochs.activate_local(&state, "session", 2).await.is_err());
            let requests = fake.requests();
            assert_eq!(requests.len(), 9, "a failed deletion must prevent growth");
            assert_eq!(requests[8].method, "DELETE");
            assert!(requests[8].path.contains("/containers/previous"));
            assert!(epochs.router().is_none());
            assert_eq!(state.one_shot_desired_replicas(&grow).unwrap(), 0);
        }
        epochs
            .activate_local(&state, "session", epoch)
            .await
            .unwrap();
        epochs.finish(&state, "session", epoch).unwrap();
        let plan = epochs.router().unwrap().plan();
        assert_eq!(
            plan.functions["a-grow"].ready_replicas, new_load,
            "epoch {epoch}"
        );
        assert_eq!(
            plan.functions["z-shrink"].ready_replicas, old_load,
            "epoch {epoch}"
        );
    }

    let requests = fake.requests();
    let transfer = &requests[8..];
    assert_eq!(transfer.len(), 4);
    assert_eq!(transfer[1].method, "DELETE");
    assert!(transfer[1].path.contains("/containers/previous"));
    assert!(transfer[2].path.contains("/containers/create"));
    assert!(transfer[3].path.contains("/containers/successor/start"));
    assert_eq!(
        epochs.router().unwrap().plan().functions["a-grow"].cloud_rate,
        0.0
    );
    epochs.retire_previous(&state).await.unwrap();
    epochs.drain(&state).await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_cannot_transfer_slots_until_dispatched_work_releases() {
    for busy_replicas in [1, 2] {
        verify_transfer_after_physical_drain(busy_replicas).await;
    }
}

#[cfg(offload_one_shot)]
async fn verify_transfer_after_physical_drain(busy_replicas: usize) {
    use crate::offload_epoch_lifecycle::LogicalEpochs;
    use crate::{AppState, Config};
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
        time::Duration,
    };
    use tokio::time::Instant;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("f1"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("bootstrap"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204), // take the growing function to zero
        create_response("f2"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204), // remove f2
        ResponseSpec::empty(204), // remove f1
        create_response("g1"),
        ResponseSpec::empty(204),
        create_response("g2"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204), // drain g2
        ResponseSpec::empty(204), // drain g1
    ])
    .await;
    let runtime = Fixture::start().await;
    for replica in [
        "runtime-f1",
        "runtime-bootstrap",
        "runtime-f2",
        "runtime-f1",
        "runtime-f2",
        "runtime-g1",
        "runtime-g2",
        "runtime-g1",
        "runtime-g2",
    ] {
        installed_runtime(&runtime, replica);
    }
    let provider = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let state = AppState::new_with_container_provider(config.clone(), Arc::clone(&provider))
        .await
        .unwrap();
    for name in ["z-shrink", "a-grow"] {
        let function = crate::resolve::resolve(
            spec(name, true),
            config.function_defaults,
            config.max_lifetime,
        )
        .unwrap();
        state.register_function(function).await.unwrap();
    }
    state.scale_function("a-grow", 0).await.unwrap();
    let old = generation_of(&state, "z-shrink");
    let new = generation_of(&state, "a-grow");
    let mut epochs = LogicalEpochs::new(
        "session".into(),
        Duration::from_secs(30),
        Duration::from_secs(2),
        Duration::from_secs(1),
    );
    let candidate = |epoch, old_load, new_load| {
        let auction = local_auction(
            &[("a-grow", new.id, new_load), ("z-shrink", old.id, old_load)],
            2,
            epoch,
            60_000_000_000,
        );
        (
            negotiate_local(auction, "session", Instant::now()),
            BTreeMap::from([
                ("a-grow".into(), f64::from(new_load)),
                ("z-shrink".into(), f64::from(old_load)),
            ]),
        )
    };
    let (auction, forecasts) = candidate(1, 2, 0);
    epochs
        .stage(&state, auction, forecasts, false, None)
        .await
        .unwrap();
    epochs.activate_local(&state, "session", 1).await.unwrap();
    epochs.finish(&state, "session", 1).unwrap();
    let plan = epochs.router().unwrap().plan();
    assert_eq!(plan.functions["z-shrink"].ready_replicas, 2);
    assert_eq!(plan.functions["a-grow"].ready_replicas, 0);

    let execution_id = |replica| format!("held-across-epoch-{replica}");
    let receipt_path = |replica| format!("/runtime/executions/{}", execution_id(replica));
    let set_receipt = |replica, state| {
        runtime.set_method_reply(
            "GET",
            &receipt_path(replica),
            Reply::Json(
                200,
                json!({
                    "state": state, "incarnation": format!("runtime-f{replica}"),
                    "executionId": execution_id(replica), "dispatchAttempt": 1,
                    "handlerStarted": true, "occupancySeconds": 0.1
                }),
            ),
        );
    };
    let mut busy = Vec::new();
    for replica in 1..=busy_replicas {
        let mut lease = provider
            .acquire("z-shrink", &execution_id(replica), 1)
            .unwrap();
        assert!(lease.endpoint_url().contains(&format!("-r{replica}:")));
        set_receipt(replica, "ACTIVE");
        assert!(lease.mark_dispatched());
        busy.push(lease);
    }
    let (auction, forecasts) = candidate(2, 0, 2);
    epochs
        .stage(&state, auction, forecasts, false, None)
        .await
        .unwrap();
    let before_transfer = fake.requests().len();
    assert!(epochs.activate_local(&state, "session", 2).await.is_err());
    assert!(epochs.router().is_none());
    assert_eq!(state.one_shot_desired_replicas(&new).unwrap(), 0);
    let blocked = fake.requests();
    let during_block = &blocked[before_transfer..];
    if busy_replicas == 1 {
        let [idle_replica] = during_block else {
            panic!("only the idle replica may be removed while f1 is occupied");
        };
        assert_eq!(idle_replica.method, "DELETE");
        assert!(idle_replica.path.contains("/containers/f2?"));
    } else {
        assert!(during_block.is_empty(), "both replicas still hold capacity");
    }
    assert!(!state.invocation().capacity().can_dispatch(&old));
    assert!(!state.invocation().capacity().can_dispatch(&new));
    assert!(provider.acquire("z-shrink", "during-drain", 1).is_none());
    assert!(provider.acquire("a-grow", "before-transfer", 1).is_none());
    assert!(
        runtime
            .requests()
            .iter()
            .any(|request| request.path() == receipt_path(busy_replicas))
    );

    for replica in 1..=busy_replicas {
        set_receipt(replica, "RELEASED");
    }
    drop(busy);
    let (auction, forecasts) = candidate(3, 0, 2);
    epochs
        .stage(&state, auction, forecasts, false, None)
        .await
        .unwrap();
    epochs.activate_local(&state, "session", 3).await.unwrap();
    epochs.finish(&state, "session", 3).unwrap();
    let plan = epochs.router().unwrap().plan();
    assert_eq!(plan.local.epoch, 3);
    assert_eq!(plan.functions["z-shrink"].ready_replicas, 0);
    assert_eq!(plan.functions["a-grow"].ready_replicas, 2);

    let requests = fake.requests();
    let released = &requests[blocked.len()..];
    for (request, replica) in released.iter().zip((1..=busy_replicas).rev()) {
        assert_eq!(request.method, "DELETE");
        assert!(request.path.contains(&format!("/containers/f{replica}?")));
    }
    assert!(released[busy_replicas].path.contains("/containers/create?"));
    assert!(
        released[busy_replicas + 1]
            .path
            .ends_with("/containers/g1/start")
    );
    const REPLICA_LIMIT_BYTES: u64 = 512 * 1024 * 1024;
    for request in &requests {
        if request.path.starts_with("/v1.44/containers/create?") {
            let create: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(create["HostConfig"]["Memory"], REPLICA_LIMIT_BYTES);
        }
    }
    let mut live = BTreeSet::new();
    let mut peak = 0;
    for (index, request) in requests.iter().enumerate() {
        if index == before_transfer {
            assert_eq!(live, BTreeSet::from(["f1", "f2"]));
        }
        if index == blocked.len() {
            let reserved = if busy_replicas == 1 {
                BTreeSet::from(["f1"])
            } else {
                BTreeSet::from(["f1", "f2"])
            };
            assert_eq!(live, reserved, "busy slots still hold their memory");
        }
        let Some(path) = request.path.strip_prefix("/v1.44/containers/") else {
            continue;
        };
        if let Some(id) = path
            .strip_suffix("/start")
            .filter(|_| request.method == "POST")
        {
            assert!(live.insert(id), "{id} started twice");
            peak = peak.max(live.len());
        } else if let Some(id) = path
            .strip_suffix("?force=1")
            .filter(|_| request.method == "DELETE")
        {
            assert!(live.remove(id), "{id} removed before starting");
        }
    }
    assert_eq!(peak, 2);
    assert_eq!(live, BTreeSet::from(["g1", "g2"]));
    epochs.retire_previous(&state).await.unwrap();
    epochs.drain(&state).await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_driver_keeps_routes_until_successor_activation() {
    use crate::catalog_coordinator::TestPause;
    use crate::offload_actuation::ActivationStatus;
    use crate::offload_epoch_lifecycle::{InvocationRoute, LogicalEpochs};
    use crate::offload_round_inbox::Receipt;
    use crate::offload_router::{Origin, Route, RouteError};
    use crate::{AppState, Config};
    use std::{collections::BTreeMap, sync::Arc, time::Duration};
    use tokio::time::Instant;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        create_response("id-b"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for replica in [
        "process-a",
        "process-a",
        "process-b",
        "process-a",
        "process-b",
        "process-a",
        "process-b",
    ] {
        installed_runtime(&runtime, replica);
    }
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let mut function = spec("echo", true);
    function.concurrency = Some(2);
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let provider = Arc::new(manager(&fake, &runtime).await);
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let generation = i64::try_from(target.id).unwrap();
    let capacity = state.invocation().capacity();
    let mut epochs = LogicalEpochs::new(
        "session".into(),
        Duration::from_secs(30),
        Duration::from_secs(10),
        Duration::from_secs(1),
    );
    let routes = epochs.route_view();
    let select = |generation, origin| {
        routes.select(
            "echo",
            generation,
            origin,
            0.4,
            |node, incarnation| (node, incarnation) == ("neighbor", "live"),
            None,
        )
    };
    let from_peer = |epoch| Origin::Neighbor {
        node: "neighbor",
        incarnation: "live",
        epoch,
        assignment: "original-grant",
    };
    assert_eq!(select(generation, Origin::Original), Ok(None));
    let period = Duration::from_secs(60);
    let forecasts = BTreeMap::from([("echo".to_owned(), 4.0)]);
    let assert_route = |epochs: &LogicalEpochs, expected: Route<'static>| {
        assert_eq!(
            epochs.router().unwrap().route(
                "echo",
                generation,
                -1,
                Origin::Original,
                0.4,
                |_, _| false
            ),
            Ok(expected)
        );
    };
    assert!(
        epochs
            .stage(
                &state,
                negotiate_echo(target.id, 1, 1, "other", Instant::now(), period),
                forecasts.clone(),
                false,
                None,
            )
            .await
            .is_err()
    );
    epochs
        .stage(
            &state,
            negotiate_echo(target.id, 1, 1, "session", Instant::now(), period),
            forecasts.clone(),
            false,
            None,
        )
        .await
        .unwrap();
    assert!(epochs.router().is_none());
    assert_eq!(
        epochs.replay_auction_receipt("unknown", b"", true),
        Receipt::Rejected
    );
    epochs.activate_local(&state, "session", 1).await.unwrap();
    assert!(epochs.readiness("other", 1).is_none());
    assert!(epochs.readiness("session", 1).is_some());
    assert!(
        epochs
            .stage(
                &state,
                negotiate_echo(target.id, 2, 2, "session", Instant::now(), period),
                forecasts.clone(),
                false,
                None,
            )
            .await
            .is_err()
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10)).await;
    let (_, mut inbox) = tokio::sync::mpsc::channel(1);
    let send = |_, _| std::future::ready(None);
    let report = epochs
        .activate(&state, "session", 1, &mut inbox, &send, || true)
        .await
        .unwrap();
    assert_eq!(report.status, ActivationStatus::Prepared);
    assert_eq!(report.desired_replicas["echo"], 1);
    assert_eq!(report.ready_replicas["echo"], 1);
    tokio::time::resume();
    assert!(epochs.readiness("session", 1).is_some());
    assert_route(&epochs, Route::Cloud);
    let occupied = capacity.try_acquire_direct("echo", 2).unwrap();

    let second_start = Instant::now();
    let second_auction = negotiate_echo(target.id, 2, 2, "session", second_start, period);
    let second_expiry = second_auction.logical_timing().unwrap().expiry;
    epochs
        .stage(&state, second_auction, forecasts, false, None)
        .await
        .unwrap();
    assert_route(&epochs, Route::Cloud);
    assert_eq!(
        select(generation, Origin::Original),
        Ok(Some(InvocationRoute::Cloud(1)))
    );
    assert_eq!(fake.requests().len(), 4);
    assert!(epochs.activate_local(&state, "other", 2).await.is_err());
    assert!(epochs.activate_local(&state, "session", 1).await.is_err());
    assert_route(&epochs, Route::Cloud);

    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    {
        let activate = epochs.activate_local(&state, "session", 2);
        tokio::pin!(activate);
        tokio::select! {
            outcome = &mut activate => panic!("activation ended before catalog save: {outcome:?}"),
            () = async {
                while !pause.has_entered() {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    }
    let route_withdrawn = epochs.router().is_none();
    let dispatch_paused = !capacity.can_dispatch(&target);
    let transition = select(generation, Origin::Original);
    let delayed_neighbor = select(generation, from_peer(1));
    let early_neighbor = select(generation, from_peer(2));
    let future_neighbor = select(generation, from_peer(3));
    let retired_neighbor = select(
        generation,
        Origin::Neighbor {
            node: "neighbor",
            incarnation: "retired",
            epoch: 1,
            assignment: "original-grant",
        },
    );
    let stale_generation = select(generation + 1, Origin::Original);
    pause.release();
    assert!(route_withdrawn);
    assert!(dispatch_paused);
    assert_eq!(transition, Ok(Some(InvocationRoute::Local(2))));
    assert_eq!(delayed_neighbor, Ok(Some(InvocationRoute::Local(2))));
    assert_eq!(early_neighbor, Err(RouteError::NoActivePlan));
    assert_eq!(future_neighbor, Err(RouteError::NoActivePlan));
    assert_eq!(retired_neighbor, Err(RouteError::InactiveNeighbor));
    assert_eq!(stale_generation, Err(RouteError::FunctionGeneration));
    assert!(
        epochs
            .stage(
                &state,
                negotiate_echo(target.id, 2, 3, "session", Instant::now(), period),
                BTreeMap::from([("echo".to_owned(), 4.0)]),
                false,
                None,
            )
            .await
            .is_err()
    );
    assert!(epochs.retire_previous(&state).await.is_err());

    epochs.activate_local(&state, "session", 2).await.unwrap();
    epochs.finish(&state, "session", 2).unwrap();
    assert!(epochs.readiness("session", 1).is_none());
    assert_route(&epochs, Route::Local);
    assert_eq!(
        select(generation, Origin::Original),
        Ok(Some(InvocationRoute::Local(2)))
    );
    epochs.retire_previous(&state).await.unwrap();
    assert_eq!(fake.requests().len(), 6);
    assert_eq!(capacity.generation_state(&target).unwrap().in_flight, 1);
    tokio::time::pause();
    let route_cutoff = second_expiry + period / 2;
    let tick = Duration::from_nanos(1);
    tokio::time::advance(second_expiry - Instant::now()).await;
    assert_eq!(
        select(generation, Origin::Original),
        Ok(Some(InvocationRoute::Local(2)))
    );
    tokio::time::advance(route_cutoff - Instant::now() - tick).await;
    assert_eq!(
        select(generation, Origin::Original),
        Ok(Some(InvocationRoute::Local(2)))
    );
    tokio::time::advance(tick).await;
    assert_eq!(select(generation, Origin::Original), Ok(None));
    tokio::time::resume();
    assert!(epochs.drain(&state).await.is_err());
    assert!(epochs.router().is_none());
    assert_eq!(select(generation, Origin::Original), Ok(None));
    drop(occupied);
    epochs.drain(&state).await.unwrap();
    assert_eq!(fake.requests().len(), 8);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_service_completes_after_the_last_activation_waiter_disconnects() {
    exercise_one_shot_owner_shutdown(false).await;
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_server_joins_owner_when_the_final_drain_fails() {
    exercise_one_shot_owner_shutdown(true).await;
}

#[cfg(offload_one_shot)]
async fn exercise_one_shot_owner_shutdown(_terminal: bool) {
    use crate::catalog_coordinator::TestPause;
    use crate::offload_actuation::ActivationStatus;
    use crate::offload_epoch_lifecycle::{InvocationRoute, LogicalEpochService, LogicalEpochs};
    use crate::offload_router::Origin;
    use crate::{AppState, Config};
    use std::{collections::BTreeMap, sync::Arc, time::Duration};
    use tokio::time::Instant;
    #[cfg(all(feature = "forecasting", offload_one_shot))]
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        create_response("id-b"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for replica in ["process-a", "process-b", "process-a", "process-b"] {
        installed_runtime(&runtime, replica);
    }
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let mut function = spec("echo", true);
    function.concurrency = Some(2);
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let provider = Arc::new(manager(&fake, &runtime).await);
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    let duration = Duration::from_secs(5);
    let lifecycle = LogicalEpochs::new("session".into(), duration, duration, duration);
    let (_, inbox) = tokio::sync::mpsc::channel(1);
    let mut service = LogicalEpochService::start(
        lifecycle,
        state.clone(),
        inbox,
        |_, _, _| std::future::ready(None),
        || true,
        #[cfg(all(feature = "forecasting", offload_one_shot))]
        one_shot_recipe_clock(),
        #[cfg(all(feature = "forecasting", offload_one_shot))]
        None,
    );
    let routes = service.route_view();
    let generation = i64::try_from(target.id).unwrap();
    let select = || {
        routes.select(
            "echo",
            generation,
            Origin::Original,
            0.0,
            |_, _| false,
            None,
        )
    };
    assert_eq!(select(), Ok(None));
    let forecasts = BTreeMap::from([("echo".to_owned(), 4.0)]);
    let negotiate = |epoch| {
        negotiate_echo(
            target.id,
            2,
            epoch,
            "session",
            Instant::now(),
            Duration::from_secs(60),
        )
    };
    service
        .stage(negotiate(1), forecasts.clone(), false, None)
        .await
        .unwrap();
    assert!(
        matches!(service.activate("wrong-session", 1).await, Err(failure) if failure.is_conflict())
    );
    #[cfg(all(feature = "forecasting", offload_one_shot))]
    let admin = service.administrative_routes(
        crate::offload_epoch_lifecycle::PeerContact {
            incarnation: "edge-run".into(),
            invocation_uri: None,
        },
        Arc::default,
    );
    #[cfg(all(feature = "forecasting", offload_one_shot))]
    let activate_http = |session, epoch| {
        admin.clone().oneshot(
            axum::http::Request::post(format!(
                "/v1/admin/offload/one-shot/sessions/{session}/epochs/{epoch}/activate"
            ))
            .body(axum::body::Body::empty())
            .unwrap(),
        )
    };
    #[cfg(all(feature = "forecasting", offload_one_shot))]
    assert_eq!(
        activate_http("wrong-session", 1).await.unwrap().status(),
        axum::http::StatusCode::CONFLICT
    );

    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    {
        #[cfg(not(all(feature = "forecasting", offload_profiles)))]
        let activate = service.activate("session", 1);
        #[cfg(all(feature = "forecasting", offload_one_shot))]
        let activate = activate_http("session", 1);
        tokio::pin!(activate);
        tokio::select! {
            result = &mut activate => panic!("activation ended before catalog save: {}", result.is_ok()),
            () = async {
                while !pause.has_entered() {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    }
    let was_paused = !capacity.can_dispatch(&target);
    let transition = select();
    #[cfg(all(feature = "forecasting", offload_one_shot))]
    {
        let response = tokio::time::timeout(
            duration,
            admin.clone().oneshot(
                axum::http::Request::get("/v1/admin/offload/one-shot/status")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let status: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["activePlan"], json!({}));
        assert_eq!(status["localEndpoint"], json!({}));
        let release = tokio::time::timeout(
            duration,
            admin.clone().oneshot(
                axum::http::Request::post("/v1/admin/offload/one-shot/drain-and-release")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(release.status(), axum::http::StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(release.into_body(), 32).await.unwrap(),
            "false"
        );
        let report = tokio::time::timeout(
            duration,
            admin.clone().oneshot(
                axum::http::Request::put("/v1/admin/offload/one-shot/clock-health")
                    .header("Content-Type", "application/json")
                    .body(axum::body::Body::from(
                        json!({
                            "offset": "PT0S",
                            "measuredAt": jiff::Timestamp::now().to_string(),
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(report.status(), axum::http::StatusCode::OK);
    }
    pause.release();
    assert!(was_paused);
    assert_eq!(transition, Ok(Some(InvocationRoute::Local(1))));
    // The catalog and the activation owner finish while no API caller is waiting.
    tokio::time::timeout(duration, async {
        while !capacity.can_dispatch(&target) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (a, b) = tokio::join!(
        service.activate("session", 1),
        service.activate("session", 1)
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a.status, ActivationStatus::Prepared);
    assert_eq!(a.ready_replicas["echo"], 2);
    assert!(Arc::ptr_eq(&a, &b));
    #[cfg(all(feature = "forecasting", offload_one_shot))]
    {
        let (first, replay) =
            tokio::join!(activate_http("session", 1), activate_http("session", 1));
        let decode = |response: axum::response::Response| async move {
            assert_eq!(response.status(), axum::http::StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()
        };
        let first = decode(first.unwrap()).await;
        assert_eq!(first, decode(replay.unwrap()).await);
        assert_eq!(first["status"], "PREPARED");
        assert_eq!(first["readyReplicas"]["echo"], 2);
        assert_eq!(first["plan"]["epoch"], 1);
        assert_eq!(first["plan"]["functions"]["echo"]["memoryMiB"], 1);
        assert!(
            first["preparedAt"]
                .as_str()
                .unwrap()
                .parse::<jiff::Timestamp>()
                .is_ok()
        );
    }
    assert_eq!(select(), Ok(Some(InvocationRoute::Local(1))));
    assert_eq!(fake.requests().len(), 6);

    let short_epoch = negotiate_echo(
        target.id,
        2,
        2,
        "session",
        Instant::now(),
        Duration::from_secs(1),
    );
    service
        .stage(short_epoch, forecasts, false, None)
        .await
        .unwrap();
    assert!(service.activate("session", 1).await.is_err());
    #[cfg(all(feature = "forecasting", offload_one_shot))]
    assert_eq!(
        activate_http("session", 1).await.unwrap().status(),
        axum::http::StatusCode::CONFLICT
    );
    #[cfg(all(feature = "forecasting", offload_one_shot))]
    {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(7)).await;
        tokio::time::resume();
        let failed = activate_http("session", 2).await.unwrap();
        assert_eq!(failed.status(), axum::http::StatusCode::OK);
        let failed = axum::body::to_bytes(failed.into_body(), 8192)
            .await
            .unwrap();
        let replay = activate_http("session", 2).await.unwrap();
        assert_eq!(replay.status(), axum::http::StatusCode::OK);
        assert_eq!(
            failed,
            axum::body::to_bytes(replay.into_body(), 8192)
                .await
                .unwrap()
        );
        let failed: serde_json::Value = serde_json::from_slice(&failed).unwrap();
        assert_eq!(failed["status"], "FAILED");
        assert!(failed["plan"].is_null());
        assert_eq!(fake.requests().len(), 6);
    }
    let occupied = capacity.try_acquire_direct("echo", 2).unwrap();
    #[cfg(offload_one_shot)]
    if _terminal {
        state.begin_shutdown_with_catalog(false);
        state.join_invocation_owners().await.unwrap();
        assert!(service.shutdown_final().await.is_err());
        assert_eq!(select(), Ok(None));
        assert!(service.shutdown().await.is_ok());
        assert_eq!(fake.requests().len(), 6);
        drop(occupied);
        state.close_catalog();
        state.join_catalog_mutations().await.unwrap();
        state.join_shutdown().await.unwrap();
        runtime.shutdown().await;
        return;
    }
    assert!(service.shutdown().await.is_err());
    assert_eq!(select(), Ok(None));
    assert!(service.activate("session", 2).await.is_err());
    drop(occupied);
    state.begin_shutdown_with_catalog(false);
    state.join_invocation_owners().await.unwrap();
    #[cfg(offload_one_shot)]
    service.shutdown_final().await.unwrap();
    #[cfg(not(offload_one_shot))]
    service.shutdown().await.unwrap();
    assert_eq!(fake.requests().len(), 8);
    state.close_catalog();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_successor_retires_expired_candidate_after_cancelled_prepare() {
    use crate::catalog_coordinator::TestPause;
    use crate::offload_actuation::ActuationError;
    use crate::offload_epoch_lifecycle::LogicalEpochs;
    use crate::{AppState, Config};
    use std::{collections::BTreeMap, sync::Arc, time::Duration};
    use tokio::time::Instant;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204), // release the expired candidate's inherited replica
        create_response("id-b"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204), // final drain
    ])
    .await;
    let runtime = Fixture::start().await;
    for replica in ["process-a", "process-a", "process-b", "process-b"] {
        installed_runtime(&runtime, replica);
    }
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let mut function = spec("echo", true);
    function.concurrency = Some(2);
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let provider = Arc::new(manager(&fake, &runtime).await);
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    let budget = Duration::from_secs(2);
    let mut epochs = LogicalEpochs::new("session".into(), Duration::from_secs(30), budget, budget);
    let forecasts = BTreeMap::from([("echo".to_owned(), 4.0)]);
    let negotiate = |epoch, replicas| {
        negotiate_echo(
            target.id,
            replicas,
            epoch,
            "session",
            Instant::now(),
            Duration::from_secs(60),
        )
    };
    epochs
        .stage(&state, negotiate(1, 1), forecasts.clone(), false, None)
        .await
        .unwrap();
    epochs.activate_local(&state, "session", 1).await.unwrap();
    epochs.finish(&state, "session", 1).unwrap();
    let occupied = capacity.try_acquire_direct("echo", 2).unwrap();

    epochs
        .stage(&state, negotiate(2, 2), forecasts.clone(), false, None)
        .await
        .unwrap();
    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    {
        let activate = epochs.activate_local(&state, "session", 2);
        tokio::pin!(activate);
        tokio::select! {
            outcome = &mut activate => panic!("activation ended before catalog save: {outcome:?}"),
            () = async {
                while !pause.has_entered() {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    }
    let route_withdrawn = epochs.router().is_none();
    let dispatch_paused = !capacity.can_dispatch(&target);
    tokio::time::pause();
    tokio::time::advance(budget).await;
    tokio::time::resume();
    pause.release();
    assert!(route_withdrawn);
    assert!(dispatch_paused);

    assert!(matches!(
        epochs
            .stage(&state, negotiate(3, 1), forecasts.clone(), false, None)
            .await,
        Err(ActuationError::Mutation(_))
    ));
    assert!(epochs.activate_local(&state, "session", 3).await.is_err());
    assert!(!capacity.can_dispatch(&target));
    assert_eq!(
        fake.requests().len(),
        4,
        "release waits for the in-flight invocation"
    );

    drop(occupied);
    let release_pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&release_pause));
    {
        let stage = epochs.stage(&state, negotiate(3, 1), forecasts.clone(), false, None);
        tokio::pin!(stage);
        tokio::select! {
            outcome = &mut stage => panic!("staging ended before release save: {outcome:?}"),
            () = async {
                while !release_pause.has_entered() {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    }
    let blocked = epochs.activate_local(&state, "session", 3).await.is_err();
    release_pause.release();
    assert!(blocked);
    epochs
        .stage(&state, negotiate(3, 1), forecasts, false, None)
        .await
        .unwrap();
    assert_eq!(fake.requests().len(), 5);
    assert_eq!(fake.requests()[4].method, "DELETE");
    assert!(epochs.activate_local(&state, "session", 2).await.is_err());
    epochs.activate_local(&state, "session", 3).await.unwrap();
    epochs.finish(&state, "session", 3).unwrap();
    assert!(epochs.router().is_some());
    assert!(capacity.can_dispatch(&target));
    assert_eq!(fake.requests().len(), 7);
    epochs.drain(&state).await.unwrap();
    assert_eq!(fake.requests().len(), 8);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_recovers_an_expired_published_epoch_after_drain() {
    use crate::catalog_coordinator::TestPause;
    use crate::{AppState, Config};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"cannot remove the old replica"}"#),
        ResponseSpec::empty(204),
        create_response("id-b"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for replica in ["process-a", "process-a", "process-b", "process-b"] {
        installed_runtime(&runtime, replica);
    }
    let provider = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let function = crate::resolve::resolve(
        spec("echo", true),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    let expiry = lease_deadline();
    let first = state
        .prepare_one_shot_replicas(target.clone(), 1, 1, expiry)
        .await
        .unwrap();
    state
        .publish_one_shot_replicas(first.clone())
        .await
        .unwrap();
    // Recover directly from epoch 1 into epoch 3, with no stage for epoch 2.
    let successor_epoch = 3;
    let in_flight = capacity.try_acquire_direct("echo", 1).unwrap();
    tokio::time::pause();
    tokio::time::advance(expiry - tokio::time::Instant::now()).await;
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), successor_epoch, 1, lease_deadline())
            .await
            .is_err()
    );
    assert_eq!(
        fake.requests().len(),
        4,
        "running dispatch prevents removal"
    );
    assert!(!capacity.can_dispatch(&target));
    drop(in_flight);
    capacity.set_effective_concurrency("echo", 2);
    assert!(!capacity.can_dispatch(&target));
    assert!(capacity.try_acquire_direct("echo", 2).is_none());
    assert!(
        provider
            .acquire("echo", "expired-governor-update", 1)
            .is_none()
    );

    let notifications = Arc::new(AtomicUsize::new(0));
    capacity.add_capacity_listener({
        let notifications = Arc::clone(&notifications);
        move |_| {
            notifications.fetch_add(1, Ordering::Relaxed);
        }
    });
    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    let budget = std::time::Duration::from_secs(1);
    let expires_during_save = {
        let (state, target) = (state.clone(), target.clone());
        let deadline = tokio::time::Instant::now() + budget;
        tokio::spawn(async move {
            state
                .prepare_one_shot_replicas(target, successor_epoch, 1, deadline)
                .await
        })
    };
    while !pause.has_entered() {
        assert!(!expires_during_save.is_finished());
        tokio::task::yield_now().await;
    }
    tokio::time::advance(budget).await;
    pause.release();
    assert!(expires_during_save.await.unwrap().is_err());
    assert_eq!(fake.requests().len(), 4, "expired recovery skipped Docker");

    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), successor_epoch, 1, lease_deadline())
            .await
            .is_err()
    );
    assert_eq!(fake.requests().len(), 5);
    assert!(!capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "failed-drain", 1).is_none());
    assert!(state.scale_function("echo", 1).await.is_err());

    let recovered = state
        .prepare_one_shot_replicas(target.clone(), successor_epoch, 1, lease_deadline())
        .await
        .unwrap();
    let requests = fake.requests();
    assert_eq!(requests.len(), 8);
    assert!(requests[4..6].iter().all(|request| {
        request.method == "DELETE" && request.path.contains("/containers/id-a")
    }));
    assert!(requests[6].path.contains("/containers/create?"));
    assert!(requests[7].path.ends_with("/containers/id-b/start"));
    assert_eq!(recovered.status.ready_replicas, 1);
    assert!(state.publish_one_shot_replicas(first).await.is_err());
    state
        .release_one_shot_replicas(target.clone(), 1)
        .await
        .unwrap();
    assert!(!capacity.can_dispatch(&target));
    assert_eq!(notifications.load(Ordering::Relaxed), 0);
    state.publish_one_shot_replicas(recovered).await.unwrap();
    assert!(capacity.can_dispatch(&target));
    assert_eq!(notifications.load(Ordering::Relaxed), 1);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_provider_is_repaused_when_capacity_rejects_publication() {
    use crate::catalog_coordinator::OneShotWindow;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};
    use tokio::time::Instant;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    installed_runtime(&runtime, "process-a");
    let provider = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let function = crate::resolve::resolve(
        spec("echo", true),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    let prepare_until = Instant::now() + Duration::from_secs(30);
    let route_until = prepare_until + Duration::from_secs(30);
    let prepared = state
        .prepare_one_shot_replicas(
            target.clone(),
            1,
            1,
            OneShotWindow {
                prepare_until,
                route_until,
                hold_until: route_until,
            },
        )
        .await
        .unwrap();
    assert_eq!(prepared.status.ready_replicas, 1);
    assert!(!capacity.can_dispatch(&target));
    drop(provider.acquire("echo", "before-publication", 1).unwrap());

    let before = fake.requests().len();
    capacity.retire_generation(&target);
    assert!(state.publish_one_shot_replicas(prepared).await.is_err());
    assert!(capacity.try_acquire(&target, || {}).is_none());
    assert!(
        provider
            .acquire("echo", "rejected-publication", 1)
            .is_none()
    );
    assert_eq!(fake.requests().len(), before);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_expiry_during_catalog_save_keeps_admission_closed() {
    use crate::catalog_coordinator::{OneShotWindow, TestPause};
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};
    use tokio::time::Instant;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    let provider = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        catalog_path: fake.socket().with_extension("json"),
        ..Config::default()
    };
    let function = crate::resolve::resolve(
        spec("echo", true),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 1, 0, Instant::now())
            .await
            .is_err()
    );
    assert_eq!(fake.requests().len(), 4);
    assert!(capacity.can_dispatch(&target));

    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    tokio::time::pause();
    let deadline = Instant::now() + Duration::from_secs(1);
    let resize = {
        let (state, target) = (state.clone(), target.clone());
        tokio::spawn(async move {
            state
                .prepare_one_shot_replicas(target, 1, 0, deadline)
                .await
        })
    };
    while !pause.has_entered() {
        assert!(!resize.is_finished(), "resize finished before catalog save");
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(1)).await;
    pause.release();
    assert!(resize.await.unwrap().is_err());
    assert_eq!(fake.requests().len(), 4, "expired resize skipped Docker");
    assert!(!capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "expired", 1).is_none());
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 2, 0, lease_deadline())
            .await
            .is_err()
    );
    state
        .release_one_shot_replicas(target.clone(), 1)
        .await
        .unwrap();
    assert!(capacity.can_dispatch(&target));
    let deadline = Instant::now() + Duration::from_secs(1);
    let route_until = deadline + Duration::from_secs(30);
    let later = state
        .prepare_one_shot_replicas(
            target.clone(),
            2,
            0,
            OneShotWindow {
                prepare_until: deadline,
                route_until,
                hold_until: route_until,
            },
        )
        .await
        .unwrap();
    assert_eq!(later.status.ready_replicas, 0);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(state.publish_one_shot_replicas(later).await.is_err());
    assert!(!capacity.can_dispatch(&target));
    state.release_one_shot_replicas(target, 2).await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(offload_one_shot)]
fn lease_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_secs(60)
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_status_feeds_the_plan_with_fresh_installed_capacity() {
    use crate::{AppState, Config};
    use std::sync::Arc;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("process-a", 0)),
    );
    let lifecycle = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolved = crate::resolve::resolve(
        spec("echo", true),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&lifecycle))
        .await
        .unwrap();
    state.register_function(resolved).await.unwrap();
    let generation = generation_of(&state, "echo");

    // A runtime in use still contributes its installed capacity.
    let mut lease = lifecycle.acquire("echo", "first", 1).unwrap();
    assert!(lease.mark_dispatched());
    for (health, status, expected, rates) in [
        (200, one_shot_status("process-a", 1), 1, (1.0, 0.0)),
        (503, Value::Null, 0, (0.0, 1.0)),
        (200, one_shot_status("replacement", 0), 0, (0.0, 1.0)),
        (200, one_shot_status("process-a", 1), 1, (1.0, 0.0)),
    ] {
        runtime.push("GET", "/health", Reply::Status(health));
        if health == 200 {
            runtime.push("GET", "/runtime/status", Reply::Json(200, status));
        }
        let status = state.observe_docker_replicas(&generation).await.unwrap();
        assert_eq!(
            (status.desired_replicas, status.ready_replicas),
            (1, expected)
        );
        assert_eq!(
            routes_from_observation(
                generation.id,
                status.desired_replicas,
                status.ready_replicas
            ),
            rates
        );
        if status.ready_replicas == 1 {
            assert_eq!(routes_from_observation(generation.id, 3, 1), (1.0, 2.0));
        }
    }
    drop(lease);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_discards_a_probe_after_re_registration() {
    use crate::execution_runtime_api::FunctionGeneration;
    use crate::kubernetes_http_fixture::Gate;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("id-b"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("process-a", 0)),
    );
    let provider = Arc::new(manager(&fake, &runtime).await);
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let resolve = || {
        crate::resolve::resolve(
            spec("echo", true),
            config.function_defaults,
            config.max_lifetime,
        )
        .unwrap()
    };
    let registered = resolve();
    let replacement = resolve();
    let state = AppState::new_with_container_provider(config, provider)
        .await
        .unwrap();
    state.register_function(registered).await.unwrap();
    let first = generation_of(&state, "echo");

    let gate = Arc::new(Gate::new(2));
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, one_shot_status("process-a", 0))),
        },
    );
    let old = {
        let (state, first) = (state.clone(), first.clone());
        tokio::spawn(async move { state.observe_docker_replicas(&first).await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/runtime/status")
            .count()
            < 2
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    state.remove_function("echo").await.unwrap();
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("process-b", 0)),
    );
    state.register_function(replacement).await.unwrap();
    let current = generation_of(&state, "echo");
    assert_ne!(current, first);
    gate.arrive_and_wait().await;
    assert!(old.await.unwrap().is_err());
    let before = runtime.requests().len();
    assert!(
        state
            .observe_docker_replicas(&FunctionGeneration {
                function: "echo".into(),
                id: first.id
            })
            .await
            .is_err()
    );
    assert_eq!(runtime.requests().len(), before);
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("process-b", 0)),
    );
    assert_eq!(
        state
            .observe_docker_replicas(&current)
            .await
            .unwrap()
            .ready_replicas,
        1
    );
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_only_provisioned_one_shot_functions_issue_admission_tokens() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("ordinary-id"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("one-shot-id"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..2 {
        runtime.push("GET", "/health", Reply::Status(200));
    }
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("one-shot-process", 0)),
    );
    let lifecycle = manager(&fake, &runtime).await;
    lifecycle
        .provision(&spec("ordinary", false), 1)
        .await
        .unwrap();
    lifecycle
        .provision(&spec("one-shot", true), 1)
        .await
        .unwrap();

    assert!(lifecycle.pause_one_shot_admission("missing").is_none());
    assert!(lifecycle.pause_one_shot_admission("ordinary").is_none());
    assert!(lifecycle.pause_one_shot_admission("one-shot").is_some());
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_pause_preserves_leases_and_rejects_stale_resume() {
    use crate::container_module::docker_provider::ResumeAdmission::{RequireIdle, RetainOccupied};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        pull_response(),
        create_response("id-b"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for incarnation in ["process-a", "process-b"] {
        runtime.push("GET", "/health", Reply::Status(200));
        runtime.push(
            "GET",
            "/runtime/status",
            Reply::Json(200, one_shot_status(incarnation, 0)),
        );
    }
    let lifecycle = manager(&fake, &runtime).await;
    for name in ["echo-a", "echo-b"] {
        lifecycle.provision(&spec(name, true), 1).await.unwrap();
    }

    let reserved = lifecycle.acquire("echo-a", "reserved", 1).unwrap();
    let first = lifecycle.pause_one_shot_admission("echo-a").unwrap();
    let other = lifecycle.pause_one_shot_admission("echo-b").unwrap();
    assert!(lifecycle.acquire("echo-a", "new", 1).is_none());
    assert_eq!(
        lifecycle
            .replica_status("echo-a", 1)
            .await
            .unwrap()
            .ready_replicas,
        0
    );
    assert!(!lifecycle.resume_one_shot_admission("echo-a", &other, RetainOccupied));
    assert!(!lifecycle.resume_one_shot_admission("echo-a", &first, RequireIdle));
    assert!(lifecycle.resume_one_shot_admission("echo-a", &first, RetainOccupied));
    assert!(lifecycle.acquire("echo-a", "new", 1).is_none());
    drop(reserved);

    let mut dispatched = lifecycle.acquire("echo-a", "sent", 1).unwrap();
    assert!(dispatched.mark_dispatched());
    drop(dispatched);
    let superseded = lifecycle.pause_one_shot_admission("echo-a").unwrap();
    let latest = lifecycle.pause_one_shot_admission("echo-a").unwrap();
    assert!(!lifecycle.resume_one_shot_admission("echo-a", &first, RetainOccupied));
    assert!(!lifecycle.resume_one_shot_admission("echo-a", &superseded, RetainOccupied));
    assert!(!lifecycle.resume_one_shot_admission("echo-a", &latest, RequireIdle));
    assert!(lifecycle.resume_one_shot_admission("echo-a", &latest, RetainOccupied));
    assert!(!lifecycle.resume_one_shot_admission("echo-a", &latest, RetainOccupied));
    assert!(lifecycle.acquire("echo-a", "new", 1).is_none());
    assert!(lifecycle.resume_one_shot_admission("echo-b", &other, RequireIdle));
    assert!(lifecycle.acquire("echo-b", "new", 1).is_some());
    runtime.push(
        "GET",
        "/runtime/executions/sent",
        Reply::Json(
            200,
            json!({
                "state": "RELEASED", "incarnation": "process-a", "executionId": "sent",
                "dispatchAttempt": "1", "handlerStarted": true, "occupancySeconds": 0.1
            }),
        ),
    );
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while lifecycle.acquire("echo-a", "after-release", 1).is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the original physical receipt releases the retained slot");
    lifecycle.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_pause_rejects_an_old_membership_capability() {
    use crate::container_module::docker_provider::ResumeAdmission::{RequireIdle, RetainOccupied};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        create_response("id-b"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for incarnation in ["process-a", "process-b"] {
        runtime.push("GET", "/health", Reply::Status(200));
        runtime.push(
            "GET",
            "/runtime/status",
            Reply::Json(200, one_shot_status(incarnation, 0)),
        );
    }
    let lifecycle = manager(&fake, &runtime).await;
    let function = spec("echo", true);
    lifecycle.provision(&function, 1).await.unwrap();
    let old = lifecycle.pause_one_shot_admission("echo").unwrap();
    lifecycle.set_replicas(&function, 2).await.unwrap();
    assert!(!lifecycle.resume_one_shot_admission("echo", &old, RetainOccupied));
    assert!(lifecycle.acquire("echo", "new", 1).is_none());
    let current = lifecycle.pause_one_shot_admission("echo").unwrap();
    assert!(lifecycle.resume_one_shot_admission("echo", &current, RequireIdle));
    assert!(lifecycle.acquire("echo", "new", 1).is_some());
    lifecycle.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_pause_invalidates_in_flight_ready_observation() {
    use crate::container_module::docker_provider::ResumeAdmission::RequireIdle;
    use crate::kubernetes_http_fixture::Gate;
    use std::{sync::Arc, time::Duration};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("process-a", 0)),
    );
    let lifecycle = Arc::new(manager(&fake, &runtime).await);
    lifecycle.provision(&spec("echo", true), 1).await.unwrap();
    let gate = Arc::new(Gate::new(2));
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, one_shot_status("process-a", 0))),
        },
    );
    let in_flight = {
        let lifecycle = Arc::clone(&lifecycle);
        tokio::spawn(async move { lifecycle.replica_status("echo", 1).await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/runtime/status")
            .count()
            < 2
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let pause = lifecycle.pause_one_shot_admission("echo").unwrap();
    assert!(lifecycle.resume_one_shot_admission("echo", &pause, RequireIdle));
    gate.arrive_and_wait().await;
    assert!(in_flight.await.unwrap().is_none());
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("process-a", 0)),
    );
    assert_eq!(
        lifecycle
            .replica_status("echo", 1)
            .await
            .unwrap()
            .ready_replicas,
        1
    );
    lifecycle.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

fn installed_runtime(runtime: &Fixture, incarnation: &str) {
    runtime.push("GET", "/health", Reply::Status(200));
    runtime.push(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status(incarnation, 0)),
    );
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_epoch_owns_resize_through_cancellation_and_publication() {
    use crate::catalog_coordinator::TestPause;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        create_response("id-b"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        pull_response(),
        create_response("id-c"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    // Provision a, then b; observe both after the cancelled operation, its
    // retry, and a later epoch. The last response is for the replacement.
    for id in ["a", "b", "a", "b", "a", "b", "a", "b", "c"] {
        installed_runtime(&runtime, &format!("process-{id}"));
    }
    let provider = Arc::new(manager(&fake, &runtime).await);
    let path = fake.socket().with_extension("json");
    let config = Config {
        catalog_path: path.clone(),
        ..Config::default()
    };
    let resolve = || {
        let mut function = spec("echo", true);
        function.concurrency = Some(2);
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap()
    };
    let (function, replacement) = (resolve(), resolve());
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let initial = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    assert!(capacity.can_dispatch(&initial));

    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    let submitting = {
        let (state, target) = (state.clone(), initial.clone());
        tokio::spawn(async move {
            state
                .prepare_one_shot_replicas(target, 7, 2, lease_deadline())
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Both admission layers close before the durable write is allowed to run.
    assert!(!capacity.can_dispatch(&initial));
    assert!(provider.acquire("echo", "blocked", 1).is_none());
    submitting.abort();
    assert!(submitting.await.unwrap_err().is_cancelled());
    pause.release();

    let earlier = state
        .prepare_one_shot_replicas(initial.clone(), 7, 2, lease_deadline())
        .await
        .unwrap();
    assert_eq!(earlier.status.desired_replicas, 2);
    assert_eq!(earlier.status.ready_replicas, 2);
    assert!(!capacity.can_dispatch(&initial));
    let stored: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(
        stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        2
    );
    assert_eq!(
        fake.requests().len(),
        6,
        "retry does not create another replica"
    );
    assert!(state.scale_function("echo", 1).await.is_err());

    let latest = state
        .prepare_one_shot_replicas(initial.clone(), 8, 2, lease_deadline())
        .await
        .unwrap();
    assert!(state.publish_one_shot_replicas(earlier).await.is_err());
    assert!(
        state
            .prepare_one_shot_replicas(initial.clone(), 7, 1, lease_deadline())
            .await
            .is_err()
    );
    assert!(!capacity.can_dispatch(&initial));
    state
        .publish_one_shot_replicas(latest.clone())
        .await
        .unwrap();
    assert!(capacity.can_dispatch(&initial));
    capacity.set_effective_concurrency("echo", 1);
    state
        .publish_one_shot_replicas(latest.clone())
        .await
        .unwrap();
    assert_eq!(capacity.effective_concurrency("echo"), 1);
    assert!(
        state
            .prepare_one_shot_replicas(initial.clone(), 8, 2, lease_deadline())
            .await
            .is_err()
    );

    let zero = state
        .prepare_one_shot_replicas(initial.clone(), 9, 0, lease_deadline())
        .await
        .unwrap();
    assert_eq!(zero.status.ready_replicas, 0);
    state.publish_one_shot_replicas(zero).await.unwrap();
    assert!(!capacity.can_dispatch(&initial));

    state.remove_function("echo").await.unwrap();
    state.register_function(replacement).await.unwrap();
    let current = generation_of(&state, "echo");
    assert_ne!(current, initial);
    assert!(state.publish_one_shot_replicas(latest).await.is_err());
    assert!(
        state
            .prepare_one_shot_replicas(initial, 10, 0, lease_deadline())
            .await
            .is_err()
    );
    assert!(capacity.can_dispatch(&current));
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

struct OriginalSdkWorker {
    workload: tokio::process::Child,
    lifecycle: DockerLifecycle,
    engine: FakeDocker,
    probe: ReadinessProbe,
    http: std::sync::Arc<crate::http_pool::HttpPool>,
    client: reqwest::Client,
    url: String,
    incarnation: String,
}

impl OriginalSdkWorker {
    async fn start(handler_timeout_ms: u64) -> Self {
        use crate::http_pool::{HttpPool, PoolConfig};
        use std::{
            net::{Ipv4Addr, TcpListener},
            process::Stdio,
            time::Duration,
        };
        use tokio::{
            process::Command,
            time::{sleep, timeout},
        };
        let binary = std::env::var_os("NANOFAAS_ONE_SHOT_WORKLOAD_BINARY")
            .expect("set the original SDK workload binary path");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let mut workload = Command::new(binary)
            .env("PORT", addr.port().to_string())
            .env("NANOFAAS_MAX_CONCURRENT_HANDLERS", "1")
            .env("NANOFAAS_MAX_INPUT_BYTES", "128")
            .env("NANOFAAS_HANDLER_TIMEOUT", handler_timeout_ms.to_string())
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("start original SDK workload");

        let url = format!("http://{addr}");
        let probe = ReadinessProbe::new().unwrap();
        let incarnation = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(incarnation) = probe.idle_incarnation(&url).await {
                    break incarnation;
                }
                assert!(
                    workload.try_wait().unwrap().is_none(),
                    "SDK workload exited during startup"
                );
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("original SDK reports a ready physical slot");
        let prefix = container_prefix("echo", None);
        let fake = FakeDocker::start(vec![
            version_response(),
            ResponseSpec::json(200, json!([{
                "Id": "sdk-existing", "Names": [format!("/{prefix}-r1")], "State": "running",
                "Ports": [{"IP": "127.0.0.1", "PrivatePort": 8080, "PublicPort": addr.port(), "Type": "tcp"}]
            }]).to_string()),
            ResponseSpec::inspected_timeout(1000),
        ]).await;
        let lifecycle = DockerLifecycle::new(
            DockerEngineClient::connect(fake.socket()).await.unwrap(),
            DockerPlacement::Host {
                ip: Ipv4Addr::LOCALHOST.into(),
                ports: Default::default(),
            },
            None,
            probe.clone(),
            None,
            true,
        )
        .unwrap();
        lifecycle
            .reconcile(&spec("echo", true), 1, &prefix)
            .await
            .unwrap();

        let http = HttpPool::new(PoolConfig {
            max_connections: 1,
            pending_max: 1,
            acquire_timeout: Duration::from_secs(1),
            connect_timeout: Duration::from_secs(1),
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        Self {
            workload,
            lifecycle,
            engine: fake,
            probe,
            http,
            client,
            url,
            incarnation,
        }
    }

    async fn invoke(
        &self,
        id: &str,
        body: Value,
    ) -> (
        crate::container_one_shot::OneShotLease,
        u16,
        bool,
        hyper::body::Bytes,
    ) {
        use crate::http_pool::PoolError;
        use http_body_util::BodyExt;
        use hyper::{Request, body::Bytes};
        use std::time::Duration;
        use tokio::time::timeout;

        let crate::container_module::docker_lifecycle::DockerLease::OneShot(mut lease) = self
            .lifecycle
            .acquire("echo", id, 1)
            .expect("the same slot is available")
        else {
            panic!("the SDK workload requires a physical one-shot lease");
        };
        assert_eq!(lease.endpoint_url(), format!("{}/invoke", self.url));
        let mut transport = self.http.acquire(&lease.endpoint_url()).await.unwrap();
        let request = Request::post(transport.path_and_query())
            .header("host", transport.host_header())
            .header("content-type", "application/json")
            .header("x-execution-id", id)
            .header("x-dispatch-attempt", "1")
            .body(Bytes::from(body.to_string()))
            .unwrap();
        let (status, executed, body) = timeout(
            Duration::from_secs(2),
            transport.exchange_if(
                request,
                || {
                    lease
                        .mark_dispatched()
                        .then_some(())
                        .ok_or(PoolError::AdmissionRefused)
                },
                |response| async move {
                    let status = response.status().as_u16();
                    let executed = response
                        .headers()
                        .contains_key("x-nanofaas-handler-executed");
                    let body = response
                        .into_body()
                        .collect()
                        .await
                        .map_err(|error| PoolError::Transport(error.to_string()))?
                        .to_bytes();
                    Ok((status, executed, body))
                },
            ),
        )
        .await
        .unwrap()
        .unwrap();
        (lease, status, executed, body)
    }

    async fn receipt(&self, id: &str) -> Value {
        let receipt = self
            .client
            .get(format!("{}/runtime/executions/{id}", self.url))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let receipt: Value = serde_json::from_slice(&receipt).unwrap();
        assert_eq!(receipt["executionId"], id);
        assert_eq!(receipt["dispatchAttempt"], "1");
        assert_eq!(receipt["incarnation"], self.incarnation);
        receipt
    }

    async fn finish(mut self) {
        let requests = self.engine.requests();
        assert_eq!(requests.len(), 3);
        assert!(requests.iter().all(|request| request.method == "GET"));
        self.lifecycle.begin_shutdown();
        self.lifecycle.join_shutdown().await.unwrap();
        self.workload.kill().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires NANOFAAS_ONE_SHOT_WORKLOAD_BINARY built from the original SDK"]
async fn original_sdk_refusals_and_handler_errors_preserve_execution_evidence() {
    let worker = OriginalSdkWorker::start(30_000).await;
    let valid = json!({"input":{"iterations":1,"working_set_bytes":1,"seed":1}});
    let mut oversized = valid.clone();
    oversized["metadata"] = json!({"extra": "x".repeat(256)});
    for (id, body, expected_status, started) in [
        ("invalid-input", json!({"input":{}}), 400, false),
        ("oversized", oversized, 413, false),
        (
            "handler-error",
            json!({"input":{"iterations":1000000001,"working_set_bytes":4096,"seed":42}}),
            500,
            true,
        ),
        ("accepted", valid, 200, true),
    ] {
        let (lease, status, executed, body) = worker.invoke(id, body).await;
        assert_eq!(status, expected_status, "{id}");
        if !started {
            assert!(!executed, "a runtime refusal must not claim execution");
        }
        if expected_status == 500 {
            let error: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(error["error"]["code"], "HANDLER_ERROR");
        }

        let receipt = worker.receipt(id).await;
        assert_eq!(receipt["state"], "RELEASED");
        assert_eq!(receipt["handlerStarted"], started);
        assert!(
            receipt["occupancySeconds"]
                .as_f64()
                .is_some_and(|value| value.is_finite() && value >= 0.0)
        );
        assert_eq!(lease.execution_evidence(&worker.probe).await, started);
        assert!(worker.lifecycle.acquire("echo", "after-proof", 1).is_some());
    }

    worker.finish().await;
}

#[tokio::test]
#[ignore = "requires NANOFAAS_ONE_SHOT_WORKLOAD_BINARY built from the original SDK"]
async fn original_sdk_cpu_timeout_keeps_the_replica_occupied_until_release() {
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    let worker = OriginalSdkWorker::start(10).await;
    let id = "physical";
    let (lease, status, _, _) = worker
        .invoke(
            id,
            json!({"input":{"iterations":200000000,"working_set_bytes":1048576,"seed":42}}),
        )
        .await;
    assert_eq!(status, 504);
    let active = worker.receipt(id).await;
    assert_eq!(active["state"], "ACTIVE");
    assert_eq!(active["handlerStarted"], true);
    assert!(
        worker
            .lifecycle
            .acquire("echo", "while-active", 1)
            .is_none()
    );
    let endpoint = lease.endpoint_url();
    drop(lease);
    assert!(worker.lifecycle.acquire("echo", "after-http", 1).is_none());

    let released = timeout(Duration::from_secs(30), async {
        loop {
            let receipt = worker.receipt(id).await;
            if receipt["state"] == "RELEASED" {
                break receipt;
            }
            assert_eq!(receipt["state"], "ACTIVE");
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the physical CPU work returns its receipt");
    assert_eq!(released["handlerStarted"], true);
    assert!(
        released["occupancySeconds"]
            .as_f64()
            .is_some_and(|value| value.is_finite() && value > 0.0)
    );
    let reused = timeout(Duration::from_secs(2), async {
        loop {
            if let Some(lease) = worker.lifecycle.acquire("echo", "after-release", 1) {
                break lease;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the observer returns the original slot after release");
    assert_eq!(reused.endpoint_url(), endpoint);
    drop(reused);
    let metrics = worker
        .client
        .get(format!("{}/metrics", worker.url))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics
            .lines()
            .any(|line| line == "nanofaas_runtime_active_handlers 0")
    );
    assert!(
        metrics
            .lines()
            .any(|line| line == "nanofaas_runtime_replica_occupancy_seconds_count 1")
    );
    worker.finish().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
pub(crate) struct ManagedErrorWorker {
    pub(crate) runtime: Fixture,
    provider: std::sync::Arc<DockerLifecycle>,
    response_gate: std::sync::Arc<crate::kubernetes_http_fixture::Gate>,
    incarnation: Option<&'static str>,
    _engine: FakeDocker,
    _catalog: CatalogFile,
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
impl ManagedErrorWorker {
    pub(crate) async fn start(
        function_name: &str,
        status: u16,
        error: &str,
        incarnation: Option<&'static str>,
        timeout_ms: i32,
        max_retries: i32,
    ) -> (crate::AppState, Self) {
        use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata};
        use crate::kubernetes_http_fixture::Gate;
        use nanofaas_protocol::ExecutionMode;
        use std::sync::Arc;

        let runtime = Fixture::start().await;
        runtime.set_method_reply("GET", "/health", Reply::Status(200));
        runtime.set_method_reply(
            "GET",
            "/runtime/status",
            Reply::Json(200, one_shot_status("current", 0)),
        );
        let prefix = container_prefix(function_name, None);
        let fake = FakeDocker::start(vec![
            version_response(),
            ResponseSpec::json(200, json!([{
                "Id":"id-a", "Names":[format!("/{prefix}-r1")], "State":"running",
                "Ports":[{"IP":"127.0.0.1", "PrivatePort":8080, "PublicPort":runtime.addr.port(), "Type":"tcp"}]
            }]).to_string()),
            ResponseSpec::inspected_timeout(timeout_ms),
        ]).await;
        let provider = Arc::new(
            DockerLifecycle::new(
                DockerEngineClient::connect(fake.socket()).await.unwrap(),
                DockerPlacement::Host {
                    ip: std::net::Ipv4Addr::LOCALHOST.into(),
                    ports: Default::default(),
                },
                None,
                ReadinessProbe::new().unwrap(),
                Some("0-1".into()),
                true,
            )
            .unwrap(),
        );
        let catalog = CatalogFile(fake.socket().with_extension("json"));
        let mut function = spec(function_name, true);
        function.concurrency = Some(1);
        function.max_retries = Some(max_retries);
        function.timeout_ms = Some(timeout_ms);
        let mut metadata = DeploymentMetadata::non_managed(Some(ExecutionMode::Deployment), None);
        metadata.deployment_backend = Some("container-local".into());
        metadata.desired_replicas = Some(1);
        metadata
            .deployment_objects
            .insert("containerNamePrefix".into(), prefix);
        Catalog::new(&catalog.0)
            .save(
                &[CatalogEntry::new(function, Some(metadata))],
                CatalogLimits {
                    max_functions: 10,
                    max_bytes: 64 * 1024,
                },
            )
            .unwrap();
        let state = crate::AppState::new_with_container_provider(
            crate::Config {
                catalog_path: catalog.0.clone(),
                ..crate::Config::default()
            },
            Arc::clone(&provider),
        )
        .await
        .unwrap();
        let response_gate = Arc::new(Gate::new(2));
        let mut headers = vec![
            ("X-NanoFaaS-Handler-Executed".into(), "true".into()),
            (
                "X-NanoFaaS-Execution-Node".into(),
                "application-value".into(),
            ),
        ];
        if status == 503 {
            headers.push(("Retry-After".into(), "2".into()));
        }
        runtime.push(
            "POST",
            "/invoke",
            Reply::Gate {
                gate: Arc::clone(&response_gate),
                response: Box::new(Reply::JsonWithHeaders(
                    status,
                    json!({"error":{"code":error,"message":"failed"}}),
                    headers,
                )),
            },
        );
        (
            state,
            Self {
                runtime,
                provider,
                response_gate,
                incarnation,
                _engine: fake,
                _catalog: catalog,
            },
        )
    }

    async fn wait_for_attempt(&self) -> (String, tokio::time::Instant) {
        use std::time::Duration;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let requests = self.runtime.requests();
                if let Some(invocation) = requests.iter().find(|r| r.path() == "/invoke")
                    && let Some(probe) = requests
                        .iter()
                        .find(|r| r.path().starts_with("/runtime/executions/"))
                {
                    break (probe.path().to_owned(), invocation.received_at);
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Docker replica receives the invocation and starts observing the attempt")
    }

    pub(crate) async fn complete(&self) -> String {
        use std::time::Duration;
        let (path, _) = self.wait_for_attempt().await;
        let execution_id = path.strip_prefix("/runtime/executions/").unwrap();
        let receipt = self.incarnation.map_or_else(
            || json!({"state":"UNKNOWN"}),
            |incarnation| {
                json!({
                    "state":"RELEASED", "incarnation":incarnation, "executionId":execution_id,
                    "dispatchAttempt":"1", "handlerStarted":true, "occupancySeconds":0.001
                })
            },
        );
        self.runtime
            .set_method_reply("GET", &path, Reply::Json(200, receipt));
        tokio::time::timeout(Duration::from_secs(2), self.response_gate.arrive_and_wait())
            .await
            .expect("Docker replica reaches the response gate");
        execution_id.to_owned()
    }
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn terminal_cloud_errors_require_correlated_execution_evidence_on_replay() {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;

    for (status, error, incarnation, expected_status, attributed) in [
        (500, "HANDLER_ERROR", Some("current"), 502, true),
        (500, "RUNTIME_HANDLER_BUSY", None, 502, false),
        (500, "HANDLER_ERROR", Some("retired"), 502, false),
        (429, "RUNTIME_HANDLER_SATURATED", None, 429, false),
        (503, "RUNTIME_STOPPING", None, 503, false),
        (503, "RUNTIME_STOPPING", Some("current"), 503, true),
    ] {
        let (state, worker) =
            ManagedErrorWorker::start("echo", status, error, incarnation, 5_000, 0).await;
        let app = crate::router(state);
        let request = || {
            Request::post("/v1/functions/echo:invoke")
                .header("content-type", "application/json")
                .header("Idempotency-Key", "managed-error")
                .header("X-NanoFaaS-Offload-Hop", "1")
                .header("X-NanoFaaS-Offload-Version", "1")
                .header("X-NanoFaaS-Offload-Origin", "buyer@buyer-run")
                .header("X-NanoFaaS-Offload-Epoch", "7")
                .header("X-NanoFaaS-Offload-Assignment", "cloud")
                .body(Body::from(r#"{"input":{}}"#))
                .unwrap()
        };
        let first = tokio::spawn(app.clone().oneshot(request()));
        let execution_id = worker.complete().await;
        let first = first.await.unwrap().unwrap();
        let replay = app.oneshot(request()).await.unwrap();
        for response in [first, replay] {
            assert_eq!(response.status(), expected_status, "{error}");
            assert_eq!(
                response
                    .headers()
                    .get("retry-after")
                    .map(|value| value.to_str().unwrap()),
                (status == 503).then_some("2"),
            );
            assert_eq!(
                response
                    .headers()
                    .get("x-nanofaas-execution-node")
                    .map(|v| v.to_str().unwrap()),
                attributed.then_some("cloud"),
                "{error}"
            );
            assert!(
                !response
                    .headers()
                    .contains_key("x-nanofaas-function-status")
            );
            let body: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap())
                    .unwrap();
            assert_eq!(body["executionId"], execution_id);
            assert_eq!(body["status"], "error");
            if status != 500 {
                assert_eq!(body["error"]["code"], error);
            }
        }
        assert_eq!(
            worker
                .runtime
                .requests()
                .iter()
                .filter(|r| r.path() == "/invoke")
                .count(),
            1
        );
    }
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn managed_connection_refusal_returns_unsent_one_shot_replica() {
    use crate::container_module::docker_lifecycle::DockerLease;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use std::time::Duration;
    use tokio::{net::TcpSocket, time::timeout};
    use tower::ServiceExt;

    const LIMIT: Duration = Duration::from_secs(3);
    let (state, worker) =
        ManagedErrorWorker::start("echo", 500, "HANDLER_ERROR", Some("current"), 5_000, 0).await;
    let addr = worker.runtime.addr;
    assert!(
        worker
            .runtime
            .requests()
            .iter()
            .all(|request| request.method == "GET")
    );
    worker.runtime.shutdown().await;
    // Reserve the worker address as the source of an outbound connection.
    // On Darwin a bound but unconnected socket silently drops incoming SYNs
    // instead of returning the connection refusal this test exercises.
    let sink = tokio::net::TcpListener::bind((addr.ip(), 0)).await.unwrap();
    let bound = TcpSocket::new_v4().unwrap();
    bound.set_reuseaddr(true).unwrap();
    bound.bind(addr).unwrap();
    let bound = bound.connect(sink.local_addr().unwrap()).await.unwrap();
    let (peer, _) = sink.accept().await.unwrap();

    let app = crate::router(state.clone());
    let request = || {
        Request::post("/v1/functions/echo:invoke")
            .header("content-type", "application/json")
            .header("X-Timeout-Ms", "10000")
            .header("X-NanoFaaS-Offload-Hop", "1")
            .header("X-NanoFaaS-Offload-Version", "1")
            .header("X-NanoFaaS-Offload-Origin", "buyer@buyer-run")
            .header("X-NanoFaaS-Offload-Epoch", "7")
            .header("X-NanoFaaS-Offload-Assignment", "cloud")
            .body(Body::from(r#"{"input":{}}"#))
            .unwrap()
    };
    let failed = timeout(LIMIT, app.clone().oneshot(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed.status(), 502);
    let failure: Value =
        serde_json::from_slice(&to_bytes(failed.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(failure["error"]["code"], "EXTERNAL_ERROR");
    assert!(
        failure["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("TCP connection failed: "),
        "{failure}"
    );
    let failed_id = failure["executionId"].as_str().unwrap();
    assert!(
        matches!(
            worker.provider.acquire("echo", "after-refusal", 1),
            Some(DockerLease::OneShot(_))
        ),
        "the slot must be free while a physical receipt is still impossible"
    );

    drop(peer);
    drop(bound);
    let restored = Fixture::start_at(addr).await;
    restored.set_method_reply(
        "POST",
        "/invoke",
        Reply::Json(200, json!({"restored": true})),
    );
    let next = timeout(LIMIT, app.oneshot(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.status(), 200);
    let answer: Value =
        serde_json::from_slice(&to_bytes(next.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(answer["output"], json!({"restored": true}));
    assert_ne!(answer["executionId"].as_str().unwrap(), failed_id);
    assert_eq!(
        restored
            .requests()
            .iter()
            .filter(|request| request.method == "POST" && request.path() == "/invoke")
            .count(),
        1,
    );

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    restored.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_one_shot))]
#[tokio::test]
async fn managed_error_answer_survives_evidence_after_the_http_deadline() {
    use crate::kubernetes_http_fixture::Gate;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use std::{sync::Arc, time::Duration};
    use tokio::time::{sleep_until, timeout};
    use tower::ServiceExt;

    const TIMEOUT_MS: i32 = 1_000;
    const TEST_LIMIT: Duration = Duration::from_secs(3);
    let (state, worker) =
        ManagedErrorWorker::start("echo", 500, "HANDLER_ERROR", Some("current"), TIMEOUT_MS, 0)
            .await;
    let app = crate::router(state.clone());
    let request = Request::post("/v1/functions/echo:invoke")
        .header("content-type", "application/json")
        .header("X-Timeout-Ms", "5000")
        .header("X-NanoFaaS-Offload-Hop", "1")
        .header("X-NanoFaaS-Offload-Version", "1")
        .header("X-NanoFaaS-Offload-Origin", "buyer@buyer-run")
        .header("X-NanoFaaS-Offload-Epoch", "7")
        .header("X-NanoFaaS-Offload-Assignment", "cloud")
        .body(Body::from(r#"{"input":{}}"#))
        .unwrap();
    let call = tokio::spawn(app.oneshot(request));
    let (path, request_received) = worker.wait_for_attempt().await;
    let execution_id = path.rsplit('/').next().unwrap();
    let receipt_gate = Arc::new(Gate::new(3));
    worker.runtime.set_method_reply(
        "GET",
        &path,
        Reply::Gate {
            gate: Arc::clone(&receipt_gate),
            response: Box::new(Reply::Json(
                200,
                json!({
                    "state": "RELEASED", "incarnation": "current",
                    "executionId": execution_id, "dispatchAttempt": "1",
                    "handlerStarted": true, "occupancySeconds": 0.001
                }),
            )),
        },
    );
    // The background observer has a single request in flight. Once it is
    // held here, the next arrival must be the dispatch's post-response query.
    timeout(TEST_LIMIT, receipt_gate.wait_for_arrivals(1))
        .await
        .unwrap();
    sleep_until(request_received + Duration::from_millis(350)).await;
    timeout(TEST_LIMIT, worker.response_gate.arrive_and_wait())
        .await
        .unwrap();
    timeout(TEST_LIMIT, receipt_gate.wait_for_arrivals(2))
        .await
        .expect("the dispatch must decode the HTTP error and request its receipt");
    sleep_until(request_received + Duration::from_millis(TIMEOUT_MS as u64 + 25)).await;
    assert!(
        !call.is_finished(),
        "the decoded error must wait for its receipt"
    );
    timeout(TEST_LIMIT, receipt_gate.arrive_and_wait())
        .await
        .unwrap();

    let response = timeout(TEST_LIMIT, call).await.unwrap().unwrap().unwrap();
    assert_eq!(response.status(), 502);
    assert_eq!(response.headers()["x-nanofaas-execution-node"], "cloud");
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(body["executionId"], execution_id);
    assert_eq!(body["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(
        body["error"]["message"],
        r#"{"error":{"code":"HANDLER_ERROR","message":"failed"}}"#
    );
    assert_eq!(
        worker
            .runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/invoke")
            .count(),
        1,
    );
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_queued_invocations_follow_the_shrunk_allocation() {
    exercise_queued_replica_shrink(
        ReplicaRelease::BeforeResponse,
        crate::config::AdmissionProfile::FunctionQueue,
    )
    .await;
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_queued_invocation_waits_for_receipt_after_early_response() {
    exercise_queued_replica_shrink(
        ReplicaRelease::AfterResponse,
        crate::config::AdmissionProfile::FunctionQueue,
    )
    .await;
}

#[cfg(offload_one_shot)]
#[cfg(feature = "sync-queue")]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_preaccepted_call_uses_free_replica_after_retained_rotation() {
    use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata};
    use crate::config::AdmissionProfile;
    use crate::{AppState, Config};
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use nanofaas_protocol::ExecutionMode;
    use std::{net::Ipv4Addr, sync::Arc, time::Duration};
    use tokio::time::timeout;
    use tower::ServiceExt;

    let first = Fixture::start().await;
    let second = Fixture::start().await;
    assert_ne!(first.addr, second.addr);
    let prefix = container_prefix("echo", None);
    let containers: Vec<_> = [("id-a", first.addr), ("id-b", second.addr)]
        .into_iter()
        .enumerate()
        .map(|(index, (id, addr))| json!({
            "Id": id, "Names": [format!("{prefix}-r{}", index + 1)], "State": "running",
            "Ports": [{"IP": "127.0.0.1", "PrivatePort": 8080, "PublicPort": addr.port(), "Type": "tcp"}]
        }))
        .collect();
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, json!(containers).to_string()),
        ResponseSpec::inspected_timeout(5000),
        ResponseSpec::inspected_timeout(5000),
    ])
    .await;
    for (runtime, incarnation) in [(&first, "process-a"), (&second, "process-b")] {
        runtime.set_method_reply("GET", "/health", Reply::Status(200));
        runtime.set_method_reply(
            "GET",
            "/runtime/status",
            Reply::Json(200, one_shot_status(incarnation, 0)),
        );
    }
    let provider = Arc::new(
        DockerLifecycle::new(
            DockerEngineClient::connect(fake.socket()).await.unwrap(),
            DockerPlacement::Host {
                ip: Ipv4Addr::LOCALHOST.into(),
                ports: Default::default(),
            },
            None,
            ReadinessProbe::new().unwrap(),
            None,
            true,
        )
        .unwrap(),
    );
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let mut function = spec("echo", true);
    function.concurrency = Some(2);
    function.queue_size = Some(4);
    function.max_retries = Some(0);
    function.timeout_ms = Some(5000);
    let mut metadata = DeploymentMetadata::non_managed(Some(ExecutionMode::Deployment), None);
    metadata.deployment_backend = Some("container-local".into());
    metadata.desired_replicas = Some(2);
    metadata
        .deployment_objects
        .insert("containerNamePrefix".into(), prefix);
    Catalog::new(&catalog.0)
        .save(
            &[CatalogEntry::new(function, Some(metadata))],
            CatalogLimits {
                max_functions: 10,
                max_bytes: 64 * 1024,
            },
        )
        .unwrap();
    let state = AppState::new_with_container_provider(
        Config {
            catalog_path: catalog.0.clone(),
            admission_profile: AdmissionProfile::FunctionQueue,
            initial_strategy: "shared-queue".into(),
            ..Config::default()
        },
        Arc::clone(&provider),
    )
    .await
    .unwrap();
    let target = generation_of(&state, "echo");
    let app = crate::router(state.clone());
    let invoke = |input| {
        app.clone().oneshot(
            Request::post("/v1/functions/echo:invoke")
                .header("content-type", "application/json")
                .body(Body::from(json!({"input": input}).to_string()))
                .unwrap(),
        )
    };
    let posted = |runtime: &Fixture| {
        runtime
            .requests()
            .iter()
            .filter(|request| request.path() == "/invoke")
            .map(|request| request.json()["input"].clone())
            .collect::<Vec<_>>()
    };
    let bound = Duration::from_secs(2);
    first.push("POST", "/invoke", Reply::Status(504));
    second.push("POST", "/invoke", Reply::Json(200, json!(2)));
    let response = timeout(bound, invoke(1)).await.unwrap().unwrap();
    assert_eq!(response.status().as_u16(), 504);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    let old_id = body["executionId"].as_str().unwrap();
    assert_eq!(posted(&first), [json!(1)]);
    assert!(posted(&second).is_empty());
    let set_receipt = |runtime: &Fixture, incarnation: &str, id: &str, proof: &str| {
        runtime.set_method_reply(
            "GET",
            &format!("/runtime/executions/{id}"),
            Reply::Json(
                200,
                json!({
                    "state": proof, "incarnation": incarnation, "executionId": id,
                    "dispatchAttempt": "1", "handlerStarted": true, "occupancySeconds": 0.1
                }),
            ),
        );
    };
    set_receipt(&first, "process-a", old_id, "ACTIVE");
    first.set_method_reply(
        "GET",
        "/runtime/status",
        Reply::Json(200, one_shot_status("process-a", 1)),
    );

    let prepared = state
        .prepare_one_shot_replicas(target.clone(), 1, 2, lease_deadline())
        .await
        .unwrap();
    assert_eq!(prepared.status.ready_replicas, 2);
    assert!(!state.invocation().capacity().can_dispatch(&target));
    let queued = tokio::spawn(invoke(2));
    let ticket = timeout(bound, async {
        loop {
            if let [(ticket, _)] = state.queue().pending_ticket_deadlines().as_slice() {
                break ticket.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("second invocation is accepted before publication");
    assert_eq!(ticket.attempt, 1);
    assert!(!queued.is_finished());
    assert_eq!(posted(&first), [json!(1)]);
    assert!(posted(&second).is_empty());

    state.publish_one_shot_replicas(prepared).await.unwrap();
    let response = timeout(bound, queued).await.unwrap().unwrap().unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(body["executionId"], ticket.execution_id.as_str());
    assert_eq!(body["output"], 2);
    assert_eq!(posted(&first), [json!(1)]);
    assert_eq!(posted(&second), [json!(2)]);

    set_receipt(
        &second,
        "process-b",
        ticket.execution_id.as_str(),
        "RELEASED",
    );
    let borrow_free = async {
        timeout(bound, async {
            loop {
                if let Some(lease) = provider.acquire("echo", "probe", 1) {
                    break lease.endpoint_url();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("receipt frees a physical slot")
    };
    assert_eq!(borrow_free.await, format!("http://{}/invoke", second.addr));
    assert!(provider.acquire("echo", old_id, 2).is_none());
    set_receipt(&first, "process-a", old_id, "RELEASED");
    timeout(bound, async {
        while provider.acquire("echo", old_id, 2).is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the correlated receipt releases the original execution");
    assert_eq!(state.queue_snapshot().pending, 0);
    assert!(
        fake.requests()
            .iter()
            .all(|request| request.method == "GET")
    );
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    first.shutdown().await;
    second.shutdown().await;
}

#[cfg(offload_one_shot)]
#[cfg(feature = "sync-queue")]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_waiter_dispatches_once_to_the_replacement() {
    use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata};
    use crate::config::AdmissionProfile;
    use crate::{AppState, Config};
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use nanofaas_protocol::ExecutionMode;
    use std::{net::SocketAddr, sync::Arc, time::Duration};
    use tokio::time::timeout;
    use tower::ServiceExt;

    for (empty_at_acceptance, disconnect) in [(false, false), (true, false), (false, true)] {
        let previous = Fixture::start().await;
        installed_runtime(&previous, "previous");
        let prefix = container_prefix("echo", None);
        let fake = FakeDocker::start(vec![
            version_response(),
            ResponseSpec::json(200, json!([{
                "Id":"previous-id", "Names":[format!("/{prefix}-r1")], "State":"running",
                "Ports":[{"IP":"127.0.0.1","PrivatePort":8080,"PublicPort":previous.addr.port(),"Type":"tcp"}]
            }]).to_string()),
            ResponseSpec::inspected_timeout(5000),
            ResponseSpec::empty(204),
            pull_response(),
            create_response("replacement-id"),
            ResponseSpec::empty(204),
        ]).await;
        let lifecycle = Arc::new(
            DockerLifecycle::new(
                DockerEngineClient::connect(fake.socket()).await.unwrap(),
                DockerPlacement::Host {
                    ip: std::net::Ipv4Addr::LOCALHOST.into(),
                    ports: Default::default(),
                },
                None,
                ReadinessProbe::new().unwrap(),
                None,
                true,
            )
            .unwrap(),
        );
        let catalog = CatalogFile(fake.socket().with_extension("json"));
        let mut function = spec("echo", true);
        function.concurrency = Some(1);
        function.queue_size = Some(2);
        function.max_retries = Some(0);
        function.timeout_ms = Some(5000);
        let mut metadata = DeploymentMetadata::non_managed(Some(ExecutionMode::Deployment), None);
        metadata.deployment_backend = Some("container-local".into());
        metadata.desired_replicas = Some(1);
        metadata
            .deployment_objects
            .insert("containerNamePrefix".into(), prefix);
        Catalog::new(&catalog.0)
            .save(
                &[CatalogEntry::new(function, Some(metadata))],
                CatalogLimits {
                    max_functions: 10,
                    max_bytes: 64 * 1024,
                },
            )
            .unwrap();
        let state = AppState::new_with_container_provider(
            Config {
                catalog_path: catalog.0.clone(),
                admission_profile: AdmissionProfile::FunctionQueue,
                waiters_per_function: 1,
                initial_strategy: "shared-queue".into(),
                ..Default::default()
            },
            lifecycle.clone(),
        )
        .await
        .unwrap();
        let generation = generation_of(&state, "echo");
        assert!(
            state
                .invocation()
                .capacity()
                .set_replica_dispatch_paused(&generation, true)
        );
        lifecycle.pause_one_shot_admission("echo").unwrap();
        if empty_at_acceptance {
            let zero = state
                .prepare_one_shot_replicas(generation.clone(), 1, 0, lease_deadline())
                .await
                .unwrap();
            assert_eq!(zero.status.ready_replicas, 0);
        }
        let bound = Duration::from_secs(2);
        let app = crate::router(state.clone());
        let invoke = |input| {
            app.clone().oneshot(
                Request::post("/v1/functions/echo:invoke")
                    .header("content-type", "application/json")
                    .header("X-Timeout-Ms", "5000")
                    .body(Body::from(json!({"input": input}).to_string()))
                    .unwrap(),
            )
        };
        let wait_for_pending = async |pending| {
            timeout(bound, async {
                while state.queue_snapshot().pending != pending {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("requests are queued during the transition");
        };
        let detached = if disconnect {
            let first = tokio::spawn(invoke(5));
            wait_for_pending(1).await;
            let ticket = state.queue().pending_ticket_deadlines()[0].0.clone();
            let refused = timeout(bound, invoke(6)).await.unwrap().unwrap();
            assert_eq!(refused.status().as_u16(), 429);
            let refused: Value =
                serde_json::from_slice(&to_bytes(refused.into_body(), 4096).await.unwrap())
                    .unwrap();
            assert_eq!(refused["resource"], "waiter");
            assert_eq!(state.queue_snapshot().pending, 1);
            first.abort();
            assert!(first.await.unwrap_err().is_cancelled());
            assert_eq!(state.invocation_snapshot().waiters_global, 0);
            assert_eq!(state.queue().pending_ticket_deadlines()[0].0, ticket);
            Some(ticket)
        } else {
            None
        };
        let call = tokio::spawn(invoke(7));
        let queued_count = if disconnect { 2 } else { 1 };
        wait_for_pending(queued_count).await;
        let tickets = state.queue().pending_ticket_deadlines();
        let queued_id = tickets.last().unwrap().0.execution_id.as_str();
        assert_eq!(state.invocation_snapshot().waiters_global, 1);
        assert!(
            previous
                .requests()
                .iter()
                .all(|request| request.path() != "/invoke")
        );
        assert!(!call.is_finished());
        if !empty_at_acceptance {
            assert!(
                fake.requests()
                    .iter()
                    .all(|request| request.method != "DELETE")
            );
            let zero = state
                .prepare_one_shot_replicas(generation.clone(), 1, 0, lease_deadline())
                .await
                .unwrap();
            assert_eq!(zero.status.ready_replicas, 0);
        }
        assert_eq!(state.queue_snapshot().pending, queued_count);
        assert!(
            fake.requests()
                .iter()
                .any(|request| request.path == "/v1.44/containers/previous-id?force=1")
        );

        let grow = state.prepare_one_shot_replicas(generation.clone(), 2, 1, lease_deadline());
        tokio::pin!(grow);
        let port = tokio::select! {
            result = &mut grow => panic!("replacement preparation finished before runtime bound: {result:?}"),
            port = timeout(bound, async {
                loop {
                    if let Some(request) = fake.requests().into_iter()
                        .find(|request| request.path.contains("/containers/create?"))
                    {
                        let body: Value = serde_json::from_slice(&request.body).unwrap();
                        let binding = &body["HostConfig"]["PortBindings"]["8080/tcp"][0];
                        return binding["HostPort"].as_str().unwrap().parse().unwrap();
                    }
                    tokio::task::yield_now().await;
                }
            }) => port.expect("Engine received the replacement create request")
        };
        let replacement = Fixture::start_at(SocketAddr::from(([127, 0, 0, 1], port))).await;
        replacement.set_method_reply("GET", "/health", Reply::Status(200));
        replacement.set_method_reply(
            "GET",
            "/runtime/status",
            Reply::Json(200, one_shot_status("replacement", 0)),
        );
        if let Some(ticket) = &detached {
            replacement.push("POST", "/invoke", Reply::Json(200, json!(5)));
            let id = ticket.execution_id.as_str();
            replacement.set_method_reply(
                "GET",
                &format!("/runtime/executions/{id}"),
                Reply::Json(
                    200,
                    json!({
                        "state":"RELEASED", "incarnation":"replacement", "executionId":id,
                        "dispatchAttempt":"1", "handlerStarted":true, "occupancySeconds":0.001
                    }),
                ),
            );
        }
        replacement.set_method_reply("POST", "/invoke", Reply::Json(200, json!(7)));
        let prepared = timeout(bound, &mut grow).await.unwrap().unwrap();
        assert_eq!(prepared.status.ready_replicas, 1);
        assert_eq!(state.queue_snapshot().pending, queued_count);
        assert!(!call.is_finished());

        state.publish_one_shot_replicas(prepared).await.unwrap();
        let result = timeout(bound, call).await.unwrap().unwrap().unwrap();
        assert_eq!(result.status().as_u16(), 200);
        let result: Value =
            serde_json::from_slice(&to_bytes(result.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(result["output"], 7);
        let id = result["executionId"].as_str().unwrap();
        assert_eq!(id, queued_id);
        let receipt_path = format!("/runtime/executions/{id}");
        replacement.set_method_reply(
            "GET",
            &receipt_path,
            Reply::Json(
                200,
                json!({
                    "state":"RELEASED", "incarnation":"replacement", "executionId":id,
                    "dispatchAttempt":"1", "handlerStarted":true, "occupancySeconds":0.001
                }),
            ),
        );
        timeout(bound, async {
            while lifecycle.acquire("echo", "after-release", 1).is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the correlated receipt releases the replacement");
        assert_eq!(state.queue_snapshot().pending, 0);
        assert_eq!(state.invocation_snapshot().waiters_global, 0);
        let requests = replacement.requests();
        let inputs: Vec<_> = requests
            .iter()
            .filter(|request| request.path() == "/invoke")
            .map(|request| request.json()["input"].clone())
            .collect();
        if let Some(ticket) = &detached {
            assert_eq!(inputs, [json!(5), json!(7)]);
            let detached_path = format!("/runtime/executions/{}", ticket.execution_id.as_str());
            assert!(
                requests
                    .iter()
                    .any(|request| request.path() == detached_path)
            );
            assert_ne!(id, ticket.execution_id.as_str());
        } else {
            assert_eq!(inputs, [json!(7)]);
        }
        assert!(
            requests
                .iter()
                .any(|request| request.path() == receipt_path)
        );
        assert!(
            previous
                .requests()
                .iter()
                .all(|request| request.path() != "/invoke")
        );

        state.begin_shutdown();
        state.join_catalog_mutations().await.unwrap();
        state.join_shutdown().await.unwrap();
        previous.shutdown().await;
        replacement.shutdown().await;
    }
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_shrink_preserves_the_sync_queue_deadlines() {
    exercise_queued_replica_shrink(
        ReplicaRelease::AfterResponse,
        crate::config::AdmissionProfile::SyncQueue,
    )
    .await;
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_accepted_waiter_expires_after_resume_without_dispatching() {
    exercise_queued_replica_shrink(
        ReplicaRelease::AfterWaitDeadline,
        crate::config::AdmissionProfile::SyncQueue,
    )
    .await;
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_queued_dispatch_survives_concurrent_response_and_receipt() {
    exercise_queued_replica_shrink(
        ReplicaRelease::ConcurrentResponse,
        crate::config::AdmissionProfile::SyncQueue,
    )
    .await;
}

#[cfg(all(feature = "sync-queue", offload_one_shot))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplicaRelease {
    BeforeResponse,
    ConcurrentResponse,
    AfterResponse,
    AfterWaitDeadline,
}

#[cfg(all(feature = "sync-queue", offload_one_shot))]
async fn exercise_queued_replica_shrink(
    release: ReplicaRelease,
    profile: crate::config::AdmissionProfile,
) {
    use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata};
    use crate::config::{AdmissionProfile, SyncQueueConfig};
    use crate::kubernetes_http_fixture::Gate;
    use crate::{AppState, Config};
    use axum::{body::Body, http::Request};
    use nanofaas_protocol::ExecutionMode;
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;
    use tower::ServiceExt;

    let retained = Fixture::start().await;
    let removed = Fixture::start().await;
    let prefix = container_prefix("echo", None);
    let containers: Vec<_> = [("id-a", retained.addr), ("id-b", removed.addr)]
        .into_iter()
        .enumerate()
        .map(|(index, (id, addr))| json!({
            "Id": id, "Names": [format!("/{prefix}-r{}", index + 1)], "State": "running",
            "Ports": [{"IP": "127.0.0.1", "PrivatePort": 8080, "PublicPort": addr.port(), "Type": "tcp"}]
        }))
        .collect();
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, json!(containers).to_string()),
        ResponseSpec::inspected_timeout(5000),
        ResponseSpec::inspected_timeout(5000),
        ResponseSpec::empty(204),
    ])
    .await;
    for (runtime, incarnation) in [(&retained, "process-a"), (&removed, "process-b")] {
        runtime.set_method_reply("GET", "/health", Reply::Status(200));
        runtime.set_method_reply(
            "GET",
            "/runtime/status",
            Reply::Json(200, one_shot_status(incarnation, 0)),
        );
    }
    let provider = Arc::new(
        DockerLifecycle::new(
            DockerEngineClient::connect(fake.socket()).await.unwrap(),
            DockerPlacement::Host {
                ip: std::net::Ipv4Addr::LOCALHOST.into(),
                ports: Default::default(),
            },
            None,
            ReadinessProbe::new().unwrap(),
            Some("0-1".to_owned()),
            true,
        )
        .unwrap(),
    );
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let config = Config {
        catalog_path: catalog.0.clone(),
        admission_profile: profile,
        sync_queue: SyncQueueConfig {
            admission_enabled: false,
            max_queue_wait_nanos: 10_000_000_000,
            ..Default::default()
        },
        initial_strategy: "shared-queue".into(),
        ..Config::default()
    };
    let mut function = spec("echo", true);
    function.concurrency = Some(2);
    function.queue_size = Some(4);
    function.max_retries = Some(0);
    function.timeout_ms = Some(5000);
    let mut metadata = DeploymentMetadata::non_managed(Some(ExecutionMode::Deployment), None);
    metadata.deployment_backend = Some("container-local".into());
    metadata.desired_replicas = Some(2);
    metadata
        .deployment_objects
        .insert("containerNamePrefix".into(), prefix);
    Catalog::new(&catalog.0)
        .save(
            &[CatalogEntry::new(function, Some(metadata))],
            CatalogLimits {
                max_functions: 10,
                max_bytes: 64 * 1024,
            },
        )
        .unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    let target = generation_of(&state, "echo");
    assert!(
        state
            .invocation()
            .capacity()
            .set_replica_dispatch_paused(&target, true)
    );
    provider.pause_one_shot_admission("echo").unwrap();

    let app = crate::router(state.clone());
    let invoke = |input| {
        tokio::spawn(
            app.clone().oneshot(
                Request::post("/v1/functions/echo:invoke")
                    .header("content-type", "application/json")
                    .header("X-Timeout-Ms", "3000")
                    .body(Body::from(json!({"input": input}).to_string()))
                    .unwrap(),
            ),
        )
    };
    let waiters = async |pending| {
        timeout(Duration::from_secs(2), async {
            while state.queue_snapshot().pending != pending {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    };
    let first = invoke(1);
    waiters(1).await;
    let mut second = invoke(2);
    waiters(2).await;
    assert_eq!(state.invocation_snapshot().waiters_global, 2);
    let original_tickets = state.queue().pending_ticket_deadlines();
    assert_eq!(original_tickets.len(), 2);
    assert!(original_tickets.iter().all(|(id, deadline)| {
        id.attempt == 1 && deadline.is_some() == (profile == AdmissionProfile::SyncQueue)
    }));
    let invocations = |runtime: &Fixture| {
        runtime
            .requests()
            .into_iter()
            .filter(|request| request.path() == "/invoke")
            .map(|request| request.json()["input"].clone())
            .collect::<Vec<_>>()
    };
    assert!(invocations(&retained).is_empty());
    assert!(invocations(&removed).is_empty());
    let prepared = state
        .prepare_one_shot_replicas(target, 1, 1, lease_deadline())
        .await
        .unwrap();
    assert_eq!(prepared.status.ready_replicas, 1);
    assert_eq!(state.queue_snapshot().pending, 2);
    assert_eq!(state.queue().pending_ticket_deadlines(), original_tickets);
    assert!(
        fake.requests()
            .iter()
            .any(|request| request.path == "/v1.44/containers/id-b?force=1")
    );
    let response_gate = Arc::new(Gate::new(2));
    retained.push(
        "POST",
        "/invoke",
        Reply::Gate {
            gate: Arc::clone(&response_gate),
            response: Box::new(Reply::Json(200, json!(1))),
        },
    );
    let last_input = if release == ReplicaRelease::AfterWaitDeadline {
        3
    } else {
        2
    };
    retained.push("POST", "/invoke", Reply::Json(200, json!(last_input)));
    state.publish_one_shot_replicas(prepared).await.unwrap();
    let receipt_path = timeout(Duration::from_secs(2), async {
        loop {
            let requests = retained.requests();
            if requests.iter().any(|request| request.path() == "/invoke")
                && let Some(request) = requests
                    .iter()
                    .find(|request| request.path().starts_with("/runtime/executions/"))
            {
                break request.path().to_owned();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("observer probes the first physical attempt");
    assert_eq!(state.queue_snapshot().pending, 1);
    assert_eq!(
        state.queue().pending_ticket_deadlines(),
        original_tickets[1..]
    );
    assert_eq!(invocations(&retained), [json!(1)]);
    assert!(!first.is_finished());
    assert!(!second.is_finished());
    let execution_id = receipt_path.strip_prefix("/runtime/executions/").unwrap();
    let receipt = |state| {
        Reply::Json(
            200,
            json!({
                "state": state, "incarnation": "process-a", "executionId": execution_id,
                "dispatchAttempt": "1", "handlerStarted": true, "occupancySeconds": 0.1
            }),
        )
    };
    if matches!(
        release,
        ReplicaRelease::AfterResponse | ReplicaRelease::AfterWaitDeadline
    ) {
        retained.set_method_reply("GET", &receipt_path, receipt("ACTIVE"));
        response_gate.arrive_and_wait().await;
        if let Ok(result) = timeout(Duration::from_millis(150), &mut second).await {
            let response = result.unwrap().unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            panic!(
                "queued call completed before the receipt: {status} {}",
                String::from_utf8_lossy(&body)
            );
        }
        // The scheduler can grant the ticket after the first HTTP response.
        // The physical slot still belongs to the first invocation.
        waiters(0).await;
        assert!(!second.is_finished());
        assert_eq!(invocations(&retained), [json!(1)]);
    }
    if release == ReplicaRelease::AfterWaitDeadline {
        let response = timeout(Duration::from_secs(2), &mut second)
            .await
            .expect("physical admission wait ends before the HTTP caller timeout")
            .unwrap()
            .unwrap();
        assert_eq!(response.status().as_u16(), 503);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["error"]["code"], "RUNTIME_HANDLER_SATURATED");
        assert_eq!(
            body["executionId"],
            original_tickets[1].0.execution_id.as_str()
        );
        assert_eq!(invocations(&retained), [json!(1)]);
        assert!(provider.acquire("echo", "still-occupied", 1).is_none());
    }
    if release == ReplicaRelease::ConcurrentResponse {
        let receipt_gate = Arc::new(Gate::new(2));
        let receipts_seen = || {
            retained
                .requests()
                .iter()
                .filter(|request| request.path() == receipt_path)
                .count()
        };
        let before = receipts_seen();
        retained.push(
            "GET",
            &receipt_path,
            Reply::Gate {
                gate: receipt_gate.clone(),
                response: Box::new(receipt("RELEASED")),
            },
        );
        timeout(Duration::from_secs(2), async {
            while receipts_seen() == before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("observer reached the held physical receipt");
        assert_eq!(invocations(&retained), [json!(1)]);
        assert!(!first.is_finished());
        assert!(!second.is_finished());
        timeout(Duration::from_secs(2), async {
            tokio::join!(
                response_gate.arrive_and_wait(),
                receipt_gate.arrive_and_wait()
            );
        })
        .await
        .expect("HTTP response and physical receipt are released together");
    } else {
        retained.set_method_reply("GET", &receipt_path, receipt("RELEASED"));
        if release != ReplicaRelease::AfterResponse {
            timeout(Duration::from_secs(2), async {
                while provider.acquire("echo", "release-probe", 1).is_none() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the matching receipt reopens the physical slot");
            if release == ReplicaRelease::BeforeResponse {
                response_gate.arrive_and_wait().await;
            }
        }
    }
    let last = if release == ReplicaRelease::AfterWaitDeadline {
        invoke(last_input)
    } else {
        second
    };
    let mut execution_ids = Vec::new();
    for (call, expected) in [(first, 1), (last, last_input)] {
        let response = timeout(Duration::from_secs(3), call)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let status = response.status();
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(status.as_u16(), 200, "{body}");
        assert_eq!(body["output"], expected);
        execution_ids.push(body["executionId"].clone());
    }
    assert_eq!(execution_ids[0], execution_id);
    assert_ne!(execution_ids[0], execution_ids[1]);
    assert_eq!(
        execution_ids[0],
        original_tickets[0].0.execution_id.as_str()
    );
    if release == ReplicaRelease::AfterWaitDeadline {
        assert_ne!(
            execution_ids[1],
            original_tickets[1].0.execution_id.as_str()
        );
    } else {
        assert_eq!(
            execution_ids[1],
            original_tickets[1].0.execution_id.as_str()
        );
    }
    assert_eq!(invocations(&retained), [json!(1), json!(last_input)]);
    assert!(invocations(&removed).is_empty());
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    retained.shutdown().await;
    removed.shutdown().await;
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_epoch_keeps_failed_resize_fenced_for_retry() {
    use crate::{AppState, Config};
    use axum::{body::Body, http::Request};
    use std::sync::Arc;
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"image unavailable"}"#),
        pull_response(),
        create_response("id-b"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for id in ["a", "b", "a", "b"] {
        installed_runtime(&runtime, &format!("process-{id}"));
    }
    let provider = Arc::new(manager(&fake, &runtime).await);
    let catalog_file = CatalogFile(fake.socket().with_extension("json"));
    let path = &catalog_file.0;
    let config = Config {
        catalog_path: path.clone(),
        ..Config::default()
    };
    let mut function = spec("echo", true);
    function.concurrency = Some(3);
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    assert_eq!(capacity.effective_concurrency("echo"), 3);
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 1, 2, lease_deadline())
            .await
            .is_err()
    );
    assert!(!capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "blocked", 1).is_none());
    let app = crate::api::router(state.clone());
    let before = (fake.requests().len(), runtime.requests().len());
    let response = app
        .clone()
        .oneshot(
            Request::get("/v1/functions/echo/replicas")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!((fake.requests().len(), runtime.requests().len()), before);
    let stored: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(
        stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        2
    );
    let retry = state
        .prepare_one_shot_replicas(target.clone(), 1, 2, lease_deadline())
        .await
        .unwrap();
    assert_eq!(retry.status.ready_replicas, 2);
    assert!(!capacity.can_dispatch(&target));
    state
        .publish_one_shot_replicas(retry.clone())
        .await
        .unwrap();
    assert!(capacity.can_dispatch(&target));
    assert_eq!(capacity.effective_concurrency("echo"), 2);

    // Compare the public wire contract to Java's REPLICA_CONTROL_OWNED.
    let scale = |replicas| {
        app.clone().oneshot(
            Request::put("/v1/functions/echo/replicas")
                .header("content-type", "application/json")
                .body(Body::from(json!({"replicas":replicas}).to_string()))
                .unwrap(),
        )
    };
    let before_scale = std::fs::read(path).unwrap();
    let before_scale_calls = fake.requests().len();
    for replicas in [1, 2] {
        let response = scale(replicas).await.unwrap();
        assert_eq!(response.status().as_u16(), 409);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let response: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(response["error"], "REPLICA_CONTROL_OWNED");
        assert_eq!(
            response["message"],
            "Replica control is exclusively owned for function 'echo'"
        );
    }
    let limits = app
        .clone()
        .oneshot(
            Request::put("/v1/functions/echo/resources")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"limits":{"cpu":0.5}}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limits.status().as_u16(), 409);
    let body = axum::body::to_bytes(limits.into_body(), 4096)
        .await
        .unwrap();
    let response: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(response["error"], "REPLICA_CONTROL_OWNED");
    assert_eq!(std::fs::read(path).unwrap(), before_scale);
    assert_eq!(fake.requests().len(), before_scale_calls);
    let patch = || {
        app.clone().oneshot(
            Request::patch("/v1/functions/echo")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"maxRetries":1}"#))
                .unwrap(),
        )
    };
    let refused = patch().await.unwrap();
    assert_eq!(refused.status().as_u16(), 409);
    let body = axum::body::to_bytes(refused.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "error": "REPLICA_CONTROL_OWNED",
            "message": "Replica control is exclusively owned for function 'echo'"
        })
    );
    assert_eq!(std::fs::read(path).unwrap(), before_scale);
    assert_eq!(fake.requests().len(), before_scale_calls);

    let held = capacity.try_acquire_direct("echo", 2).unwrap();
    assert!(
        state
            .release_one_shot_replicas(target.clone(), 1)
            .await
            .is_err()
    );
    assert!(!capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "blocked-on-release", 1).is_none());
    assert_eq!(scale(0).await.unwrap().status().as_u16(), 409);
    assert_eq!(patch().await.unwrap().status().as_u16(), 409);
    drop(held);

    state
        .release_one_shot_replicas(target.clone(), 1)
        .await
        .unwrap();
    assert!(capacity.can_dispatch(&target));
    assert_eq!(capacity.effective_concurrency("echo"), 3);
    assert_eq!(patch().await.unwrap().status().as_u16(), 200);
    let patched: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(patched["functions"][0]["spec"]["maxRetries"], 1);
    state
        .release_one_shot_replicas(target.clone(), 1)
        .await
        .unwrap();
    assert!(state.publish_one_shot_replicas(retry).await.is_err());
    assert!(
        state
            .prepare_one_shot_replicas(target, 1, 2, lease_deadline())
            .await
            .is_err()
    );
    assert_eq!(scale(0).await.unwrap().status().as_u16(), 200);
    let stored: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(
        stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        0
    );
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(offload_one_shot)]
#[tokio::test]
#[cfg(offload_one_shot)]
async fn docker_one_shot_retires_failed_or_not_yet_started_preparation() {
    use crate::offload_actuation::EpochActuation;
    use crate::{AppState, Config};
    use std::{collections::BTreeMap, sync::Arc};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"image unavailable"}"#),
        ResponseSpec::json(500, r#"{"message":"image still unavailable"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    installed_runtime(&runtime, "process-a");
    let provider = Arc::new(manager(&fake, &runtime).await);
    let path = fake.socket().with_extension("json");
    let config = Config {
        catalog_path: path.clone(),
        ..Config::default()
    };
    let mut function = spec("echo", true);
    function.concurrency = Some(2);
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    let (auction, readiness) = finalized_echo_auction(target.id, 2);
    let forecasts = BTreeMap::from([("echo", 2.0)]);
    let mut epoch = EpochActuation::from_legacy_readiness(readiness, lease_deadline()).unwrap();
    assert!(
        epoch
            .stage_local(&state, &auction, &forecasts, false)
            .await
            .is_err()
    );
    assert!(!capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "blocked", 1).is_none());
    assert_eq!(fake.requests().len(), 5);

    // A future retirement must not reset the older owner's active fence.
    state
        .release_one_shot_replicas(target.clone(), 2)
        .await
        .unwrap();
    assert!(!capacity.can_dispatch(&target));
    assert_eq!(fake.requests().len(), 5);
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 2, 1, lease_deadline())
            .await
            .is_err()
    );
    assert!(
        epoch
            .stage_local(&state, &auction, &forecasts, false)
            .await
            .is_err()
    );
    assert_eq!(fake.requests().len(), 6, "the current owner could retry");

    epoch.retire(&state).await.unwrap();
    assert!(epoch.router().is_none());
    assert!(epoch.readiness().is_none());
    assert!(capacity.can_dispatch(&target));
    let requests = fake.requests();
    assert_eq!(requests.len(), 7);
    assert_eq!(requests[6].method, "DELETE");
    assert_eq!(
        state
            .observe_docker_replicas(&target)
            .await
            .unwrap()
            .ready_replicas,
        0
    );
    assert!(
        epoch
            .stage_local(&state, &auction, &forecasts, false)
            .await
            .is_err()
    );
    epoch.retire(&state).await.unwrap();
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 1, 2, lease_deadline())
            .await
            .is_err()
    );
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 2, 1, lease_deadline())
            .await
            .is_err()
    );
    assert_eq!(fake.requests().len(), 7);

    state
        .release_one_shot_replicas(target.clone(), 3)
        .await
        .unwrap();
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 3, 1, lease_deadline())
            .await
            .is_err()
    );
    state.scale_function("echo", 0).await.unwrap();
    let newer = state
        .prepare_one_shot_replicas(target.clone(), 4, 0, lease_deadline())
        .await
        .unwrap();
    assert_eq!(newer.status.ready_replicas, 0);
    state.release_one_shot_replicas(target, 4).await.unwrap();
    let stored: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(
        stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        0
    );
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "container-deployment-provider", offload_one_shot))]
#[path = "docker_offload_native.rs"]
mod native_offload;
