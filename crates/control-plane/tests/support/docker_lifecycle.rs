use super::{FakeDocker, ResponseSpec, version_response};
use crate::container_names::container_prefix;
use crate::container_readiness::ReadinessProbe;
use crate::docker_engine::DockerEngineClient;
use crate::docker_lifecycle::DockerLifecycle;
use crate::docker_provider::{DockerPlacement, DockerProviderError};
use crate::kubernetes_http_fixture::{Fixture, Reply};
use nanofaas_protocol::FunctionSpec;
use serde_json::{Value, json};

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
        true,
    )
    .expect("lifecycle manager")
}

fn pull_response() -> ResponseSpec {
    ResponseSpec::json(200, r#"{"status":"Pulled"}"#)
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

#[tokio::test]
async fn failed_catalog_save_after_delete_reconciles_before_restoring_availability() {
    use crate::catalog::test_hooks::FaultPoint;
    use crate::catalog_coordinator::MutationError;
    use crate::{AppState, Config};
    use std::{path::PathBuf, sync::Arc};

    struct CatalogFile(PathBuf);

    impl Drop for CatalogFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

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
        let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
        DockerLifecycle::from_config(&settings, Some(OsStr::new(&host))).await,
        Err(DockerProviderError::Identity(_))
    ));

    settings.namespace = None;
    settings.readiness_timeout = Duration::MAX;
    assert!(matches!(
        DockerLifecycle::from_config(&settings, Some(OsStr::new(&host))).await,
        Err(DockerProviderError::InvalidSpec(message)) if message.contains("readiness-timeout")
    ));
    settings.readiness_timeout = Duration::from_secs(20);

    for bad_host in [
        OsStr::new("tcp://127.0.0.1:2375"),
        OsStr::new("unix://docker.sock"),
        OsStr::from_bytes(b"unix:///tmp/\xff.sock"),
    ] {
        assert!(matches!(
            DockerLifecycle::from_config(&settings, Some(bad_host)).await,
            Err(DockerProviderError::InvalidSpec(message)) if message.contains("DOCKER_HOST")
        ));
    }
    assert!(fake.requests().is_empty());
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
        .provision(&ordinary, 1, None)
        .await
        .expect("ordinary provision");
    let result_b = lifecycle
        .provision(&one_shot, 1, None)
        .await
        .expect("one-shot provision");
    assert_eq!(lifecycle.backend_id(), "container-local");
    assert_eq!(lifecycle.tracked_count(), 2);
    let before = fake.requests().len();
    assert!(lifecycle.provision(&ordinary, -1, None).await.is_err());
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
            .provision(&one_shot, 1, None)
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
        .reconcile(&one_shot, 1, None, &prefix)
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
    for wrong_prefix in ["", " ", other_prefix.as_str()] {
        assert!(matches!(
            recovered.reconcile(&one_shot, 1, None, wrong_prefix).await,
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
        .reconcile(&one_shot, 1, None, &prefix)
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
async fn restart_adopts_and_deletes_a_legacy_catalog_identity() {
    let legacy_prefix = "nanofaas-echo";
    let fake = FakeDocker::start(vec![
        version_response(),
        running_replica("legacy-id", legacy_prefix),
        ResponseSpec::inspected_timeout(1000),
        running_replica("legacy-id", legacy_prefix),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let lifecycle = manager(&fake, &runtime).await;
    let function = spec("echo", false);

    let result = lifecycle
        .reconcile(&function, 1, None, legacy_prefix)
        .await
        .unwrap();
    assert_eq!(
        result.deployment_objects["containerNamePrefix"],
        legacy_prefix
    );
    lifecycle
        .deprovision(&function, legacy_prefix)
        .await
        .unwrap();
    assert_eq!(lifecycle.tracked_count(), 0);

    let requests = fake.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[4].method, "DELETE");
    assert_eq!(requests[4].path, "/v1.44/containers/legacy-id?force=1");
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
    lifecycle
        .provision(&spec_a, 1, None)
        .await
        .expect("provision a");
    lifecycle
        .provision(&spec_b, 1, None)
        .await
        .expect("provision b");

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
        .provision(&spec_a, 1, None)
        .await
        .expect_err("start failure without cleanup ownership");
    assert_eq!(
        lifecycle.tracked_count(),
        0,
        "a vacant failed registration leaves no function-map entry"
    );

    let error = lifecycle
        .provision(&spec_b, 1, None)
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

fn generation_of(state: &crate::AppState, name: &str) -> crate::generation::FunctionGeneration {
    let crate::registry::DispatchLookup::Available(_, generation) = state.dispatch_lookup(name)
    else {
        panic!("registered function is not dispatchable");
    };
    crate::generation::FunctionGeneration::new(name, generation).unwrap()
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
        pull_response(),
        create_response("wake-one"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        pull_response(),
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
    let state = AppState::new_with_container_provider(
        config,
        Arc::new(manager(&fake, &runtime).await),
        None,
    )
    .await
    .unwrap();
    let catalog = state
        .invocation()
        .wake_up_catalog
        .get()
        .and_then(std::sync::Weak::upgrade)
        .unwrap();
    let deadline = || Instant::now() + Duration::from_secs(2);
    state.register_function(function).await.unwrap();
    let old = generation_of(&state, "echo");
    assert_eq!(catalog.wake_up_target(&old), Some((0, None)));
    state.remove_function("echo").await.unwrap();
    state.register_function(replacement).await.unwrap();
    assert!(catalog.wake_up(&old, deadline()).await.is_err());
    assert_eq!(state.replica_counts("echo").await.unwrap(), (0, 0));
    assert_eq!(fake.requests().len(), 2);

    let current = generation_of(&state, "echo");
    state.scale_function("echo", 2).await.unwrap();
    catalog.wake_up(&current, deadline()).await.unwrap();
    assert_eq!(state.replica_counts("echo").await.unwrap(), (2, 2));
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
    let blocked_dispatch = capacity.try_acquire_direct("echo", 2).is_none();
    let arrived_during_save = invocation.admit_execution("echo", current.id, 0);
    pause.release();
    stopped_at_save.unwrap();
    assert!(
        blocked_dispatch,
        "dispatch must wait while zero is being committed"
    );
    let admitted = arrived_during_save.unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(state.replica_counts("echo").await.unwrap(), (0, 0));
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
    assert_eq!(fake.requests().len(), 16);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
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
        pull_response(),
        create_response("second"),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    for _ in 0..2 {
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
            "strategy": "INTERNAL", "minReplicas": 1, "maxReplicas": 3
        }))
        .unwrap(),
    );
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(
        config,
        Arc::new(manager(&fake, &runtime).await),
        None,
    )
    .await
    .unwrap();
    state.register_function(function).await.unwrap();
    state.scale_function("echo", 2).await.unwrap();
    assert_eq!(state.replica_counts("echo").await.unwrap(), (2, 2));
    state.start_background();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if state.replica_counts("echo").await.unwrap() == (1, 1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("periodic autoscaler should apply positive replica target");
    assert_eq!(fake.requests().len(), 8);
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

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
        pull_response(),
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
    let state = AppState::new_with_container_provider(config, provider, None)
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

fn echo_auction(
    generation: u64,
    replicas: i32,
    epoch: i64,
    ends_at: i128,
) -> crate::offload_auction_state::AuctionState {
    use crate::offload_auction_state::{AuctionEpoch, AuctionState, FunctionVersion};
    use crate::offload_solver::{Function, LocalProblem, LocalReplicaSolver, Model, SolveLimits};
    use std::{collections::BTreeMap, sync::Arc};

    let generation = i64::try_from(generation).unwrap();
    let problem = LocalProblem {
        model: Model::Lsp,
        memory_capacity_mib: i64::from(replicas),
        functions: vec![Function {
            id: "echo".into(),
            load: f64::from(replicas),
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
        }],
    };
    let solver = LocalReplicaSolver::new(|| 0);
    let limits = SolveLimits::new(1_000, 10_000, 100).unwrap();
    let solution = solver.solve(&problem, &limits);
    AuctionState::open(
        AuctionEpoch {
            node: "edge".into(),
            incarnation: "edge-run".into(),
            epoch,
            start: 0,
            end: ends_at,
            revision: 1,
        },
        Arc::new(BTreeMap::new()),
        problem,
        vec![FunctionVersion {
            version: "v1".into(),
            generation,
        }],
        &solution,
    )
    .unwrap()
}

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

fn routes_from_observation(generation: u64, replicas: i32) -> (f64, f64) {
    use crate::offload_routing_plan::{ReplicaObservation, prepare_local};
    use std::collections::BTreeMap;

    let (auction, readiness) = finalized_echo_auction(generation, 1);
    let observed = BTreeMap::from([(
        "echo",
        ReplicaObservation {
            ready: replicas,
            generation: i64::try_from(generation).unwrap(),
        },
    )]);
    let forecast = BTreeMap::from([("echo", 1.0)]);
    let plan = prepare_local(&auction, &readiness, &observed, &forecast).unwrap();
    let route = &plan.local_plan().functions["echo"];
    (route.local_rate, route.cloud_rate)
}

fn negotiate_echo(
    generation: u64,
    replicas: i32,
    epoch: i64,
    session: &str,
    start: tokio::time::Instant,
    period: std::time::Duration,
) -> crate::offload_coordinator::EpochCoordinator {
    use crate::offload_auction_state::SellerPrices;
    use crate::offload_bids::BidOptions;
    use crate::offload_coordinator::{EpochCoordinator, LogicalEpochStart, Progress};
    use crate::offload_round_inbox::RoundEpoch;
    use crate::offload_solver::{LocalReplicaSolver, SolveLimits};
    let ends_at = i128::try_from(period.as_nanos()).unwrap();
    let mut coordinator = EpochCoordinator::open(
        echo_auction(generation, replicas, epoch, ends_at),
        RoundEpoch {
            epoch,
            starts_at: 0,
            ends_at,
            quantum: 1.0,
            session: Some(session.into()),
            max_rounds: 1,
            deadline: i64::MAX,
        },
        1,
        BidOptions::new(0.01, 0.0, 0.0, false).unwrap(),
        SellerPrices::new(0.0, 0.0).unwrap(),
        Some(LogicalEpochStart {
            origin: start,
            started: start,
            activation_delay: std::time::Duration::from_secs(5),
            auction_budget: std::time::Duration::from_secs(1),
        }),
    )
    .unwrap();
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

#[tokio::test]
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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

    epoch.open_local(&state).await.unwrap();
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

#[cfg(all(feature = "forecasting", offload_profiles))]
#[tokio::test]
async fn docker_one_shot_prepares_and_activates_from_http() {
    exercise_one_shot_http(crate::config::ForecastProvider::Oracle, false).await;
}

#[cfg(all(feature = "forecasting", offload_profiles))]
fn one_shot_recipe_clock() -> crate::offload_epoch_lifecycle::ClockHealth {
    crate::offload_epoch_lifecycle::ClockHealth::new(
        jiff::SignedDuration::from_millis(100),
        jiff::SignedDuration::from_secs(300),
    )
    .unwrap()
}

#[cfg(all(feature = "forecasting", offload_profiles))]
#[tokio::test]
async fn docker_one_shot_uses_local_fallback_when_ewma_has_no_samples() {
    exercise_one_shot_http(crate::config::ForecastProvider::Ewma, false).await;
}

#[cfg(all(feature = "forecasting", offload_profiles))]
#[tokio::test]
async fn docker_one_shot_arms_activates_and_disarms_scheduled_v2() {
    exercise_one_shot_http(crate::config::ForecastProvider::Oracle, true).await;
}

#[cfg(all(feature = "forecasting", offload_profiles))]
async fn exercise_one_shot_http(
    forecast_provider: crate::config::ForecastProvider,
    scheduled: bool,
) {
    use crate::config::{ForecastProvider, ForecastingConfig};
    use crate::forecast_oracle::{OracleEntry, OracleTrace};
    use crate::offload_epoch_lifecycle::{
        LogicalEpochService, LogicalEpochs, PeerContact, ScheduleTransport,
    };
    use crate::{AppState, Config};
    use aws_lc_rs::digest::{SHA256, digest};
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
    let provider = Arc::new(manager(&fake, &runtime).await);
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
        "../../../../tools/java-oracles/one-shot-service-profiles/profile.json"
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
    let state = AppState::new_with_container_provider(config, provider, None)
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let generation = generation_of(&state, "f").id;
    let profile_bytes = serde_json::to_vec(&profile).unwrap();
    let hash: String = digest(&SHA256, &profile_bytes)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    state
        .offload_profiles()
        .replace("profile", 0, &format!("sha256:{hash}"), &profile_bytes)
        .unwrap();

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
        "../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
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
    assert_eq!(
        post(0, "prepare", window(1)).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    let before = fake.requests().len();
    let staged = data(post(0, "prepare", window(0)).await.unwrap()).await;
    assert_eq!(staged["status"], "NEGOTIATED");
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

    let staged = data(post(1, "prepare", window(1)).await.unwrap()).await;
    assert_eq!(staged["status"], "NEGOTIATED");
    if local_fallback {
        endpoint_owner.send_replace(Some(PeerContact {
            incarnation: "edge-next".into(),
            ..local.clone()
        }));
    } else {
        *scope.write().unwrap() = Arc::new(advertised_neighbor.clone());
    }
    let before = fake.requests().len();
    let refused = data(post(1, "activate", Value::Null).await.unwrap()).await;
    assert_eq!(refused["status"], "FAILED");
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
#[cfg(all(feature = "forecasting", offload_profiles))]
async fn docker_one_shot_freezes_uploaded_profile_and_app_forecast() {
    use crate::config::{ForecastProvider, ForecastingConfig};
    use crate::forecast_oracle::{OracleEntry, OracleTrace};
    use crate::offload_actuation::ActivationStatus;
    use crate::offload_configured_epoch::{ConfiguredEpoch, StartError};
    use crate::offload_coordinator::Progress;
    use crate::offload_epoch_input::InputError;
    use crate::offload_epoch_lifecycle::{InvocationRoute, LogicalEpochService, LogicalEpochs};
    use crate::offload_p2p_ingress::{AuctionIngress, READY_TOPIC, TOPIC};
    use crate::offload_round_inbox::{InboundPeer, Receipt};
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
        "../../../../tools/java-oracles/one-shot-service-profiles/profile.json"
    ))
    .unwrap();
    let expected_input_hash =
        "sha256:43258cff783fe7036d8a43033f830adfc60ec037382473548ac742b888292777";
    profile["functions"][0]["inputHash"] = expected_input_hash.into();
    let image = profile["functions"][0]["imageDigest"].as_str().unwrap();
    let function: FunctionSpec = serde_json::from_value(json!({
        "name": "f", "image": format!("runner@{image}"), "executionMode": "DEPLOYMENT",
        "runtimeMode": "HTTP", "concurrency": 8, "timeoutMs": 1000,
        "env": {"NANOFAAS_MAX_CONCURRENT_HANDLERS": "1", "NANOFAAS_ONE_SHOT_PROFILE": "true"},
        "resources": {"requests": {"cpu": 1, "memoryMiB": 1}, "limits": {"cpu": 1, "memoryMiB": 1}},
        "scalingConfig": {"concurrencyControl": {"mode": "STATIC_PER_POD", "targetInFlightPerPod": 1}}
    })).unwrap();
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
            "../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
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
        body["memoryCapacityMiB"] = 8.into();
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
    let mut over_budget = settings(true, target.id);
    over_budget.max_operational_fraction = 0.49;
    assert_eq!(
        state.configure_one_shot_inputs(0, over_budget, true),
        Err(InputError::Settings(SettingsError::Invalid))
    );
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
        Err(StartError::Solver(SolveStatus::SizeLimit))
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
            edge_ingress.route(|p| p.id == "neighbor", peer_timeout),
            edge_readiness.readiness_route(|p| p.id == "neighbor", peer_timeout),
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
            neighbor_ingress.route(|p| p.id == "edge", peer_timeout),
            neighbor_readiness.readiness_route(|p| p.id == "edge", peer_timeout),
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
        Arc::new(crate::p2p_endpoint::Endpoint::new("edge", "edge-run", "http://edge").unwrap());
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
    assert_eq!(fake.requests().len(), 4);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(select(), Ok(None));
    assert!(!fence.admit(&target, || panic!("expired route sent an invocation")));
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "forecasting", offload_profiles))]
#[tokio::test]
async fn docker_one_shot_v1_handoff_keeps_the_reserved_window_and_protocol() {
    use crate::offload_actuation::LegacyWindow;
    use crate::offload_auction_state::SellerPrices;
    use crate::offload_bids::BidOptions;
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
            .confirm_v1(&state, 1, window, &mut readiness_inbox, &no_peer, || false)
            .await
            .is_err()
    );
    assert!(lifecycle.legacy_publication_window().is_none());
    let outcome = lifecycle
        .confirm_v1(&state, 1, window, &mut readiness_inbox, &no_peer, || true)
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
        pull_response(),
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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

    epochs
        .stage(
            &state,
            negotiate_echo(target.id, 2, 2, "session", Instant::now(), period),
            forecasts,
            false,
            None,
        )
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
    let stale_generation = select(generation + 1, Origin::Original);
    pause.release();
    assert!(route_withdrawn);
    assert!(dispatch_paused);
    assert_eq!(transition, Ok(Some(InvocationRoute::Local(2))));
    assert_eq!(delayed_neighbor, Ok(Some(InvocationRoute::Local(2))));
    assert_eq!(early_neighbor, Err(RouteError::AssignmentAbsent));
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
    assert_eq!(fake.requests().len(), 7);
    assert_eq!(capacity.generation_state(&target).unwrap().in_flight, 1);
    assert!(epochs.drain(&state).await.is_err());
    assert!(epochs.router().is_none());
    assert_eq!(select(generation, Origin::Original), Ok(None));
    drop(occupied);
    epochs.drain(&state).await.unwrap();
    assert_eq!(fake.requests().len(), 9);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_one_shot_service_completes_after_the_last_activation_waiter_disconnects() {
    exercise_one_shot_owner_shutdown(false).await;
}

#[cfg(offload_one_shot)]
#[tokio::test]
async fn docker_one_shot_server_joins_owner_when_the_final_drain_fails() {
    exercise_one_shot_owner_shutdown(true).await;
}

async fn exercise_one_shot_owner_shutdown(_terminal: bool) {
    use crate::catalog_coordinator::TestPause;
    use crate::offload_actuation::ActivationStatus;
    use crate::offload_epoch_lifecycle::{InvocationRoute, LogicalEpochService, LogicalEpochs};
    use crate::offload_router::Origin;
    use crate::{AppState, Config};
    use std::{collections::BTreeMap, sync::Arc, time::Duration};
    use tokio::time::Instant;
    #[cfg(all(feature = "forecasting", offload_profiles))]
    use tower::ServiceExt;

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        pull_response(),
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
        #[cfg(all(feature = "forecasting", offload_profiles))]
        one_shot_recipe_clock(),
        #[cfg(all(feature = "forecasting", offload_profiles))]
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
    #[cfg(all(feature = "forecasting", offload_profiles))]
    let admin = service.administrative_routes(
        crate::offload_epoch_lifecycle::PeerContact {
            incarnation: "edge-run".into(),
            invocation_uri: None,
        },
        Arc::default,
    );
    #[cfg(all(feature = "forecasting", offload_profiles))]
    let activate_http = |session, epoch| {
        admin.clone().oneshot(
            axum::http::Request::post(format!(
                "/v1/admin/offload/one-shot/sessions/{session}/epochs/{epoch}/activate"
            ))
            .body(axum::body::Body::empty())
            .unwrap(),
        )
    };
    #[cfg(all(feature = "forecasting", offload_profiles))]
    assert_eq!(
        activate_http("wrong-session", 1).await.unwrap().status(),
        axum::http::StatusCode::CONFLICT
    );

    let pause = TestPause::new();
    state.arm_catalog_pause(Arc::clone(&pause));
    {
        #[cfg(not(all(feature = "forecasting", offload_profiles)))]
        let activate = service.activate("session", 1);
        #[cfg(all(feature = "forecasting", offload_profiles))]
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
    #[cfg(all(feature = "forecasting", offload_profiles))]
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
    #[cfg(all(feature = "forecasting", offload_profiles))]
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
    assert_eq!(fake.requests().len(), 7);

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
    #[cfg(all(feature = "forecasting", offload_profiles))]
    assert_eq!(
        activate_http("session", 1).await.unwrap().status(),
        axum::http::StatusCode::CONFLICT
    );
    #[cfg(all(feature = "forecasting", offload_profiles))]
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
        assert_eq!(fake.requests().len(), 7);
    }
    let occupied = capacity.try_acquire_direct("echo", 2).unwrap();
    #[cfg(offload_one_shot)]
    if _terminal {
        state.begin_shutdown_with_catalog(false);
        state.join_invocation_owners().await.unwrap();
        assert!(service.shutdown_final().await.is_err());
        assert_eq!(select(), Ok(None));
        assert!(service.shutdown().await.is_ok());
        assert_eq!(fake.requests().len(), 7);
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
    assert_eq!(fake.requests().len(), 9);
    state.close_catalog();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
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
        pull_response(),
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
    assert_eq!(fake.requests().len(), 8);
    epochs.drain(&state).await.unwrap();
    assert_eq!(fake.requests().len(), 9);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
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
        pull_response(),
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
    let in_flight = capacity.try_acquire_direct("echo", 1).unwrap();
    tokio::time::pause();
    tokio::time::advance(expiry - tokio::time::Instant::now()).await;
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 2, 1, lease_deadline())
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
                .prepare_one_shot_replicas(target, 2, 1, deadline)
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
            .prepare_one_shot_replicas(target.clone(), 2, 1, lease_deadline())
            .await
            .is_err()
    );
    assert_eq!(fake.requests().len(), 5);
    assert!(!capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "failed-drain", 1).is_none());
    assert!(state.scale_function("echo", 1).await.is_err());

    let second = state
        .prepare_one_shot_replicas(target.clone(), 2, 1, lease_deadline())
        .await
        .unwrap();
    let requests = fake.requests();
    assert_eq!(requests.len(), 9);
    assert!(requests[4..6].iter().all(|request| {
        request.method == "DELETE" && request.path.contains("/containers/id-a")
    }));
    assert_eq!(second.status.ready_replicas, 1);
    assert!(state.publish_one_shot_replicas(first).await.is_err());
    state
        .release_one_shot_replicas(target.clone(), 1)
        .await
        .unwrap();
    assert!(!capacity.can_dispatch(&target));
    assert_eq!(notifications.load(Ordering::Relaxed), 0);
    state.publish_one_shot_replicas(second).await.unwrap();
    assert!(capacity.can_dispatch(&target));
    assert_eq!(notifications.load(Ordering::Relaxed), 1);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_one_shot_expiry_during_catalog_save_keeps_admission_closed() {
    use crate::catalog_coordinator::TestPause;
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
    let later = state
        .prepare_one_shot_replicas(target.clone(), 2, 0, deadline)
        .await
        .unwrap();
    assert_eq!(later.status.ready_replicas, 0);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(state.publish_one_shot_replicas(later).await.is_err());
    state.release_one_shot_replicas(target, 2).await.unwrap();
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

fn lease_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_secs(60)
}

#[tokio::test]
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&lifecycle), None)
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
            routes_from_observation(generation.id, status.ready_replicas),
            rates
        );
    }
    drop(lease);
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_one_shot_discards_a_probe_after_re_registration() {
    use crate::generation::FunctionGeneration;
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
    let state = AppState::new_with_container_provider(config, provider, None)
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
async fn docker_one_shot_pause_preserves_leases_and_rejects_stale_resume() {
    use crate::docker_provider::ResumeAdmission::{RequireIdle, RetainOccupied};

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
        lifecycle
            .provision(&spec(name, true), 1, None)
            .await
            .unwrap();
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
async fn docker_one_shot_pause_rejects_an_old_membership_capability() {
    use crate::docker_provider::ResumeAdmission::{RequireIdle, RetainOccupied};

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
    let function = spec("echo", true);
    lifecycle.provision(&function, 1, None).await.unwrap();
    let old = lifecycle.pause_one_shot_admission("echo").unwrap();
    lifecycle.set_replicas(&function, 2, None).await.unwrap();
    assert!(!lifecycle.resume_one_shot_admission("echo", &old, RetainOccupied));
    assert!(lifecycle.acquire("echo", "new", 1).is_none());
    let current = lifecycle.pause_one_shot_admission("echo").unwrap();
    assert!(lifecycle.resume_one_shot_admission("echo", &current, RequireIdle));
    assert!(lifecycle.acquire("echo", "new", 1).is_some());
    lifecycle.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn docker_one_shot_pause_invalidates_in_flight_ready_observation() {
    use crate::docker_provider::ResumeAdmission::RequireIdle;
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
    lifecycle
        .provision(&spec("echo", true), 1, None)
        .await
        .unwrap();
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

#[tokio::test]
async fn docker_one_shot_epoch_owns_resize_through_cancellation_and_publication() {
    use crate::catalog_coordinator::TestPause;
    use crate::{AppState, Config};
    use std::{sync::Arc, time::Duration};

    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-a"),
        ResponseSpec::empty(204),
        pull_response(),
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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
        7,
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

#[tokio::test]
async fn docker_one_shot_epoch_keeps_failed_resize_fenced_for_retry() {
    use crate::{AppState, Config};
    use std::sync::Arc;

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
    let path = fake.socket().with_extension("json");
    let config = Config {
        catalog_path: path.clone(),
        ..Config::default()
    };
    let mut function = spec("echo", true);
    function.concurrency = Some(2);
    let function =
        crate::resolve::resolve(function, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
        .await
        .unwrap();
    state.register_function(function).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    assert!(
        state
            .prepare_one_shot_replicas(target.clone(), 1, 2, lease_deadline())
            .await
            .is_err()
    );
    assert!(!capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "blocked", 1).is_none());
    let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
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

    let held = capacity.try_acquire_direct("echo", 2).unwrap();
    assert!(
        state
            .release_one_shot_replicas(target.clone(), 1)
            .await
            .is_err()
    );
    assert!(!capacity.can_dispatch(&target));
    assert!(provider.acquire("echo", "blocked-on-release", 1).is_none());
    drop(held);

    state
        .release_one_shot_replicas(target.clone(), 1)
        .await
        .unwrap();
    assert!(capacity.can_dispatch(&target));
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
    state.scale_function("echo", 0).await.unwrap();
    let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        0
    );
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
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
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider), None)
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

#[cfg(feature = "container-deployment-provider")]
#[path = "docker_offload_native.rs"]
mod native_offload;
