//! Native multi-replica registration through the real HTTP API and the
//! unchanged SDK runtime. Zero desired replicas must not touch the daemon or
//! image cache; a desired count of two must persist both exact attempt
//! identities and route repeat invocations across both verified endpoints.

use std::{collections::BTreeSet, path::Path, sync::Arc};

use axum::{body::Body, http::Request};
use nanofaas_containerd_transport_probe::{ContainerRecord, Task, TaskStatus, connect_version};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::{
    AppState, Config,
    catalog::{Catalog, CatalogEntry, CatalogLimits},
    containerd_lifecycle::{ContainerdConfig, recover_desired_membership},
    containerd_recovery::{AttemptIntent, AttemptPhase, read},
    deployment_result::{CONTAINERD_ATTEMPT_RECORD_KEY, CONTAINERD_BACKEND_ID},
    registry::DispatchLookup,
};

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

async fn invoke(router: &axum::Router, name: &str, seed: i32) -> Value {
    let response = router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"input": {"iterations": 0, "working_set_bytes": 0, "seed": seed}})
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
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, 200, "{value}");
    value
}

async fn shutdown(state: AppState) {
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
}

pub(crate) async fn verify_multi_registration(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let state_directory = &config.location.state_directory;
    let receipt_directory = &config.location.receipt_directory;

    // Desired zero: one durable Desired entry with no attempts, no daemon or
    // image call and no dispatch pool.
    let zero_path = fixture.join("multi-registration-zero.json");
    let zero_name = "multi-registration-zero";
    let zero_state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: zero_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let zero_router = crate::api::router(zero_state.clone());
    let state_files = std::fs::read_dir(state_directory).unwrap().count();
    let receipts = std::fs::read_dir(receipt_directory).unwrap().count();
    let (status, registered) = register(
        &zero_router,
        json!({
            "name": zero_name,
            "image": "registry.invalid/nanofaas/probe:zero-must-not-pull",
            "executionMode": "DEPLOYMENT",
            "timeoutMs": 30_000,
            "concurrency": 1,
            "scalingConfig": {"minReplicas": 0, "maxReplicas": 3}
        }),
    )
    .await;
    assert_eq!(status, 201, "{registered}");
    assert_eq!(registered["name"], zero_name);
    assert_eq!(registered["effectiveExecutionMode"], "DEPLOYMENT");
    assert_eq!(registered["deploymentBackend"], CONTAINERD_BACKEND_ID);
    assert!(
        registered["endpointUrl"].is_null(),
        "zero desired replicas must not publish an endpoint"
    );
    assert!(
        registered["deploymentObjects"]
            .get(CONTAINERD_ATTEMPT_RECORD_KEY)
            .is_none(),
        "the private attempt record must not leak into the response"
    );
    assert_eq!(
        std::fs::read_dir(state_directory).unwrap().count(),
        state_files,
        "zero registration must not create a runtime state path"
    );
    assert_eq!(
        std::fs::read_dir(receipt_directory).unwrap().count(),
        receipts,
        "zero registration must not create a CNI receipt"
    );

    let zero_catalog = Catalog::new(zero_path.clone());
    let zero_entries = zero_catalog.load(LIMITS).unwrap();
    let [zero_entry] = zero_entries.as_slice() else {
        panic!("zero registration must persist exactly one function");
    };
    assert_eq!(zero_entry.deployment_metadata.desired_replicas, Some(0));
    assert!(zero_entry.spec.endpoint_url.is_none());
    assert!(
        zero_entry
            .deployment_metadata
            .effective_endpoint_url
            .is_none()
    );
    let zero_record = read(
        &zero_entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(zero_record.intent, AttemptIntent::Desired);
    assert!(zero_record.attempts.is_empty());

    let zero_invoke = zero_router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{zero_name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":0}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = zero_invoke.status().as_u16();
    let body = axum::body::to_bytes(zero_invoke.into_body(), 64 * 1024)
        .await
        .unwrap();
    let invocation: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, 503, "{invocation}");
    assert_eq!(invocation["error"]["code"], "RUNTIME_HANDLER_SATURATED");
    assert_eq!(invocation["statusCode"], 503);

    shutdown(zero_state).await;
    std::fs::remove_file(zero_path).unwrap();

    // Desired two: the actual POST must persist both exact indexed attempts
    // before launch, publish one Desired entry after readiness, and route
    // repeat invocations across both verified SDK replicas.
    let two_path = fixture.join("multi-registration-two.json");
    let name = "multi-registration-two";
    let receipts_before = std::fs::read_dir(receipt_directory).unwrap().count();
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: two_path.clone(),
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
            "timeoutMs": 30_000,
            "concurrency": 1,
            "scalingConfig": {"minReplicas": 2, "maxReplicas": 4}
        }),
    )
    .await;
    assert_eq!(status, 201, "{registered}");
    assert_eq!(registered["name"], name);
    assert_eq!(registered["effectiveExecutionMode"], "DEPLOYMENT");
    assert_eq!(registered["deploymentBackend"], CONTAINERD_BACKEND_ID);
    let published_endpoint = registered["endpointUrl"]
        .as_str()
        .expect("two ready replicas must publish an endpoint");
    assert!(
        published_endpoint.starts_with("http://") && published_endpoint.ends_with(":8080/invoke")
    );
    assert!(
        registered["deploymentObjects"]
            .get(CONTAINERD_ATTEMPT_RECORD_KEY)
            .is_none(),
        "the private attempt record must not leak into the response"
    );
    assert!(matches!(
        state.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));

    let catalog = Catalog::new(two_path.clone());
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("multi registration must persist exactly one function");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(2));
    assert_eq!(entry.spec.endpoint_url.as_deref(), Some(published_endpoint));
    assert_eq!(
        entry.deployment_metadata.effective_endpoint_url.as_deref(),
        Some(published_endpoint)
    );
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Desired);
    assert_eq!(record.attempts.len(), 2);
    let first = record.attempts.get(&1).expect("replica index 1");
    let second = record.attempts.get(&2).expect("replica index 2");
    assert_eq!(first.phase, AttemptPhase::Published);
    assert_eq!(second.phase, AttemptPhase::Published);
    assert_ne!(
        first.identity.token, second.identity.token,
        "each replica attempt needs its own exact token"
    );
    assert_ne!(first.identity.container_id, second.identity.container_id);

    // The persisted token must be the token that owns the live task metadata.
    for attempt in [first, second] {
        let metadata = ContainerRecord::new(
            &namespace,
            &attempt.identity.container_id,
            &attempt.identity.snapshot_key,
            attempt.identity.token,
        )
        .unwrap();
        assert!(
            metadata
                .observe_owned(&client, config.timeout)
                .await
                .unwrap()
                .is_some(),
            "the catalog token must own the exact container metadata"
        );
        let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
        assert_eq!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskStatus::Running
        );
    }

    let members = recover_desired_membership(
        &config,
        &entry.deployment_metadata.deployment_objects,
        2,
        LIMITS.max_bytes,
    )
    .await
    .unwrap();
    assert_eq!(members.len(), 2);
    let endpoints: Vec<String> = members
        .iter()
        .map(|member| member.endpoint.clone())
        .collect();
    assert_eq!(endpoints[0], published_endpoint);
    assert_ne!(endpoints[0], endpoints[1]);

    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout)
        .build()
        .unwrap();
    let mut served = BTreeSet::new();
    for seed in [61, 62, 63, 64] {
        let invoked = invoke(&router, name, seed).await;
        assert_eq!(invoked["status"], "success");
        assert_eq!(invoked["output"], seed);
        let execution_id = invoked["executionId"].as_str().unwrap();
        let mut found = None;
        for (index, endpoint) in endpoints.iter().enumerate() {
            let base = endpoint.strip_suffix("/invoke").unwrap();
            let receipt = http
                .get(format!("{base}/runtime/executions/{execution_id}"))
                .send()
                .await
                .unwrap();
            if receipt.status().is_success() {
                let receipt: Value =
                    serde_json::from_slice(&receipt.bytes().await.unwrap()).unwrap();
                assert_eq!(receipt["executionId"], execution_id);
                assert_eq!(receipt["dispatchAttempt"], "1");
                assert_eq!(receipt["state"], "RELEASED");
                assert!(
                    found.replace(index).is_none(),
                    "one execution reached both replicas"
                );
            } else {
                assert_eq!(receipt.status().as_u16(), 404);
            }
        }
        served.insert(found.expect("one verified replica owns the execution receipt"));
    }
    assert_eq!(
        served,
        BTreeSet::from([0, 1]),
        "repeat invocations must use both verified endpoints"
    );

    shutdown(state).await;
    let first_task = Task::new(&namespace, &first.identity.container_id).unwrap();
    let second_task = Task::new(&namespace, &second.identity.container_id).unwrap();
    let retained = first_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    let departing = second_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    let cgroup = |pid| std::fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap();
    assert_ne!(
        cgroup(retained.pid),
        cgroup(departing.pid),
        "replicas must have separate cgroups before their lifecycle can diverge"
    );
    let restart = async || {
        AppState::new_with_containerd_provider(
            Config {
                experimental_in_memory: false,
                catalog_path: two_path.clone(),
                ..Config::default()
            },
            Arc::clone(&config),
        )
        .await
        .unwrap()
    };

    // Interrupt a shrink after saving the desired count but before removing
    // the departing task. The next process must use that saved exact identity.
    let mut shrinking = entry.clone();
    shrinking.deployment_metadata.desired_replicas = Some(1);
    catalog.save(&[shrinking], LIMITS).unwrap();

    let token = u128::from_be_bytes(second.identity.token);
    let receipt = Path::new(receipt_directory).join(format!("{token:032x}.json"));
    let withheld = fixture.join("withheld-shrink-receipt.json");
    std::fs::rename(&receipt, &withheld).unwrap();
    let failed = restart().await;
    std::fs::rename(&withheld, &receipt).unwrap();
    assert!(matches!(
        failed.dispatch_lookup(name),
        DispatchLookup::Unavailable { .. }
    ));
    let [still_shrinking]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    assert_eq!(
        still_shrinking.deployment_metadata.desired_replicas,
        Some(1)
    );
    assert_eq!(
        read(
            &still_shrinking.deployment_metadata.deployment_objects,
            LIMITS.max_bytes
        )
        .unwrap()
        .unwrap(),
        record,
        "an interrupted cleanup must keep its exact durable identity for retry"
    );
    assert_eq!(
        first_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .as_ref(),
        Some(&retained)
    );
    shutdown(failed).await;

    let shrunk = restart().await;
    let [mut smaller]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let smaller_record = read(
        &smaller.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        smaller_record.attempts.keys().copied().collect::<Vec<_>>(),
        [1],
        "startup must finish the saved shrink"
    );
    assert_eq!(smaller_record.attempts[&1].identity, first.identity);
    assert_eq!(
        first_task.observe(&client, config.timeout).await.unwrap(),
        Some(retained)
    );
    assert!(
        second_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        invoke(&crate::api::router(shrunk.clone()), name, 65).await["output"],
        65
    );
    shutdown(shrunk).await;

    smaller.deployment_metadata.desired_replicas = Some(0);
    catalog.save(&[smaller], LIMITS).unwrap();
    let empty = restart().await;
    let [empty_entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let empty_record = read(
        &empty_entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(empty_record.intent, AttemptIntent::Desired);
    assert!(empty_record.attempts.is_empty());
    assert!(empty.get_function(name).unwrap().endpoint_url.is_none());
    shutdown(empty).await;
    for attempt in [first, second] {
        let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
        assert!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        std::fs::read_dir(receipt_directory).unwrap().count(),
        receipts_before
    );
    std::fs::remove_file(two_path).unwrap();
}
