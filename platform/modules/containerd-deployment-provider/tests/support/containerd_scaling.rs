//! Native ordinary containerd scaling through the real HTTP API and the
//! unchanged SDK wire contract. The catalog's desired count is the only
//! desired state and the version-2 attempt record is the only identity
//! authority. The fixture starts at zero, grows to two with dispatch across
//! both exact attempts, shrinks to one preserving the retained attempt's
//! index/PID/token and routing, then scales to zero while the function stays
//! registered and invocation returns HTTP 503.

use std::{collections::BTreeSet, path::Path, sync::Arc};

use axum::{body::Body, http::Request};
use nanofaas_containerd::{ContainerRecord, Task, TaskStatus, connect_version};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::{
    AppState, Config,
    catalog::{Catalog, CatalogEntry, CatalogLimits, test_hooks::FaultPoint},
    containerd_lifecycle::{ContainerdConfig, recover_desired_membership},
    containerd_recovery::{AttemptIntent, AttemptPhase, AttemptRecord, read},
    containerd_replica::owner,
    deployment_result::CONTAINERD_BACKEND_ID,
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

async fn put_replicas(router: &axum::Router, name: &str, replicas: i32) -> (u16, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::put(format!("/v1/functions/{name}/replicas"))
                .header("content-type", "application/json")
                .body(Body::from(json!({"replicas": replicas}).to_string()))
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

async fn assert_replica_counts(router: &axum::Router, name: &str, desired: i32, ready: i32) {
    let response = router
        .clone()
        .oneshot(
            Request::get(format!("/v1/functions/{name}/replicas"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 200, "{}", String::from_utf8_lossy(&body));
    let counts: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        counts,
        json!({"name": name, "desiredReplicas": desired, "readyReplicas": ready})
    );
}

async fn invoke(router: &axum::Router, name: &str, seed: i32) -> (u16, Value) {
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
    (status, serde_json::from_slice(&body).unwrap())
}

async fn shutdown(state: AppState) {
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
}

async fn running_pid(
    client: &nanofaas_containerd::Client,
    namespace: &str,
    attempt: &AttemptRecord,
    timeout: std::time::Duration,
) -> u32 {
    let namespace = namespace.parse().unwrap();
    let metadata = ContainerRecord::new(
        &namespace,
        &attempt.identity.container_id,
        &attempt.identity.snapshot_key,
        owner(attempt.identity.token),
    )
    .unwrap();
    assert!(
        metadata
            .observe_owned(client, timeout)
            .await
            .unwrap()
            .is_some(),
        "the catalog token must own the exact container metadata"
    );
    let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
    let observation = task
        .observe(client, timeout)
        .await
        .unwrap()
        .expect("published replica has a running task");
    assert_eq!(observation.status, TaskStatus::Running);
    observation.pid
}

async fn assert_task_gone(
    client: &nanofaas_containerd::Client,
    namespace: &str,
    attempt: &AttemptRecord,
    timeout: std::time::Duration,
) {
    let namespace = namespace.parse().unwrap();
    let metadata = ContainerRecord::new(
        &namespace,
        &attempt.identity.container_id,
        &attempt.identity.snapshot_key,
        owner(attempt.identity.token),
    )
    .unwrap();
    assert!(
        metadata
            .observe_owned(client, timeout)
            .await
            .unwrap()
            .is_none(),
        "the departing attempt metadata must be removed"
    );
    let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
    assert!(
        task.observe(client, timeout).await.unwrap().is_none(),
        "the departing attempt task must be removed"
    );
}

async fn served_by(http: &reqwest::Client, endpoints: &[String], execution_id: &str) -> usize {
    let mut found = None;
    for (index, endpoint) in endpoints.iter().enumerate() {
        let base = endpoint.strip_suffix("/invoke").unwrap();
        let receipt = http
            .get(format!("{base}/runtime/executions/{execution_id}"))
            .send()
            .await
            .unwrap();
        if receipt.status().is_success() {
            let receipt: Value = serde_json::from_slice(&receipt.bytes().await.unwrap()).unwrap();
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
    found.expect("one verified replica owns the execution receipt")
}

async fn verify_missing_cni_address(
    router: &axum::Router,
    config: &ContainerdConfig,
    catalog: &Catalog,
    image: &str,
) {
    use std::{fs, os::unix::fs::PermissionsExt};

    let plugin = config.plugin_directory.join("fixture-no-address");
    let log = config.plugin_directory.join("no-address.log");
    fs::write(
        &plugin,
        r#"#!/bin/sh
set -eu
cat >/dev/null
printf '%s %s\n' "$CNI_COMMAND" "$CNI_CONTAINERID" >> "${0%/*}/no-address.log"
if [ "$CNI_COMMAND" = ADD ]; then
    printf '%s\n' '{"cniVersion":"1.0.0","ips":[]}'
fi
"#,
    )
    .unwrap();
    fs::set_permissions(&plugin, fs::Permissions::from_mode(0o700)).unwrap();
    let conflist = config.config_directory.join("00-no-address.conflist");
    fs::write(
        &conflist,
        serde_json::to_vec(&json!({
            "name": config.network_name,
            "cniVersion": "1.0.0",
            "plugins": [{"type": "fixture-no-address"}]
        }))
        .unwrap(),
    )
    .unwrap();

    let before = catalog.load(LIMITS).unwrap();
    let (status, response) = register(
        router,
        json!({
            "name": "containerd-no-address",
            "image": image,
            "executionMode": "DEPLOYMENT",
            "scalingConfig": {"minReplicas": 1}
        }),
    )
    .await;
    fs::remove_file(conflist).unwrap();
    assert_eq!(status, 500, "{response}");
    assert_eq!(catalog.load(LIMITS).unwrap(), before);

    let calls = fs::read_to_string(log).unwrap();
    let [add, del] = calls.lines().collect::<Vec<_>>().try_into().unwrap();
    let token = add.strip_prefix("ADD ").unwrap();
    assert_eq!(del.strip_prefix("DEL "), Some(token));
    let owner = u128::from_str_radix(token, 16).unwrap().to_be_bytes();
    let id = format!("nanofaas-{token}");
    assert!(
        !Path::new(&config.location.state_directory)
            .join(format!("{token}.netns"))
            .exists()
    );
    assert!(
        !Path::new(&config.location.receipt_directory)
            .join(format!("{token}.json"))
            .exists()
    );

    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    assert!(
        ContainerRecord::new(
            &namespace,
            &id,
            &id,
            crate::containerd_replica::owner(owner)
        )
        .unwrap()
        .observe_owned(&client, config.timeout)
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        Task::new(&namespace, &id)
            .unwrap()
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
}

pub(crate) async fn verify_scaling(fixture: &Path, config: Arc<ContainerdConfig>, image: &str) {
    // Keep the fault injection plugin in the disposable fixture, alongside the
    // real CNI binaries used by the healthy replicas.
    let mut config = (*config).clone();
    let plugins = fixture.join("scaling-plugins");
    std::fs::create_dir(&plugins).unwrap();
    for plugin in std::fs::read_dir(&config.plugin_directory).unwrap() {
        let plugin = plugin.unwrap();
        std::os::unix::fs::symlink(plugin.path(), plugins.join(plugin.file_name())).unwrap();
    }
    config.plugin_directory = plugins;
    let config = Arc::new(config);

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
    let path = fixture.join("containerd-scaling.json");
    let name = "containerd-scaling";
    let catalog = Catalog::new(path.clone());

    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());

    // Zero registration: durable Desired entry, no attempt, no endpoint.
    let (status, registered) = register(
        &router,
        json!({
            "name": name,
            "image": image,
            "executionMode": "DEPLOYMENT",
            "timeoutMs": 30_000,
            "concurrency": 1,
            "scalingConfig": {"minReplicas": 0, "maxReplicas": 3}
        }),
    )
    .await;
    assert_eq!(status, 201, "{registered}");
    assert_eq!(registered["deploymentBackend"], CONTAINERD_BACKEND_ID);
    assert!(registered["endpointUrl"].is_null());
    let DispatchLookup::Available(_, generation) = state.dispatch_lookup(name) else {
        panic!("zero replicas must keep a registered generation");
    };

    assert_replica_counts(&router, name, 0, 0).await;
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("zero registration must persist exactly one function");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(0));
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Desired);
    assert!(record.attempts.is_empty());

    // A rejected save before rename must not reach the daemon or image cache,
    // and replaying the same desired count must then succeed.
    let state_files = std::fs::read_dir(state_directory).unwrap().count();
    let receipts = std::fs::read_dir(receipt_directory).unwrap().count();
    state.arm_catalog_fault(FaultPoint::AfterFileSync);
    let (failed, _) = put_replicas(&router, name, 2).await;
    assert_eq!(failed, 503);
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("failed scale save must keep the registered function");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(0));
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert!(record.attempts.is_empty());
    assert_eq!(
        std::fs::read_dir(state_directory).unwrap().count(),
        state_files,
        "a rejected desired save must not start a runtime state path"
    );
    assert_eq!(
        std::fs::read_dir(receipt_directory).unwrap().count(),
        receipts,
        "a rejected desired save must not attach a network"
    );

    // Grow to two. Every exact identity is durable before launch.
    let (status, scaled) = put_replicas(&router, name, 2).await;
    assert_eq!(status, 200, "{scaled}");
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("growth must keep exactly one function");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(2));
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Desired);
    assert_eq!(record.attempts.len(), 2);
    let first = record.attempts.get(&1).expect("replica index 1").clone();
    let second = record.attempts.get(&2).expect("replica index 2").clone();
    assert_eq!(first.phase, AttemptPhase::Published);
    assert_eq!(second.phase, AttemptPhase::Published);
    assert_ne!(first.identity.token, second.identity.token);
    assert_ne!(first.identity.container_id, second.identity.container_id);
    let first_pid = running_pid(&client, &config.location.namespace, &first, config.timeout).await;
    let second_pid =
        running_pid(&client, &config.location.namespace, &second, config.timeout).await;
    assert_ne!(first_pid, second_pid);

    let members = recover_desired_membership(
        &config,
        &entry.deployment_metadata.deployment_objects,
        2,
        LIMITS.max_bytes,
    )
    .await
    .unwrap();
    let endpoints: Vec<String> = members
        .iter()
        .map(|member| member.endpoint.clone())
        .collect();
    assert_eq!(members.len(), 2);
    assert_ne!(endpoints[0], endpoints[1]);

    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout)
        .build()
        .unwrap();
    let mut served = BTreeSet::new();
    for seed in [81, 82, 83, 84] {
        let (status, invoked) = invoke(&router, name, seed).await;
        assert_eq!(status, 200, "{invoked}");
        assert_eq!(invoked["status"], "success");
        assert_eq!(invoked["output"], seed);
        let execution_id = invoked["executionId"].as_str().unwrap();
        served.insert(served_by(&http, &endpoints, execution_id).await);
    }
    assert_eq!(
        served,
        BTreeSet::from([0, 1]),
        "repeat invocations must use both verified endpoints"
    );

    verify_missing_cni_address(&router, &config, &catalog, image).await;
    assert_replica_counts(&router, name, 2, 2).await;
    let (status, invocation) = invoke(&router, name, 85).await;
    assert_eq!(status, 200, "{invocation}");
    assert_eq!(invocation["output"], 85);

    // Replaying the same converged count must not reserve or launch anything.
    let (status, replayed) = put_replicas(&router, name, 2).await;
    assert_eq!(status, 200, "{replayed}");
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("replayed scale must keep one function");
    };
    let replayed_record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(replayed_record.attempts.get(&1), Some(&first));
    assert_eq!(replayed_record.attempts.get(&2), Some(&second));
    assert_eq!(
        running_pid(&client, &config.location.namespace, &first, config.timeout).await,
        first_pid
    );
    assert_eq!(
        running_pid(&client, &config.location.namespace, &second, config.timeout).await,
        second_pid
    );

    // Hold a physical lease on index 2 while PUT lowers the saved target.
    // Index 1 must serve while the retiring slot still owns its task.
    let admission = state.invocation().containerd_admission.as_ref().unwrap();
    let first_lease = admission.acquire(name, "scale-lease-1", 1).unwrap();
    let second_lease = admission.acquire(name, "scale-lease-2", 1).unwrap();
    let (mut departing, kept) = if first_lease.endpoint_url() == endpoints[1] {
        (first_lease, second_lease)
    } else {
        (second_lease, first_lease)
    };
    assert_eq!(departing.endpoint_url(), endpoints[1]);
    assert!(departing.mark_dispatched());
    drop(kept);
    let shrinking = {
        let router = router.clone();
        tokio::spawn(async move { put_replicas(&router, name, 1).await })
    };
    tokio::time::timeout(config.timeout, async {
        loop {
            let entries = catalog.load(LIMITS).unwrap();
            if entries[0].deployment_metadata.desired_replicas == Some(1) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("PUT must persist the desired count before waiting for a physical lease");
    let (during, invoked) = invoke(&router, name, 90).await;
    assert_eq!(during, 200, "{invoked}");
    assert_eq!(invoked["output"], 90);
    assert_eq!(
        served_by(&http, &endpoints, invoked["executionId"].as_str().unwrap()).await,
        0
    );
    assert!(
        !shrinking.is_finished(),
        "PUT must wait for the departing lease"
    );
    assert_eq!(
        running_pid(&client, &config.location.namespace, &second, config.timeout).await,
        second_pid
    );
    // Java's ordinary provider reports the replicas it still tracks while
    // the catalog already contains the smaller requested target.
    assert_replica_counts(&router, name, 2, 2).await;
    drop(departing);
    let (status, shrunk) = shrinking.await.unwrap();
    assert_eq!(status, 200, "{shrunk}");
    assert!(matches!(
        state.dispatch_lookup(name),
        DispatchLookup::Available(_, live) if live == generation
    ));
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("shrink must keep one function");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(1));
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Desired);
    assert_eq!(record.attempts.len(), 1);
    let retained = record.attempts.get(&1).expect("retained replica index 1");
    assert_eq!(retained.phase, AttemptPhase::Published);
    assert_eq!(retained.identity.token, first.identity.token);
    assert_eq!(retained.identity.container_id, first.identity.container_id);
    assert_eq!(retained.identity.snapshot_key, first.identity.snapshot_key);
    assert_eq!(retained.identity.lease_id, first.identity.lease_id);
    assert_eq!(
        running_pid(
            &client,
            &config.location.namespace,
            retained,
            config.timeout
        )
        .await,
        first_pid,
        "the retained replica must keep its original PID"
    );
    assert_task_gone(&client, &config.location.namespace, &second, config.timeout).await;

    let retained_members = recover_desired_membership(
        &config,
        &entry.deployment_metadata.deployment_objects,
        1,
        LIMITS.max_bytes,
    )
    .await
    .unwrap();
    let [retained_member] = retained_members.as_slice() else {
        panic!("shrink must publish exactly one ready member");
    };
    assert_eq!(retained_member.endpoint, endpoints[0]);
    let (status, invoked) = invoke(&router, name, 91).await;
    assert_eq!(status, 200, "{invoked}");
    assert_eq!(invoked["status"], "success");
    assert_eq!(invoked["output"], 91);
    assert_eq!(
        served_by(
            &http,
            std::slice::from_ref(&retained_member.endpoint),
            invoked["executionId"].as_str().unwrap(),
        )
        .await,
        0,
        "the retained replica must serve the post-shrink invocation"
    );

    // Scale to zero: the function stays registered, no task remains and
    // invocation is refused with HTTP 503.
    let token = u128::from_be_bytes(first.identity.token);
    let receipt = Path::new(receipt_directory).join(format!("{token:032x}.json"));
    let withheld = fixture.join("withheld-live-shrink-receipt.json");
    std::fs::rename(&receipt, &withheld).unwrap();
    let (status, _) = put_replicas(&router, name, 0).await;
    std::fs::rename(&withheld, &receipt).unwrap();
    assert!(status >= 500, "an incomplete cleanup must return an error");
    let [retiring]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    assert_eq!(retiring.deployment_metadata.desired_replicas, Some(0));
    let retiring = read(
        &retiring.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(retiring.attempts[&1].identity, first.identity);
    assert_eq!(retiring.attempts[&1].phase, AttemptPhase::Replacing);
    assert_replica_counts(&router, name, 1, 0).await;

    let (status, zeroed) = put_replicas(&router, name, 0).await;
    assert_eq!(status, 200, "{zeroed}");
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("scale to zero must keep the function registered");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(0));
    assert!(entry.spec.endpoint_url.is_none());
    assert!(entry.deployment_metadata.effective_endpoint_url.is_none());
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Desired);
    assert!(record.attempts.is_empty());
    assert_task_gone(
        &client,
        &config.location.namespace,
        retained,
        config.timeout,
    )
    .await;

    let registered = state.list_functions();
    let current = registered
        .iter()
        .find(|function| function.name == name)
        .expect("scale to zero must not remove the function");
    assert!(current.endpoint_url.is_none());
    assert_eq!(
        current.deployment_backend.as_deref(),
        Some(CONTAINERD_BACKEND_ID)
    );

    let (status, refused) = invoke(&router, name, 92).await;
    assert_eq!(status, 503, "{refused}");
    assert_eq!(refused["error"]["code"], "RUNTIME_HANDLER_SATURATED");
    assert_eq!(refused["statusCode"], 503);

    // Replaying the zero target must remain a no-op success.
    let (status, replayed_zero) = put_replicas(&router, name, 0).await;
    assert_eq!(status, 200, "{replayed_zero}");
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("replayed zero scale must keep the function registered");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(0));
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert!(record.attempts.is_empty());

    // A template update replaces exact attempts once and preserves the desired count.
    assert_eq!(put_replicas(&router, name, 1).await.0, 200);
    let identity = || {
        let entries = catalog.load(LIMITS).unwrap();
        let metadata = &entries[0].deployment_metadata;
        assert_eq!(metadata.desired_replicas, Some(1));
        assert!(
            !metadata
                .deployment_objects
                .contains_key("containerdTemplateUpdate")
        );
        read(&metadata.deployment_objects, LIMITS.max_bytes)
            .unwrap()
            .unwrap()
            .attempts[&1]
            .identity
            .container_id
            .clone()
    };
    let original = identity();
    let mut applied = None;
    for _ in 0..2 {
        let request = Request::patch(format!("/v1/functions/{name}"))
            .header("content-type", "application/json")
            .body(Body::from(r#"{"env":{"REVISION":"two"}}"#))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status().as_u16(), 200);
        assert_replica_counts(&router, name, 1, 1).await;
        let new_id = identity();
        assert_ne!(original, new_id);
        assert_eq!(applied.get_or_insert_with(|| new_id.clone()), &new_id);
    }
    assert_eq!(put_replicas(&router, name, 0).await.0, 200);
    shutdown(state).await;
    std::fs::remove_file(path).unwrap();
}

/// The kernel's own values, for replicas that never restart.
pub(crate) async fn verify_limits(fixture: &Path, config: Arc<ContainerdConfig>, image: &str) {
    let namespace = &config.location.namespace;
    let socket = Path::new(&config.location.socket_path);
    let (client, _) = connect_version(socket, &namespace.parse().unwrap(), config.timeout)
        .await
        .unwrap();
    let path = fixture.join("containerd-limits.json");
    let catalog = Catalog::new(path.clone());
    let start = async || {
        let settings = Config {
            experimental_in_memory: false,
            catalog_path: path.clone(),
            ..Config::default()
        };
        AppState::new_with_containerd_provider(settings, Arc::clone(&config))
            .await
            .unwrap()
    };
    // PID, limits and CPU weight of each published replica.
    let replicas = async || {
        let entries = catalog.load(LIMITS).unwrap();
        let objects = &entries[0].deployment_metadata.deployment_objects;
        let record = read(objects, LIMITS.max_bytes).unwrap().unwrap();
        let mut replicas = Vec::new();
        for attempt in record.attempts.values() {
            let pid = running_pid(&client, namespace, attempt, config.timeout).await;
            let parent = config.cgroups_path.as_deref().unwrap();
            let cgroup = Path::new("/sys/fs/cgroup")
                .join(parent.trim_matches('/'))
                .join(&attempt.identity.container_id);
            let value = |file| std::fs::read_to_string(cgroup.join(file)).unwrap();
            let limits = ["cpu.max", "memory.max"].map(|file| value(file).trim().to_owned());
            replicas.push((pid, limits, value("cpu.weight")));
        }
        replicas
    };
    let request = async |router: &axum::Router, limits: Option<Value>| {
        let builder = Request::builder().uri("/v1/functions/containerd-limits/resources");
        let request = match limits {
            None => builder.body(Body::empty()),
            Some(limits) => builder
                .method("PUT")
                .header("content-type", "application/json")
                .body(Body::from(json!({"limits": limits}).to_string())),
        };
        let response = router.clone().oneshot(request.unwrap()).await.unwrap();
        let status = response.status().as_u16();
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        (status, serde_json::from_slice::<Value>(&body).unwrap())
    };

    let name = "containerd-limits";
    let state = start().await;
    let router = crate::api::router(state.clone());
    let function = json!({
        "name": name, "image": image, "executionMode": "DEPLOYMENT", "concurrency": 1,
        "resources": {"requests": {"cpu": 0.25}, "limits": {"cpu": 0.5, "memoryMiB": 128}},
        "scalingConfig": {"minReplicas": 2, "maxReplicas": 3}
    });
    let (status, registered) = register(&router, function).await;
    assert_eq!(status, 201, "{registered}");
    let born = replicas().await;
    assert_eq!(born.len(), 2);
    let max = |cpu: u32, memory: u32| [format!("{cpu} 100000"), (memory << 20).to_string()];
    assert!(
        born.iter()
            .all(|(_, limits, _)| *limits == max(50_000, 128))
    );
    let with_max = |cpu, memory| -> Vec<_> {
        let kept = born.iter().cloned();
        kept.map(|(pid, _, weight)| (pid, max(cpu, memory), weight))
            .collect()
    };

    let raised = json!({"cpu": 1.5, "memoryMiB": 256});
    assert_eq!(
        request(&router, Some(raised.clone())).await,
        (200, json!({"function": name, "limits": raised}))
    );
    assert_eq!(replicas().await, with_max(150_000, 256));
    let status = |limits: &Value, replicas, applied| json!({"function": name, "limits": limits, "replicas": replicas, "appliedReplicas": applied});
    assert_eq!(request(&router, None).await, (200, status(&raised, 2, 2)));

    // One task holds 16 MiB of page cache: it keeps all it has, the other one
    // gets the new limits.
    let cgroup = std::fs::read_to_string(format!("/proc/{}/cgroup", born[0].0)).unwrap();
    let cgroup = cgroup.trim().trim_start_matches("0::");
    let held = fixture.join("held");
    let script =
        r#"echo $$ > "/sys/fs/cgroup$0/cgroup.procs" && head -c 16777216 /dev/zero > "$1""#;
    let filled = std::process::Command::new("sh")
        .args(["-c", script, cgroup])
        .arg(&held)
        .status()
        .unwrap();
    assert!(filled.success());
    let lower = json!({"cpu": 1, "memoryMiB": 16});
    let (code, refused) = request(&router, Some(lower.clone())).await;
    assert_eq!(code, 503);
    let message = refused["message"].as_str().unwrap();
    assert!(
        message.contains("The limits of 1 of 2 replicas")
            && message.contains("too much for a limit of 16 MiB"),
        "{message}"
    );
    let mixed = [
        with_max(150_000, 256).swap_remove(0),
        with_max(100_000, 16).swap_remove(1),
    ];
    assert_eq!(replicas().await, mixed);
    assert_eq!(request(&router, None).await, (200, status(&lower, 2, 1)));
    std::fs::remove_file(&held).unwrap();
    assert_eq!(request(&router, Some(lower)).await.0, 200);
    assert_eq!(replicas().await, with_max(100_000, 16));
    assert_eq!(request(&router, Some(raised.clone())).await.0, 200);

    // A replica started later is born with the changed limits.
    assert_eq!(put_replicas(&router, name, 3).await.0, 200);
    let grown = replicas().await;
    assert_eq!(grown[..2], with_max(150_000, 256));
    assert_eq!(grown[2].1, max(150_000, 256));
    assert_eq!(put_replicas(&router, name, 2).await.0, 200);
    shutdown(state).await;

    // The server stopped after saving other limits and before applying them.
    let mut entries = catalog.load(LIMITS).unwrap();
    entries[0].deployment_metadata.desired_cpu = Some("0.75".parse().unwrap());
    entries[0].deployment_metadata.desired_memory_mib = Some(192);
    catalog.save(&entries, LIMITS).unwrap();
    let state = start().await;
    let router = crate::api::router(state.clone());
    assert_eq!(replicas().await, with_max(75_000, 192));
    let saved = json!({"cpu": 0.75, "memoryMiB": 192});
    assert_eq!(request(&router, None).await, (200, status(&saved, 2, 2)));
    assert_eq!(invoke(&router, name, 8).await.0, 200);

    assert_eq!(put_replicas(&router, name, 0).await.0, 200);
    shutdown(state).await;
    std::fs::remove_file(path).unwrap();
}
