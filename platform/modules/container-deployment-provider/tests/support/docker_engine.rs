//! Unix-socket fixtures for the private Docker Engine adapter foundation.
//!
//! The Java cases pinned in `tests/fixtures/local-provider/docker-engine.json`
//! drive request paths, bodies and lifecycle expectations. Local negative
//! fixtures cover failed pulls, malformed version bootstrap and bounded
//! responses. The opt-in native tests use an isolated Docker daemon.

use std::collections::BTreeMap;
use std::time::Duration;

#[path = "docker_provider.rs"]
mod docker_provider;

#[path = "docker_lifecycle.rs"]
mod docker_lifecycle;
#[cfg(all(feature = "forecasting", offload_one_shot))]
pub(crate) use docker_lifecycle::ManagedErrorWorker;

use crate::container_env::runtime_environment;
use crate::container_module::container_cleanup::cleanup_owned;
use crate::container_module::docker_engine::{
    DockerEngineClient, DockerEngineError, ReplicaAddressing, RunContainerSpec,
};
use crate::container_names::{ContainerIdentity, OwnedReplica};
use nanofaas_protocol::ResourceSpec;
use serde_json::{Value, json};
#[path = "../../../../../platform/control-plane/app/tests/support/docker_engine_fixture.rs"]
mod docker_engine_fixture;
use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};

const API_PREFIX: &str = "/v1.44";

async fn connect(server: &FakeDocker) -> DockerEngineClient {
    DockerEngineClient::connect(server.socket())
        .await
        .expect("negotiate the fake Docker API version")
}

#[tokio::test]
async fn image_inventory_keeps_untagged_images_and_leaves_the_engine_usable() {
    use crate::container_module::docker_runtime::DOCKER_IMAGE_INVENTORY_BYTES;
    use crate::deployment_result::ImageInventoryError;

    let images = r#"[{"Id":"sha256:abc","RepoTags":["<none>:<none>"],"RepoDigests":null},
        {"Id":"sha256:def","RepoTags":["cache:seed"],"RepoDigests":["cache@sha256:first","cache@sha256:second"]}]"#;
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, images),
        ResponseSpec::json(200, images),
        ResponseSpec::empty(500),
        ResponseSpec::json(200, "[{}]"),
        ResponseSpec::json(200, " ".repeat(DOCKER_IMAGE_INVENTORY_BYTES + 1)),
        ResponseSpec::json(200, "OK"),
        ResponseSpec::stalled(200, "[]", Duration::from_secs(1)),
    ])
    .await;
    let engine = connect(&fake).await;
    let budget = Duration::from_secs(2);
    let inventory = engine.image_inventory(budget, 2).await.unwrap();
    assert_eq!(inventory.len(), 2);
    assert!(inventory[0].references.is_empty());
    assert!(inventory[0].digest.is_none());
    assert_eq!(inventory[0].image_id.as_deref(), Some("sha256:abc"));
    assert_eq!(inventory[1].references, ["cache:seed"]);
    assert_eq!(inventory[1].digest.as_deref(), Some("cache@sha256:first"));
    assert!(matches!(
        engine.image_inventory(budget, 1).await,
        Err(ImageInventoryError::LimitExceeded)
    ));
    for _ in 0..2 {
        assert!(matches!(
            engine.image_inventory(budget, 2).await,
            Err(ImageInventoryError::Backend)
        ));
    }
    assert!(matches!(
        engine.image_inventory(budget, 2).await,
        Err(ImageInventoryError::LimitExceeded)
    ));
    engine.ping().await.unwrap();
    assert!(matches!(
        engine.image_inventory(Duration::from_millis(100), 2).await,
        Err(ImageInventoryError::Timeout)
    ));
    assert_eq!(fake.requests()[1].path, "/v1.44/images/json?all=1");
}

#[tokio::test]
#[ignore = "requires an isolated Docker daemon with a seeded image"]
async fn image_inventory_engine_and_cli_report_the_same_native_image_after_tagging() {
    use crate::cli_command::{CommandSpec, run};
    use crate::container_module::cli_container::CliContainerRuntime;
    use std::ffi::OsString;

    let (engine, image) = native_engine().await;
    let cli = CliContainerRuntime::new("docker");
    let budget = Duration::from_secs(5);
    let tag = format!("nanofaas-inventory-probe-{}:local", std::process::id());
    let has_tag = |entries: &[crate::deployment_result::NodeImage]| {
        entries.iter().any(|entry| {
            entry.image_id.as_deref() == Some(image.as_str()) && entry.references.contains(&tag)
        })
    };
    assert!(!has_tag(
        &engine.image_inventory(budget, 100).await.unwrap()
    ));

    let command = |args: &[&str]| {
        let mut spec = CommandSpec::new("docker", args.iter().map(OsString::from).collect());
        spec.timeout = budget;
        spec
    };
    let tagged = run(&command(&["image", "tag", &image, &tag]))
        .await
        .unwrap();
    assert!(tagged.status.success(), "tag with the isolated Engine");
    let engine_inventory = engine.image_inventory(budget, 100).await;
    let cli_inventory = cli.image_inventory(budget, 100).await;
    let removed = run(&command(&["image", "rm", &tag])).await.unwrap();
    assert!(removed.status.success(), "remove the temporary tag");
    assert!(has_tag(&engine_inventory.unwrap()));
    assert!(has_tag(&cli_inventory.unwrap()));
    assert!(!has_tag(
        &engine.image_inventory(budget, 100).await.unwrap()
    ));
}

#[tokio::test]
async fn container_timeout_inspection_rejects_bad_values_without_exposing_environment() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"{"Config":{"Env":["TIMEOUT_MS=null","PRIVATE=do-not-log"]}}"#,
        ),
        ResponseSpec::json(
            200,
            r#"{"Config":{"Env":["TIMEOUT_MS=1","TIMEOUT_MS=2","PRIVATE=do-not-log"]}}"#,
        ),
        ResponseSpec::json(200, r#"{"Config":{"Env":["TIMEOUT_MS=do-not-log"]}}"#),
        ResponseSpec::json(500, r#"{"message":"PRIVATE=do-not-log"}"#),
    ])
    .await;
    let engine = connect(&fake).await;
    assert_eq!(
        engine.container_timeout_ms("legacy-id").await.unwrap(),
        None
    );
    for id in ["duplicate", "malformed"] {
        let error = engine.container_timeout_ms(id).await.unwrap_err();
        assert!(matches!(error, DockerEngineError::InvalidSpec(_)));
        assert!(!format!("{error:?}").contains("do-not-log"));
    }
    let status = engine.container_timeout_ms("failed").await.unwrap_err();
    assert!(matches!(
        status,
        DockerEngineError::Status { status: 500, .. }
    ));
    assert!(!format!("{status:?}").contains("do-not-log"));
    assert_eq!(fake.requests()[1].path, "/v1.44/containers/legacy-id/json");
}

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/local-provider/docker-engine.json"
    ))
    .expect("parse the pinned Docker Engine fixture")
}

fn case(java_case: &str) -> Value {
    fixture()["cases"]
        .as_array()
        .expect("fixture cases")
        .iter()
        .find(|case| case["javaCase"] == java_case)
        .unwrap_or_else(|| panic!("missing fixture case {java_case}"))
        .clone()
}

fn string_map(value: &Value) -> BTreeMap<String, String> {
    value
        .as_object()
        .expect("string map")
        .iter()
        .map(|(key, value)| {
            (
                key.clone(),
                value.as_str().expect("string map value").to_string(),
            )
        })
        .collect()
}

fn string_vec(value: &Value) -> Vec<String> {
    value
        .as_array()
        .expect("string array")
        .iter()
        .map(|value| value.as_str().expect("string element").to_string())
        .collect()
}

fn fixture_spec(case: &Value) -> RunContainerSpec {
    let input = &case["input"];
    let name = input["name"].as_str().expect("fixture name");
    RunContainerSpec {
        saved_prefix: input
            .get("savedPrefix")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| {
                name.rsplit_once("-r")
                    .map(|(prefix, _)| prefix.to_string())
                    .unwrap_or_else(|| name.to_string())
            }),
        name: name.to_string(),
        image: input["image"].as_str().expect("fixture image").to_string(),
        command: input.get("command").map(string_vec).unwrap_or_default(),
        env: input.get("env").map(string_map).unwrap_or_default(),
        labels: input.get("labels").map(string_map).unwrap_or_default(),
        resources: input
            .get("resources")
            .map(|resources| serde_json::from_value(resources.clone()).expect("ResourceSpec")),
        bind_host: input
            .get("bindHost")
            .and_then(Value::as_str)
            .map(str::to_string),
        host_port: input
            .get("hostPort")
            .and_then(Value::as_u64)
            .map(|port| port as u16),
        network: input
            .get("network")
            .and_then(Value::as_str)
            .map(str::to_string),
        cpuset: input
            .get("cpuset")
            .and_then(Value::as_str)
            .map(str::to_string),
        strict_memory: input
            .get("strictMemory")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    }
}

fn host_context() -> ReplicaAddressing {
    ReplicaAddressing::Host {
        bind_host: Some("127.0.0.1".to_string()),
    }
}

fn network_spec() -> RunContainerSpec {
    RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: None,
        bind_host: None,
        host_port: None,
        network: Some("nanofaas".to_string()),
        cpuset: None,
        strict_memory: false,
    }
}

fn host_spec(bind_host: Option<&str>, host_port: u16) -> RunContainerSpec {
    RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: None,
        bind_host: bind_host.map(str::to_string),
        host_port: Some(host_port),
        network: None,
        cpuset: None,
        strict_memory: false,
    }
}

async fn native_engine() -> (DockerEngineClient, String) {
    let socket = std::env::var_os("NANOFAAS_TEST_DOCKER_SOCKET")
        .expect("provide the isolated Docker Engine socket");
    let image = std::env::var("NANOFAAS_TEST_DOCKER_IMAGE")
        .expect("provide a local image containing /bin/busybox");
    assert!(
        image.starts_with("sha256:"),
        "use a local immutable image ID"
    );
    let engine = DockerEngineClient::connect(socket).await.unwrap();
    (engine, image)
}

fn native_spec(
    prefix: &str,
    image: &str,
    index: i32,
    ports: &crate::container_ports::HostPortAllocator,
) -> RunContainerSpec {
    use crate::container_names::{FUNCTION_LABEL, MANAGED_LABEL};
    use std::net::Ipv4Addr;

    let port = ports.next_port(Ipv4Addr::LOCALHOST.into()).unwrap();
    RunContainerSpec {
        saved_prefix: prefix.into(),
        name: format!("{prefix}-r{index}"),
        image: image.into(),
        command: ["/bin/busybox", "sleep", "60"].map(String::from).to_vec(),
        labels: BTreeMap::from([
            (MANAGED_LABEL.into(), "true".into()),
            (FUNCTION_LABEL.into(), prefix.into()),
        ]),
        ..host_spec(Some("127.0.0.1"), port)
    }
}

#[tokio::test]
#[ignore = "requires an isolated Docker Engine and a local BusyBox image"]
async fn native_engine_name_conflict_preserves_the_original_running_container() {
    use crate::container_names::FUNCTION_LABEL;

    let (engine, image) = native_engine().await;
    let prefix = format!("nanofaas-test-conflict-{}", std::process::id());
    let ports = crate::container_ports::HostPortAllocator::default();
    let mut spec = native_spec(&prefix, &image, 1, &ports);
    let original = engine.create_container(&spec).await.unwrap();
    let started = engine.start_container(&original).await;
    let other = format!("{prefix}-other");
    spec.labels.insert(FUNCTION_LABEL.into(), other.clone());
    let conflict = engine.run_container(&spec).await;
    let retained = engine.list_owned(&prefix, &prefix, &host_context()).await;
    let mistaken = engine.list_owned(&other, &prefix, &host_context()).await;
    engine.remove_container(&original.id).await.unwrap();
    if let Ok(replacement) = &conflict {
        engine.remove_container(&replacement.id).await.unwrap();
    }

    started.unwrap();
    assert!(
        matches!(conflict, Err(DockerEngineError::Conflict)),
        "{conflict:?}"
    );
    let retained = retained.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].id, original.id);
    assert!(retained[0].running);
    assert_eq!(
        retained[0].base_url.as_deref(),
        Some(original.base_url.as_str())
    );
    assert!(mistaken.unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires an isolated Docker Engine and a local BusyBox image"]
async fn native_engine_publishes_six_concurrent_starts_on_distinct_host_ports() {
    use std::collections::{BTreeMap, HashSet};

    let (engine, image) = native_engine().await;
    let prefix = format!("nanofaas-test-bindings-{}", std::process::id());
    let ports = crate::container_ports::HostPortAllocator::default();
    let starts = futures_util::future::join_all((1..=6).map(|index| {
        let spec = native_spec(&prefix, &image, index, &ports);
        let engine = &engine;
        async move { engine.run_container(&spec).await }
    }))
    .await;
    let actual = engine
        .list_owned(&prefix, &prefix, &host_context())
        .await
        .unwrap();
    for replica in &actual {
        engine.remove_container(&replica.id).await.unwrap();
    }

    let expected: BTreeMap<_, _> = starts
        .into_iter()
        .map(|start| {
            let handle = start.expect("Docker starts each replica");
            (handle.id, handle.base_url)
        })
        .collect();
    assert_eq!(actual.len(), 6);
    assert_eq!(
        actual
            .iter()
            .filter_map(|replica| replica.base_url.as_ref())
            .collect::<HashSet<_>>()
            .len(),
        6,
    );
    for replica in actual {
        assert!(replica.running);
        assert_eq!(replica.base_url.as_ref(), expected.get(&replica.id));
    }
}

#[tokio::test]
async fn fixture_host_binding_create_and_start_are_exact() {
    let case = case("runContainer_createsAndStartsDockerContainer");
    let input = &case["input"];
    let expected = &case["expected"];
    let spec = fixture_spec(&case);
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"container-1","Warnings":[]}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    let handle = client.run_container(&spec).await.expect("create and start");
    assert_eq!(handle.base_url, expected["baseUrl"].as_str().unwrap());
    assert_eq!(
        handle.replica_index,
        expected["replicaIndex"].as_u64().unwrap() as i32
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path, "/version");
    assert_eq!(requests[1].method, "POST");
    assert_eq!(
        requests[1].path,
        format!("{API_PREFIX}/containers/create?name=nanofaas-echo-r1")
    );
    let body: Value = serde_json::from_slice(&requests[1].body).expect("create JSON");
    assert_eq!(body["Image"], input["image"]);
    assert_eq!(body["Env"], expected["env"]);
    assert_eq!(body["Cmd"], input["command"]);
    assert_eq!(body["ExposedPorts"], json!({"8080/tcp": {}}));
    // Java issue #309 correction: the configured bind address is written
    // explicitly instead of docker-java's empty (all-interfaces) HostIp.
    assert_eq!(
        body["HostConfig"]["PortBindings"],
        json!({"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "18080"}]})
    );
    assert_eq!(body["HostConfig"]["CpuShares"], expected["cpuShares"]);
    assert_eq!(body["HostConfig"]["NanoCpus"], expected["nanoCPUs"]);
    assert_eq!(
        body["HostConfig"]["MemoryReservation"],
        expected["memoryReservationBytes"]
    );
    assert_eq!(body["HostConfig"]["Memory"], expected["memoryLimitBytes"]);
    assert!(body["HostConfig"].get("NetworkMode").is_none());
    assert!(body.get("Labels").is_none());

    assert_eq!(requests[2].method, "POST");
    assert_eq!(
        requests[2].path,
        format!("{API_PREFIX}/containers/container-1/start")
    );
    assert!(requests[2].body.is_empty());
}

#[tokio::test]
async fn host_create_writes_the_configured_ipv6_binding_and_brackets_the_url() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"container-v6"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    let handle = client
        .run_container(&host_spec(Some("::1"), 18080))
        .await
        .expect("create and start");
    assert_eq!(handle.base_url, "http://[::1]:18080");

    let body: Value = serde_json::from_slice(&server.requests()[1].body).expect("create JSON");
    assert_eq!(
        body["HostConfig"]["PortBindings"],
        json!({"8080/tcp": [{"HostIp": "::1", "HostPort": "18080"}]})
    );
}

#[tokio::test]
async fn wildcard_binds_are_explicit_and_dispatch_through_loopback() {
    for (bind_host, expected_host_ip, expected_url) in [
        ("0.0.0.0", "0.0.0.0", "http://127.0.0.1:18080"),
        ("::", "::", "http://[::1]:18080"),
    ] {
        let server = FakeDocker::start(vec![
            version_response(),
            ResponseSpec::json(201, format!(r#"{{"Id":"container-{bind_host}"}}"#)),
            ResponseSpec::empty(204),
        ])
        .await;
        let client = connect(&server).await;

        let handle = client
            .run_container(&host_spec(Some(bind_host), 18080))
            .await
            .expect("create and start");
        assert_eq!(handle.base_url, expected_url);
        let body: Value = serde_json::from_slice(&server.requests()[1].body).expect("create JSON");
        assert_eq!(
            body["HostConfig"]["PortBindings"],
            json!({"8080/tcp": [{"HostIp": expected_host_ip, "HostPort": "18080"}]})
        );
    }
}

#[tokio::test]
async fn malformed_host_binding_is_rejected_before_create() {
    let server = FakeDocker::start(vec![version_response()]).await;
    let client = connect(&server).await;
    for (bind_host, port, reason) in [
        ("localhost", 18080, "not an IP address"),
        ("127.0.0.1 ", 18080, "not an IP address"),
        ("[::1]", 18080, "not an IP address"),
        ("::1%lo", 18080, "not an IP address"),
        ("127.0.0.1", 0, "nonzero host port"),
    ] {
        let error = client
            .run_container(&host_spec(Some(bind_host), port))
            .await
            .expect_err("invalid host binding");
        assert!(matches!(
            error,
            DockerEngineError::InvalidSpec(message) if message.contains(reason)
        ));
    }
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn fixture_named_network_omits_host_publication() {
    let case = case("runContainer_onDockerNetworkDoesNotPublishAHostPort");
    let expected = &case["expected"];
    let spec = fixture_spec(&case);
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"container-network"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    let handle = client.run_container(&spec).await.expect("create and start");
    assert_eq!(handle.base_url, expected["baseUrl"].as_str().unwrap());

    let requests = server.requests();
    let body: Value = serde_json::from_slice(&requests[1].body).expect("create JSON");
    assert_eq!(body["HostConfig"]["NetworkMode"], "nanofaas");
    assert!(body["HostConfig"].get("PortBindings").is_none());
    assert_eq!(body["ExposedPorts"], json!({"8080/tcp": {}}));
}

#[tokio::test]
async fn fixture_ownership_labels_are_passed_through() {
    let case = case("runContainer_passesOwnershipLabelsToDocker");
    let input = &case["input"];
    let spec = fixture_spec(&case);
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"container-labels"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    client.run_container(&spec).await.expect("create and start");

    let requests = server.requests();
    let body: Value = serde_json::from_slice(&requests[1].body).expect("create JSON");
    assert_eq!(body["Labels"], input["labels"]);
}

#[tokio::test]
async fn fixture_list_includes_stopped_owned_replicas_and_filters() {
    let case =
        case("listManagedContainers_returnsRunningAndStoppedOwnedReplicasWithIndexAndHostPort");
    let input = &case["input"];
    let expected = &case["expected"];
    let mut containers = input["containers"].clone();
    for (index, container) in containers
        .as_array_mut()
        .expect("fixture containers")
        .iter_mut()
        .enumerate()
    {
        if container.get("Id").is_none() {
            container["Id"] = json!(format!("engine-{}", index + 1));
        }
        // The pinned Java fixture predates the #309 IP match. Inject the
        // corrected binding IP so the mock reflects what the Engine reports.
        if let Some(ports) = container.get_mut("Ports").and_then(Value::as_array_mut) {
            for port in ports {
                port["IP"] = json!("127.0.0.1");
            }
        }
    }
    let listed = serde_json::to_string(&containers).expect("list response");
    let server = FakeDocker::start(vec![version_response(), ResponseSpec::json(200, listed)]).await;
    let client = connect(&server).await;

    let replicas = client
        .list_owned("echo", "nanofaas-echo", &host_context())
        .await
        .expect("list owned replicas");

    let requests = server.requests();
    assert_eq!(requests[1].method, "GET");
    assert_eq!(
        requests[1].path,
        format!(
            "{API_PREFIX}/containers/json?all=1&filters=%7B%22label%22%3A%5B%22io.nanofaas.managed%3Dtrue%22%2C%22io.nanofaas.function%3Decho%22%5D%7D"
        )
    );
    let filters = expected["labelFilters"].as_object().expect("label filters");
    for (key, value) in filters {
        assert!(requests[1].path.contains(&format!(
            "{key}%3D{}",
            value.as_str().expect("filter value")
        )));
    }

    let expected_replicas: Vec<OwnedReplica> = expected["replicas"]
        .as_array()
        .expect("replicas")
        .iter()
        .enumerate()
        .map(|(index, replica)| OwnedReplica {
            id: replica
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("engine-{}", index + 1)),
            name: replica["name"].as_str().unwrap().to_string(),
            replica_index: replica["replicaIndex"].as_u64().unwrap() as i32,
            base_url: replica["baseUrl"].as_str().map(str::to_string),
            running: replica["running"].as_bool().unwrap(),
        })
        .collect();
    assert_eq!(replicas, expected_replicas);
    assert!(expected["includeStopped"].as_bool().unwrap());
}

#[tokio::test]
async fn host_mode_without_published_port_has_no_url() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"engine-r1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
    ])
    .await;
    let client = connect(&server).await;

    let replicas = client
        .list_owned("echo", "nanofaas-echo", &host_context())
        .await
        .expect("list owned replicas");

    assert_eq!(replicas.len(), 1);
    assert!(replicas[0].running);
    assert_eq!(replicas[0].base_url, None);
}

#[tokio::test]
async fn host_discovery_requires_the_configured_ip_and_reports_no_url() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[
                {"Id":"engine-r1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[{"IP":"10.0.0.5","Type":"tcp","PrivatePort":8080,"PublicPort":31001}]},
                {"Id":"engine-r2","Names":["/nanofaas-echo-r2"],"State":"running","Ports":[{"IP":null,"Type":"tcp","PrivatePort":8080,"PublicPort":31002}]},
                {"Id":"engine-r3","Names":["/nanofaas-echo-r3"],"State":"running","Ports":[
                    {"IP":"127.0.0.1","Type":"tcp","PrivatePort":8080,"PublicPort":31003},
                    {"IP":"0.0.0.0","Type":"tcp","PrivatePort":8080,"PublicPort":31003}
                ]}
            ]"#,
        ),
    ])
    .await;
    let client = connect(&server).await;

    let replicas = client
        .list_owned("echo", "nanofaas-echo", &host_context())
        .await
        .expect("list owned replicas");

    assert_eq!(replicas.len(), 3);
    assert!(replicas.iter().all(|replica| replica.running));
    assert!(replicas.iter().all(|replica| replica.base_url.is_none()));
    assert_eq!(replicas[0].id, "engine-r1");
    assert_eq!(replicas[1].id, "engine-r2");
    assert_eq!(replicas[2].id, "engine-r3");
}

#[tokio::test]
async fn ambiguous_distinct_exact_ports_yield_no_url_but_duplicate_ports_do_not() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[
                {"Id":"engine-r1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[
                    {"IP":"127.0.0.1","Type":"tcp","PrivatePort":8080,"PublicPort":31001},
                    {"IP":"127.0.0.1","Type":"tcp","PrivatePort":8080,"PublicPort":31002}
                ]},
                {"Id":"engine-r2","Names":["/nanofaas-echo-r2"],"State":"running","Ports":[
                    {"IP":"127.0.0.1","Type":"tcp","PrivatePort":8080,"PublicPort":31003},
                    {"IP":"127.0.0.1","Type":"tcp","PrivatePort":8080,"PublicPort":31003}
                ]}
            ]"#,
        ),
    ])
    .await;
    let client = connect(&server).await;

    let replicas = client
        .list_owned("echo", "nanofaas-echo", &host_context())
        .await
        .expect("list owned replicas");

    assert_eq!(replicas[0].base_url, None);
    assert_eq!(replicas[0].id, "engine-r1");
    assert_eq!(
        replicas[1].base_url.as_deref(),
        Some("http://127.0.0.1:31003")
    );
    assert_eq!(replicas[1].id, "engine-r2");
}

#[tokio::test]
async fn host_discovery_brackets_ipv6_and_uses_loopback_for_wildcards() {
    for (bind_host, reported_ip, expected_url) in [
        ("::1", "::1", "http://[::1]:31001"),
        ("0.0.0.0", "0.0.0.0", "http://127.0.0.1:31001"),
        ("::", "::", "http://[::1]:31001"),
    ] {
        let listed = json!([{
            "Id": "engine-r1",
            "Names": ["/nanofaas-echo-r1"],
            "State": "running",
            "Ports": [{"IP": reported_ip, "Type": "tcp", "PrivatePort": 8080, "PublicPort": 31001}]
        }])
        .to_string();
        let server =
            FakeDocker::start(vec![version_response(), ResponseSpec::json(200, listed)]).await;
        let client = connect(&server).await;

        let replicas = client
            .list_owned(
                "echo",
                "nanofaas-echo",
                &ReplicaAddressing::Host {
                    bind_host: Some(bind_host.to_string()),
                },
            )
            .await
            .expect("list owned replicas");
        assert_eq!(replicas.len(), 1);
        assert_eq!(
            replicas[0].base_url.as_deref(),
            Some(expected_url),
            "{bind_host}"
        );
    }
}

#[tokio::test]
async fn network_mode_uses_dns_and_keeps_stopped_entries_discoverable() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[
                {"Id":"engine-r1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]},
                {"Id":"engine-r2","Names":["/nanofaas-echo-r2"],"State":"exited","Ports":[]}
            ]"#,
        ),
    ])
    .await;
    let client = connect(&server).await;

    let replicas = client
        .list_owned(
            "echo",
            "nanofaas-echo",
            &ReplicaAddressing::Network {
                name: "nanofaas".to_string(),
            },
        )
        .await
        .expect("list owned replicas");

    assert_eq!(replicas.len(), 2);
    assert_eq!(
        replicas[0].base_url.as_deref(),
        Some("http://nanofaas-echo-r1:8080")
    );
    assert!(!replicas[1].running);
    assert_eq!(replicas[1].base_url, None);
}

#[tokio::test]
async fn labelled_entry_without_replica_index_is_not_dropped() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Names":["/foreign-container"],"State":"exited","Ports":[]}]"#,
        ),
    ])
    .await;
    let client = connect(&server).await;

    let error = client
        .list_owned("echo", "nanofaas-echo", &host_context())
        .await
        .expect_err("a malformed owned entry must not be silently dropped");
    assert!(matches!(
        error,
        DockerEngineError::InvalidContainerName(name) if name == "foreign-container"
    ));
}

#[tokio::test]
async fn fixture_create_conflict_never_deletes() {
    let case = case("nameConflictNeverDeletesExistingContainer");
    let spec = fixture_spec(&case);
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(409, r#"{"message":"name already in use"}"#),
    ])
    .await;
    let client = connect(&server).await;

    let error = client
        .run_container(&spec)
        .await
        .expect_err("create conflict is not success");
    assert!(matches!(error, DockerEngineError::Conflict));

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].method, "POST");
    assert!(
        requests[1]
            .path
            .starts_with(&format!("{API_PREFIX}/containers/create"))
    );
    assert!(!requests.iter().any(|request| request.method == "DELETE"));
    assert!(!case["expected"]["removeExisting"].as_bool().unwrap());
    assert!(case["expected"]["conflict"].as_bool().unwrap());
}

#[tokio::test]
async fn start_failure_leaves_container_discoverable() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"survivor"}"#),
        ResponseSpec::json(500, r#"{"message":"start failed"}"#),
        ResponseSpec::json(
            200,
            r#"[{"Id":"survivor","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[{"IP":"127.0.0.1","Type":"tcp","PrivatePort":8080,"PublicPort":31001}]}]"#,
        ),
    ])
    .await;
    let client = connect(&server).await;
    let spec = RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: None,
        bind_host: Some("127.0.0.1".to_string()),
        host_port: Some(31001),
        network: None,
        cpuset: None,
        strict_memory: false,
    };

    let error = client
        .run_container(&spec)
        .await
        .expect_err("start failure is reported");
    assert!(matches!(
        error,
        DockerEngineError::StartFailed { id, source }
            if id == "survivor" && matches!(*source, DockerEngineError::Status { status: 500, .. })
    ));
    assert!(
        !server
            .requests()
            .iter()
            .any(|request| request.method == "DELETE")
    );

    let replicas = client
        .list_owned("echo", "nanofaas-echo", &host_context())
        .await
        .expect("list the surviving container");
    assert_eq!(replicas.len(), 1);
    assert_eq!(replicas[0].name, "nanofaas-echo-r1");
    assert_eq!(
        replicas[0].base_url.as_deref(),
        Some("http://127.0.0.1:31001")
    );
}

#[tokio::test]
async fn start_transport_failure_retains_the_acknowledged_create_id() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"created-before-start"}"#),
        ResponseSpec::with_length(500, "incomplete", 100),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;
    let case = case("runContainer_onDockerNetworkDoesNotPublishAHostPort");
    let error = client
        .run_container(&fixture_spec(&case))
        .await
        .expect_err("the start response ended early");
    let DockerEngineError::StartFailed { id, source } = error else {
        panic!("start error lost its acknowledged create ID: {error}");
    };
    assert_eq!(id, "created-before-start");
    assert!(matches!(*source, DockerEngineError::Transport(_)));
    client.remove_container(&id).await.unwrap();
    assert_eq!(
        server.requests()[3].path,
        "/v1.44/containers/created-before-start?force=1"
    );
}

#[tokio::test]
async fn lifecycle_cleanup_restarts_by_identity_and_removes_all_other_replicas() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            json!([
                {"Id":"id-1","Names":["/lab-nanofaas-echo-092c79e8f80e559e-r1"],"State":"running"},
                {"Id":"id-3","Names":["/lab-nanofaas-echo-092c79e8f80e559e-r3"],"State":"exited"},
                {"Id":"id-2","Names":["/lab-nanofaas-echo-092c79e8f80e559e-r2"],"State":"running"}
            ])
            .to_string(),
        ),
        ResponseSpec::empty(204),
        ResponseSpec::json(500, r#"{"message":"removal denied"}"#),
        ResponseSpec::empty(204),
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"id-2","Names":["/lab-nanofaas-echo-092c79e8f80e559e-r2"],"State":"exited"}]"#,
        ),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;
    let identity =
        ContainerIdentity::for_saved("echo", Some("lab"), "lab-nanofaas-echo-092c79e8f80e559e")
            .expect("hashed identity in the current namespace");
    let mut tracked = Vec::new();
    let failures = cleanup_owned(
        &client.clone().into(),
        &identity,
        &host_context(),
        &mut tracked,
    )
    .await;
    assert_eq!(failures.len(), 1);
    assert_eq!(
        failures[0].resource,
        "lab-nanofaas-echo-092c79e8f80e559e-r2"
    );
    assert_eq!(tracked.len(), 1);
    assert_eq!(tracked[0].id, "id-2");

    // A restarted provider has no in-memory state but has the same catalog identity.
    let client = connect(&server).await;
    let mut restarted = Vec::new();
    assert!(
        cleanup_owned(
            &client.clone().into(),
            &identity,
            &host_context(),
            &mut restarted
        )
        .await
        .is_empty()
    );
    assert!(restarted.is_empty());

    let requests = server.requests();
    let removal_paths: Vec<_> = requests
        .iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path.as_str())
        .collect();
    assert_eq!(
        removal_paths,
        [
            "/v1.44/containers/id-3?force=1",
            "/v1.44/containers/id-2?force=1",
            "/v1.44/containers/id-1?force=1",
            "/v1.44/containers/id-2?force=1",
        ]
    );
    assert!(requests[1].path.contains("lab%2Fecho"));
}

#[tokio::test]
async fn runtime_environment_defaults_and_reserved_values_reach_the_engine() {
    for handler_override in [None, Some("3900")] {
        let server = FakeDocker::start(vec![
            version_response(),
            ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
            ResponseSpec::empty(204),
        ])
        .await;
        let client = connect(&server).await;
        let mut function: nanofaas_protocol::FunctionSpec = serde_json::from_value(json!({
            "name": "echo",
            "image": "example/echo:latest",
            "timeoutMs": 4100,
            "runtimeMode": "STDIO",
            "runtimeCommand": "./handler",
            "env": {
                "FUNCTION_NAME": "shadowed",
                "TIMEOUT_MS": "1",
                "CALLBACK_URL": "shadowed",
                "NANOFAAS_ONE_SHOT_PROFILE": "true"
            }
        }))
        .unwrap();
        if let Some(timeout) = handler_override {
            function
                .env
                .as_mut()
                .unwrap()
                .insert("NANOFAAS_HANDLER_TIMEOUT".into(), timeout.into());
        }
        let spec = RunContainerSpec {
            saved_prefix: "nanofaas-echo-092c79e8f80e559e".into(),
            name: "nanofaas-echo-092c79e8f80e559e-r1".into(),
            image: "example/echo:latest".into(),
            command: Vec::new(),
            env: runtime_environment(&function).into_iter().collect(),
            labels: BTreeMap::new(),
            resources: None,
            bind_host: None,
            host_port: None,
            network: Some("nanofaas".into()),
            cpuset: None,
            strict_memory: false,
        };
        client.run_container(&spec).await.expect("start");
        let requests = server.requests();
        let body: Value = serde_json::from_slice(&requests[1].body).unwrap();
        assert_eq!(
            body["Env"],
            json!([
                "EXECUTION_MODE=STDIO",
                "FUNCTION_NAME=echo",
                format!(
                    "NANOFAAS_HANDLER_TIMEOUT={}",
                    handler_override.unwrap_or("4100")
                ),
                "NANOFAAS_ONE_SHOT_PROFILE=true",
                "TIMEOUT_MS=4100",
                "WARM=true",
                "WATCHDOG_CMD=./handler"
            ])
        );
    }
}

#[tokio::test]
async fn lifecycle_cleanup_keeps_discovery_failure_even_after_tracked_removal() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(500, r#"{"message":"daemon busy"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;
    let identity =
        ContainerIdentity::for_saved("echo", None, "nanofaas-echo-092c79e8f80e559e").unwrap();
    let mut tracked = vec![OwnedReplica {
        id: "id-1".into(),
        name: "nanofaas-echo-092c79e8f80e559e-r1".into(),
        replica_index: 1,
        running: true,
        base_url: None,
    }];
    let failures = cleanup_owned(
        &client.clone().into(),
        &identity,
        &host_context(),
        &mut tracked,
    )
    .await;
    assert_eq!(failures.len(), 1);
    assert_eq!(
        failures[0].resource,
        "managed containers of 'echo' (could not be listed)"
    );
    assert!(failures[0].cause.to_string().contains("daemon busy"));
    assert!(tracked.is_empty());
    assert_eq!(server.requests()[2].path, "/v1.44/containers/id-1?force=1");
}

#[tokio::test]
async fn lifecycle_cleanup_refuses_ambiguous_inventory_before_mutation() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            json!([
                {"Id":"id-1","Names":["/nanofaas-echo-092c79e8f80e559e-r1"],"State":"running"},
                {"Id":"id-2","Names":["/nanofaas-echo-092c79e8f80e559e-r1"],"State":"running"}
            ])
            .to_string(),
        ),
    ])
    .await;
    let client = connect(&server).await;
    assert!(
        ContainerIdentity::for_saved("echo", Some("lab"), "nanofaas-echo-092c79e8f80e559e")
            .is_err()
    );
    let identity =
        ContainerIdentity::for_saved("echo", None, "nanofaas-echo-092c79e8f80e559e").unwrap();
    let mut tracked = Vec::new();
    let failures = cleanup_owned(
        &client.clone().into(),
        &identity,
        &host_context(),
        &mut tracked,
    )
    .await;
    assert_eq!(failures.len(), 1);
    assert!(failures[0].cause.to_string().contains("duplicate replica"));
    assert_eq!(server.requests().len(), 2);
    assert!(tracked.is_empty());
}

#[tokio::test]
async fn fixture_remove_force_is_idempotent_on_404() {
    let case = case("removeContainer_ignoresAnAlreadyAbsentContainer");
    let input = &case["input"];
    let expected = &case["expected"];
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(404, r#"{"message":"no such container"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    client
        .remove_container(input["name"].as_str().unwrap())
        .await
        .expect("absent container is success");
    client
        .remove_container(input["name"].as_str().unwrap())
        .await
        .expect("second remove is success");

    let requests = server.requests();
    assert_eq!(requests[1].method, "DELETE");
    assert_eq!(
        requests[1].path,
        format!("{API_PREFIX}/containers/missing?force=1")
    );
    assert_eq!(requests[2].path, requests[1].path);
    assert!(expected["force"].as_bool().unwrap());
    assert!(expected["success"].as_bool().unwrap());
}

#[tokio::test]
async fn fixture_immutable_image_inspects_matching_digest_without_pull() {
    let case = case("immutableLocalImageUsesExactInspectionWithoutRegistryPull");
    let input = &case["input"];
    let expected = &case["expected"];
    let image = input["image"].as_str().unwrap();
    let matching = input["matchingId"].as_str().unwrap();
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, format!(r#"{{"Id":"{matching}"}}"#)),
    ])
    .await;
    let client = connect(&server).await;

    client
        .ensure_image(image)
        .await
        .expect("matching immutable image");

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].method, "GET");
    assert_eq!(
        requests[1].path,
        format!("{API_PREFIX}/images/{image}/json")
    );
    assert!(
        !requests
            .iter()
            .any(|request| request.path.contains("/images/create"))
    );
    assert!(expected["inspect"].as_bool().unwrap());
    assert!(!expected["pull"].as_bool().unwrap());
    assert!(expected["matchingIdAccepted"].as_bool().unwrap());
}

#[tokio::test]
async fn fixture_immutable_image_rejects_different_digest_without_pull() {
    let case = case("immutableLocalImageUsesExactInspectionWithoutRegistryPull");
    let input = &case["input"];
    let expected = &case["expected"];
    let image = input["image"].as_str().unwrap();
    let different = input["differentId"].as_str().unwrap();
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, format!(r#"{{"Id":"{different}"}}"#)),
    ])
    .await;
    let client = connect(&server).await;

    let error = client
        .ensure_image(image)
        .await
        .expect_err("different digest is rejected");
    assert!(matches!(
        error,
        DockerEngineError::ImageMismatch { requested, actual }
            if requested == image && actual == different
    ));
    assert!(
        !server
            .requests()
            .iter()
            .any(|request| request.path.contains("/images/create"))
    );
    assert!(!expected["differentIdAccepted"].as_bool().unwrap());
}

#[tokio::test]
async fn repository_digest_reference_is_pulled() {
    let case = case("immutableLocalImageUsesExactInspectionWithoutRegistryPull");
    let digest = case["input"]["matchingId"].as_str().unwrap();
    let image = format!("example/echo@{digest}");
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, r#"{"status":"Pulling"}"#),
    ])
    .await;
    let client = connect(&server).await;

    client
        .ensure_image(&image)
        .await
        .expect("repository digest is pulled");

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].method, "POST");
    assert_eq!(
        requests[1].path,
        format!(
            "{API_PREFIX}/images/create?fromImage=example%2Fecho&tag=sha256%3A{}",
            digest.strip_prefix("sha256:").unwrap()
        )
    );
    assert!(
        !requests
            .iter()
            .any(|request| request.method == "GET" && request.path.contains("/images/"))
    );
}

#[tokio::test]
async fn mutable_image_pull_is_exact() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, r#"{"status":"Pulling"}"#),
    ])
    .await;
    let client = connect(&server).await;

    client
        .ensure_image("example/echo:latest")
        .await
        .expect("mutable image is pulled");

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].method, "POST");
    assert_eq!(
        requests[1].path,
        format!("{API_PREFIX}/images/create?fromImage=example%2Fecho&tag=latest")
    );
}

#[tokio::test]
async fn pull_error_inside_200_is_failure() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            "{\"errorDetail\":{\"message\":\"pull access denied\"},\"error\":\"pull access denied\"}\n",
        ),
    ])
    .await;
    let client = connect(&server).await;

    let error = client
        .ensure_image("example/private:latest")
        .await
        .expect_err("error inside a 200 progress stream is failure");
    assert!(matches!(
        error,
        DockerEngineError::PullFailed(message) if message == "pull access denied"
    ));
}

#[tokio::test]
async fn oversized_pull_line_is_rejected() {
    let oversized = "a".repeat(70 * 1024);
    let server =
        FakeDocker::start(vec![version_response(), ResponseSpec::json(200, oversized)]).await;
    let client = connect(&server).await;

    let error = client
        .ensure_image("example/echo:latest")
        .await
        .expect_err("an unbounded progress line is rejected");
    assert!(matches!(error, DockerEngineError::ResponseTooLarge));
}

#[tokio::test]
async fn oversized_response_is_rejected_before_reading() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::with_length(200, "OK", 2 * 1024 * 1024),
    ])
    .await;
    let client = connect(&server).await;

    let error = client.ping().await.expect_err("response bound is enforced");
    assert!(matches!(error, DockerEngineError::ResponseTooLarge));
    assert_eq!(server.requests()[1].path, "/_ping");
}

#[tokio::test]
async fn ping_is_unversioned_and_reports_ok() {
    let server = FakeDocker::start(vec![version_response(), ResponseSpec::json(200, "OK")]).await;
    let client = connect(&server).await;

    client.ping().await.expect("ping succeeds");
    let requests = server.requests();
    assert_eq!(requests[0].path, "/version");
    assert_eq!(requests[1].method, "GET");
    assert_eq!(requests[1].path, "/_ping");
}

#[tokio::test]
async fn malformed_api_version_fails_bootstrap() {
    let server =
        FakeDocker::start(vec![ResponseSpec::json(200, r#"{"ApiVersion":"latest"}"#)]).await;

    let error = DockerEngineClient::connect(server.socket())
        .await
        .expect_err("malformed API version is rejected");
    assert!(matches!(
        error,
        DockerEngineError::InvalidApiVersion(version) if version == "latest"
    ));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn newer_daemon_selects_the_tested_ceiling() {
    let server = FakeDocker::start(vec![
        ResponseSpec::json(200, r#"{"ApiVersion":"1.51","MinAPIVersion":"1.44"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    client
        .remove_container("future")
        .await
        .expect("remove succeeds");
    assert_eq!(
        server.requests()[1].path,
        "/v1.44/containers/future?force=1"
    );
}

#[tokio::test]
async fn older_supported_daemon_selects_its_version() {
    let server = FakeDocker::start(vec![
        ResponseSpec::json(200, r#"{"ApiVersion":"1.41"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    client
        .remove_container("older")
        .await
        .expect("remove succeeds");
    assert_eq!(server.requests()[1].path, "/v1.41/containers/older?force=1");
}

#[tokio::test]
async fn daemon_minimum_above_the_ceiling_is_rejected() {
    let server = FakeDocker::start(vec![ResponseSpec::json(
        200,
        r#"{"ApiVersion":"1.51","MinAPIVersion":"1.45"}"#,
    )])
    .await;

    let error = DockerEngineClient::connect(server.socket())
        .await
        .expect_err("no common version is rejected");
    assert!(matches!(error, DockerEngineError::InvalidApiVersion(_)));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn daemon_below_the_tested_floor_is_rejected() {
    let server = FakeDocker::start(vec![ResponseSpec::json(200, r#"{"ApiVersion":"1.40"}"#)]).await;

    let error = DockerEngineClient::connect(server.socket())
        .await
        .expect_err("a daemon below the floor is rejected");
    assert!(matches!(error, DockerEngineError::InvalidApiVersion(_)));
}

#[tokio::test]
async fn future_major_version_is_rejected() {
    let server = FakeDocker::start(vec![ResponseSpec::json(200, r#"{"ApiVersion":"2.0"}"#)]).await;

    let error = DockerEngineClient::connect(server.socket())
        .await
        .expect_err("a future major version has no overlap");
    assert!(matches!(error, DockerEngineError::InvalidApiVersion(_)));
}

#[tokio::test]
async fn exact_millicores_include_exponent_shape() {
    let resources: ResourceSpec = serde_json::from_str(
        r#"{"requests":{"cpu":2.5e-1,"memoryMiB":512},"limits":{"cpu":1,"memoryMiB":512}}"#,
    )
    .expect("exponent CPU shape");
    let spec = RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: Some(resources),
        bind_host: None,
        host_port: None,
        network: Some("nanofaas".to_string()),
        cpuset: None,
        strict_memory: false,
    };
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"container-milli"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    client.run_container(&spec).await.expect("create and start");

    let requests = server.requests();
    let body: Value = serde_json::from_slice(&requests[1].body).expect("create JSON");
    assert_eq!(body["HostConfig"]["CpuShares"], 256);
    assert_eq!(body["HostConfig"]["NanoCpus"], 1_000_000_000i64);
    assert_eq!(body["HostConfig"]["Memory"], 536_870_912i64);
    assert!(body["HostConfig"].get("MemoryReservation").is_none());
}

#[tokio::test]
async fn cpu_shares_have_minimum_two() {
    let resources: ResourceSpec =
        serde_json::from_str(r#"{"requests":{"cpu":0.001,"memoryMiB":256}}"#)
            .expect("millicore CPU shape");
    let spec = RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: Some(resources),
        bind_host: None,
        host_port: None,
        network: Some("nanofaas".to_string()),
        cpuset: None,
        strict_memory: false,
    };
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"container-min"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    client.run_container(&spec).await.expect("create and start");

    let requests = server.requests();
    let body: Value = serde_json::from_slice(&requests[1].body).expect("create JSON");
    assert_eq!(body["HostConfig"]["CpuShares"], 2);
    assert!(body["HostConfig"].get("NanoCpus").is_none());
    assert_eq!(body["HostConfig"]["MemoryReservation"], 268_435_456i64);
    assert!(body["HostConfig"].get("Memory").is_none());
}

#[tokio::test]
async fn caller_supplied_cpuset_is_passed_through() {
    let spec = RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: None,
        bind_host: None,
        host_port: None,
        network: Some("nanofaas".to_string()),
        cpuset: Some("0-1".to_string()),
        strict_memory: false,
    };
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"container-cpuset"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    client.run_container(&spec).await.expect("create and start");

    let requests = server.requests();
    let body: Value = serde_json::from_slice(&requests[1].body).expect("create JSON");
    assert_eq!(body["HostConfig"]["CpusetCpus"], "0-1");
}

#[tokio::test]
async fn strict_memory_pins_swap_to_the_positive_limit() {
    let resources: ResourceSpec =
        serde_json::from_str(r#"{"limits":{"memoryMiB":512}}"#).expect("memory limit");
    let spec = RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: Some(resources),
        bind_host: None,
        host_port: None,
        network: Some("nanofaas".to_string()),
        cpuset: None,
        strict_memory: true,
    };
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(201, r#"{"Id":"container-strict"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    client.run_container(&spec).await.expect("create and start");

    let requests = server.requests();
    let body: Value = serde_json::from_slice(&requests[1].body).expect("create JSON");
    assert_eq!(body["HostConfig"]["Memory"], 536_870_912i64);
    assert_eq!(body["HostConfig"]["MemorySwap"], 536_870_912i64);
}

#[tokio::test]
async fn strict_memory_without_a_limit_fails_before_post() {
    let spec = RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: None,
        bind_host: None,
        host_port: None,
        network: Some("nanofaas".to_string()),
        cpuset: None,
        strict_memory: true,
    };
    let server = FakeDocker::start(vec![version_response()]).await;
    let client = connect(&server).await;

    let error = client
        .run_container(&spec)
        .await
        .expect_err("strict memory requires a limit");
    assert!(matches!(
        error,
        DockerEngineError::InvalidSpec(reason) if reason.contains("positive memory limit")
    ));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn redirect_response_is_an_error_and_is_not_followed() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::redirect(302, format!("{API_PREFIX}/containers/elsewhere")),
    ])
    .await;
    let client = connect(&server).await;

    let error = client
        .remove_container("engine-original")
        .await
        .expect_err("redirects are not success");
    assert!(matches!(
        error,
        DockerEngineError::Status { status: 302, .. }
    ));
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].path,
        format!("{API_PREFIX}/containers/engine-original?force=1")
    );
    assert!(
        !requests
            .iter()
            .any(|request| request.path == format!("{API_PREFIX}/containers/elsewhere"))
    );
}

#[tokio::test]
async fn stalled_read_hits_the_idle_read_timeout() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::stalled(200, "OK", Duration::from_millis(300)),
    ])
    .await;
    let client = DockerEngineClient::connect_with_timeouts(
        server.socket(),
        Duration::from_secs(1),
        Duration::from_millis(50),
    )
    .await
    .expect("negotiate version");

    let error = client
        .ping()
        .await
        .expect_err("a stalled read exceeds the idle read timeout");
    assert!(matches!(error, DockerEngineError::Transport(_)));
}

#[tokio::test]
async fn create_without_engine_id_fails_before_start() {
    let server =
        FakeDocker::start(vec![version_response(), ResponseSpec::json(201, r#"{}"#)]).await;
    let client = connect(&server).await;

    let error = client
        .run_container(&network_spec())
        .await
        .expect_err("a create response without an Engine ID is invalid");
    assert!(matches!(error, DockerEngineError::InvalidEngineId(_)));
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        !requests
            .iter()
            .any(|request| request.path.contains("/start"))
    );
}

#[tokio::test]
async fn list_without_engine_id_is_an_error() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
    ])
    .await;
    let client = connect(&server).await;

    let error = client
        .list_owned("echo", "nanofaas-echo", &host_context())
        .await
        .expect_err("a listed container without an Engine ID is invalid");
    assert!(matches!(
        error,
        DockerEngineError::InvalidEngineId(name) if name == "nanofaas-echo-r1"
    ));
}

#[tokio::test]
async fn malformed_prepared_identity_fails_before_post() {
    let mut spec = network_spec();
    spec.name = "nanofaas-echo-r0".to_string();
    let server = FakeDocker::start(vec![version_response()]).await;
    let client = connect(&server).await;

    let error = client
        .run_container(&spec)
        .await
        .expect_err("an invalid prepared replica name fails before create");
    assert!(matches!(error, DockerEngineError::InvalidContainerName(_)));
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn listed_engine_id_is_used_for_remove() {
    let server = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"engine-r1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
        ResponseSpec::empty(204),
    ])
    .await;
    let client = connect(&server).await;

    let replicas = client
        .list_owned("echo", "nanofaas-echo", &host_context())
        .await
        .expect("list owned replicas");
    assert_eq!(replicas[0].id, "engine-r1");
    client
        .remove_container(&replicas[0].id)
        .await
        .expect("remove by Engine ID");
    assert_eq!(
        server.requests()[2].path,
        format!("{API_PREFIX}/containers/engine-r1?force=1")
    );
}

#[tokio::test]
async fn strict_memory_with_zero_limit_fails_before_post() {
    let resources: ResourceSpec =
        serde_json::from_str(r#"{"limits":{"memoryMiB":0}}"#).expect("zero memory limit");
    let spec = RunContainerSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "example/echo:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: Some(resources),
        bind_host: None,
        host_port: None,
        network: Some("nanofaas".to_string()),
        cpuset: None,
        strict_memory: true,
    };
    let server = FakeDocker::start(vec![version_response()]).await;
    let client = connect(&server).await;

    let error = client
        .run_container(&spec)
        .await
        .expect_err("strict memory rejects a zero limit");
    assert!(matches!(
        error,
        DockerEngineError::InvalidSpec(reason) if reason.contains("positive memory limit")
    ));
    assert_eq!(server.requests().len(), 1);
}
