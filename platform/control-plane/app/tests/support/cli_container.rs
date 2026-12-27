//! Fixtures for the private Docker-compatible CLI container adapter.
//!
//! The pinned Java fixture drives the real argv of version, pull or immutable
//! inspect, run, list, port and remove. A generated executable records argv and
//! returns scripted results, so the adapter is exercised through the actual
//! subprocess runner without a Docker installation. Limit, conflict and
//! malformed-identity cases are local negative fixtures.

use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::cli_command::CommandError;
use crate::container_module::cli_container::{CliContainerRuntime, CliError, CliRunSpec};
use serde_json::Value;

pub(crate) struct FakeResponse {
    exit: i32,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

impl FakeResponse {
    pub(crate) fn ok(stdout: impl Into<Vec<u8>>) -> Self {
        Self {
            exit: 0,
            stdout: stdout.into(),
            stderr: Vec::new(),
        }
    }

    pub(crate) fn status(
        exit: i32,
        stdout: impl Into<Vec<u8>>,
        stderr: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            exit,
            stdout: stdout.into(),
            stderr: stderr.into(),
        }
    }
}

pub(crate) struct FakeCli {
    dir: PathBuf,
    program: PathBuf,
    log: PathBuf,
}

impl FakeCli {
    pub(crate) fn new(responses: Vec<FakeResponse>) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "nanofaas-cli-container-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).expect("create fake CLI directory");

        let helper = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/fake-container-cli.sh"
        ));
        let program = dir.join("fake-docker");
        std::os::unix::fs::symlink(helper, &program).expect("symlink fake CLI helper");
        let log = dir.join("argv.log");

        for (index, response) in responses.iter().enumerate() {
            let number = index + 1;
            fs::write(dir.join(format!("stdout-{number}")), &response.stdout)
                .expect("write fake stdout");
            fs::write(dir.join(format!("stderr-{number}")), &response.stderr)
                .expect("write fake stderr");
            fs::write(
                dir.join(format!("exit-{number}")),
                response.exit.to_string(),
            )
            .expect("write fake exit status");
        }

        Self { dir, program, log }
    }

    pub(crate) fn runtime(&self) -> CliContainerRuntime {
        CliContainerRuntime::new(self.program.clone())
    }

    pub(crate) fn argv(&self) -> Vec<Vec<String>> {
        let text = fs::read_to_string(&self.log).unwrap_or_default();
        text.lines()
            .filter(|line| !line.is_empty())
            .map(|line| {
                let mut parts: Vec<String> = line.split('\x1f').map(str::to_string).collect();
                if parts.last().is_some_and(String::is_empty) {
                    parts.pop();
                }
                parts
            })
            .collect()
    }

    fn program(&self) -> &Path {
        &self.program
    }
}

impl Drop for FakeCli {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn image_inventory_cli_preserves_untagged_rows_and_rejects_failed_output() {
    use crate::container_module::docker_runtime::DOCKER_IMAGE_INVENTORY_BYTES;
    use crate::deployment_result::ImageInventoryError;
    use std::time::Duration;

    let rows = concat!(
        r#"{"Repository":"<none>","Tag":"<none>","Digest":"<none>","ID":"sha256:abc"}"#,
        "\n\n",
        r#"{"Repository":"cache","Tag":"seed","Digest":"sha256:digest","ID":"sha256:def"}"#,
        "\n"
    );
    let fake = FakeCli::new(vec![
        FakeResponse::status(0, rows, vec![b'x'; 256 * 1024]),
        FakeResponse::ok(rows),
        FakeResponse::status(2, rows, "list failed"),
        FakeResponse::ok(format!("{rows}{{}}")),
        FakeResponse::ok(vec![b' '; DOCKER_IMAGE_INVENTORY_BYTES + 1]),
    ]);
    let runtime = fake.runtime();
    let budget = Duration::from_secs(3);
    let inventory = runtime.image_inventory(budget, 2).await.unwrap();
    assert_eq!(inventory.len(), 2);
    assert_eq!(inventory[0].image_id.as_deref(), Some("sha256:abc"));
    assert!(inventory[0].references.is_empty());
    assert!(inventory[0].digest.is_none());
    assert_eq!(inventory[1].references, ["cache:seed"]);
    assert_eq!(inventory[1].digest.as_deref(), Some("sha256:digest"));
    assert!(matches!(
        runtime.image_inventory(budget, 1).await,
        Err(ImageInventoryError::LimitExceeded)
    ));
    for _ in 0..2 {
        assert!(matches!(
            runtime.image_inventory(budget, 3).await,
            Err(ImageInventoryError::Backend)
        ));
    }
    assert!(matches!(
        runtime.image_inventory(budget, 2).await,
        Err(ImageInventoryError::LimitExceeded)
    ));
    assert_eq!(
        fake.argv()[0],
        [
            "image",
            "ls",
            "--all",
            "--no-trunc",
            "--digests",
            "--format",
            "{{json .}}"
        ]
    );
}

#[tokio::test]
async fn image_inventory_cli_enforces_the_requested_deadline() {
    use crate::deployment_result::ImageInventoryError;
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, Instant};

    let fake = FakeCli::new(Vec::new());
    let sleepy = fake.dir.join("sleepy-docker");
    fs::write(&sleepy, "#!/bin/sh\nexec /bin/sleep 15\n").unwrap();
    fs::set_permissions(&sleepy, fs::Permissions::from_mode(0o700)).unwrap();
    let runtime = CliContainerRuntime::new(sleepy);
    let start = Instant::now();
    assert!(matches!(
        runtime.image_inventory(Duration::from_millis(100), 2).await,
        Err(ImageInventoryError::Timeout)
    ));
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn cli_acknowledged_create_id_is_available_after_start_failure() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("created-id\n"),
        FakeResponse::status(1, "", "start failed"),
        FakeResponse::ok(""),
    ]);
    let runtime = fake.runtime();
    let handle = runtime.create_container(&host_spec()).await.unwrap();
    assert_eq!(handle.id, "created-id");
    assert!(matches!(
        runtime.start_container(&handle.id).await,
        Err(CliError::Status {
            operation: "start",
            status: Some(1)
        })
    ));
    assert!(matches!(
        runtime.start_container("--help").await,
        Err(CliError::InvalidSpec(_))
    ));
    runtime.remove_container(&handle.id).await.unwrap();
    let argv = fake.argv();
    assert_eq!(argv[0][0], "create");
    assert_eq!(argv[1], ["start", "created-id"]);
    assert_eq!(argv[2], ["rm", "-f", "created-id"]);
}

#[tokio::test]
async fn cli_acknowledged_id_inspection_reads_only_one_timeout() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok(
            r#"{"Image":"img:latest","Env":["TIMEOUT_MS=1000","TOKEN=secret-from-inspect"]}"#,
        ),
        FakeResponse::ok(r#"{"Image":"img:latest","Env":["TIMEOUT_MS=null"]}"#),
        FakeResponse::ok(
            r#"{"Image":"img:latest","Env":["TIMEOUT_MS=1000","TIMEOUT_MS=2000","TOKEN=secret-from-inspect"]}"#,
        ),
        FakeResponse::ok(r#"{"Image":"img:latest","Env":["TOKEN=secret-from-inspect"]}"#),
    ]);
    let runtime = fake.runtime();
    assert_eq!(
        runtime.container_timeout_ms("created-id").await.unwrap(),
        Some(1000)
    );
    assert_eq!(
        runtime.container_timeout_ms("created-id").await.unwrap(),
        None
    );
    for _ in 0..2 {
        let error = runtime
            .container_timeout_ms("created-id")
            .await
            .unwrap_err();
        assert!(
            matches!(&error, CliError::InvalidSpec(reason) if reason == "invalid inspected container timeout")
        );
        assert!(!format!("{error:?}").contains("secret-from-inspect"));
    }
    assert!(fake.argv().iter().all(|args| args
        == &[
            "container",
            "inspect",
            "--format",
            "{{json .Config}}",
            "created-id"
        ]));
}

#[tokio::test]
async fn cli_lifecycle_rolls_back_start_failure_then_restores_and_deletes_by_id() {
    use std::{net::Ipv4Addr, sync::Arc};

    use crate::container_module::docker_provider::{DockerPlacement, DockerProviderError};
    use crate::container_module::docker_runtime::DockerRuntime;
    use crate::container_readiness::ReadinessProbe;
    use crate::docker_lifecycle::DockerLifecycle;
    use crate::kubernetes_http_fixture::{Fixture, Reply};

    const PREFIX: &str = "nanofaas-echo-092c79e8f80e559e";
    let running = format!("ready-id\t{PREFIX}-r1\trunning\n");
    let fake = FakeCli::new(vec![
        FakeResponse::ok(""),
        FakeResponse::ok("failed-id\n"),
        FakeResponse::status(1, "", "start failed"),
        FakeResponse::ok(""),
        FakeResponse::ok(""),
        FakeResponse::ok("ready-id\n"),
        FakeResponse::ok(""),
        FakeResponse::ok(running.clone()),
        FakeResponse::ok("127.0.0.1:18080\n"),
        FakeResponse::ok(r#"{"Image":"img:latest","Env":["TIMEOUT_MS=1000"]}"#),
        FakeResponse::ok(running),
        FakeResponse::ok("127.0.0.1:18080\n"),
        FakeResponse::ok(""),
    ]);
    let http = Fixture::start().await;
    for _ in 0..2 {
        http.push(
            "GET",
            "/health",
            Reply::Json(200, serde_json::json!({"status":"up"})),
        );
    }
    let new_lifecycle = || {
        DockerLifecycle::new(
            DockerRuntime::Cli(Arc::new(fake.runtime())),
            DockerPlacement::Host {
                ip: Ipv4Addr::LOCALHOST.into(),
                ports: Default::default(),
            },
            None,
            ReadinessProbe::loopback(http.addr.port()).unwrap(),
            None,
            false,
        )
        .unwrap()
    };
    let spec = serde_json::from_value(serde_json::json!({
        "name":"echo", "image":"img:latest", "timeoutMs":1000, "executionMode":"DEPLOYMENT"
    }))
    .unwrap();
    let first = new_lifecycle();
    assert!(matches!(
        first.provision(&spec, 1).await,
        Err(DockerProviderError::Cli(CliError::StartFailed { id, .. })) if id == "failed-id"
    ));
    first.provision(&spec, 1).await.unwrap();
    drop(first);

    let restarted = new_lifecycle();
    restarted.reconcile(&spec, 1, PREFIX).await.unwrap();
    restarted.deprovision(&spec, PREFIX).await.unwrap();
    let args = fake.argv();
    assert_eq!(args[2], ["start", "failed-id"]);
    assert_eq!(args[3], ["rm", "-f", "failed-id"]);
    assert_eq!(args[6], ["start", "ready-id"]);
    assert_eq!(
        args[9],
        [
            "container",
            "inspect",
            "--format",
            "{{json .Config}}",
            "ready-id"
        ]
    );
    assert_eq!(args[12], ["rm", "-f", "ready-id"]);
    assert_eq!(args.len(), 13);
    http.shutdown().await;
}

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/local-provider/docker-cli.json"
    ))
    .expect("parse the pinned Docker CLI fixture")
}

#[tokio::test]
async fn docker_cli_registration_reports_pull_failure_without_creating_containers() {
    use std::sync::Arc;

    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    use crate::container_module::docker_provider::DockerPlacement;
    use crate::container_module::docker_runtime::DockerRuntime;
    use crate::container_readiness::ReadinessProbe;
    use crate::docker_lifecycle::DockerLifecycle;

    let immutable = format!("sha256:{}", "a".repeat(64));
    for (image, command, status, code) in [
        ("example/echo:1", "pull", 503, "IMAGE_REGISTRY_UNAVAILABLE"),
        (immutable.as_str(), "image", 500, "INTERNAL_ERROR"),
    ] {
        let fake = FakeCli::new(vec![FakeResponse::status(
            1,
            "",
            "private daemon diagnostic",
        )]);
        let provider = DockerLifecycle::new(
            DockerRuntime::Cli(Arc::new(fake.runtime())),
            DockerPlacement::Host {
                ip: Ipv4Addr::LOCALHOST.into(),
                ports: Default::default(),
            },
            None,
            ReadinessProbe::loopback(8080).unwrap(),
            None,
            false,
        )
        .unwrap();
        let catalog_path = fake.dir.join("functions.json");
        let state = crate::AppState::new_with_container_provider(
            crate::Config {
                catalog_path: catalog_path.clone(),
                experimental_in_memory: false,
                ..Default::default()
            },
            Arc::new(provider),
        )
        .await
        .unwrap();
        let response = crate::api::router(state.clone()).oneshot(
            Request::post("/v1/functions").header("content-type", "application/json")
                .body(Body::from(serde_json::json!({
                    "name":"echo", "image":image, "executionMode":"DEPLOYMENT",
                    "resources":{"limits":{"memoryMiB":256}}, "scalingConfig":{"minReplicas":1}
                }).to_string())).unwrap(),
        ).await.unwrap();
        let actual_status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(actual_status, status, "{json}");
        assert_eq!(json["error"], code);
        assert!(!String::from_utf8_lossy(&body).contains("private daemon diagnostic"));
        let args = fake.argv();
        assert_eq!(args.len(), 1);
        assert_eq!(args[0][0], command);
        assert_eq!(args[0].last().unwrap(), image);
        assert!(state.list_functions().is_empty());
        assert!(!catalog_path.exists());
        state.begin_shutdown();
        state.join_catalog_mutations().await.unwrap();
        state.join_shutdown().await.unwrap();
    }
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

fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .expect("string array")
        .iter()
        .map(|value| value.as_str().expect("string element").to_string())
        .collect()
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

fn fixture_run_spec(case: &Value) -> CliRunSpec {
    let input = &case["input"];
    CliRunSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: input["name"].as_str().expect("name").to_string(),
        image: input["image"].as_str().expect("image").to_string(),
        command: strings(&input["command"]),
        env: string_map(&input["env"]),
        labels: BTreeMap::new(),
        resources: Some(serde_json::from_value(input["resources"].clone()).expect("ResourceSpec")),
        bind_host: input
            .get("bindHost")
            .and_then(Value::as_str)
            .map(str::to_string),
        host_port: input["hostPort"].as_u64().expect("host port") as u16,
        strict_memory: input
            .get("strictMemory")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        cpuset: input
            .get("cpuset")
            .and_then(Value::as_str)
            .map(str::to_string),
    }
}

fn loopback() -> IpAddr {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

fn host_spec() -> CliRunSpec {
    CliRunSpec {
        saved_prefix: "nanofaas-echo".to_string(),
        name: "nanofaas-echo-r1".to_string(),
        image: "img:latest".to_string(),
        command: Vec::new(),
        env: BTreeMap::new(),
        labels: BTreeMap::new(),
        resources: None,
        bind_host: Some("127.0.0.1".to_string()),
        host_port: 18080,
        strict_memory: false,
        cpuset: None,
    }
}

#[tokio::test]
async fn fixture_create_preserves_the_java_launch_operands() {
    let case = case("runContainer_buildsDockerCompatibleCommand");
    let expected = &case["expected"];
    let spec = fixture_run_spec(&case);
    let fake = FakeCli::new(vec![FakeResponse::ok("container-id\n")]);
    let runtime = fake.runtime();

    let handle = runtime.create_container(&spec).await.expect("run succeeds");
    assert_eq!(handle.id, "container-id");
    assert_eq!(handle.name, "nanofaas-echo-r1");
    assert_eq!(handle.replica_index, 1);
    assert_eq!(handle.base_url, expected["baseUrl"].as_str().unwrap());

    let mut fixture_argv = strings(&case["javaArgv"]);
    fixture_argv.splice(..3, ["create".to_owned()]);
    let publish = fixture_argv.iter().position(|arg| arg == "-p").unwrap();
    assert_eq!(fixture_argv[publish + 1], "18080:8080");
    fixture_argv[publish + 1] = "127.0.0.1:18080:8080".to_owned();
    assert_eq!(fake.argv(), vec![fixture_argv]);
    assert_eq!(
        fake.program().file_name().and_then(|name| name.to_str()),
        Some("fake-docker")
    );
}

#[tokio::test]
async fn corrected_inventory_uses_untruncated_ids_and_stopped_replicas() {
    let case =
        case("listManagedContainers_returnsRunningAndStoppedOwnedReplicasWithIndexAndHostPort");
    let outputs = case["outputs"].as_array().expect("outputs");
    let fake = FakeCli::new(vec![
        FakeResponse::ok("id-r1\tnanofaas-echo-r1\trunning\nid-r2\tnanofaas-echo-r2\texited\n"),
        FakeResponse::ok(outputs[1].as_str().expect("port output")),
    ]);
    let runtime = fake.runtime();

    let replicas = runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
        .expect("list owned replicas");

    let expected = case["expected"].as_array().expect("expected replicas");
    assert_eq!(replicas.len(), expected.len());
    for (index, (replica, expected)) in replicas.iter().zip(expected).enumerate() {
        assert_eq!(replica.id, format!("id-r{}", index + 1));
        assert_eq!(replica.name, expected["name"].as_str().unwrap());
        assert_eq!(
            replica.replica_index,
            expected["replicaIndex"].as_u64().unwrap() as i32
        );
        assert_eq!(replica.running, expected["running"].as_bool().unwrap());
        // The fixture reports 0.0.0.0 while the configured host is 127.0.0.1.
        // #309 correction: a broad host cannot authorize a dispatch URL, but
        // the owned Engine ID and replica remain discoverable for cleanup.
        assert_eq!(replica.base_url, None);
    }
    // The pinned Java fixture still records the pre-#309 expectation; it is
    // immutable, so the corrected Rust behavior is asserted here instead.
    assert_eq!(
        expected[0]["baseUrl"].as_str(),
        Some("http://127.0.0.1:31001")
    );
    assert!(!replicas[1].running);

    assert_eq!(
        fake.argv()[0],
        vec![
            "ps".to_string(),
            "-a".to_string(),
            "--no-trunc".to_string(),
            "--filter".to_string(),
            "label=io.nanofaas.managed=true".to_string(),
            "--filter".to_string(),
            "label=io.nanofaas.function=echo".to_string(),
            "--format".to_string(),
            "{{.ID}}\t{{.Names}}\t{{.State}}".to_string()
        ]
    );
    assert_eq!(
        fake.argv()[1],
        vec![
            "port".to_string(),
            "id-r1".to_string(),
            "8080/tcp".to_string()
        ]
    );
}

#[tokio::test]
async fn pinned_java_baseline_argv_is_recorded_separately() {
    let list =
        case("listManagedContainers_returnsRunningAndStoppedOwnedReplicasWithIndexAndHostPort");
    let list_argv = list["javaArgv"].as_array().expect("list argv");
    assert_eq!(
        strings(&list_argv[0]),
        vec![
            "docker",
            "ps",
            "-a",
            "--filter",
            "label=io.nanofaas.managed=true",
            "--filter",
            "label=io.nanofaas.function=echo",
            "--format",
            "{{.Names}}\t{{.State}}"
        ]
    );
    assert_eq!(
        strings(&list_argv[1]),
        vec!["docker", "port", "nanofaas-echo-r1", "8080/tcp"]
    );

    let remove = case("unsuccessfulRemovalIsIdempotentOnlyAfterSuccessfulAbsenceCheck");
    let remove_argv = remove["javaArgv"].as_array().expect("remove argv");
    assert_eq!(strings(&remove_argv[0]), vec!["docker", "rm", "-f", "gone"]);
    assert_eq!(
        strings(&remove_argv[1]),
        vec!["docker", "ps", "-a", "--format", "{{.Names}}"]
    );
    assert!(!remove["cases"][0]["cleanupComplete"].as_bool().unwrap());
    assert!(remove["cases"][1]["cleanupComplete"].as_bool().unwrap());
}

#[tokio::test]
async fn corrected_remove_with_failed_inventory_is_incomplete() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "No such container: id-gone", ""),
        FakeResponse::status(1, "daemon unavailable", ""),
    ]);
    let runtime = fake.runtime();

    let error = match runtime.remove_container("id-gone").await {
        Ok(()) => panic!("failed inventory must not prove absence"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::Status {
            operation: "ps",
            status: Some(1),
            ..
        }
    ));
    assert_eq!(
        fake.argv(),
        vec![
            vec!["rm".to_string(), "-f".to_string(), "id-gone".to_string()],
            vec![
                "ps".to_string(),
                "-a".to_string(),
                "--no-trunc".to_string(),
                "--format".to_string(),
                "{{.ID}}".to_string()
            ]
        ]
    );
}

#[tokio::test]
async fn corrected_remove_with_successful_absent_inventory_is_idempotent() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "No such container: id-gone", ""),
        FakeResponse::ok("id-other\n"),
    ]);
    let runtime = fake.runtime();

    runtime
        .remove_container("id-gone")
        .await
        .expect("successful inventory proves absence");
    assert_eq!(fake.argv().len(), 2);
}

#[tokio::test]
async fn version_checks_only_the_exit_status() {
    let fake = FakeCli::new(vec![FakeResponse::ok("anything\n")]);
    let runtime = fake.runtime();

    runtime.version().await.expect("version succeeds");
    assert_eq!(fake.argv(), vec![vec!["version".to_string()]]);
}

#[tokio::test]
async fn version_failure_reports_unavailable() {
    let fake = FakeCli::new(vec![FakeResponse::status(1, "", "not installed")]);
    let runtime = fake.runtime();

    let error = match runtime.version().await {
        Ok(()) => panic!("failed version check is not success"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error,
            CliError::Status {
                operation: "version",
                status: Some(1),
                ..
            }
        ),
        "unexpected error: {error:?}"
    );
}

#[tokio::test]
async fn podman_human_state_keeps_a_running_replica_eligible_for_adoption() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok(
            "id-r1\tnanofaas-echo-r1\tUp Less than a second ago\n\
             id-r2\tnanofaas-echo-r2\tPaused\n\
             id-r3\tnanofaas-echo-r3\tExited (0) 3 seconds ago\n",
        ),
        FakeResponse::ok("127.0.0.1:38080\n"),
    ]);

    let owned = fake
        .runtime()
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
        .unwrap();
    assert!(owned[0].running);
    assert_eq!(owned[0].base_url.as_deref(), Some("http://127.0.0.1:38080"));
    assert!(!owned[1].running);
    assert!(!owned[2].running);
    assert_eq!(fake.argv().len(), 2);
}

#[tokio::test]
async fn immutable_image_inspects_without_pull() {
    let image = format!("sha256:{}", "a".repeat(64));
    let fake = FakeCli::new(vec![FakeResponse::ok(format!("{image}\n"))]);
    let runtime = fake.runtime();

    runtime
        .ensure_image(&image)
        .await
        .expect("matching immutable image");

    assert_eq!(
        fake.argv(),
        vec![vec![
            "image".to_string(),
            "inspect".to_string(),
            "--format".to_string(),
            "{{.Id}}".to_string(),
            image
        ]]
    );
}

#[tokio::test]
async fn immutable_image_accepts_the_same_unprefixed_id_from_podman() {
    let digest = "a".repeat(64);
    let image = format!("sha256:{digest}");
    let fake = FakeCli::new(vec![FakeResponse::ok(format!("{digest}\n"))]);

    fake.runtime().ensure_image(&image).await.unwrap();
    assert_eq!(fake.argv().len(), 1);
    assert_eq!(fake.argv()[0][0], "image");
}

#[tokio::test]
async fn immutable_image_rejects_nonmatching_or_partial_ids() {
    let image = format!("sha256:{}", "a".repeat(64));
    let different = "b".repeat(64);
    for actual in [
        format!("sha256:{different}"),
        different,
        "a".repeat(63),
        "A".repeat(64),
    ] {
        let fake = FakeCli::new(vec![FakeResponse::ok(format!("{actual}\n"))]);
        let error = fake.runtime().ensure_image(&image).await.unwrap_err();
        assert!(matches!(
            error,
            CliError::ImageMismatch { requested, actual: returned }
                if requested == image && returned == actual
        ));
        assert_eq!(fake.argv().len(), 1);
        assert_eq!(fake.argv()[0][0], "image");
    }
}

#[tokio::test]
async fn repository_digest_is_pulled() {
    let image = format!("example/echo@sha256:{}", "a".repeat(64));
    let fake = FakeCli::new(vec![FakeResponse::ok("")]);
    let runtime = fake.runtime();

    runtime
        .ensure_image(&image)
        .await
        .expect("digest is pulled");
    assert_eq!(fake.argv(), vec![vec!["pull".to_string(), image]]);
}

#[tokio::test]
async fn mutable_image_is_pulled() {
    let fake = FakeCli::new(vec![FakeResponse::ok("")]);
    let runtime = fake.runtime();

    runtime
        .ensure_image("img:latest")
        .await
        .expect("mutable image is pulled");
    assert_eq!(
        fake.argv(),
        vec![vec!["pull".to_string(), "img:latest".to_string()]]
    );
}

#[tokio::test]
async fn run_conflict_returns_an_error_without_removing() {
    let fake = FakeCli::new(vec![FakeResponse::status(
        125,
        "",
        "container name already in use",
    )]);
    let runtime = fake.runtime();

    let error = match runtime.create_container(&host_spec()).await {
        Ok(_) => panic!("run conflict is not success"),
        Err(error) => error,
    };
    assert!(
        matches!(error, CliError::Conflict),
        "unexpected error: {error:?}"
    );
    assert!(
        !error.to_string().contains("container name already in use"),
        "diagnostic text must not be exposed"
    );
    assert_eq!(fake.argv().len(), 1);
    assert!(!fake.argv()[0].contains(&"rm".to_string()));
}

#[tokio::test]
async fn run_conflict_is_classified_from_stdout_diagnostics_too() {
    let fake = FakeCli::new(vec![FakeResponse::status(
        125,
        "container name already exists",
        "",
    )]);
    let runtime = fake.runtime();

    let error = match runtime.create_container(&host_spec()).await {
        Ok(_) => panic!("run conflict is not success"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::Conflict));
    assert_eq!(fake.argv().len(), 1);
}

#[tokio::test]
async fn other_run_failures_remain_conservative_status_errors() {
    let fake = FakeCli::new(vec![FakeResponse::status(1, "", "image not found")]);
    let runtime = fake.runtime();

    let error = match runtime.create_container(&host_spec()).await {
        Ok(_) => panic!("run failure is not success"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::Status {
            operation: "create",
            status: Some(1),
            ..
        }
    ));
    assert!(!error.to_string().contains("image not found"));
}

#[tokio::test]
async fn caller_supplied_ownership_labels_become_label_flags() {
    let mut spec = host_spec();
    spec.labels
        .insert("io.nanofaas.managed".into(), "true".into());
    spec.labels
        .insert("io.nanofaas.function".into(), "echo".into());
    spec.labels.insert("io.nanofaas.replica".into(), "1".into());
    let fake = FakeCli::new(vec![FakeResponse::ok("container-labels\n")]);
    let runtime = fake.runtime();

    runtime.create_container(&spec).await.expect("run succeeds");
    let argv = &fake.argv()[0];
    assert!(argv.contains(&"--label".to_string()));
    assert!(argv.contains(&"io.nanofaas.function=echo".to_string()));
    assert!(argv.contains(&"io.nanofaas.managed=true".to_string()));
    assert!(argv.contains(&"io.nanofaas.replica=1".to_string()));
}

#[tokio::test]
async fn truncated_inventory_is_an_error_not_absence() {
    let fake = FakeCli::new(vec![FakeResponse::ok("a".repeat(4096))]);
    let mut runtime = fake.runtime();
    runtime.stream_limit = 1024;

    let error = match runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
    {
        Ok(_) => panic!("truncated inventory must fail"),
        Err(error) => error,
    };
    assert!(
        matches!(error, CliError::Command(CommandError::StreamLimit)),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        fake.argv().len(),
        1,
        "no port lookup after failed inventory"
    );
}

#[tokio::test]
async fn truncated_inventory_after_failed_remove_does_not_prove_absence() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "No such container: gone", ""),
        FakeResponse::ok("a".repeat(4096)),
    ]);
    let mut runtime = fake.runtime();
    runtime.stream_limit = 1024;

    let error = match runtime.remove_container("id-gone").await {
        Ok(()) => panic!("truncated inventory must not complete cleanup"),
        Err(error) => error,
    };
    assert!(
        matches!(error, CliError::Command(CommandError::StreamLimit)),
        "unexpected error: {error:?}"
    );
}

#[tokio::test]
async fn malformed_labelled_inventory_entry_is_not_dropped() {
    let fake = FakeCli::new(vec![FakeResponse::ok(
        "id-foreign\tforeign-container\trunning\n",
    )]);
    let runtime = fake.runtime();

    let error = match runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
    {
        Ok(_) => panic!("malformed owned entry must not be dropped"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::InvalidContainerName(name) if name == "foreign-container"
    ));
    assert_eq!(fake.argv().len(), 1);
}

#[tokio::test]
async fn run_without_an_engine_result_is_an_error() {
    let fake = FakeCli::new(vec![FakeResponse::ok("")]);
    let runtime = fake.runtime();

    let error = match runtime.create_container(&host_spec()).await {
        Ok(_) => panic!("empty run output is invalid"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::MissingOutput("create")));
}

#[tokio::test]
async fn stopped_only_inventory_returns_no_urls() {
    let fake = FakeCli::new(vec![FakeResponse::ok("id-r2\tnanofaas-echo-r2\texited\n")]);
    let runtime = fake.runtime();

    let replicas = runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
        .expect("stopped inventory succeeds");
    assert_eq!(replicas.len(), 1);
    assert_eq!(replicas[0].id, "id-r2");
    assert!(!replicas[0].running);
    assert_eq!(replicas[0].base_url, None);
    assert_eq!(fake.argv().len(), 1, "stopped replicas skip port lookup");
}

#[tokio::test]
async fn comma_separated_aliases_select_the_saved_prefix_name() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("id-r1\tlegacy-alias,nanofaas-echo-r1\trunning\n"),
        FakeResponse::ok("127.0.0.1:31001\n"),
    ]);
    let runtime = fake.runtime();

    let replicas = runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
        .expect("aliases are resolved by saved prefix");
    assert_eq!(replicas.len(), 1);
    assert_eq!(replicas[0].id, "id-r1");
    assert_eq!(replicas[0].name, "nanofaas-echo-r1");
    assert_eq!(
        replicas[0].base_url.as_deref(),
        Some("http://127.0.0.1:31001")
    );
}

#[tokio::test]
async fn port_probe_retries_transient_failures() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "", "transient"),
        FakeResponse::ok(""),
        FakeResponse::ok("127.0.0.1:31001\n"),
    ]);
    let runtime = fake.runtime();

    assert_eq!(
        runtime
            .published_port("id-r1", loopback())
            .await
            .expect("third probe succeeds"),
        Some(31001)
    );
    assert_eq!(fake.argv().len(), 3);
    for argv in fake.argv() {
        assert_eq!(
            argv,
            vec![
                "port".to_string(),
                "id-r1".to_string(),
                "8080/tcp".to_string()
            ]
        );
    }
}

#[tokio::test]
async fn port_probe_failure_after_three_attempts_is_a_typed_error() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "", "transient"),
        FakeResponse::status(1, "", "transient"),
        FakeResponse::status(1, "", "transient"),
    ]);
    let runtime = fake.runtime();

    let error = match runtime.published_port("id-r1", loopback()).await {
        Ok(_) => panic!("a final unsuccessful probe is not a missing binding"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::Status {
            operation: "port",
            status: Some(1)
        }
    ));
    assert_eq!(fake.argv().len(), 3);
}

#[tokio::test]
async fn port_probe_successful_empty_after_three_is_no_binding() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok(""),
        FakeResponse::ok(""),
        FakeResponse::ok(""),
    ]);
    let runtime = fake.runtime();

    assert_eq!(
        runtime
            .published_port("id-r1", loopback())
            .await
            .expect("empty successful probes mean no binding"),
        None
    );
    assert_eq!(fake.argv().len(), 3);
}

#[tokio::test]
async fn failed_port_probe_short_circuits_inventory_without_mutation() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("id-r1\tnanofaas-echo-r1\trunning\n"),
        FakeResponse::status(1, "", "transient"),
        FakeResponse::status(1, "", "transient"),
        FakeResponse::status(1, "", "transient"),
    ]);
    let runtime = fake.runtime();

    let error = match runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
    {
        Ok(_) => panic!("unknown address must not look like no binding"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::Status {
            operation: "port",
            status: Some(1)
        }
    ));
    let argv = fake.argv();
    assert_eq!(argv.len(), 4);
    assert!(!argv.iter().any(|invocation| {
        invocation
            .first()
            .is_some_and(|program| program == "rm" || program == "create")
    }));
}

#[tokio::test]
async fn malformed_port_output_is_an_error() {
    let fake = FakeCli::new(vec![FakeResponse::ok("garbage\n")]);
    let runtime = fake.runtime();

    let error = match runtime.published_port("id-r1", loopback()).await {
        Ok(_) => panic!("malformed port output must be an error"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::InvalidSpec(reason) if reason.contains("port output")));
    assert_eq!(fake.argv().len(), 1);
}

#[tokio::test]
async fn id_remove_proves_absence_with_the_id_inventory() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "No such container: id-r1", ""),
        FakeResponse::ok("id-other\n"),
    ]);
    let runtime = fake.runtime();

    runtime
        .remove_container("id-r1")
        .await
        .expect("ID inventory proves absence");
    assert_eq!(
        fake.argv(),
        vec![
            vec!["rm".to_string(), "-f".to_string(), "id-r1".to_string()],
            vec![
                "ps".to_string(),
                "-a".to_string(),
                "--no-trunc".to_string(),
                "--format".to_string(),
                "{{.ID}}".to_string()
            ]
        ]
    );
}

#[tokio::test]
async fn id_remove_still_present_is_incomplete() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "No such container: id-r1", ""),
        FakeResponse::ok("id-r1\n"),
    ]);
    let runtime = fake.runtime();

    let error = match runtime.remove_container("id-r1").await {
        Ok(()) => panic!("present ID must not be treated as absent"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::RemovalIncomplete(target) if target == "id-r1"
    ));
}

#[tokio::test]
async fn leading_dash_operands_are_rejected_before_spawn() {
    let fake = FakeCli::new(vec![]);
    let runtime = fake.runtime();

    let mut spec = host_spec();
    spec.name = "-evil-r1".to_string();
    let error = match runtime.create_container(&spec).await {
        Ok(_) => panic!("leading-dash name must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::InvalidSpec(reason) if reason.contains("name")));

    let mut spec = host_spec();
    spec.image = "-evil:latest".to_string();
    let error = match runtime.create_container(&spec).await {
        Ok(_) => panic!("leading-dash image must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::InvalidSpec(reason) if reason.contains("image")));

    let error = match runtime.remove_container("-evil").await {
        Ok(()) => panic!("leading-dash removal target must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::InvalidSpec(reason) if reason.contains("Engine ID")));
    assert!(
        fake.argv().is_empty(),
        "no CLI invocation for rejected operands"
    );
}

#[tokio::test]
async fn strict_memory_requires_a_positive_limit_before_spawn() {
    let fake = FakeCli::new(vec![]);
    let runtime = fake.runtime();

    let mut spec = host_spec();
    spec.strict_memory = true;
    let error = match runtime.create_container(&spec).await {
        Ok(_) => panic!("missing strict memory limit must fail"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::InvalidSpec(reason) if reason.contains("positive memory limit")
    ));

    let mut spec = host_spec();
    spec.strict_memory = true;
    spec.resources =
        Some(serde_json::from_str(r#"{"limits":{"memoryMiB":0}}"#).expect("zero memory limit"));
    let error = match runtime.create_container(&spec).await {
        Ok(_) => panic!("zero strict memory limit must fail"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::InvalidSpec(reason) if reason.contains("positive memory limit")
    ));
    assert!(
        fake.argv().is_empty(),
        "rejected strict memory never spawns"
    );
}

#[tokio::test]
async fn create_omits_redundant_and_unconfigured_resource_flags() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("container-default\n"),
        FakeResponse::ok("container-limited\n"),
    ]);
    let runtime = fake.runtime();
    let mut spec = host_spec();
    runtime
        .create_container(&spec)
        .await
        .expect("unlimited create");
    spec.resources = Some(
        serde_json::from_str(r#"{"requests":{"memoryMiB":256},"limits":{"memoryMiB":256}}"#)
            .expect("matching memory request and limit"),
    );
    runtime
        .create_container(&spec)
        .await
        .expect("limited create");

    assert_eq!(
        fake.argv(),
        [
            vec![
                "create",
                "--name",
                "nanofaas-echo-r1",
                "-p",
                "127.0.0.1:18080:8080",
                "img:latest"
            ],
            vec![
                "create",
                "--name",
                "nanofaas-echo-r1",
                "-p",
                "127.0.0.1:18080:8080",
                "--memory",
                "256m",
                "img:latest"
            ],
        ]
    );
}

#[tokio::test]
async fn strict_memory_pins_swap_and_cpuset_is_passed_through() {
    let mut spec = host_spec();
    spec.strict_memory = true;
    spec.cpuset = Some("0-1".to_string());
    spec.resources =
        Some(serde_json::from_str(r#"{"limits":{"memoryMiB":512}}"#).expect("memory limit"));
    let fake = FakeCli::new(vec![FakeResponse::ok("container-strict\n")]);
    let runtime = fake.runtime();

    runtime.create_container(&spec).await.expect("run succeeds");
    let argv = &fake.argv()[0];
    assert!(
        argv.windows(2)
            .any(|pair| pair[0] == "--memory" && pair[1] == "512m")
    );
    assert!(
        argv.windows(2)
            .any(|pair| pair[0] == "--memory-swap" && pair[1] == "512m")
    );
    assert!(
        argv.windows(2)
            .any(|pair| pair[0] == "--cpuset-cpus" && pair[1] == "0-1")
    );
}

#[tokio::test]
async fn non_utf8_inventory_is_an_error_not_absence() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "No such container: id-gone", ""),
        FakeResponse::ok(vec![0xff, 0xfe]),
    ]);
    let runtime = fake.runtime();

    let error = match runtime.remove_container("id-gone").await {
        Ok(()) => panic!("non-UTF8 inventory must not prove absence"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::InvalidSpec(reason) if reason.contains("UTF-8")
    ));
}

#[tokio::test]
async fn malformed_inventory_row_is_an_error_not_absence() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(1, "No such container: id-gone", ""),
        FakeResponse::ok("id with space\n"),
    ]);
    let runtime = fake.runtime();

    let error = match runtime.remove_container("id-gone").await {
        Ok(()) => panic!("malformed inventory row must not prove absence"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::InvalidSpec(reason) if reason.contains("malformed")
    ));
}

#[tokio::test]
async fn malformed_ids_cannot_become_cleanup_targets() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("id-one\nid-two\n"),
        FakeResponse::ok("invalid id\tnanofaas-echo-r1\texited\n"),
    ]);
    let runtime = fake.runtime();
    assert!(matches!(
        runtime.create_container(&host_spec()).await,
        Err(CliError::InvalidSpec(_))
    ));
    assert!(matches!(
        runtime.list_owned("echo", "nanofaas-echo", None).await,
        Err(CliError::InvalidSpec(_))
    ));
    assert_eq!(fake.argv().len(), 2);
}

#[tokio::test]
async fn bare_port_output_does_not_authorize_dispatch() {
    let fake = FakeCli::new(vec![FakeResponse::ok("31080\n")]);
    assert_eq!(
        fake.runtime()
            .published_port("id-1", loopback())
            .await
            .expect("a bare port is a successful probe"),
        None,
        "a port without a host cannot prove the configured binding"
    );
    assert_eq!(fake.argv().len(), 1, "no retry for non-empty output");
}

#[tokio::test]
async fn run_publishes_the_configured_bind_address_explicitly() {
    for (bind_host, expected_publish, expected_url) in [
        (None, "127.0.0.1:18080:8080", "http://127.0.0.1:18080"),
        (Some("::1"), "[::1]:18080:8080", "http://[::1]:18080"),
        (
            Some("0.0.0.0"),
            "0.0.0.0:18080:8080",
            "http://127.0.0.1:18080",
        ),
        (Some("::"), "[::]:18080:8080", "http://[::1]:18080"),
    ] {
        let mut spec = host_spec();
        spec.bind_host = bind_host.map(str::to_string);
        let fake = FakeCli::new(vec![FakeResponse::ok("container-id\n")]);
        let runtime = fake.runtime();

        let handle = runtime.create_container(&spec).await.expect("run succeeds");
        assert_eq!(handle.base_url, expected_url, "{bind_host:?}");

        let argv = &fake.argv()[0];
        let publish = argv.iter().position(|arg| arg == "-p").expect("-p");
        assert_eq!(argv[publish + 1], expected_publish, "{bind_host:?}");
    }
}

#[tokio::test]
async fn list_owned_requires_the_configured_host_and_one_distinct_port() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("id-r1\tnanofaas-echo-r1\trunning\nid-r2\tnanofaas-echo-r2\trunning\n"),
        FakeResponse::ok("127.0.0.1:31001\n127.0.0.1:31001\n"),
        FakeResponse::ok("127.0.0.1:31001\n127.0.0.1:31002\n"),
    ]);
    let runtime = fake.runtime();

    let replicas = runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
        .expect("list owned replicas");

    assert_eq!(replicas.len(), 2);
    assert_eq!(replicas[0].id, "id-r1");
    assert_eq!(
        replicas[0].base_url.as_deref(),
        Some("http://127.0.0.1:31001")
    );
    assert_eq!(replicas[1].id, "id-r2");
    assert_eq!(replicas[1].base_url, None);
}

#[tokio::test]
async fn list_owned_rejects_broad_or_foreign_hosts_without_losing_the_engine_id() {
    for reported in ["0.0.0.0:31001", "10.0.0.5:31001"] {
        let fake = FakeCli::new(vec![
            FakeResponse::ok("id-r1\tnanofaas-echo-r1\trunning\n"),
            FakeResponse::ok(format!("{reported}\n")),
        ]);
        let runtime = fake.runtime();

        let replicas = runtime
            .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
            .await
            .expect("list owned replicas");
        assert_eq!(replicas.len(), 1);
        assert_eq!(replicas[0].id, "id-r1");
        assert!(replicas[0].running);
        assert_eq!(replicas[0].base_url, None, "{reported}");
        assert_eq!(fake.argv().len(), 2, "{reported}: no retry");
    }
}

#[tokio::test]
async fn list_owned_missing_host_is_not_an_authorized_binding() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("id-r1\tnanofaas-echo-r1\trunning\n"),
        FakeResponse::ok("31001\n"),
    ]);
    let runtime = fake.runtime();

    let replicas = runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
        .expect("a bare port retains the owned replica");
    assert_eq!(replicas.len(), 1);
    assert_eq!(replicas[0].id, "id-r1");
    assert_eq!(replicas[0].base_url, None);
    assert_eq!(fake.argv().len(), 2);
}

#[tokio::test]
async fn list_owned_malformed_port_output_is_not_discovery() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("id-r1\tnanofaas-echo-r1\trunning\n"),
        FakeResponse::ok("0.0.0.0:31001\ngarbage\n"),
    ]);
    let runtime = fake.runtime();

    let error = match runtime
        .list_owned("echo", "nanofaas-echo", Some("127.0.0.1"))
        .await
    {
        Ok(_) => panic!("malformed port output must not authorize discovery"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::InvalidSpec(reason) if reason.contains("port output")));
    assert_eq!(fake.argv().len(), 2);
}

#[tokio::test]
async fn list_owned_brackets_ipv6_and_uses_loopback_for_wildcards() {
    for (bind_host, reported, expected_url) in [
        ("::1", "[::1]:31001", "http://[::1]:31001"),
        ("0.0.0.0", "0.0.0.0:31001", "http://127.0.0.1:31001"),
        ("::", "[::]:31001", "http://[::1]:31001"),
    ] {
        let fake = FakeCli::new(vec![
            FakeResponse::ok("id-r1\tnanofaas-echo-r1\trunning\n"),
            FakeResponse::ok(format!("{reported}\n")),
        ]);
        let runtime = fake.runtime();

        let replicas = runtime
            .list_owned("echo", "nanofaas-echo", Some(bind_host))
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
async fn non_ip_bind_hosts_are_rejected_before_spawn() {
    let fake = FakeCli::new(vec![]);
    let runtime = fake.runtime();

    for bind_host in ["localhost", "[::1]", "127.0.0.1 "] {
        let mut spec = host_spec();
        spec.bind_host = Some(bind_host.to_string());
        let error = match runtime.create_container(&spec).await {
            Ok(_) => panic!("non-IP bind host must be rejected"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            CliError::InvalidSpec(reason) if reason.contains("not an IP address")
        ));
    }

    let error = match runtime
        .list_owned("echo", "nanofaas-echo", Some("localhost"))
        .await
    {
        Ok(_) => panic!("non-IP bind host must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::InvalidSpec(reason) if reason.contains("not an IP address")
    ));
    assert!(
        fake.argv().is_empty(),
        "rejected bind hosts never spawn the CLI"
    );
}

#[tokio::test]
async fn a_change_of_the_limits_updates_the_container_in_place() {
    let resources = |text: &str| serde_json::from_str(text).unwrap();
    let both = resources(
        r#"{"requests":{"cpu":0.25,"memoryMiB":128},"limits":{"cpu":1.5,"memoryMiB":256}}"#,
    );
    let cpu = resources(r#"{"requests":null,"limits":{"cpu":2,"memoryMiB":null}}"#);
    let fake = FakeCli::new(vec![
        FakeResponse::ok("id\n"),
        FakeResponse::ok("id\n"),
        FakeResponse::ok("id\n"),
        FakeResponse::status(1, "", "no such container"),
    ]);
    let runtime = fake.runtime();
    runtime.update_resources("abc", &both, false).await.unwrap();
    runtime.update_resources("abc", &both, true).await.unwrap();
    runtime.update_resources("abc", &cpu, false).await.unwrap();
    assert!(runtime.update_resources("abc", &cpu, false).await.is_err());
    assert!(runtime.update_resources("-x", &cpu, false).await.is_err());
    let words = |line: &str| line.split(' ').map(str::to_owned).collect::<Vec<_>>();
    assert_eq!(
        fake.argv(),
        [
            // Docker refuses a memory limit above the swap limit.
            "update --cpu-shares 256 --cpus 1.5 --memory-reservation 128m --memory 256m --memory-swap 512m abc",
            "update --cpu-shares 256 --cpus 1.5 --memory-reservation 128m --memory 256m --memory-swap 256m abc",
            "update --cpus 2 abc",
            "update --cpus 2 abc",
        ]
        .map(words)
    );
}

/// Podman 4 keeps showing in `inspect` the limit the container was created with.
#[tokio::test]
async fn the_memory_limit_is_read_where_the_runtime_tells_the_one_in_force() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("536870912 runc\n"),
        FakeResponse::ok("268435456 oci\n"),
        FakeResponse::ok("536870912\n"),
        // None of these may pass for a limit.
        FakeResponse::ok("0 runc\n"),
        FakeResponse::ok("\n"),
        FakeResponse::status(1, "536870912 runc\n", "no such container"),
    ]);
    let runtime = fake.runtime();
    for _ in 0..2 {
        assert_eq!(runtime.memory_limit("abc").await.unwrap(), 512 << 20);
    }
    for _ in 0..3 {
        assert!(runtime.memory_limit("abc").await.is_err());
    }
    let format = "{{.HostConfig.Memory}} {{.HostConfig.Runtime}}";
    let inspect = vec!["container", "inspect", "--format", format, "abc"];
    let stats = vec!["stats", "--no-stream", "--format", "{{.MemLimit}}", "abc"];
    assert_eq!(fake.argv()[..3], [inspect.clone(), inspect, stats]);
}

/// Docker prints binary units, Podman decimal ones.
#[tokio::test]
async fn the_memory_held_is_read_in_the_units_of_both_runtimes() {
    let printed = [
        ("5.309MiB / 64MiB", Some(5_566_890)),
        ("1.5GiB / 7.65GiB", Some(1_610_612_736)),
        ("880KiB / 64MiB", Some(901_120)),
        ("512B / 64MiB", Some(512)),
        ("52.43MB / 268.4MB", Some(52_430_000)),
        ("1.2GB / 8GB", Some(1_200_000_000)),
        ("905.2kB / 67.11MB", Some(905_200)),
        // A stopped container: taken for a reading, any limit would look safe.
        ("0B / 0B", None),
        ("-- / --", None),
        ("", None),
    ];
    let replies = printed.map(|(text, _)| FakeResponse::ok(text));
    let fake = FakeCli::new(replies.into());
    let runtime = fake.runtime();
    for (text, bytes) in printed {
        assert_eq!(runtime.memory_usage("abc").await.ok(), bytes, "{text}");
    }
    let stats = ["stats", "--no-stream", "--format", "{{.MemUsage}}", "abc"];
    assert_eq!(fake.argv()[0], stats);
}

#[tokio::test]
async fn only_a_plain_cpu_count_is_a_ceiling() {
    let fake = FakeCli::new(vec![
        FakeResponse::ok("8\n"),
        // Podman has no .NCPU.
        FakeResponse::ok("<no value>\n"),
        FakeResponse::ok("0\n"),
        FakeResponse::status(125, "8\n", "can't evaluate field NCPU"),
    ]);
    let runtime = fake.runtime();
    assert_eq!(runtime.host_cpus().await, Some(8));
    for _ in 0..3 {
        assert_eq!(runtime.host_cpus().await, None);
    }
    assert_eq!(fake.argv()[0], ["info", "--format", "{{.NCPU}}"]);
}
