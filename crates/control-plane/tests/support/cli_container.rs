//! Fixtures for the private Docker-compatible CLI container adapter.
//!
//! The pinned Java fixture drives the real argv of version, pull or immutable
//! inspect, run, list, port and remove. A generated executable records argv and
//! returns scripted results, so the adapter is exercised through the actual
//! subprocess runner without a Docker installation. Limit, conflict and
//! malformed-identity cases are local negative fixtures.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::cli_command::CommandError;
use crate::cli_container::{CliContainerRuntime, CliError, CliRunSpec};
use crate::container_names::OwnedReplica;
use serde_json::Value;

struct FakeResponse {
    exit: i32,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

impl FakeResponse {
    fn ok(stdout: impl Into<Vec<u8>>) -> Self {
        Self {
            exit: 0,
            stdout: stdout.into(),
            stderr: Vec::new(),
        }
    }

    fn status(exit: i32, stdout: impl Into<Vec<u8>>, stderr: impl Into<Vec<u8>>) -> Self {
        Self {
            exit,
            stdout: stdout.into(),
            stderr: stderr.into(),
        }
    }
}

struct FakeCli {
    dir: PathBuf,
    program: PathBuf,
    log: PathBuf,
}

impl FakeCli {
    fn new(responses: Vec<FakeResponse>) -> Self {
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

    fn runtime(&self) -> CliContainerRuntime {
        CliContainerRuntime::new(self.program.clone())
    }

    fn argv(&self) -> Vec<Vec<String>> {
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

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/local-provider/docker-cli.json"
    ))
    .expect("parse the pinned Docker CLI fixture")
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
async fn fixture_run_builds_the_docker_compatible_argv() {
    let case = case("runContainer_buildsDockerCompatibleCommand");
    let expected = &case["expected"];
    let spec = fixture_run_spec(&case);
    let fake = FakeCli::new(vec![FakeResponse::ok("container-id\n")]);
    let runtime = fake.runtime();

    let handle = runtime.run_container(&spec).await.expect("run succeeds");
    assert_eq!(handle.id, "container-id");
    assert_eq!(handle.name, "nanofaas-echo-r1");
    assert_eq!(handle.replica_index, 1);
    assert_eq!(handle.base_url, expected["baseUrl"].as_str().unwrap());

    let fixture_argv = strings(&case["javaArgv"]);
    assert_eq!(
        fake.argv(),
        vec![fixture_argv[1..].to_vec()],
        "executable is the fake CLI; product argv must match the Java fixture"
    );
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

    let expected: Vec<OwnedReplica> = case["expected"]
        .as_array()
        .expect("expected replicas")
        .iter()
        .enumerate()
        .map(|(index, replica)| OwnedReplica {
            id: format!("id-r{}", index + 1),
            name: replica["name"].as_str().unwrap().to_string(),
            replica_index: replica["replicaIndex"].as_u64().unwrap() as i32,
            base_url: replica["baseUrl"].as_str().map(str::to_string),
            running: replica["running"].as_bool().unwrap(),
        })
        .collect();
    assert_eq!(replicas, expected);
    assert!(!replicas[1].running);
    assert_eq!(replicas[1].base_url, None);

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
async fn immutable_image_with_a_different_id_is_rejected() {
    let image = format!("sha256:{}", "a".repeat(64));
    let different = format!("sha256:{}", "b".repeat(64));
    let fake = FakeCli::new(vec![FakeResponse::ok(format!("{different}\n"))]);
    let runtime = fake.runtime();

    let error = match runtime.ensure_image(&image).await {
        Ok(()) => panic!("different digest must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::ImageMismatch { requested, actual }
            if requested == image && actual == different
    ));
    assert_eq!(fake.argv().len(), 1);
    assert!(!fake.argv()[0].contains(&"pull".to_string()));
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

    let error = match runtime.run_container(&host_spec()).await {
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

    let error = match runtime.run_container(&host_spec()).await {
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

    let error = match runtime.run_container(&host_spec()).await {
        Ok(_) => panic!("run failure is not success"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CliError::Status {
            operation: "run",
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

    runtime.run_container(&spec).await.expect("run succeeds");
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

    let error = match runtime.run_container(&host_spec()).await {
        Ok(_) => panic!("empty run output is invalid"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::MissingOutput("run")));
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
        FakeResponse::ok("0.0.0.0:31001\n"),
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
        FakeResponse::ok("0.0.0.0:31001\n"),
    ]);
    let runtime = fake.runtime();

    assert_eq!(
        runtime
            .published_port("id-r1")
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

    let error = match runtime.published_port("id-r1").await {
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
            .published_port("id-r1")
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
            .is_some_and(|program| program == "rm" || program == "run")
    }));
}

#[tokio::test]
async fn malformed_port_output_is_an_error() {
    let fake = FakeCli::new(vec![FakeResponse::ok("garbage\n")]);
    let runtime = fake.runtime();

    let error = match runtime.published_port("id-r1").await {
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
    let error = match runtime.run_container(&spec).await {
        Ok(_) => panic!("leading-dash name must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(error, CliError::InvalidSpec(reason) if reason.contains("name")));

    let mut spec = host_spec();
    spec.image = "-evil:latest".to_string();
    let error = match runtime.run_container(&spec).await {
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
    let error = match runtime.run_container(&spec).await {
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
    let error = match runtime.run_container(&spec).await {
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
async fn strict_memory_pins_swap_and_cpuset_is_passed_through() {
    let mut spec = host_spec();
    spec.strict_memory = true;
    spec.cpuset = Some("0-1".to_string());
    spec.resources =
        Some(serde_json::from_str(r#"{"limits":{"memoryMiB":512}}"#).expect("memory limit"));
    let fake = FakeCli::new(vec![FakeResponse::ok("container-strict\n")]);
    let runtime = fake.runtime();

    runtime.run_container(&spec).await.expect("run succeeds");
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
        runtime.run_container(&host_spec()).await,
        Err(CliError::InvalidSpec(_))
    ));
    assert!(matches!(
        runtime.list_owned("echo", "nanofaas-echo", None).await,
        Err(CliError::InvalidSpec(_))
    ));
    assert_eq!(fake.argv().len(), 2);
}

#[tokio::test]
async fn port_probe_accepts_a_bare_published_port() {
    let fake = FakeCli::new(vec![FakeResponse::ok("31080\n")]);
    assert_eq!(
        fake.runtime().published_port("id-1").await.unwrap(),
        Some(31080)
    );
}
