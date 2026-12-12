//! Black-box CLI contract tests.
//!
//! Every test spawns the real `nanofaas` binary and talks to a real TCP fake
//! control plane. Expectations are derived from the pinned Java CLI sources
//! (`RootCommand`, `ControlPlaneClient`, `FunctionApplier`, `InvokeCommand`,
//! `ExecGetCommand`, `ConfigStore`, `JsonInput`), not from the Rust output.

use nanofaas_protocol::FunctionSpec;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::fs::File;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
// Preserve the historical Rust status outside recipe builds.
const RUNTIME_EXIT: i32 = if cfg!(feature = "recipe") { 1 } else { 70 };
const CLI_TIMEOUT: Duration = Duration::from_secs(15);
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(15);

const SPEC_YAML: &str = "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
";

const ADMIN_SPEC: &str = "\
paths:
  /v1/admin/runtime-config:
    get: {}
  /v1/admin/runtime-config/{namespace}:
    patch: {}
  /v1/admin/runtime-config/{namespace}/validate:
    post: {}
";

const FUNCTION_MANAGEMENT_SPEC: &str = "\
paths:
  /v1/functions/{name}:
    patch: {}
  /v1/functions/{name}/replicas:
    get: {}
    put: {}
";

#[test]
fn function_test_runs_sorted_json_cases_and_reports_mixed_results() {
    let home = TempDir::new();
    let payloads = home.path().join("cases");
    home.write("cases/data/value.JSON", "{\"count\":7}");
    home.write("cases/data/blob", "\u{0001}\u{0002}\u{0003}");
    home.write("cases/data/plain.txt", "a line\n");
    home.write(
        "cases/40-text.json",
        r#"{"input":"@data/plain.txt","expected":null}"#,
    );
    home.write("cases/30-platform.json", r#"{"input":0,"expected":null}"#);
    home.write("cases/20-error.json", r#"{"input":null,"expected":null}"#);
    home.write("cases/15-float.json", r#"{"input":0,"expected":1}"#);
    home.write("cases/10-base64.json", r#"{"input":"@data/blob","input-encoding":"BASE64","expected":"ok","expectedStatusCode":202}"#);
    home.write("cases/01-json.json", r#"{"description":"JSON reference","input":"@data/value.JSON","expected":{"a":[1.00],"b":true},"expectedStatusCode":"201"}"#);
    home.write("cases/ignore.JSON", "not a case");
    home.write("cases/subdir.json/ignored.json", "not a case");
    let server = FakeServer::start(vec![
        FakeResponse::body(
            201,
            br#"{"status":"success","output":{"b":true,"a":[1.0]}}"#.to_vec(),
        )
        .header("X-NanoFaaS-Function-Status", "true"),
        FakeResponse::json(200, json!({"status":"success","output":"ok"})),
        FakeResponse::body(200, br#"{"status":"success","output":1.0}"#.to_vec()),
        FakeResponse::json(
            200,
            json!({"status":"error","error":{"code":"FAILED","message":"fixture"}}),
        ),
        FakeResponse::new(502),
        FakeResponse::json(200, json!({"status":"success","output":null})),
    ]);
    let run = run_cli(
        &[
            "fn",
            "test",
            "echo",
            "--payloads",
            payloads.to_str().unwrap(),
            "--timeout-ms=123",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 1);
    assert!(run.stderr.is_empty());
    assert!(
        run.stdout
            .starts_with("✅ 01-json.json - JSON reference\n❌ 10-base64.json")
    );
    assert!(run.stdout.contains("expected http status: 202"));
    assert!(run.stdout.contains("❌ 15-float.json - 15-float.json"));
    assert!(run.stdout.contains("expected: 1"));
    assert!(run.stdout.contains("actual:   1.0"));
    assert!(run.stdout.contains("status: error"));
    assert!(run.stdout.contains("30-platform.json - invocation failed"));
    assert!(
        run.stdout
            .ends_with("✅ 40-text.json - 40-text.json\n2 passed, 4 failed\n")
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 6);
    assert!(
        requests
            .iter()
            .all(|request| request.header("x-timeout-ms") == Some("123"))
    );
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].target, "/v1/functions/echo:invoke");
    assert_eq!(requests[0].json(), invocation_request(json!({"count":7})));
    assert_eq!(requests[1].json()["input"], "AQID");
    assert_eq!(requests[5].json()["input"], "a line\n");
}

#[test]
fn function_test_compares_the_marked_http_status_even_if_the_body_says_success() {
    let home = TempDir::new();
    let rejected = home.write(
        "default.json",
        r#"{"input":0,"expected":{"error":"missing"}}"#,
    );
    let accepted = home.write(
        "explicit.json",
        r#"{"input":0,"expected":{"error":"missing"},"expectedStatusCode":422}"#,
    );
    let response = |status| {
        FakeResponse::json(
            status,
            json!({"status":"success","output":{"error":"missing"}}),
        )
        .header("X-NanoFaaS-Function-Status", "true")
    };
    for (path, status, exit) in [
        (&rejected, 404, 1),
        (&accepted, 422, 0),
        (&accepted, 200, 1),
    ] {
        let server = FakeServer::start(vec![response(status)]);
        let run = run_cli(
            &[
                "fn",
                "test",
                "echo",
                "--payloads",
                path.to_str().unwrap(),
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, exit);
        assert!(run.stderr.is_empty());
        if exit == 0 {
            assert!(run.stdout.contains("1 passed, 0 failed"));
        } else {
            assert!(run.stdout.contains("0 passed, 1 failed"));
            assert!(
                run.stdout
                    .contains(&format!("actual http status:   {status}")),
                "{}",
                run.stdout
            );
        }
        assert_eq!(server.request_count(), 1);
    }
}

#[test]
fn function_test_resolves_references_from_a_bare_payload_path() {
    let home = TempDir::new();
    home.write("case.json", r#"{"input":"@input.txt","expected":"same"}"#);
    home.write("input.txt", "same");
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        json!({"status":"success","output":"same"}),
    )]);
    let run = run_cli_at(
        &[
            "fn",
            "test",
            "echo",
            "--payloads=case.json",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
        Some(home.path()),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "✅ case.json - case.json\n1 passed, 0 failed\n");
    assert_eq!(server.requests()[0].json()["input"], "same");
}

#[cfg(unix)]
#[test]
fn deploy_uses_manifest_paths_and_ordered_arguments_before_applying() {
    let home = TempDir::new();
    write_runtime_fixture(&home, "docker");
    write_runtime_fixture(&home, "podman");
    let recipe = home.write(
        "manifests/function.yaml",
        r#"name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
concurrency: 2
x-cli:
  build:
    context: ../src/../context space
    dockerfile: files/../Containerfile
    push: false
    platform: linux/amd64
    buildArgs:
      Z_LAST: "literal $(exit 19)"
      A_FIRST: true
"#,
    );
    let context = home.path().join("context space");
    let dockerfile = context.join("Containerfile");
    for (runtime, prefix) in [
        ("docker", &["buildx", "build", "--load"][..]),
        ("podman", &["build"]),
    ] {
        let existing = function_details("echo", "example/echo:1");
        let server = FakeServer::start(vec![
            FakeResponse::new(409),
            FakeResponse::json(200, existing.clone()),
            FakeResponse::json(200, existing),
        ]);
        let (run, args) = run_deploy(&home, &recipe, runtime, &server, "0", false);
        assert_exit(&run, 0);
        assert_eq!(run.stdout, "runtime output\n");
        let mut expected = prefix.to_vec();
        expected.extend([
            "--tag",
            "example/echo:1",
            "--platform",
            "linux/amd64",
            "-f",
            dockerfile.to_str().unwrap(),
            "--build-arg",
            "Z_LAST=literal $(exit 19)",
            "--build-arg",
            "A_FIRST=true",
            context.to_str().unwrap(),
        ]);
        assert_eq!(args.lines().collect::<Vec<_>>(), expected, "{runtime}");
        let requests = server.requests();
        assert_eq!(
            requests
                .iter()
                .map(|r| r.method.as_str())
                .collect::<Vec<_>>(),
            ["POST", "GET", "PATCH"]
        );
        assert!(requests[0].json().get("x-cli").is_none());
        assert_eq!(requests[2].json(), json!({"concurrency":2}));
    }
}

#[cfg(unix)]
#[test]
fn deploy_rejects_an_invalid_or_absent_manifest_before_build_or_http() {
    let home = TempDir::new();
    write_runtime_fixture(&home, "docker");
    let server = FakeServer::start(vec![]);
    let missing_image = home.write(
        "no-image.yaml",
        "name: echo\nx-cli:\n  build:\n    context: .\n",
    );
    let blank_image = home.write(
        "blank-image.yaml",
        "name: echo\nimage: ' '\nx-cli:\n  build:\n    context: .\n",
    );
    let missing_build = home.write("no-build.yaml", "name: echo\nimage: example/echo:1\n");
    let missing_context = home.write(
        "no-context.yaml",
        "name: echo\nimage: example/echo:1\nx-cli:\n  build:\n    dockerfile: Dockerfile\n",
    );
    let absent = home.path().join("missing.yaml");
    for (path, diagnostic) in [
        (missing_image, "Missing image"),
        (blank_image, "Missing image"),
        (missing_build, "Missing x-cli.build"),
        (missing_context, "Missing x-cli.build.context"),
        (absent, "Failed to read"),
    ] {
        let (run, args) = run_deploy(&home, &path, "docker", &server, "0", false);
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(diagnostic), "{}", run.stderr);
        assert!(args.is_empty(), "{} unexpectedly built", path.display());
    }
    assert_eq!(server.request_count(), 0);
}

#[cfg(unix)]
#[test]
fn deploy_respects_build_failure_and_podman_push_policy() {
    let home = TempDir::new();
    write_runtime_fixture(&home, "docker");
    write_runtime_fixture(&home, "podman");
    let manifest = "name: echo\nimage: example/echo:1\nx-cli:\n  build:\n    context: .\n";
    let recipe = home.write("function.yaml", manifest);
    let server = FakeServer::start(vec![]);
    let (run, args) = run_deploy(&home, &recipe, "docker", &server, "17", false);
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("exit code 17"), "{}", run.stderr);
    let dockerfile = home.path().join("Dockerfile");
    assert_eq!(
        args.lines().collect::<Vec<_>>(),
        [
            "buildx",
            "build",
            "--push",
            "--tag",
            "example/echo:1",
            "-f",
            dockerfile.to_str().unwrap(),
            home.path().to_str().unwrap(),
        ]
    );
    let (run, args) = run_deploy(&home, &recipe, "podman", &server, "0", false);
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("--push is not supported with podman"));
    assert!(args.is_empty());
    let (run, args) = run_deploy(&home, &recipe, "containerd", &server, "0", false);
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr
            .contains("Unsupported container runtime: containerd")
    );
    assert!(args.is_empty());
    assert_eq!(server.request_count(), 0);

    let recipe = home.write(
        "function.yaml",
        &format!("{manifest}    push: false\n    platform: '  '\n"),
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let (run, args) = run_deploy(&home, &recipe, "podman", &server, "0", false);
    assert_exit(&run, 0);
    assert_eq!(
        args.lines().collect::<Vec<_>>(),
        [
            "build",
            "--tag",
            "example/echo:1",
            "-f",
            dockerfile.to_str().unwrap(),
            home.path().to_str().unwrap()
        ]
    );
    assert_eq!(server.requests()[0].method, "POST");
}

#[cfg(unix)]
#[test]
fn deploy_applies_the_built_image_and_forwards_replace() {
    let home = TempDir::new();
    write_runtime_fixture(&home, "docker");
    let recipe = home.write(
        "function.yaml",
        &format!("{SPEC_YAML}x-cli:\n  build:\n    context: .\n    push: false\n"),
    );
    let created = || FakeResponse::json(201, function_details("echo", "example/echo:1"));
    let conflict = || FakeResponse::new(409);
    let differing_image = || FakeResponse::json(200, function_details("echo", "example/echo:2"));
    let cases = [
        (false, vec![created()], &["POST"][..], 0),
        (
            false,
            vec![conflict(), differing_image()],
            &["POST", "GET"],
            RUNTIME_EXIT,
        ),
        (
            true,
            vec![
                conflict(),
                differing_image(),
                FakeResponse::new(204),
                created(),
            ],
            &["POST", "GET", "DELETE", "POST"],
            0,
        ),
        (
            false,
            vec![
                conflict(),
                FakeResponse::json(200, function_details("echo", "example/echo:1")),
            ],
            &["POST", "GET"],
            0,
        ),
        (
            false,
            vec![conflict(), FakeResponse::new(404), created()],
            &["POST", "GET", "POST"],
            0,
        ),
    ];
    for (replace, responses, methods, expected_exit) in cases {
        let server = FakeServer::start(responses);
        let (run, argv) = run_deploy(&home, &recipe, "docker", &server, "0", replace);
        assert_exit(&run, expected_exit);
        assert!(argv.starts_with("buildx\nbuild\n--load\n"));
        let requests = server.requests();
        assert_eq!(
            requests
                .iter()
                .map(|request| request.method.as_str())
                .collect::<Vec<_>>(),
            methods
        );
        for request in requests {
            if request.method == "POST" {
                assert_eq!(request.target, "/v1/functions");
                assert_eq!(request.json()["image"], "example/echo:1");
            } else {
                assert_eq!(request.target, "/v1/functions/echo");
            }
        }
    }
}

#[cfg(unix)]
fn write_runtime_fixture(home: &TempDir, runtime: &str) {
    use std::os::unix::fs::PermissionsExt;
    let executable = home.write(
        &format!("bin/{runtime}"),
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$COMMAND_LOG\"\nprintf 'runtime output\\n'\nexit \"$COMMAND_EXIT\"\n",
    );
    std::fs::set_permissions(executable, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[cfg(unix)]
fn run_deploy(
    home: &TempDir,
    file: &Path,
    runtime: &str,
    server: &FakeServer,
    exit: &str,
    replace: bool,
) -> (RunResult, String) {
    let fixture_bin = home.path().join("bin");
    let log = home.write("argv.txt", "");
    let endpoint = server.url();
    let mut args = vec![
        "deploy",
        "-f",
        file.to_str().unwrap(),
        "--endpoint",
        &endpoint,
    ];
    if runtime != "docker" {
        args.extend(["--runtime", runtime]);
    }
    if replace {
        args.push("--replace");
    }
    let run = run_cli(
        &args,
        &[
            ("PATH", fixture_bin.to_str()),
            ("COMMAND_LOG", log.to_str()),
            ("COMMAND_EXIT", Some(exit)),
        ],
        None,
        home.path(),
    );
    (run, std::fs::read_to_string(log).unwrap())
}

#[test]
fn control_plane_contract_prints_the_original_bytes() {
    let home = TempDir::new();
    let spec = "# keep this comment\nopenapi: 3.0.3\npaths: {}";
    let server = FakeServer::start(vec![FakeResponse::body(200, spec.as_bytes().to_vec())]);
    let run = run_cli(
        &[
            "control-plane",
            "contract",
            "--endpoint",
            &server.url_with_path("/gateway/"),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, spec);
    assert_eq!(server.requests()[0].target, "/gateway/openapi.yaml");
}

#[test]
fn management_commands_report_the_upstream_status_and_error_body() {
    let home = TempDir::new();
    let patch = home.write("update.yaml", "concurrency: 3\n");
    let patch = patch.to_str().unwrap();
    let cases = [
        (
            &["control-plane", "contract"][..],
            None,
            "GET",
            "/openapi.yaml",
            500,
        ),
        (&["fn", "list"], None, "GET", "/v1/functions", 500),
        (
            &["fn", "update", "echo", "-f", patch],
            Some(FUNCTION_MANAGEMENT_SPEC),
            "PATCH",
            "/v1/functions/echo",
            500,
        ),
        (
            &["fn", "replicas", "get", "echo"],
            Some(FUNCTION_MANAGEMENT_SPEC),
            "GET",
            "/v1/functions/echo/replicas",
            400,
        ),
        (
            &["fn", "replicas", "set", "echo", "2"],
            Some(FUNCTION_MANAGEMENT_SPEC),
            "PUT",
            "/v1/functions/echo/replicas",
            503,
        ),
    ];
    for (command, contract, method, path, status) in cases {
        let mut responses = Vec::new();
        if let Some(contract) = contract {
            responses.push(FakeResponse::body(200, contract.as_bytes().to_vec()));
        }
        responses.push(FakeResponse::body(status, b"operation rejected".to_vec()));
        let server = FakeServer::start(responses);
        let endpoint = server.url();
        let mut args = vec!["--endpoint", &endpoint];
        args.extend_from_slice(command);
        let run = run_cli(&args, &[], None, home.path());
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stdout.is_empty(), "{command:?}");
        assert!(
            run.stderr.contains(&format!("Control-plane HTTP {status}")),
            "{}",
            run.stderr
        );
        assert!(run.stderr.contains("operation rejected"), "{}", run.stderr);
        let requests = server.requests();
        assert_eq!(requests.len(), 1 + usize::from(contract.is_some()));
        let request = requests.last().unwrap();
        assert_eq!(request.method, method);
        assert_eq!(request.target, path);
    }
}

#[test]
fn control_plane_info_fetches_only_advertised_metadata_and_accepts_a_missing_route() {
    let home = TempDir::new();
    let fetch = |body: &str| FakeResponse::body(200, body.as_bytes().to_vec());
    let core = "paths:\n  /v1/functions/{name}/replicas:\n    get: {}\n  /v1/functions/{name}:enqueue:\n    post:\n      responses:\n        '501': {}\n";
    let enabled = format!(
        "{FUNCTION_MANAGEMENT_SPEC}{}",
        concat!(
            "  /v1/functions/{name}:enqueue:\n    post:\n      responses:\n        '202': {}\n",
            "  /modules/build-metadata:\n    get: {}\n",
            "  /v1/admin/runtime-config:\n    get: {}\n",
            "  /v1/admin/runtime-config/{namespace}:\n    patch: {}\n",
            "  /v1/admin/runtime-config/{namespace}/validate:\n    post: {}\n",
        ),
    );
    let metadata = json!({"version":"0.1.0","revision":null,"modules":["build-metadata"],
                          "build":{"type":"rust"},"runtime":{"javaVersion":null}});
    let server = FakeServer::start(vec![
        fetch(core),
        FakeResponse::body(200, ASYNC_INVOCATION_SPEC.to_vec()),
        fetch(&enabled),
        FakeResponse::json(200, metadata.clone()),
        fetch(&enabled),
        FakeResponse::new(404),
    ]);
    let info = || {
        let run = run_cli(
            &["control-plane", "info", "--endpoint", &server.url()],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, 0);
        serde_json::from_str::<Value>(&run.stdout).unwrap()
    };
    assert_eq!(
        info(),
        json!({
            "metadata":null, "capabilities":{"functionUpdate":false,"replicas":false,
                "asyncInvocation":false,"buildMetadata":false,"runtimeConfig":false}
        })
    );
    assert_eq!(
        info(),
        json!({
            "metadata":null, "capabilities":{"functionUpdate":false,"replicas":false,
                "asyncInvocation":true,"buildMetadata":false,"runtimeConfig":false}
        })
    );
    let expected = json!({"functionUpdate":true,"replicas":true,"asyncInvocation":true,
                          "buildMetadata":true,"runtimeConfig":true});
    assert_eq!(info(), json!({"metadata":metadata,"capabilities":expected}));
    assert_eq!(info(), json!({"metadata":null,"capabilities":expected}));
    assert_eq!(
        server
            .requests()
            .iter()
            .map(|r| r.target.as_str())
            .collect::<Vec<_>>(),
        [
            "/openapi.yaml",
            "/openapi.yaml",
            "/openapi.yaml",
            "/modules/build-metadata",
            "/openapi.yaml",
            "/modules/build-metadata"
        ],
    );
}

#[test]
fn control_plane_info_rejects_malformed_openapi_before_fetching_metadata() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::body(200, b"[1, 2".to_vec())]);
    let run = run_cli(
        &["control-plane", "info", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stdout.is_empty());
    assert!(run.stderr.contains("Failed to parse OpenAPI document"));
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].target, "/openapi.yaml");
}

#[test]
fn version_uses_the_cli_build_version_without_loading_config() {
    let home = TempDir::new();
    let broken = home.write("invalid.yaml", "[");
    for flag in ["--version", "-V"] {
        let run = run_cli(
            &[flag, "--config", broken.to_str().unwrap()],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, 0);
        assert_eq!(
            run.stdout,
            concat!("nanofaas ", env!("CARGO_PKG_VERSION"), "\n")
        );
    }
}

#[test]
fn function_update_checks_the_contract_and_sends_only_mutable_fields() {
    let temp = TempDir::new();
    let patch = temp.write(
        "update.yaml",
        "timeoutMs: 45000\nmaxRetries: null\nconcurrency: '3'\nconcurrencyControl:\n  mode: FIXED\n",
    );
    let immutable = temp.write("image.yaml", "image: changed\n");
    let empty = temp.write("empty.yaml", "maxRetries: null\n");
    let contract = || FakeResponse::body(200, FUNCTION_MANAGEMENT_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        FakeResponse::body(200, b"paths: {}".to_vec()),
        contract(),
        contract(),
        contract(),
        FakeResponse::json(200, function_details("echo name", "example/echo:1")),
    ]);
    let update = |file: &Path| {
        run_cli(
            &[
                "fn",
                "update",
                "echo name",
                "-f",
                file.to_str().unwrap(),
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            temp.path(),
        )
    };
    let missing = update(&temp.path().join("missing.yaml"));
    assert_exit(&missing, RUNTIME_EXIT);
    assert!(
        missing
            .stderr
            .contains("Function updates are not supported")
    );
    assert_exit(&update(&immutable), RUNTIME_EXIT);
    let no_change = update(&empty);
    assert_exit(&no_change, RUNTIME_EXIT);
    assert!(no_change.stderr.contains("Function update is empty"));
    let changed = update(&patch);
    assert_exit(&changed, 0);
    assert!(changed.stdout.is_empty());
    let requests = server.requests();
    assert_eq!(requests.len(), 5);
    assert!(
        requests[..4]
            .iter()
            .all(|r| r.method == "GET" && r.target == "/openapi.yaml")
    );
    assert_eq!(requests[4].method, "PATCH");
    assert_eq!(requests[4].target, "/v1/functions/echo%20name");
    let body = requests[4].json();
    assert_eq!(body.as_object().unwrap().len(), 3);
    assert_eq!(body["timeoutMs"], 45000);
    assert_eq!(body["concurrency"], 3);
    assert_eq!(body["concurrencyControl"]["mode"], "FIXED");
}

#[test]
fn function_replicas_checks_both_operations_and_accepts_zero() {
    let temp = TempDir::new();
    let contract = || FakeResponse::body(200, FUNCTION_MANAGEMENT_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        FakeResponse::body(
            200,
            b"paths:\n  /v1/functions/{name}/replicas:\n    get: {}\n".to_vec(),
        ),
        contract(),
        FakeResponse::json(
            200,
            json!({"name":"echo","desiredReplicas":2,"readyReplicas":1}),
        ),
        contract(),
        FakeResponse::json(200, json!({"function":"echo","replicas":0})),
        contract(),
        FakeResponse::json(200, json!({"function":"echo","replicas":3})),
    ]);
    let run = |operation, replicas: Option<&str>| {
        let endpoint = server.url();
        let mut args = vec!["fn", "replicas", operation, "echo", "--endpoint", &endpoint];
        args.extend(replicas);
        run_cli(&args, &[], None, temp.path())
    };
    let negative = run("set", Some("-1"));
    assert_exit(&negative, RUNTIME_EXIT);
    assert!(
        negative
            .stderr
            .contains("Replica count must not be negative")
    );
    let unsupported = run("get", None);
    assert_exit(&unsupported, RUNTIME_EXIT);
    assert!(
        unsupported
            .stderr
            .contains("Replica management is not supported")
    );
    let current = run("get", None);
    assert_exit(&current, 0);
    assert_eq!(
        serde_json::from_str::<Value>(&current.stdout).unwrap(),
        json!({"name":"echo","desiredReplicas":2,"readyReplicas":1})
    );
    for (argument, count) in [("0", 0), ("3", 3)] {
        let scaled = run("set", Some(argument));
        assert_exit(&scaled, 0);
        assert_stdout_json(&scaled, &json!({"function":"echo","replicas":count}));
    }
    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .map(|r| (r.method.as_str(), r.target.as_str()))
            .collect::<Vec<_>>(),
        [
            ("GET", "/openapi.yaml"),
            ("GET", "/openapi.yaml"),
            ("GET", "/v1/functions/echo/replicas"),
            ("GET", "/openapi.yaml"),
            ("PUT", "/v1/functions/echo/replicas"),
            ("GET", "/openapi.yaml"),
            ("PUT", "/v1/functions/echo/replicas"),
        ]
    );
    assert_eq!(requests[4].json(), json!({"replicas":0}));
    assert_eq!(requests[6].json(), json!({"replicas":3}));
    assert_eq!(requests[6].header("content-type"), Some("application/json"));
}

#[test]
fn enqueue_uses_the_advertised_contract_and_requires_accepted_status() {
    let temp = TempDir::new();
    let contract = |response| {
        FakeResponse::body(
            200,
            format!("paths:\n  /v1/functions/{{name}}:enqueue:\n    post:\n      responses:\n        '{response}': {{}}\n").into_bytes(),
        )
    };
    let server = FakeServer::start(vec![
        contract(501),
        contract(202),
        FakeResponse::json(202, json!({"executionId":"e1","status":"queued"})),
        contract(202),
        FakeResponse::json(200, json!({"executionId":"other","status":"success"}))
            .header("X-NanoFaaS-Function-Status", "true"),
        contract(202),
        FakeResponse::body(202, Vec::new()),
    ]);
    let endpoint = format!("http://{}/gateway/", server.addr);
    let run = |input| {
        run_cli(
            &[
                "enqueue",
                "echo space",
                "--endpoint",
                &endpoint,
                "--trace-id",
                "trace",
                "--idempotency-key=stable",
                "-d",
                input,
            ],
            &[],
            None,
            temp.path(),
        )
    };
    let disabled = run("@missing.json");
    assert_exit(&disabled, RUNTIME_EXIT);
    assert!(
        disabled
            .stderr
            .contains("Asynchronous invocation is not supported")
    );

    let accepted = run(r#"{"work":1}"#);
    assert_exit(&accepted, 0);
    assert_eq!(
        serde_json::from_str::<Value>(&accepted.stdout).unwrap(),
        json!({"executionId":"e1","status":"queued","output":null,"error":null,
               "statusCode":null,"headers":null,"encoding":null})
    );
    let unexpected = run("null");
    assert_exit(&unexpected, RUNTIME_EXIT);
    assert!(unexpected.stdout.is_empty());
    assert!(unexpected.stderr.contains("enqueue function"));
    let malformed = run("null");
    assert_exit(&malformed, RUNTIME_EXIT);
    assert!(malformed.stderr.contains("Failed to parse JSON"));

    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .map(|r| (r.method.as_str(), r.target.as_str()))
            .collect::<Vec<_>>(),
        [
            ("GET", "/gateway/openapi.yaml"),
            ("GET", "/gateway/openapi.yaml"),
            ("POST", "/gateway/v1/functions/echo%20space:enqueue"),
            ("GET", "/gateway/openapi.yaml"),
            ("POST", "/gateway/v1/functions/echo%20space:enqueue"),
            ("GET", "/gateway/openapi.yaml"),
            ("POST", "/gateway/v1/functions/echo%20space:enqueue"),
        ]
    );
    assert_eq!(requests[2].header("idempotency-key"), Some("stable"));
    assert_eq!(requests[2].header("x-trace-id"), Some("trace"));
    assert_eq!(requests[2].header("x-timeout-ms"), None);
    assert_eq!(
        requests[2].json(),
        json!({"input":{"work":1},"metadata":null,"headers":null})
    );
}

const ASYNC_INVOCATION_SPEC: &[u8] =
    b"paths:\n  /v1/functions/{name}:enqueue:\n    post:\n      responses:\n        '202': {}\n";

#[test]
fn enqueue_reads_file_and_stdin_after_discovery() {
    let home = TempDir::new();
    let file = home.write("input.json", r#"{"from":"file"}"#);
    let file_argument = format!("@{}", file.display());
    for (argument, stdin, source) in [
        (file_argument.as_str(), None, "file"),
        ("@-", Some(br#"{"from":"stdin"}"#.as_slice()), "stdin"),
    ] {
        let server = FakeServer::start(vec![
            FakeResponse::body(200, ASYNC_INVOCATION_SPEC.to_vec()),
            FakeResponse::json(202, json!({"executionId":"e1","status":"queued"})),
        ]);
        let run = run_cli(
            &[
                "enqueue",
                "echo",
                "-d",
                argument,
                "--endpoint",
                &server.url(),
            ],
            &[],
            stdin,
            home.path(),
        );
        assert_exit(&run, 0);
        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].target, "/openapi.yaml");
        assert_eq!(requests[1].method, "POST");
        assert_eq!(requests[1].target, "/v1/functions/echo:enqueue");
        assert_eq!(
            requests[1].json(),
            invocation_request(json!({"from":source}))
        );
    }
}

#[test]
fn enqueue_rejects_bad_input_without_posting_after_discovery() {
    let home = TempDir::new();
    let missing_argument = format!("@{}", home.path().join("missing.json").display());
    for (argument, message) in [
        (missing_argument.as_str(), "Failed to read input"),
        ("{", "Invalid JSON input"),
    ] {
        let server = FakeServer::start(vec![FakeResponse::body(
            200,
            ASYNC_INVOCATION_SPEC.to_vec(),
        )]);
        let run = run_cli(
            &[
                "enqueue",
                "echo",
                "-d",
                argument,
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(message), "{}", run.stderr);
        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].target, "/openapi.yaml");
    }
}

#[test]
fn enqueue_with_no_route_only_fetches_openapi() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::body(200, b"paths: {}".to_vec())]);
    let run = run_cli(
        &["enqueue", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr
            .contains("Asynchronous invocation is not supported")
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].target, "/openapi.yaml");
}

#[test]
fn runtime_config_cli_discovers_capability_and_reads_only_missing_revision() {
    let temp = TempDir::new();
    let values = temp.write(
        "values.yaml",
        "strategy: shared-queue\nvalues:\n  logLevel: on\n",
    );
    let explicit = temp.write(
        "revision.yaml",
        "expectedRevision: 7\nvalues:\n  strategy: per-function\n",
    );
    let spec = || FakeResponse::body(200, ADMIN_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        spec(),
        FakeResponse::json(200, json!({"revision":4})),
        FakeResponse::json(200, json!({"revision":5})),
        spec(),
        FakeResponse::json(200, json!({"revision":8})),
        spec(),
        FakeResponse::json(409, json!({"currentRevision":9})),
        spec(),
        FakeResponse::json(200, json!({"valid":true})),
    ]);
    let endpoint = format!("http://{}", server.addr);
    let run = |operation, file: &Path| {
        run_cli(
            &[
                "--endpoint",
                &endpoint,
                "control-plane",
                "config",
                operation,
                "scheduler",
                "-f",
                file.to_str().unwrap(),
            ],
            &[],
            None,
            temp.path(),
        )
    };

    let updated = run("patch", &values);
    assert!(updated.status.success(), "{}", updated.stderr);
    assert_eq!(
        serde_json::from_str::<Value>(&updated.stdout).unwrap(),
        json!({"revision":5})
    );
    let updated = run("patch", &explicit);
    assert_exit(&updated, 0);
    assert_stdout_json(&updated, &json!({"revision":8}));
    let stale = run("patch", &explicit);
    assert_eq!(stale.status.code(), Some(RUNTIME_EXIT));
    assert!(
        stale.stderr.contains("current revision is 9"),
        "{}",
        stale.stderr
    );
    let validated = run("validate", &values);
    assert!(validated.status.success(), "{}", validated.stderr);
    assert_eq!(
        serde_json::from_str::<Value>(&validated.stdout).unwrap(),
        json!({"valid":true})
    );

    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| (request.method.as_str(), request.target.as_str()))
            .collect::<Vec<_>>(),
        [
            ("GET", "/openapi.yaml"),
            ("GET", "/v1/admin/runtime-config"),
            ("PATCH", "/v1/admin/runtime-config/scheduler"),
            ("GET", "/openapi.yaml"),
            ("PATCH", "/v1/admin/runtime-config/scheduler"),
            ("GET", "/openapi.yaml"),
            ("PATCH", "/v1/admin/runtime-config/scheduler"),
            ("GET", "/openapi.yaml"),
            ("POST", "/v1/admin/runtime-config/scheduler/validate"),
        ]
    );
    assert_eq!(
        requests[2].json(),
        json!({"expectedRevision":4,"values":{"strategy":"shared-queue","values":{"logLevel":"on"}}})
    );
    assert_eq!(
        requests[4].json(),
        json!({"expectedRevision":7,"values":{"strategy":"per-function"}})
    );
    assert_eq!(requests[6].json(), requests[4].json());
    assert_eq!(
        requests[8].json(),
        json!({"strategy":"shared-queue","values":{"logLevel":"on"}})
    );
}

#[test]
fn runtime_config_get_selects_global_and_namespace_endpoints() {
    let home = TempDir::new();
    let namespace_values = json!({"maxQueueWait":"PT2S"});
    let snapshot = json!({"revision":7,"namespaces":{"con#trol":namespace_values}});
    let spec = || FakeResponse::body(200, ADMIN_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        spec(),
        FakeResponse::json(200, snapshot.clone()),
        spec(),
        FakeResponse::json(200, namespace_values.clone()),
    ]);
    let endpoint = server.url();
    for (namespace, expected) in [(None, snapshot), (Some("con#trol"), namespace_values)] {
        let mut args = vec!["--endpoint", &endpoint, "control-plane", "config", "get"];
        args.extend(namespace);
        let run = run_cli(&args, &[], None, home.path());
        assert_exit(&run, 0);
        assert_stdout_json(&run, &expected);
    }
    assert_eq!(
        server
            .requests()
            .iter()
            .map(|request| request.target.as_str())
            .collect::<Vec<_>>(),
        [
            "/openapi.yaml",
            "/v1/admin/runtime-config",
            "/openapi.yaml",
            "/v1/admin/runtime-config/con%23trol"
        ]
    );
}

#[test]
fn runtime_config_reports_missing_namespaces_and_validation_errors() {
    let home = TempDir::new();
    let values = home.write("invalid.yaml", "strategy: unavailable\n");
    let values = values.to_str().unwrap();
    let spec = || FakeResponse::body(200, ADMIN_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        spec(),
        FakeResponse::body(404, b"admin disabled".to_vec()),
        spec(),
        FakeResponse::new(404),
        spec(),
        FakeResponse::json(
            422,
            json!({"errors":["invalid strategy","queue is disabled"]}),
        ),
    ]);
    let endpoint = server.url();
    let disabled = run_cli(
        &["--endpoint", &endpoint, "control-plane", "config", "get"],
        &[],
        None,
        home.path(),
    );
    assert_exit(&disabled, RUNTIME_EXIT);
    assert!(disabled.stdout.is_empty());
    assert!(
        disabled
            .stderr
            .contains("nanofaas.admin.runtime-config.enabled=true")
    );
    let missing = run_cli(
        &[
            "--endpoint",
            &endpoint,
            "control-plane",
            "config",
            "get",
            "missing",
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&missing, RUNTIME_EXIT);
    assert!(missing.stderr.contains("namespace does not exist"));
    let invalid = run_cli(
        &[
            "--endpoint",
            &endpoint,
            "control-plane",
            "config",
            "validate",
            "scheduler",
            "-f",
            values,
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&invalid, RUNTIME_EXIT);
    assert!(
        invalid
            .stderr
            .contains("invalid strategy; queue is disabled")
    );
}

#[test]
fn runtime_config_patch_stops_when_a_prerequisite_is_missing() {
    let home = TempDir::new();
    let patch = home.write("patch.yaml", "strategy: per-function\n");
    let absent = home.path().join("absent.yaml");
    for (spec, file, expected_route, diagnostic) in [
        (
            "paths: {}",
            &patch,
            None,
            "Runtime configuration is not supported",
        ),
        (
            ADMIN_SPEC,
            &patch,
            Some("/v1/admin/runtime-config"),
            "nanofaas.admin.runtime-config.enabled=true",
        ),
        (ADMIN_SPEC, &absent, None, "Failed to read runtime config"),
    ] {
        let server = FakeServer::start(vec![
            FakeResponse::body(200, spec.as_bytes().to_vec()),
            FakeResponse::body(404, b"admin disabled".to_vec()),
        ]);
        let run = run_cli(
            &[
                "--endpoint",
                &server.url(),
                "control-plane",
                "config",
                "patch",
                "scheduler",
                "-f",
                file.to_str().unwrap(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stdout.is_empty());
        assert!(run.stderr.contains(diagnostic), "{}", run.stderr);
        assert!(
            !run.stderr.contains("Control-plane HTTP 404"),
            "{}",
            run.stderr
        );
        let requests = server.requests();
        assert!(requests.iter().all(|request| request.method == "GET"));
        let expected = [Some("/openapi.yaml"), expected_route]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(
            requests
                .iter()
                .map(|request| request.target.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn runtime_config_patch_rejects_invalid_revision_without_sending_a_mutation() {
    let home = TempDir::new();
    for (spec, message) in [
        (
            "expectedRevision: null\nvalues: {}\n",
            "snapshot has no integer revision",
        ),
        (
            "expectedRevision: stale\nvalues: {}\n",
            "'expectedRevision' must be an integer",
        ),
        (
            "expectedRevision: 7.5\nvalues: {}\n",
            "'expectedRevision' must be an integer",
        ),
        (
            "expectedRevision: '7'\nvalues: {}\n",
            "'expectedRevision' must be an integer",
        ),
        (
            "expectedRevision: 7\nvalues: []\n",
            "'values' must be an object",
        ),
        ("- invalid\n", "must be a YAML object"),
    ] {
        let server = FakeServer::start(vec![
            FakeResponse::body(200, ADMIN_SPEC.as_bytes().to_vec()),
            FakeResponse::json(200, json!({"revision": "unknown"})),
        ]);
        let endpoint = server.url();
        let path = home.write("patch.yaml", spec);
        let run = run_cli(
            &[
                "--endpoint",
                &endpoint,
                "control-plane",
                "config",
                "patch",
                "scheduler",
                "-f",
                path.to_str().unwrap(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(message), "{}", run.stderr);
        let requests = server.requests();
        assert_eq!(requests[0].target, "/openapi.yaml");
        let fetched_revision = spec.starts_with("expectedRevision: null");
        assert_eq!(requests.len(), 1 + usize::from(fetched_revision));
        if fetched_revision {
            assert_eq!(requests[1].target, "/v1/admin/runtime-config");
        }
        assert!(requests.iter().all(|request| request.method == "GET"));
    }
}

// ---------------------------------------------------------------------------
// Real TCP fake control plane
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body is JSON")
    }
}

#[derive(Clone, Debug)]
struct FakeResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    delay: Duration,
}

impl FakeResponse {
    fn new(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
            delay: Duration::ZERO,
        }
    }

    fn json(status: u16, value: Value) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: serde_json::to_vec(&value).expect("fake response JSON"),
            delay: Duration::ZERO,
        }
    }

    fn body(status: u16, body: Vec<u8>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body,
            delay: Duration::ZERO,
        }
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
}

struct FakeServer {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl FakeServer {
    fn start(responses: Vec<FakeResponse>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake server");
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let addr = listener.local_addr().expect("fake server address");
        let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let recorded = Arc::clone(&requests);
        let stop = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream
                            .set_nonblocking(false)
                            .expect("blocking accepted stream");
                        stream
                            .set_read_timeout(Some(Duration::from_secs(5)))
                            .expect("read timeout");
                        stream
                            .set_write_timeout(Some(Duration::from_secs(5)))
                            .expect("write timeout");
                        let response = responses
                            .lock()
                            .expect("response queue")
                            .pop_front()
                            .unwrap_or_else(|| FakeResponse::new(500));
                        if let Some(request) = handle_connection(stream, &response) {
                            recorded.lock().expect("request log").push(request);
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            requests,
            shutdown,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn url_with_path(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().expect("request log").clone()
    }

    fn request_count(&self) -> usize {
        self.requests.lock().expect("request log").len()
    }
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(mut stream: TcpStream, response: &FakeResponse) -> Option<RecordedRequest> {
    let request = read_request(&mut stream).ok()?;
    if !response.delay.is_zero() {
        thread::sleep(response.delay);
    }
    write_response(&mut stream, response);
    Some(request)
}

fn read_request(stream: &mut TcpStream) -> std::io::Result<RecordedRequest> {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        let Some(header_end) = find_header_end(&buffer) else {
            if buffer.len() > 64 * 1024 {
                return Err(std::io::Error::other("request headers too large"));
            }
            continue;
        };

        let header_text = std::str::from_utf8(&buffer[..header_end])
            .map_err(|_| std::io::Error::other("non-UTF-8 request headers"))?;
        let mut lines = header_text.split("\r\n");
        let request_line = lines.next().unwrap_or_default();
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or_default().to_string();
        let target = parts.next().unwrap_or_default().to_string();

        let mut headers = Vec::new();
        let mut content_length = 0_usize;
        for line in lines {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            let name = name.trim().to_string();
            let value = value.trim().to_string();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.parse().unwrap_or(0);
            }
            headers.push((name, value));
        }

        let mut body = buffer[header_end + 4..].to_vec();
        while body.len() < content_length {
            let read = stream.read(&mut chunk)?;
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        body.truncate(content_length);
        return Ok(RecordedRequest {
            method,
            target,
            headers,
            body,
        });
    }
    Err(std::io::Error::other("empty request"))
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

fn write_response(stream: &mut TcpStream, response: &FakeResponse) {
    let reason = match response.status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        205 => "Reset Content",
        404 => "Not Found",
        409 => "Conflict",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        _ => "Status",
    };
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status,
        reason,
        response.body.len()
    );
    for (name, value) in &response.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    // The client may abort a capped response early; a broken pipe here is not
    // a test failure, the assertion is on the CLI's bounded read.
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&response.body);
    let _ = stream.flush();
}

// ---------------------------------------------------------------------------
// Child process harness
// ---------------------------------------------------------------------------

struct RunResult {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

fn isolated_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(program);
    command.env_clear();
    // Coverage data belongs with the parent test's LLVM profiles.
    if let Some(path) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", path);
    }
    command
}

fn run_cli(
    args: &[&str],
    envs: &[(&str, Option<&str>)],
    stdin_data: Option<&[u8]>,
    home: &Path,
) -> RunResult {
    run_cli_at(args, envs, stdin_data, home, None)
}

fn run_cli_at(
    args: &[&str],
    envs: &[(&str, Option<&str>)],
    stdin_data: Option<&[u8]>,
    home: &Path,
    directory: Option<&Path>,
) -> RunResult {
    let mut command = isolated_command(env!("CARGO_BIN_EXE_nanofaas"));
    command.env("HOME", home);
    if let Some(directory) = directory {
        command.current_dir(directory);
    }
    for (key, value) in envs {
        match value {
            Some(value) => command.env(key, value),
            None => command.env_remove(key),
        };
    }
    command.args(args);
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    command.stdin(if stdin_data.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });

    let mut child = command.spawn().expect("spawn nanofaas");
    if let Some(data) = stdin_data
        && let Some(mut stdin) = child.stdin.take()
    {
        let _ = stdin.write_all(data);
    }

    let deadline = Instant::now() + CLI_TIMEOUT;
    loop {
        match child.try_wait().expect("try_wait") {
            Some(status) => {
                let mut stdout = Vec::new();
                let mut stderr = Vec::new();
                child
                    .stdout
                    .take()
                    .expect("stdout pipe")
                    .read_to_end(&mut stdout)
                    .expect("read stdout");
                child
                    .stderr
                    .take()
                    .expect("stderr pipe")
                    .read_to_end(&mut stderr)
                    .expect("read stderr");
                return RunResult {
                    status,
                    stdout: String::from_utf8_lossy(&stdout).into_owned(),
                    stderr: String::from_utf8_lossy(&stderr).into_owned(),
                };
            }
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("nanofaas timed out; args={args:?}");
                }
                thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

fn assert_exit(run: &RunResult, expected: i32) {
    assert_eq!(
        run.status.code(),
        Some(expected),
        "stdout:\n{}\nstderr:\n{}",
        run.stdout,
        run.stderr
    );
}

fn assert_stdout_json(run: &RunResult, expected: &Value) {
    let actual: Value = serde_json::from_str(run.stdout.trim()).unwrap_or_else(|error| {
        panic!(
            "stdout is not JSON ({error}); stdout:\n{}\nstderr:\n{}",
            run.stdout, run.stderr
        )
    });
    assert_eq!(&actual, expected, "stdout JSON mismatch");
}

// ---------------------------------------------------------------------------
// Temp files
// ---------------------------------------------------------------------------

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let counter = COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "nanofaas-cli-test-{}-{}-{}",
            std::process::id(),
            counter,
            nanos
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn write(&self, relative: &str, contents: &str) -> PathBuf {
        let path = self.path.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create temp parent");
        }
        std::fs::write(&path, contents).expect("write temp file");
        path
    }

    fn sparse(&self, relative: &str, length: u64) -> PathBuf {
        let path = self.path.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create temp parent");
        }
        let file = File::create(&path).expect("create sparse file");
        file.set_len(length).expect("set sparse length");
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

// ---------------------------------------------------------------------------
// Source-derived fixtures
// ---------------------------------------------------------------------------

fn function_details(name: &str, image: &str) -> Value {
    json!({
        "name": name,
        "image": image,
        "command": [],
        "env": {},
        "timeoutMs": 30000,
        "concurrency": 4,
        "queueSize": 100,
        "maxRetries": 0,
        "endpointUrl": "http://127.0.0.1:1/echo",
        "requestedExecutionMode": "EXTERNAL",
        "effectiveExecutionMode": "EXTERNAL"
    })
}

fn apply_request_body() -> Value {
    json!({
        "name": "echo",
        "image": "example/echo:1",
        "command": null,
        "env": null,
        "resources": null,
        "timeoutMs": null,
        "concurrency": null,
        "queueSize": null,
        "maxRetries": 0,
        "endpointUrl": "http://127.0.0.1:1/echo",
        "executionMode": "EXTERNAL",
        "runtimeMode": null,
        "runtimeCommand": null,
        "scalingConfig": null,
        "imagePullSecrets": null,
        "offload": null
    })
}

fn request_env_keys(request: &RecordedRequest) -> Vec<String> {
    let spec: FunctionSpec =
        serde_json::from_slice(&request.body).expect("request body is a FunctionSpec");
    spec.env
        .expect("request env present")
        .keys()
        .cloned()
        .collect()
}

fn invocation_response(execution_id: &str, status: &str, status_code: u16) -> Value {
    json!({
        "executionId": execution_id,
        "status": status,
        "output": {"ok": true},
        "error": null,
        "statusCode": status_code,
        "headers": null,
        "encoding": null
    })
}

fn synthesized_response(execution_id: Option<&str>, status: &str, status_code: u16) -> Value {
    json!({
        "executionId": execution_id,
        "status": status,
        "output": null,
        "error": null,
        "statusCode": status_code,
        "headers": null,
        "encoding": null
    })
}

fn invocation_request(input: Value) -> Value {
    json!({
        "input": input,
        "metadata": null,
        "headers": null
    })
}

fn execution_status() -> Value {
    json!({
        "executionId": "e1",
        "status": "success",
        "startedAt": "2026-12-01T10:00:00Z",
        "finishedAt": "2026-12-01T10:00:01Z",
        "output": {"ok": true},
        "error": null,
        "coldStart": false,
        "initDurationMs": 12,
        "statusCode": 200,
        "headers": null,
        "encoding": null
    })
}

// ---------------------------------------------------------------------------
// Help and usage errors
// ---------------------------------------------------------------------------

#[test]
fn help_is_available_at_every_level() {
    let home = TempDir::new();
    let cases: &[&[&str]] = &[
        &["--help"],
        &["-h"],
        &["fn", "--help"],
        &["fn", "list", "--help"],
        &["fn", "apply", "--help"],
        &["fn", "get", "--help"],
        &["fn", "delete", "--help"],
        &["fn", "replicas", "--help"],
        &["fn", "update", "--help"],
        &["control-plane", "info", "--help"],
        &["control-plane", "config", "patch", "--help"],
        &["invoke", "--help"],
        &["enqueue", "--help"],
        &["exec", "--help"],
        &["exec", "get", "--help"],
    ];
    for args in cases {
        let run = run_cli(args, &[], None, home.path());
        assert_exit(&run, 0);
        let command = args[..args.len() - 1].join(" ");
        let expected = ["Usage: nanofaas", &command].join(" ");
        assert!(
            run.stdout.lines().any(|line| line.starts_with(&expected)),
            "help output for {args:?} was: {}",
            run.stdout
        );
    }
}

#[test]
fn root_help_lists_the_backend_neutral_commands() {
    let home = TempDir::new();
    let run = run_cli(&["--help"], &[], None, home.path());
    assert_exit(&run, 0);
    let (_, commands) = run.stdout.split_once("Commands:\n").unwrap();
    let mut names: Vec<_> = commands
        .lines()
        .take_while(|line| !line.trim().is_empty())
        .map(|line| line.split_whitespace().next().unwrap())
        .collect();
    names.sort_unstable();
    let mut expected = vec!["control-plane", "deploy", "exec", "fn", "invoke"];
    for (enabled, name) in [
        (
            cfg!(any(not(feature = "recipe"), feature = "async-queue")),
            "enqueue",
        ),
        (cfg!(feature = "forecasting"), "forecast"),
        (cfg!(feature = "p2p-discovery"), "p2p"),
        (cfg!(feature = "offload"), "offload"),
        (cfg!(feature = "build-metadata"), "build-metadata"),
    ] {
        if enabled {
            expected.push(name);
        }
    }
    expected.sort_unstable();
    assert_eq!(names, expected);
}

#[test]
fn help_wins_over_a_broken_config() {
    let home = TempDir::new();
    let config = home.write("broken.yaml", "currentContext: [");
    let run = run_cli(
        &["fn", "list", "--help", "--config", config.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert!(run.stdout.contains("Usage: nanofaas"));
}

#[test]
fn unknown_flag_is_a_usage_error() {
    let home = TempDir::new();
    for args in [
        &["fn", "list", "--bogus"][..],
        &["--namespace", "unused", "fn", "list"],
    ] {
        let run = run_cli(args, &[], None, home.path());
        assert_exit(&run, 2);
        assert!(
            run.stderr.contains("Unknown option"),
            "stderr: {}",
            run.stderr
        );
    }
}

#[test]
fn unknown_command_is_a_usage_error() {
    let home = TempDir::new();
    for args in [vec!["controlplane", "info"], vec!["exec", "watch"]] {
        let run = run_cli(&args, &[], None, home.path());
        assert_exit(&run, 2);
        assert!(
            run.stderr.contains("Unknown"),
            "stderr for {args:?}: {}",
            run.stderr
        );
    }
}

#[test]
fn missing_required_arguments_are_usage_errors() {
    let home = TempDir::new();
    let cases: &[&[&str]] = &[
        &[],
        &["fn"],
        &["fn", "apply"],
        &["fn", "get"],
        &["fn", "delete"],
        &["invoke"],
        &["invoke", "echo"],
        &["enqueue"],
        &["enqueue", "echo"],
        &["enqueue", "echo", "-d", "null", "--timeout-ms=10"],
        &["exec"],
        &["exec", "get"],
    ];
    for args in cases {
        let run = run_cli(args, &[], None, home.path());
        assert_exit(&run, 2);
    }
}

#[test]
fn extra_positional_arguments_are_usage_errors() {
    let home = TempDir::new();
    let run = run_cli(&["fn", "list", "extra"], &[], None, home.path());
    assert_exit(&run, 2);
    assert!(run.stderr.contains("Unmatched argument"));
}

// ---------------------------------------------------------------------------
// Management commands
// ---------------------------------------------------------------------------

#[test]
fn list_prints_name_and_image_per_line() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        json!([
            {"name": "alpha", "image": "registry/alpha:1"},
            {"name": "beta", "image": "registry/beta:2"}
        ]),
    )]);
    let run = run_cli(
        &["fn", "list", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        run.stdout,
        "alpha\tregistry/alpha:1\nbeta\tregistry/beta:2\n"
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].target, "/v1/functions");
    assert!(requests[0].body.is_empty());
    assert!(requests[0].header("content-type").is_none());
}

#[test]
fn list_prints_nothing_when_there_are_no_functions() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let run = run_cli(
        &["fn", "list", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert!(run.stdout.is_empty());
}

#[test]
fn list_preserves_the_endpoint_base_path() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let endpoint = server.url_with_path("/control/plane");
    let run = run_cli(
        &["fn", "list", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(server.requests()[0].target, "/control/plane/v1/functions");
}

#[test]
fn global_options_work_at_root_and_fn_positions() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::json(200, json!([])),
        FakeResponse::json(200, json!([])),
    ]);
    let url = server.url();

    let root = run_cli(&["--endpoint", &url, "fn", "list"], &[], None, home.path());
    assert_exit(&root, 0);
    let fn_level = run_cli(&["fn", "--endpoint", &url, "list"], &[], None, home.path());
    assert_exit(&fn_level, 0);
    assert_eq!(server.request_count(), 2);
}

#[test]
fn get_prints_function_json() {
    let home = TempDir::new();
    let mut details = function_details("echo", "example/echo:1");
    details["requestedExecutionMode"] = json!("DEPLOYMENT");
    details["effectiveExecutionMode"] = json!("EXTERNAL");
    details["deploymentObjects"] = json!({"deployment":"fn-echo","namespace":"nanofaas-test"});
    let server = FakeServer::start(vec![FakeResponse::json(200, details.clone())]);
    let run = run_cli(
        &["fn", "get", "echo", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &details);
    let requests = server.requests();
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].target, "/v1/functions/echo");
}

#[test]
fn get_rejects_an_invalid_json_response() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::body(200, b"not valid JSON".to_vec())]);
    let run = run_cli(
        &["fn", "get", "echo", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stdout.is_empty());
    assert!(
        run.stderr.contains("Failed to parse JSON"),
        "{}",
        run.stderr
    );
    assert_eq!(server.request_count(), 1);
}

#[test]
fn get_reports_a_missing_function_as_a_runtime_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        404,
        json!({"error": "FUNCTION_NOT_FOUND", "message": "Function not found"}),
    )]);
    let run = run_cli(
        &["fn", "get", "missing", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert_eq!(run.stdout, "");
    assert!(run.stderr.starts_with("Error: "), "stderr: {}", run.stderr);
    assert!(
        run.stderr.contains("Function not found: missing"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn function_names_are_percent_encoded_as_path_segments() {
    let home = TempDir::new();
    let name = "a/b c#d?e";
    let details = function_details(name, "example/echo:1");
    let server = FakeServer::start(vec![FakeResponse::json(200, details.clone())]);
    let run = run_cli(
        &["fn", "get", name, "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &details);
    assert_eq!(
        server.requests()[0].target,
        "/v1/functions/a%2Fb%20c%23d%3Fe"
    );
}

#[test]
fn delete_success_is_silent() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::new(204)]);
    let run = run_cli(
        &["fn", "delete", "echo", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");
    assert_eq!(server.requests()[0].method, "DELETE");
    assert_eq!(server.requests()[0].target, "/v1/functions/echo");
}

#[test]
fn delete_404_is_an_idempotent_success() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        404,
        json!({"error": "FUNCTION_NOT_FOUND", "message": "Function not found"}),
    )]);
    let run = run_cli(
        &["fn", "delete", "missing", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");
}

#[test]
fn function_delete_rejects_dot_only_names_before_sending_a_request() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::new(404), FakeResponse::new(404)]);
    let endpoint = server.url();
    for name in [".", ".."] {
        let run = run_cli(
            &["--endpoint", &endpoint, "fn", "delete", name],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains("cannot be '.' or '..'"));
    }
    assert_eq!(server.request_count(), 0);
}

#[test]
fn delete_server_error_is_a_runtime_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        500,
        json!({"error": "INTERNAL", "message": "boom"}),
    )]);
    let run = run_cli(
        &["fn", "delete", "echo", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("Control-plane HTTP 500"));
}

// ---------------------------------------------------------------------------
// Apply
// ---------------------------------------------------------------------------

#[test]
fn apply_posts_the_spec_and_stays_silent_on_201() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].target, "/v1/functions");
    assert_eq!(requests[0].header("content-type"), Some("application/json"));
    assert_eq!(requests[0].json(), apply_request_body());
}

#[test]
fn apply_reports_registration_errors_without_retrying() {
    let home = TempDir::new();
    let spec = home.write("echo.yaml", "name: echo\nimage: registry/echo:1\n");
    let cases = [
        (
            FakeResponse::body(500, b"Internal Server Error".to_vec()),
            "500",
        ),
        (
            FakeResponse::json(422, json!({"error":"IMAGE_NOT_FOUND"})),
            "Image not found in registry",
        ),
        (
            FakeResponse::json(424, json!({"error":"IMAGE_PULL_AUTH_REQUIRED"})),
            "Image pull authentication failed",
        ),
    ];
    for (response, message) in cases {
        let server = FakeServer::start(vec![response]);
        let run = run_cli(
            &[
                "fn",
                "apply",
                "-f",
                spec.to_str().unwrap(),
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(message), "{}", run.stderr);
        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[0].target, "/v1/functions");
    }
}

#[test]
fn apply_accepts_json_spec_files() {
    let home = TempDir::new();
    let spec = home.write(
        "spec.json",
        "{\"name\":\"echo\",\"image\":\"example/echo:1\",\"executionMode\":\"EXTERNAL\",\"endpointUrl\":\"http://127.0.0.1:1/echo\",\"maxRetries\":0}",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(server.requests()[0].json(), apply_request_body());
}

#[test]
fn apply_json_preserves_env_insertion_order() {
    let home = TempDir::new();
    let spec = home.write(
        "ordered.json",
        r#"{"name":"echo","image":"example/echo:1","executionMode":"EXTERNAL","endpointUrl":"http://127.0.0.1:1/echo","maxRetries":0,"env":{"Z_BASE":"value","A_USE":"$(Z_BASE)","M_USE":"$(A_USE)"}}"#,
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        request_env_keys(&server.requests()[0]),
        ["Z_BASE", "A_USE", "M_USE"]
    );
}

#[test]
fn apply_yaml_preserves_env_insertion_order() {
    let home = TempDir::new();
    let spec = home.write(
        "ordered.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
env:
  M_USE: $(A_USE)
  A_USE: $(Z_BASE)
  Z_BASE: value
",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        request_env_keys(&server.requests()[0]),
        ["M_USE", "A_USE", "Z_BASE"]
    );
}

#[test]
fn apply_json_preserves_nullable_image_pull_secrets() {
    let home = TempDir::new();
    let spec = home.write(
        "pull.json",
        r#"{"name":"echo","image":"example/echo:1","executionMode":"EXTERNAL","endpointUrl":"http://127.0.0.1:1/echo","maxRetries":0,"imagePullSecrets":[null,"","  secret  ","secret",null]}"#,
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].json()["imagePullSecrets"],
        json!([null, "", "  secret  ", "secret", null])
    );
}

#[test]
fn apply_yaml_preserves_nullable_image_pull_secrets() {
    let home = TempDir::new();
    let spec = home.write(
        "pull.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
imagePullSecrets:
  - null
  - \"\"
  - \"  secret  \"
  - secret
  - null
",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].json()["imagePullSecrets"],
        json!([null, "", "  secret  ", "secret", null])
    );
}

#[test]
fn get_prints_nullable_image_pull_secrets() {
    let home = TempDir::new();
    let mut details = function_details("echo", "example/echo:1");
    details["imagePullSecrets"] = json!([null, "", "  secret  ", "secret", null]);
    let server = FakeServer::start(vec![FakeResponse::json(200, details.clone())]);
    let run = run_cli(
        &["fn", "get", "echo", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &details);
}

#[test]
fn apply_duplicate_top_level_env_uses_the_last_valid_object_and_preserves_its_order() {
    let home = TempDir::new();
    let spec = home.write(
        "duplicate-env.json",
        r#"{"name":"echo","image":"example/echo:1","executionMode":"EXTERNAL","endpointUrl":"http://127.0.0.1:1/echo","maxRetries":0,"env":123,"env":{"Z_BASE":"value","A_USE":"$(Z_BASE)","M_USE":"$(A_USE)"}}"#,
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        request_env_keys(&server.requests()[0]),
        ["Z_BASE", "A_USE", "M_USE"]
    );
}

#[test]
fn apply_duplicate_top_level_name_uses_the_last_valid_value() {
    let home = TempDir::new();
    let spec = home.write(
        "duplicate-name.json",
        r#"{"name":123,"name":"echo","image":"example/echo:1","executionMode":"EXTERNAL","endpointUrl":"http://127.0.0.1:1/echo","maxRetries":0}"#,
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(server.requests()[0].json()["name"], "echo");
}

#[test]
fn apply_yaml_duplicate_env_key_uses_the_last_valid_value() {
    let home = TempDir::new();
    let spec = home.write(
        "duplicate-env.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
env:
  Z: [bad]
  A: a
  Z: last
",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].json()["env"],
        json!({"A": "a", "Z": "last"})
    );
}

#[test]
fn apply_duplicate_with_same_effective_spec_is_a_noop() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(200, function_details("echo", "example/echo:1")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "--file",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");

    let requests = server.requests();
    let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
    assert_eq!(methods, ["POST", "GET"]);
    assert_eq!(requests[1].target, "/v1/functions/echo");
}

#[test]
fn apply_env_equality_ignores_insertion_order() {
    let home = TempDir::new();
    let spec = home.write(
        "ordered.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
env:
  Z_BASE: value
  A_USE: $(Z_BASE)
  M_USE: $(A_USE)
",
    );
    let mut existing = function_details("echo", "example/echo:1");
    existing["env"] = json!({
        "M_USE": "$(A_USE)",
        "A_USE": "$(Z_BASE)",
        "Z_BASE": "value"
    });
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(200, existing),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");
    let methods: Vec<String> = server
        .requests()
        .iter()
        .map(|request| request.method.clone())
        .collect();
    assert_eq!(methods, ["POST", "GET"]);
}

#[test]
fn apply_duplicate_with_a_different_image_is_refused_without_mutation() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(200, function_details("echo", "example/echo:2")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.starts_with("Error: "), "stderr: {}", run.stderr);
    assert!(
        run.stderr.contains("Immutable function fields differ") && run.stderr.contains("--replace"),
        "stderr: {}",
        run.stderr
    );

    let requests = server.requests();
    let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
    assert_eq!(methods, ["POST", "GET"]);
}

#[test]
fn apply_replaces_an_immutable_change_without_rolling_back_on_success() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![
        FakeResponse::new(409),
        FakeResponse::json(200, function_details("echo", "example/echo:2")),
        FakeResponse::new(204),
        FakeResponse::json(201, function_details("echo", "example/echo:1")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--replace",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| (request.method.as_str(), request.target.as_str()))
            .collect::<Vec<_>>(),
        [
            ("POST", "/v1/functions"),
            ("GET", "/v1/functions/echo"),
            ("DELETE", "/v1/functions/echo"),
            ("POST", "/v1/functions"),
        ]
    );
    assert_eq!(requests[3].json()["image"], "example/echo:1");
}

#[test]
fn apply_does_not_overlook_supplied_resources() {
    let home = TempDir::new();
    let spec = home.write(
        "spec.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
resources:
  requests:
    cpu: 0.5
    memoryMiB: 128
",
    );
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(200, function_details("echo", "example/echo:1")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Immutable function fields differ"),
        "stderr: {}",
        run.stderr
    );
    let methods: Vec<String> = server
        .requests()
        .iter()
        .map(|request| request.method.clone())
        .collect();
    assert_eq!(methods, ["POST", "GET"]);
}

#[test]
fn apply_patches_a_mutable_change_even_when_replacement_is_allowed() {
    let home = TempDir::new();
    let file = home.write("spec.yaml", &format!("{SPEC_YAML}concurrency: 2\n"));
    let existing = function_details("echo", "example/echo:1");
    let server = FakeServer::start(vec![
        FakeResponse::new(409),
        FakeResponse::json(200, existing.clone()),
        FakeResponse::json(200, existing),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "--replace",
            "-f",
            file.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert!(run.stdout.is_empty());
    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.method.as_str())
            .collect::<Vec<_>>(),
        ["POST", "GET", "PATCH"]
    );
    assert_eq!(requests[2].target, "/v1/functions/echo");
    assert_eq!(requests[2].json(), json!({"concurrency":2}));
}

#[test]
fn apply_ignores_derived_deployment_endpoint_and_equivalent_control_defaults() {
    let home = TempDir::new();
    let file = home.write("spec.yaml", "name: echo\nimage: example/echo:1\nscalingConfig:\n  concurrencyControl:\n    mode: BUDGETED\n");
    for control in [
        json!({"mode":"BUDGETED"}),
        json!({"mode":"BUDGETED","targetLatencyMs":250,"weight":1.0,"minTargetInFlightPerPod":1}),
    ] {
        let mut detail = function_details("echo", "example/echo:1");
        detail["requestedExecutionMode"] = json!("DEPLOYMENT");
        detail["effectiveExecutionMode"] = json!("DEPLOYMENT");
        detail["scalingConfig"] = json!({"strategy":"NONE","concurrencyControl":control});
        let server = FakeServer::start(vec![
            FakeResponse::new(409),
            FakeResponse::json(200, detail),
        ]);
        let run = run_cli(
            &[
                "fn",
                "apply",
                "-f",
                file.to_str().unwrap(),
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, 0);
        assert_eq!(server.request_count(), 2);
    }
}

#[test]
fn apply_replace_restores_managed_spec_and_replica_count_after_registration_failure() {
    let home = TempDir::new();
    let file = home.write("spec.yaml", "name: echo\nimage: example/new:1\n");
    let mut previous = function_details("echo", "example/old:1");
    previous["requestedExecutionMode"] = json!("DEPLOYMENT");
    previous["effectiveExecutionMode"] = json!("DEPLOYMENT");
    previous["deploymentBackend"] = json!("container-local");
    previous["deploymentObjects"] = json!({"providerGenerated":"ignored"});
    for (registration, scale_response, expected) in [
        (
            FakeResponse::json(201, previous.clone()),
            Some(FakeResponse::json(
                200,
                json!({"function":"echo","replicas":2}),
            )),
            "the previous function was restored",
        ),
        (
            FakeResponse::json(201, previous.clone()),
            Some(FakeResponse::new(503)),
            "The previous function was re-registered. Restoring its replica count to 2 failed",
        ),
        (
            FakeResponse::body(503, b"cannot restore registration".to_vec()),
            None,
            "the previous function could not be restored",
        ),
    ] {
        let scales_replicas = scale_response.is_some();
        let mut responses = vec![
            FakeResponse::new(409),
            FakeResponse::json(200, previous.clone()),
            FakeResponse::json(
                200,
                json!({"name":"echo","desiredReplicas":2,"readyReplicas":1}),
            ),
            FakeResponse::new(204),
            FakeResponse::json(400, json!({"error":"IMAGE_NOT_FOUND"})),
            registration,
        ];
        responses.extend(scale_response);
        let server = FakeServer::start(responses);
        let run = run_cli(
            &[
                "fn",
                "apply",
                "-f",
                file.to_str().unwrap(),
                "--replace",
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(expected), "{}", run.stderr);
        assert!(run.stderr.contains("Image not found in registry"));
        let requests = server.requests();
        let mut expected_requests = vec![
            ("POST", "/v1/functions"),
            ("GET", "/v1/functions/echo"),
            ("GET", "/v1/functions/echo/replicas"),
            ("DELETE", "/v1/functions/echo"),
            ("POST", "/v1/functions"),
            ("POST", "/v1/functions"),
        ];
        if scales_replicas {
            expected_requests.push(("PUT", "/v1/functions/echo/replicas"));
        } else {
            assert!(
                run.stderr.contains("cannot restore registration"),
                "{}",
                run.stderr
            );
        }
        assert_eq!(
            requests
                .iter()
                .map(|r| (r.method.as_str(), r.target.as_str()))
                .collect::<Vec<_>>(),
            expected_requests,
        );
        assert_eq!(requests[4].json()["image"], "example/new:1");
        let restore = requests[5].json();
        assert_eq!(restore["image"], "example/old:1");
        assert_eq!(restore["executionMode"], "DEPLOYMENT");
        assert!(restore.get("deploymentObjects").is_none());
        if scales_replicas {
            assert_eq!(requests[6].json(), json!({"replicas":2}));
        }
    }
}

#[test]
fn apply_replace_does_not_restore_after_an_unreadable_success_response() {
    let home = TempDir::new();
    let file = home.write(
        "spec.yaml",
        &SPEC_YAML.replace("example/echo:1", "example/new:1"),
    );
    let server = FakeServer::start(vec![
        FakeResponse::new(409),
        FakeResponse::json(200, function_details("echo", "example/echo:1")),
        FakeResponse::new(204),
        FakeResponse::body(201, b"not-json".to_vec()),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "--replace",
            "-f",
            file.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("could not be confirmed"));
    let methods = server
        .requests()
        .iter()
        .map(|r| r.method.clone())
        .collect::<Vec<_>>();
    assert_eq!(methods, ["POST", "GET", "DELETE", "POST"]);
}

#[test]
fn apply_retries_the_post_when_the_409_race_was_already_deleted() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(
            404,
            json!({"error": "FUNCTION_NOT_FOUND", "message": "Function not found"}),
        ),
        FakeResponse::json(201, function_details("echo", "example/echo:1")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    let methods: Vec<String> = server
        .requests()
        .iter()
        .map(|request| request.method.clone())
        .collect();
    assert_eq!(methods, ["POST", "GET", "POST"]);
}

#[test]
fn apply_ignores_unknown_top_level_spec_fields_like_the_java_yaml_reader() {
    let home = TempDir::new();
    let spec = home.write(
        "spec.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
futureField: ignored
",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let body = server.requests()[0].json();
    assert_eq!(body, apply_request_body());
    assert!(body.get("futureField").is_none());
}

#[test]
fn apply_ignores_unknown_nested_file_fields_without_rounding_cpu() {
    let home = TempDir::new();
    let spec = home.write(
        "spec.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
env:
  futureField: keep-as-environment-key
resources:
  futureField: ignore-at-resources
  requests:
    cpu: 1.000000000000000000001
    memoryMiB: 32
    futureField: ignore-at-quantity
scalingConfig:
  minReplicas: 2
  futureField: ignore-at-scaling
  metrics:
    - type: cpu
      query: rate(example[1m])
      futureField: ignore-at-metric
  concurrencyControl:
    mode: FIXED
    targetInFlightPerPod: 3
    futureField: ignore-at-controller
offload:
  enabled: true
  mode: ALWAYS
  futureField: ignore-at-offload
",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let body = requests[0].json();
    for path in [
        "/resources/futureField",
        "/resources/requests/futureField",
        "/scalingConfig/futureField",
        "/scalingConfig/metrics/0/futureField",
        "/scalingConfig/concurrencyControl/futureField",
        "/offload/futureField",
    ] {
        assert!(body.pointer(path).is_none(), "{path} was forwarded");
    }
    assert_eq!(body["env"]["futureField"], "keep-as-environment-key");
    assert_eq!(
        body["resources"]["requests"]["cpu"].to_string(),
        "1.000000000000000000001"
    );
    assert_eq!(body["resources"]["requests"]["memoryMiB"], 32);
    assert_eq!(body["scalingConfig"]["minReplicas"], 2);
    assert_eq!(
        body["scalingConfig"]["metrics"][0]["query"],
        "rate(example[1m])"
    );
    assert_eq!(
        body["scalingConfig"]["concurrencyControl"]["targetInFlightPerPod"],
        3
    );
    assert_eq!(body["offload"]["mode"], "ALWAYS");
}

#[test]
fn apply_rejects_malformed_yaml() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", "name: [\n");
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Failed to read YAML"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.request_count(), 0);
}

// ---------------------------------------------------------------------------
// Endpoint and config precedence
// ---------------------------------------------------------------------------

fn config_yaml(endpoint: &str) -> String {
    format!("currentContext: dev\ncontexts:\n  dev:\n    endpoint: {endpoint}\n")
}

#[test]
fn endpoint_precedence_is_cli_then_env_then_context() {
    let home = TempDir::new();
    let from_config = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let from_env = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let from_cli = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let config = home.write("config.yaml", &config_yaml(&from_config.url()));

    let run = run_cli(
        &[
            "fn",
            "list",
            "--config",
            config.to_str().unwrap(),
            "--endpoint",
            &from_cli.url(),
        ],
        &[("NANOFAAS_ENDPOINT", Some(&from_env.url()))],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(from_cli.request_count(), 1);
    assert_eq!(from_env.request_count(), 0);
    assert_eq!(from_config.request_count(), 0);
}

#[test]
fn endpoint_env_overrides_the_selected_context() {
    let home = TempDir::new();
    let from_config = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let from_env = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let config = home.write("config.yaml", &config_yaml(&from_config.url()));

    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[("NANOFAAS_ENDPOINT", Some(&from_env.url()))],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(from_env.request_count(), 1);
    assert_eq!(from_config.request_count(), 0);
}

#[test]
fn context_selection_is_env_then_current_context() {
    let home = TempDir::new();
    let dev = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let prod = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let config = home.write(
        "config.yaml",
        &format!(
            "currentContext: dev\ncontexts:\n  dev:\n    endpoint: {}\n  prod:\n    endpoint: {}\n",
            dev.url(),
            prod.url()
        ),
    );

    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[("NANOFAAS_CONTEXT", Some("prod"))],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(prod.request_count(), 1);
    assert_eq!(dev.request_count(), 0);
}

#[test]
fn explicit_config_overrides_the_default_home_config() {
    let home = TempDir::new();
    let default_server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let explicit_server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    home.write(
        ".config/nanofaas/config.yaml",
        &config_yaml(&default_server.url()),
    );
    let explicit = home.write("explicit.yaml", &config_yaml(&explicit_server.url()));

    let run = run_cli(
        &["fn", "list", "--config", explicit.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(explicit_server.request_count(), 1);
    assert_eq!(default_server.request_count(), 0);
}

#[test]
fn endpoint_falls_back_to_localhost_when_config_selects_no_context() {
    let home = TempDir::new();
    let absent = home.path().join("absent.yaml");
    let unselected = home.write(
        "unselected.yaml",
        "contexts:\n  dev:\n    endpoint: http://unselected.invalid:9000\n",
    );
    let null_contexts = home.write(
        "null-contexts.yaml",
        "currentContext: dev\ncontexts: null\n",
    );
    for path in [absent, unselected, null_contexts] {
        // A loopback proxy records the destination without binding the fixed default port.
        let proxy = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
        let run = run_cli(
            &["fn", "list", "--config", path.to_str().unwrap()],
            &[("http_proxy", Some(&proxy.url()))],
            None,
            home.path(),
        );
        assert_exit(&run, 0);
        assert!(run.stdout.is_empty());
        let requests = proxy.requests();
        assert_eq!(requests.len(), 1, "{}", path.display());
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].target, "http://localhost:8080/v1/functions");
    }
}

#[test]
fn config_unknown_fields_are_ignored() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let config = home.write(
        "config.yaml",
        &format!(
            "\
unknownTopLevel: ignored
currentContext: dev
contexts:
  dev:
    endpoint: {}
    unknownContextField: ignored
",
            server.url()
        ),
    );
    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(server.request_count(), 1);
}

#[test]
fn malformed_config_is_a_runtime_error() {
    let home = TempDir::new();
    let config = home.write("config.yaml", "currentContext: [\n");
    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Failed to read config"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn invalid_endpoint_scheme_is_a_runtime_error() {
    let home = TempDir::new();
    let run = run_cli(
        &["fn", "list", "--endpoint", "ftp://127.0.0.1:1"],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("scheme"), "stderr: {}", run.stderr);
}

#[test]
fn unavailable_endpoint_is_a_runtime_error() {
    let home = TempDir::new();
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve port");
    let addr = listener.local_addr().expect("reserved address");
    drop(listener);
    let endpoint = format!("http://{addr}");
    let run = run_cli(
        &["fn", "list", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Failed to call control-plane"),
        "stderr: {}",
        run.stderr
    );
}

// ---------------------------------------------------------------------------
// Invoke
// ---------------------------------------------------------------------------

#[test]
fn invoke_sends_the_java_invocation_request_and_headers() {
    let home = TempDir::new();
    let body = invocation_response("e1", "success", 200);
    let server = FakeServer::start(vec![FakeResponse::json(200, body.clone())]);
    let run = run_cli(
        &[
            "invoke",
            "echo",
            "-d",
            "{\"message\":\"hi\"}",
            "--timeout-ms",
            "١٥٠٠",
            "--trace-id",
            "trace-1",
            "--idempotency-key",
            "idem-1",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &body);

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].target, "/v1/functions/echo:invoke");
    assert_eq!(requests[0].header("content-type"), Some("application/json"));
    assert_eq!(requests[0].header("x-timeout-ms"), Some("1500"));
    assert_eq!(requests[0].header("x-trace-id"), Some("trace-1"));
    assert_eq!(requests[0].header("idempotency-key"), Some("idem-1"));
    assert_eq!(
        requests[0].json(),
        invocation_request(json!({"message": "hi"}))
    );
}

#[test]
fn cli_rejects_timeout_outside_java_int_range_before_http() {
    let home = TempDir::new();
    let server = FakeServer::start(Vec::new());
    for (command, value) in [
        (vec!["invoke", "echo", "-d", "{}"], "2147483648"),
        (
            vec!["fn", "test", "echo", "--payloads", "unused.json"],
            "-2147483649",
        ),
    ] {
        let mut args = command;
        let endpoint = server.url();
        args.extend(["--endpoint", &endpoint, "--timeout-ms", value]);
        let run = run_cli(&args, &[], None, home.path());
        assert_exit(&run, 2);
        assert!(
            run.stderr
                .contains("Invalid value for option '--timeout-ms'"),
            "{}",
            run.stderr
        );
    }
    assert!(server.requests().is_empty());
}

#[test]
fn invoke_blank_trace_and_idempotency_headers_are_omitted() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    let run = run_cli(
        &[
            "invoke",
            "echo",
            "-d",
            "{}",
            "--trace-id",
            "",
            "--idempotency-key",
            "",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let request = &server.requests()[0];
    assert!(request.header("x-trace-id").is_none());
    assert!(request.header("idempotency-key").is_none());
}

#[test]
fn invoke_marked_201_prints_the_body_and_exits_0() {
    let home = TempDir::new();
    let body = invocation_response("e1", "success", 201);
    let server = FakeServer::start(vec![
        FakeResponse::json(201, body.clone()).header("X-NanoFaaS-Function-Status", "true"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &body);
}

#[test]
fn invoke_marked_404_prints_the_body_and_exits_1() {
    let home = TempDir::new();
    let body = invocation_response("e2", "error", 404);
    let server = FakeServer::start(vec![
        FakeResponse::json(404, body.clone()).header("X-NanoFaaS-Function-Status", "true"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 1);
    assert_stdout_json(&run, &body);
}

#[test]
fn invoke_platform_errors_without_marker_are_runtime_errors() {
    let home = TempDir::new();
    for (status, message) in [
        (404, "function missing"),
        (502, "bad gateway"),
        (503, "not ready"),
    ] {
        let server = FakeServer::start(vec![FakeResponse::json(
            status,
            json!({"error": "UPSTREAM", "message": message}),
        )]);
        let run = run_cli(
            &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stdout.is_empty());
        assert!(
            run.stderr.contains(&format!("Control-plane HTTP {status}")),
            "{}",
            run.stderr
        );
        assert!(run.stderr.contains(message), "{}", run.stderr);
        assert_eq!(server.request_count(), 1);
    }
}

#[test]
fn invoke_empty_204_with_marker_prints_status_code_only() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::new(204).header("X-NanoFaaS-Function-Status", "true"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "{\"statusCode\":204}\n");
}

#[test]
fn invoke_empty_205_with_marker_synthesizes_the_envelope() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::new(205)
            .header("X-NanoFaaS-Function-Status", "true")
            .header("X-Execution-Id", "e3"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &synthesized_response(Some("e3"), "success", 205));
}

#[test]
fn invoke_empty_200_synthesizes_success_and_keeps_the_execution_id() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::new(200).header("X-Execution-Id", "e4")]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &synthesized_response(Some("e4"), "success", 200));
}

#[test]
fn invoke_marked_500_without_body_synthesizes_an_error_and_exits_1() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::new(500)
            .header("X-NanoFaaS-Function-Status", "true")
            .header("X-Execution-Id", "e5"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 1);
    assert_stdout_json(&run, &synthesized_response(Some("e5"), "error", 500));
}

#[test]
fn invoke_http_200_error_envelope_still_exits_0() {
    let home = TempDir::new();
    let body = invocation_response("e6", "error", 500);
    let server = FakeServer::start(vec![FakeResponse::json(200, body.clone())]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &body);
}

#[test]
fn invoke_reads_the_payload_from_a_file() {
    let home = TempDir::new();
    let input = home.write("input.json", "{\"from\":\"file\"}");
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    let arg = format!("@{}", input.display());
    let run = run_cli(
        &["invoke", "echo", "-d", &arg, "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].json(),
        invocation_request(json!({"from": "file"}))
    );
}

#[test]
fn invoke_reads_the_payload_from_stdin() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    let run = run_cli(
        &["invoke", "echo", "-d", "@-", "--endpoint", &server.url()],
        &[],
        Some(b"{\"from\":\"stdin\"}"),
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].json(),
        invocation_request(json!({"from": "stdin"}))
    );
}

#[test]
fn invoke_rejects_invalid_json_without_calling_the_server() {
    let home = TempDir::new();
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &["invoke", "echo", "-d", "{", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Invalid JSON input"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.request_count(), 0);
}

#[test]
fn invoke_reports_a_missing_input_file() {
    let home = TempDir::new();
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &[
            "invoke",
            "echo",
            "-d",
            "@does-not-exist.json",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr
            .contains("Failed to read input: @does-not-exist.json"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn invoke_escapes_the_function_name_in_the_path() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    let run = run_cli(
        &["invoke", "a/b c", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].target,
        "/v1/functions/a%2Fb%20c:invoke"
    );
}

// ---------------------------------------------------------------------------
// Executions
// ---------------------------------------------------------------------------

#[test]
fn exec_get_prints_the_execution_json() {
    let home = TempDir::new();
    let body = br#"{
        "executionId":"e1","status":"success","startedAt":"2025-01-02T03:04:05.123456789Z",
        "finishedAt":"1969-12-31T23:59:58.500Z","output":{"z":1.000000000000000000001,"a":2},
        "error":{"code":"fixture","future":1},"coldStart":null,"futureField":42
    }"#;
    let server = FakeServer::start(vec![FakeResponse::body(200, body.to_vec())]);
    let run = run_cli(
        &["exec", "get", "e1", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        run.stdout.trim(),
        concat!(
            r#"{"executionId":"e1","status":"success","startedAt":1735787045.123456789,"finishedAt":-1.500000000,"#,
            r#""output":{"z":1.000000000000000000001,"a":2},"error":{"code":"fixture","message":null},"#,
            r#""coldStart":false,"initDurationMs":null,"statusCode":null,"headers":null,"encoding":null}"#
        )
    );
    assert_eq!(server.requests()[0].method, "GET");
    assert_eq!(server.requests()[0].target, "/v1/executions/e1");
}

#[test]
fn exec_watch_stops_on_each_terminal_status() {
    let home = TempDir::new();
    for statuses in [&["success"][..], &["timeout"], &["running", "error"]] {
        let responses = statuses
            .iter()
            .map(|status| FakeResponse::json(200, json!({"status": status})))
            .collect();
        let server = FakeServer::start(responses);
        let run = run_cli(
            &[
                "exec",
                "get",
                "e1",
                "--watch",
                "--interval=PT0.001S",
                "--timeout=PT2S",
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, 0);
        let rows: Vec<Value> = run
            .stdout
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            rows.iter()
                .map(|row| row["status"].as_str().unwrap())
                .collect::<Vec<_>>(),
            statuses
        );
        let requests = server.requests();
        assert_eq!(requests.len(), statuses.len(), "{statuses:?}");
        assert!(
            requests.iter().all(|request| {
                request.method == "GET" && request.target == "/v1/executions/e1"
            })
        );
    }
}

#[test]
fn exec_watch_prints_intermediate_status_and_stops_at_terminal_status() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::body(200, b"{\n  \"status\":\"queued\"\n}".to_vec()),
        FakeResponse::body(200, br#"{"status":"running","startedAt":1E-9}"#.to_vec()),
        FakeResponse::json(200, execution_status()),
    ]);
    let run = run_cli(
        &[
            "exec",
            "get",
            "e1",
            "--watch",
            "--interval=pt0,001s",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let statuses = run
        .stdout
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["status"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect::<Vec<_>>();
    let rows: Vec<Value> = run
        .stdout
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows[0].get("executionId"), Some(&Value::Null));
    assert_eq!(rows[0]["coldStart"], false);
    assert!(
        run.stdout
            .lines()
            .nth(1)
            .unwrap()
            .contains(r#""startedAt":1E-9"#)
    );
    assert!(rows[2]["finishedAt"].is_number());
    assert_eq!(statuses, ["queued", "running", "success"]);
    assert_eq!(server.request_count(), 3);
}

#[test]
fn exec_watch_never_polls_again_after_its_deadline() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::json(200, json!({"status":"queued"})),
        FakeResponse::json(200, execution_status()),
    ]);
    let run = run_cli(
        &[
            "exec",
            "get",
            "e1",
            "--watch",
            "--timeout=PT0.4S",
            "--interval",
            "PT1S",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    let mut lines = run.stdout.lines();
    let status: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(status["status"], "queued");
    assert!(lines.next().is_none());
    assert!(run.stderr.contains("Timeout waiting for execution: e1"));
    assert_eq!(server.request_count(), 1);
}

#[test]
fn exec_watch_bounds_the_wait_for_a_response() {
    let home = TempDir::new();
    let mut slow = FakeResponse::json(200, execution_status());
    slow.delay = Duration::from_secs(1);
    let server = FakeServer::start(vec![slow]);
    let run = run_cli(
        &[
            "exec",
            "get",
            "e1",
            "--watch",
            "--timeout",
            "PT0.4S",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stdout.is_empty());
    assert!(run.stderr.contains("Timeout waiting for execution: e1"));
}

#[test]
fn exec_watch_rejects_negative_polling_interval_before_contacting_the_server() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![]);
    let run = run_cli(
        &[
            "exec",
            "get",
            "e1",
            "--watch",
            "--interval=-PT1S",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("Invalid --interval duration: -PT1S"));
    assert_eq!(server.request_count(), 0);
}

#[test]
fn exec_watch_rejects_empty_time_components_in_either_case() {
    // Java issue #348: an empty lowercase time section was accepted by the JDK.
    let home = TempDir::new();
    let server = FakeServer::start(vec![]);
    let endpoint = server.url();
    for interval in ["P1DT", "P1Dt"] {
        let run = run_cli(
            &[
                "exec",
                "get",
                "e1",
                "--watch",
                "--interval",
                interval,
                "--endpoint",
                &endpoint,
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(
            run.stderr
                .contains(&format!("Invalid --interval duration: {interval}"))
        );
    }
    assert_eq!(server.request_count(), 0);
}

#[test]
fn exec_get_reports_a_missing_execution_as_a_runtime_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        404,
        json!({"error": "EXECUTION_NOT_FOUND", "message": "not found"}),
    )]);
    let run = run_cli(
        &["exec", "get", "e1", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("Control-plane HTTP 404"));
}

// ---------------------------------------------------------------------------
// Explicit M1 byte limits
// ---------------------------------------------------------------------------

#[test]
fn input_files_above_the_client_cap_are_rejected() {
    let home = TempDir::new();
    let input = home.sparse("huge.json", (MAX_BODY_BYTES + 1) as u64);
    let server = FakeServer::start(Vec::new());
    let arg = format!("@{}", input.display());
    let run = run_cli(
        &["invoke", "echo", "-d", &arg, "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Input exceeds 16777216-byte limit"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.request_count(), 0);
}

#[test]
fn spec_files_above_the_client_cap_are_rejected() {
    let home = TempDir::new();
    let spec = home.sparse("huge.yaml", (MAX_BODY_BYTES + 1) as u64);
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Spec file exceeds 16777216-byte limit"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.request_count(), 0);
}

#[test]
fn config_files_above_the_client_cap_are_rejected() {
    let home = TempDir::new();
    let config = home.sparse("huge-config.yaml", (MAX_BODY_BYTES + 1) as u64);
    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr
            .contains("Config file exceeds 16777216-byte limit"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn oversized_response_bodies_are_rejected_with_a_clear_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::body(
        200,
        vec![b'x'; MAX_BODY_BYTES + 1],
    )]);
    let run = run_cli(
        &["fn", "list", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr
            .contains("Response body exceeds 16777216-byte limit"),
        "stderr: {}",
        run.stderr
    );
}

// ---------------------------------------------------------------------------
// Explicit real registry integration, requiring a separately built server
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires cargo build -p nanofaas-control-plane"]
fn real_registry_process_roundtrip() {
    let binary = control_plane_binary().expect("build nanofaas-control-plane before this test");

    let home = TempDir::new();
    let api_addr = reserve_loopback_port();
    let management_addr = reserve_loopback_port();
    let mut server = ServerProcess(
        isolated_command(binary)
            .args([
                "--experimental-in-memory",
                "--listen",
                &api_addr.to_string(),
                "--management-listen",
                &management_addr.to_string(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn control plane"),
    );

    wait_for_listener(&mut server.0, api_addr);

    let endpoint = format!("http://{api_addr}");
    let spec = home.write("spec.yaml", SPEC_YAML);

    let apply = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &endpoint,
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&apply, 0);
    assert_eq!(apply.stdout, "");

    let list = run_cli(
        &["fn", "list", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&list, 0);
    assert_eq!(list.stdout, "echo\texample/echo:1\n");

    let get = run_cli(
        &["fn", "get", "echo", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&get, 0);
    let details: Value = serde_json::from_str(get.stdout.trim()).expect("get output JSON");
    assert_eq!(details["name"], "echo");
    assert_eq!(details["requestedExecutionMode"], "EXTERNAL");
    assert_eq!(details["effectiveExecutionMode"], "EXTERNAL");

    // Re-applying the same effective spec must be a no-op against the real
    // registry (POST 409 then GET) and stay silent.
    let repeat = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &endpoint,
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&repeat, 0);
    assert_eq!(repeat.stdout, "");

    let delete = run_cli(
        &["fn", "delete", "echo", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&delete, 0);

    let missing = run_cli(
        &["fn", "get", "echo", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&missing, RUNTIME_EXIT);
    assert!(missing.stderr.contains("Function not found: echo"));
}

struct ServerProcess(Child);

impl Drop for ServerProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn reserve_loopback_port() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
    let addr = listener.local_addr().expect("reserved address");
    drop(listener);
    addr
}

fn wait_for_listener(server: &mut Child, addr: SocketAddr) {
    let deadline = Instant::now() + SERVER_READY_TIMEOUT;
    loop {
        if let Ok(Some(status)) = server.try_wait() {
            let mut stderr = String::new();
            if let Some(mut pipe) = server.stderr.take() {
                let _ = pipe.read_to_string(&mut stderr);
            }
            panic!("control plane exited early with {status}: {stderr}");
        }
        if TcpStream::connect_timeout(&addr, Duration::from_millis(100)).is_ok() {
            return;
        }
        if Instant::now() >= deadline {
            let _ = server.kill();
            let _ = server.wait();
            panic!("control plane did not listen on {addr} in time");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn control_plane_binary() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("NANOFAAS_CONTROL_PLANE_BIN") {
        return Some(PathBuf::from(path));
    }
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target"));
    let candidate = target_dir.join("debug").join("nanofaas-control-plane");
    candidate.exists().then_some(candidate)
}

#[test]
fn apply_json_preserves_cpu_precision_and_scale() {
    assert_apply_cpu_lexemes(
        "json",
        r#"{"name":"echo","image":"echo:1","executionMode":"EXTERNAL","maxRetries":0,"resources":{"requests":{"cpu":1.000000000000000000001},"limits":{"cpu":0.1000}}}"#,
    );
}

#[test]
fn apply_yaml_preserves_cpu_precision_and_scale() {
    assert_apply_cpu_lexemes(
        "yaml",
        "name: echo\nimage: echo:1\nexecutionMode: EXTERNAL\nmaxRetries: 0\nresources:\n  requests:\n    cpu: 1.000000000000000000001\n  limits:\n    cpu: 0.1000\n",
    );
}

#[test]
fn apply_yaml_preserves_a_long_cpu_lexeme() {
    let home = TempDir::new();
    let spec = home.write(
        "long-cpu.yaml",
        "name: echo\nimage: echo:1\nexecutionMode: EXTERNAL\nmaxRetries: 0\nresources:\n  requests:\n    cpu: 0.1234567890123456789\n",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        400,
        json!({"error":"VALIDATION_ERROR"}),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    let body = server.requests()[0].json();
    assert!(body["resources"]["requests"]["cpu"].is_number());
    assert_eq!(
        body["resources"]["requests"]["cpu"].to_string(),
        "0.1234567890123456789"
    );
}

#[test]
fn apply_yaml_preserves_a_quoted_large_exponent_cpu_lexeme() {
    let home = TempDir::new();
    let spec = home.write(
        "quoted-exponent.yaml",
        "name: echo\nimage: echo:1\nexecutionMode: EXTERNAL\nmaxRetries: 0\nresources:\n  requests:\n    cpu: \"1e400\"\n",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        400,
        json!({"error":"VALIDATION_ERROR"}),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    let body = server.requests()[0].json();
    assert!(body["resources"]["requests"]["cpu"].is_number());
    assert_eq!(body["resources"]["requests"]["cpu"].to_string(), "1e+400");
}

#[test]
fn apply_yaml_accepts_a_quoted_numeric_cpu_lexeme() {
    let home = TempDir::new();
    let spec = home.write(
        "quoted-cpu.yaml",
        "name: echo\nimage: echo:1\nexecutionMode: EXTERNAL\nmaxRetries: 0\nresources:\n  requests:\n    cpu: \"0.1234567890123456789\"\n",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        400,
        json!({"error":"VALIDATION_ERROR"}),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    let body = server.requests()[0].json();
    assert!(body["resources"]["requests"]["cpu"].is_number());
    assert_eq!(
        body["resources"]["requests"]["cpu"].to_string(),
        "0.1234567890123456789"
    );
}

#[test]
fn apply_rejects_non_numeric_json_cpu_with_the_existing_read_error() {
    let home = TempDir::new();
    let spec = home.write(
        "bad-cpu.json",
        r#"{"name":"echo","image":"echo:1","executionMode":"EXTERNAL","maxRetries":0,"resources":{"requests":{"cpu":"not-a-number"}}}"#,
    );
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Failed to read YAML"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.requests().len(), 0);
}

#[test]
fn apply_rejects_non_numeric_yaml_cpu_with_the_existing_read_error() {
    let home = TempDir::new();
    let spec = home.write(
        "bad-cpu.yaml",
        "name: echo\nimage: echo:1\nexecutionMode: EXTERNAL\nmaxRetries: 0\nresources:\n  requests:\n    cpu: not-a-number\n",
    );
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr.contains("Failed to read YAML"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.requests().len(), 0);
}

fn assert_apply_cpu_lexemes(extension: &str, text: &str) {
    let home = TempDir::new();
    let spec = home.write(&format!("precision.{extension}"), text);
    // The server rejects the invalid CPU; the CLI must not round it into a valid spec.
    let server = FakeServer::start(vec![FakeResponse::json(
        400,
        json!({"error":"VALIDATION_ERROR"}),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let body = requests[0].json();
    assert!(body["resources"]["requests"]["cpu"].is_number());
    assert!(body["resources"]["limits"]["cpu"].is_number());
    assert_eq!(
        body["resources"]["requests"]["cpu"].to_string(),
        "1.000000000000000000001"
    );
    assert_eq!(body["resources"]["limits"]["cpu"].to_string(), "0.1000");
}

#[test]
#[ignore = "requires cargo build -p nanofaas-control-plane"]
fn real_invocation_and_status_roundtrip() {
    let binary = control_plane_binary().expect("build nanofaas-control-plane before this test");
    let home = TempDir::new();
    let api_addr = reserve_loopback_port();
    let management_addr = reserve_loopback_port();
    let mut server = ServerProcess(
        isolated_command(binary)
            .args([
                "--experimental-in-memory",
                "--listen",
                &api_addr.to_string(),
                "--management-listen",
                &management_addr.to_string(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn control plane"),
    );
    wait_for_listener(&mut server.0, api_addr);
    let endpoint = format!("http://{api_addr}");
    let upstream = FakeServer::start(vec![
        FakeResponse::json(200, json!({"answer":42})),
        FakeResponse::json(404, json!({"MiXeD":"Keep"}))
            .header("X-NanoFaaS-Function-Status", "true")
            .header("ETag", "Case-Sensitive"),
    ]);
    let spec = home.write("spec.json", &json!({"name":"echo","image":"echo:1","executionMode":"EXTERNAL","maxRetries":0,"endpointUrl":upstream.url()}).to_string());
    let apply = run_cli(
        &[
            "--endpoint",
            &endpoint,
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&apply, 0);
    let invoke = run_cli(
        &[
            "--endpoint",
            &endpoint,
            "invoke",
            "echo",
            "-d",
            r#"{"question":41}"#,
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&invoke, 0);
    let answer: Value = serde_json::from_str(&invoke.stdout).unwrap();
    assert_eq!(answer["status"], "success");
    assert_eq!(answer["output"], json!({"answer":42}));
    let id = answer["executionId"].as_str().unwrap();
    let status = run_cli(
        &["--endpoint", &endpoint, "exec", "get", id],
        &[],
        None,
        home.path(),
    );
    assert_exit(&status, 0);
    let archived: Value = serde_json::from_str(&status.stdout).unwrap();
    assert_eq!(archived["status"], "success");
    assert!(
        archived["output"].is_null(),
        "keyless retained status must be compact"
    );
    assert!(archived["finishedAt"].is_number());
    let chosen_error = run_cli(
        &["--endpoint", &endpoint, "invoke", "echo", "-d", "2"],
        &[],
        None,
        home.path(),
    );
    assert_exit(&chosen_error, 1);
    let chosen: Value = serde_json::from_str(&chosen_error.stdout).unwrap();
    assert_eq!(chosen["statusCode"], 404);
    assert_eq!(chosen["output"], json!({"MiXeD":"Keep"}));
    assert_eq!(chosen["headers"]["etag"], "Case-Sensitive");
    assert!(chosen["headers"].get("ETag").is_none());
    let requests = upstream.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].json()["input"], json!({"question":41}));
    assert_eq!(requests[0].header("x-dispatch-attempt"), Some("1"));
    assert_eq!(requests[0].header("x-execution-id"), Some(id));
}

#[cfg(unix)]
#[test]
fn local_image_preflight_and_identity_fail_before_any_http_request() {
    use std::os::unix::fs::PermissionsExt;

    let home = TempDir::new();
    let runtime = home.write(
        "bin/docker",
        r#"#!/bin/sh
if [ "$1" = image ]; then
    printf 'inspect\n' >> "$TEST_LOG"
    [ "$TEST_INSPECT" != absent ] || exit 1
    printf '%s\n' "$TEST_INSPECT"
    exit 0
fi
printf 'build\n' >> "$TEST_LOG"
while [ "$#" -gt 0 ]; do
    if [ "$1" = --iidfile ]; then
        shift
        if [ "$TEST_ID" != absent ]; then
            printf '%s\n' "$TEST_ID" > "$1"
        fi
        exit 0
    fi
    shift
done
exit 9
"#,
    );
    std::fs::set_permissions(runtime, std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = home.path().join("bin");
    let server = FakeServer::start(vec![]);
    let endpoint = server.url();
    let manifest = "name: echo\nimage: example/echo:1\nx-cli:\n  build:\n    context: .\n";
    let immutable = format!("sha256:{}", "a".repeat(64));
    let different = format!("sha256:{}", "b".repeat(64));
    let oversized = format!("{immutable}{}", " ".repeat(128));
    for (spec, reported, inspected, actions, message) in [
        (
            manifest.to_owned(),
            "absent",
            "absent",
            "",
            "requires x-cli.build.push: false",
        ),
        (
            format!("{manifest}    push: false\nexecutionMode: EXTERNAL\n"),
            "absent",
            "absent",
            "",
            "requires executionMode DEPLOYMENT",
        ),
        (
            format!("{manifest}    push: false\n"),
            "absent",
            "absent",
            "build\n",
            "did not write the local image ID",
        ),
        (
            format!("{manifest}    push: false\n"),
            "invalid",
            "absent",
            "build\n",
            "did not report a full sha256 image ID",
        ),
        (
            format!("{manifest}    push: false\n"),
            oversized.as_str(),
            "absent",
            "build\n",
            "local image ID is too long",
        ),
        (
            format!("{manifest}    push: false\n"),
            immutable.as_str(),
            "absent",
            "build\ninspect\n",
            "is not available in the local docker image store",
        ),
        (
            format!("{manifest}    push: false\n"),
            immutable.as_str(),
            different.as_str(),
            "build\ninspect\n",
            "does not match the local docker image ID",
        ),
    ] {
        let file = home.write("function.yaml", &spec);
        let log = home.write("commands.txt", "");
        let run = run_cli(
            &[
                "deploy",
                "-f",
                file.to_str().unwrap(),
                "--endpoint",
                &endpoint,
                "--local-image",
            ],
            &[
                ("PATH", path.to_str()),
                ("TEST_LOG", log.to_str()),
                ("TEST_ID", Some(reported)),
                ("TEST_INSPECT", Some(inspected)),
                ("TMPDIR", home.path().to_str()),
            ],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(message), "{}", run.stderr);
        assert_eq!(std::fs::read_to_string(log).unwrap(), actions);
    }
    assert_eq!(server.request_count(), 0);
}

#[cfg(unix)]
#[test]
fn local_image_build_owns_a_private_iidfile_directory() {
    use std::os::unix::fs::PermissionsExt;

    let home = TempDir::new();
    let runtime = home.write(
        "bin/docker",
        r#"#!/bin/sh
if [ "$1" = image ]; then
    printf '%s\n' "$TEST_ID"
    exit 0
fi
while [ "$#" -gt 0 ]; do
    if [ "$1" = --iidfile ]; then
        shift
        printf '%s\n' "$1" > "$TEST_LOG"
        (/usr/bin/stat -c '%a' "${1%/*}" 2>/dev/null || /usr/bin/stat -f '%Lp' "${1%/*}") >> "$TEST_LOG"
        printf '%s\n' "$TEST_ID" > "$1"
        exit 0
    fi
    shift
done
exit 9
"#,
    );
    std::fs::set_permissions(runtime, std::fs::Permissions::from_mode(0o700)).unwrap();
    let file = home.write(
        "function.yaml",
        "name: echo\nimage: example/echo:1\nx-cli:\n  build:\n    context: .\n    push: false\n",
    );
    let log = home.write("image-id-location.txt", "");
    let keep = home.write("sibling.txt", "keep");
    let bin = home.path().join("bin");
    let image_id = format!("sha256:{}", "a".repeat(64));
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", &image_id),
    )]);
    let run = run_cli(
        &[
            "deploy",
            "-f",
            file.to_str().unwrap(),
            "--endpoint",
            &server.url(),
            "--local-image",
        ],
        &[
            ("PATH", bin.to_str()),
            ("TEST_LOG", log.to_str()),
            ("TEST_ID", Some(&image_id)),
            ("TMPDIR", home.path().to_str()),
        ],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let logged = std::fs::read_to_string(log).unwrap();
    let mut lines = logged.lines();
    let iidfile = Path::new(lines.next().expect("build used an iidfile"));
    let directory = iidfile.parent().unwrap();
    assert_eq!(directory.parent(), Some(home.path()));
    assert_eq!(lines.next(), Some("700"));
    assert!(!directory.exists(), "image-ID directory was not removed");
    assert_eq!(std::fs::read_to_string(keep).unwrap(), "keep");
    assert_eq!(server.requests()[0].json()["image"], json!(image_id));
}

#[test]
fn metadata_is_repeatable_and_invalid_entries_fail_before_http() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    for invalid in ["k=duplicate", "missing", "=empty"] {
        let run = run_cli(
            &[
                "invoke",
                "echo",
                "-d",
                "{}",
                "--metadata",
                "k=x",
                "--metadata",
                invalid,
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, 2);
    }
    assert_eq!(server.request_count(), 0);
    let run = run_cli(
        &[
            "invoke",
            "echo",
            "-d",
            "{}",
            "--metadata",
            "k=x=y",
            "--metadata=empty=",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].json()["metadata"],
        json!({"k":"x=y","empty":""})
    );
}
