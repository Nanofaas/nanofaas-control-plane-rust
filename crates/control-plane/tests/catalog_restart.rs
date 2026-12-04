//! Local child-process persistence tests for M2 Task 4b.
//!
//! Every test starts the real binary, uses a unique temporary catalog and
//! verifies the durable file plus the visible HTTP state. No VM, remote
//! application testing or mocked persistence is used.
#![cfg(unix)]

mod common;

use common::process::{
    ServerProcess, assert_port_closed, free_addr, free_addr_pair, persistent_args, wait_until_ready,
};
use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, request};
use serde_json::{Value, json};
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);

struct TempCatalog {
    path: PathBuf,
}

impl TempCatalog {
    fn new(label: &str) -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-catalog-{label}-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).expect("create temporary catalog directory");
        Self {
            path: path.join("functions.json"),
        }
    }

    fn directory(&self) -> &Path {
        self.path.parent().expect("catalog parent")
    }

    fn bytes(&self) -> Vec<u8> {
        fs::read(&self.path).expect("read catalog file")
    }

    fn write(&self, contents: &str) {
        fs::write(&self.path, contents).expect("write catalog file");
    }

    fn text(&self) -> String {
        fs::read_to_string(&self.path).expect("read catalog text")
    }
}

impl Drop for TempCatalog {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.directory());
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn external_body(name: &str, endpoint: &str) -> Value {
    json!({
        "name": name,
        "image": "img:latest",
        "executionMode": "EXTERNAL",
        "endpointUrl": endpoint,
        "maxRetries": 0
    })
}

async fn post_function(addr: SocketAddr, body: &Value) -> HttpResponse {
    request(
        addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(body).expect("registration JSON"),
    )
    .await
}

async fn patch_function(addr: SocketAddr, name: &str, body: &Value) -> HttpResponse {
    request(
        addr,
        "PATCH",
        &format!("/v1/functions/{name}"),
        &json_headers(),
        &serde_json::to_vec(body).expect("patch JSON"),
    )
    .await
}

async fn start(catalog: &TempCatalog) -> (ServerProcess, SocketAddr, SocketAddr) {
    let (api, management) = free_addr_pair();
    let process = ServerProcess::spawn(&persistent_args(api, management, &catalog.path), &[]);
    wait_until_ready(management).await;
    (process, api, management)
}

async fn stop(mut process: ServerProcess) {
    process.sigterm();
    let output = process.wait(WAIT).await;
    assert!(
        output.status.success(),
        "SIGTERM must produce a clean exit; stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Contract of the test helper only: every address handed out by `free_addr`
/// in this test binary is unique. This is not a system-wide reservation
/// guarantee against unrelated processes.
#[test]
fn free_addr_never_reissues_an_address_within_this_test_binary() {
    let addresses: Vec<SocketAddr> = (0..1024).map(|_| free_addr()).collect();
    let distinct: std::collections::HashSet<SocketAddr> = addresses.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        addresses.len(),
        "free_addr reissued an address already handed out by this test binary"
    );
}

#[tokio::test]
async fn registration_survives_restart_and_dispatches() {
    let catalog = TempCatalog::new("restart-invoke");
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;

    let (first, api, _management) = start(&catalog).await;
    let response = post_function(api, &external_body("echo", &upstream.url())).await;
    assert_eq!(response.status, 201, "{}", response.text());
    assert!(
        catalog.path.exists(),
        "an acknowledged registration must have published the catalog"
    );
    stop(first).await;

    let (second, api, _management) = start(&catalog).await;
    let list = request(api, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(list.status, 200);
    assert_eq!(list.json().as_array().expect("list").len(), 1);
    let get = request(api, "GET", "/v1/functions/echo", &[], &[]).await;
    assert_eq!(get.status, 200, "{}", get.text());
    let invoke = request(
        api,
        "POST",
        "/v1/functions/echo:invoke",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(invoke.status, 200, "{}", invoke.text());
    assert_eq!(invoke.json()["status"], "success");
    assert_eq!(upstream.request_count(), 1);
    stop(second).await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn deleted_function_is_absent_after_restart() {
    let catalog = TempCatalog::new("restart-delete");
    let (first, api, _management) = start(&catalog).await;
    let response = post_function(api, &external_body("gone", "http://127.0.0.1:1/")).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let delete = request(api, "DELETE", "/v1/functions/gone", &[], &[]).await;
    assert_eq!(delete.status, 204, "{}", delete.text());
    stop(first).await;

    let (second, api, _management) = start(&catalog).await;
    let get = request(api, "GET", "/v1/functions/gone", &[], &[]).await;
    assert_eq!(get.status, 404);
    assert_eq!(get.json()["error"], "FUNCTION_NOT_FOUND");
    let list = request(api, "GET", "/v1/functions", &[], &[]).await;
    assert!(list.json().as_array().expect("list").is_empty());
    stop(second).await;
}

#[tokio::test]
async fn simultaneous_distinct_registrations_both_survive_restart() {
    let catalog = TempCatalog::new("restart-concurrent");
    let (first, api, _management) = start(&catalog).await;
    let first_body = serde_json::to_vec(&external_body("alpha", "http://127.0.0.1:1/a")).unwrap();
    let second_body = serde_json::to_vec(&external_body("beta", "http://127.0.0.1:1/b")).unwrap();
    let headers = json_headers();
    let (a, b) = tokio::join!(
        request(api, "POST", "/v1/functions", &headers, &first_body),
        request(api, "POST", "/v1/functions", &headers, &second_body),
    );
    assert_eq!(a.status, 201, "{}", a.text());
    assert_eq!(b.status, 201, "{}", b.text());
    stop(first).await;

    let (second, api, _management) = start(&catalog).await;
    let list = request(api, "GET", "/v1/functions", &[], &[]).await;
    let names: Vec<String> = list
        .json()
        .as_array()
        .expect("list")
        .iter()
        .map(|function| function["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(names, vec!["alpha".to_string(), "beta".to_string()]);
    stop(second).await;
}

#[tokio::test]
async fn patch_survives_restart_and_a_noop_patch_does_not_rewrite_the_file() {
    let catalog = TempCatalog::new("restart-patch");
    let (first, api, _management) = start(&catalog).await;
    let body = json!({
        "name":"patched", "image":"img", "executionMode":"EXTERNAL",
        "endpointUrl":"http://127.0.0.1:1/", "maxRetries":0,
        "timeoutMs":1234, "concurrency":3, "queueSize":7,
        "scalingConfig":{"strategy":"HPA","minReplicas":2,"maxReplicas":9,"metrics":[],
            "concurrencyControl":{"targetInFlightPerPod":3,"weight":0.75}}
    });
    let response = post_function(api, &body).await;
    assert_eq!(response.status, 201, "{}", response.text());

    let patched = patch_function(
        api,
        "patched",
        &json!({"concurrency":5,"concurrencyControl":{"targetInFlightPerPod":6}}),
    )
    .await;
    assert_eq!(patched.status, 200, "{}", patched.text());
    let before = catalog.bytes();
    let noop = patch_function(api, "patched", &json!({"concurrency":5})).await;
    assert_eq!(noop.status, 200, "{}", noop.text());
    assert_eq!(
        catalog.bytes(),
        before,
        "an equal PATCH must not rewrite the durable catalog"
    );
    stop(first).await;

    let (second, api, _management) = start(&catalog).await;
    let get = request(api, "GET", "/v1/functions/patched", &[], &[]).await;
    assert_eq!(get.status, 200, "{}", get.text());
    let function = get.json();
    assert_eq!(function["concurrency"], 5);
    assert_eq!(function["timeoutMs"], 1234);
    assert_eq!(function["queueSize"], 7);
    assert_eq!(function["scalingConfig"]["strategy"], "HPA");
    assert_eq!(function["scalingConfig"]["minReplicas"], 2);
    assert_eq!(function["scalingConfig"]["maxReplicas"], 9);
    assert_eq!(
        function["scalingConfig"]["concurrencyControl"]["targetInFlightPerPod"],
        6
    );
    assert!(function["scalingConfig"]["concurrencyControl"]["weight"].is_null());
    stop(second).await;
}

fn managed_catalog() -> String {
    r#"{"schemaVersion":1,"functions":[
        {"spec":{"name":"managed","image":"unused","command":[],"env":{},
          "resources":null,"timeoutMs":1000,"concurrency":1,"queueSize":10,
          "maxRetries":0,"endpointUrl":"http://127.0.0.1:1/invoke",
          "executionMode":"DEPLOYMENT","runtimeMode":null,"runtimeCommand":null,
          "scalingConfig":null,"imagePullSecrets":null,"offload":null},
         "deploymentMetadata":{"requestedExecutionMode":"DEPLOYMENT",
          "effectiveExecutionMode":"DEPLOYMENT","deploymentBackend":"k8s",
          "degradationReason":null,"effectiveEndpointUrl":"http://127.0.0.1:1/invoke",
          "deploymentObjects":{},"desiredReplicas":1}}]}"#
        .to_string()
}

#[tokio::test]
async fn unavailable_managed_record_survives_unrelated_save_and_cannot_dispatch() {
    let catalog = TempCatalog::new("managed-unavailable");
    catalog.write(&managed_catalog());
    let (first, api, _management) = start(&catalog).await;

    let list = request(api, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(list.status, 200);
    assert!(list.json().as_array().expect("list").is_empty());
    let get = request(api, "GET", "/v1/functions/managed", &[], &[]).await;
    assert_eq!(get.status, 404);
    let invoke = request(
        api,
        "POST",
        "/v1/functions/managed:invoke",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(invoke.status, 409, "{}", invoke.text());
    assert_eq!(invoke.json()["error"], "FUNCTION_APPLICATION_PENDING");
    assert!(
        invoke.json()["message"].as_str().unwrap().starts_with(
            "Function 'managed' is unavailable while provider application is pending:"
        )
    );
    let reserved = post_function(api, &external_body("managed", "http://127.0.0.1:1/")).await;
    assert_eq!(reserved.status, 409, "{}", reserved.text());
    assert_eq!(reserved.json()["error"], "FUNCTION_APPLICATION_PENDING");

    let unrelated = post_function(api, &external_body("external", "http://127.0.0.1:1/")).await;
    assert_eq!(unrelated.status, 201, "{}", unrelated.text());
    let delete_managed = request(api, "DELETE", "/v1/functions/managed", &[], &[]).await;
    assert_eq!(delete_managed.status, 503, "{}", delete_managed.text());
    assert_eq!(delete_managed.json()["error"], "SERVICE_UNAVAILABLE");

    let text = catalog.text();
    assert!(text.contains("\"name\":\"managed\""));
    assert!(text.contains("\"executionMode\":\"DEPLOYMENT\""));
    assert!(text.contains("\"effectiveExecutionMode\":\"DEPLOYMENT\""));
    assert!(text.contains("\"name\":\"external\""));
    stop(first).await;

    let (second, api, _management) = start(&catalog).await;
    let list = request(api, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(list.json().as_array().expect("list").len(), 1);
    assert_eq!(list.json()[0]["name"], "external");
    assert_eq!(
        request(api, "GET", "/v1/functions/managed", &[], &[])
            .await
            .status,
        404
    );
    let invoke = request(
        api,
        "POST",
        "/v1/functions/managed:invoke",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(invoke.status, 409);
    assert_eq!(invoke.json()["error"], "FUNCTION_APPLICATION_PENDING");
    stop(second).await;
}

#[tokio::test]
async fn malformed_unknown_schema_and_over_limit_catalogs_fail_before_listeners() {
    let cases: Vec<(&str, String)> = vec![
        ("malformed", "not json".to_string()),
        (
            "unknown-schema",
            r#"{"schemaVersion":2,"functions":[]}"#.to_string(),
        ),
        ("over-count", {
            let mut functions = Vec::new();
            for index in 0..1025 {
                functions.push(format!(r#"{{"spec":{{"name":"fn-{index}","image":"x"}}}}"#));
            }
            format!(
                r#"{{"schemaVersion":1,"functions":[{}]}}"#,
                functions.join(",")
            )
        }),
    ];

    for (label, contents) in cases {
        let catalog = TempCatalog::new(label);
        catalog.write(&contents);
        let (api, management) = free_addr_pair();
        let args = persistent_args(api, management, &catalog.path);
        let mut process = ServerProcess::spawn(&args, &[]);
        let output = process.wait(WAIT).await;
        assert!(
            !output.status.success(),
            "{label}: startup must fail before binding"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("catalog"),
            "{label}: diagnostic must name the catalog: {stderr}"
        );
        assert!(
            !stderr.contains("unsupported option"),
            "{label}: the failure must come from catalog validation, not a rejected option: {stderr}"
        );
        assert_port_closed(api).await;
        assert_port_closed(management).await;
    }

    let catalog = TempCatalog::new("over-bytes");
    catalog.write(&managed_catalog());
    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    args.extend(["--catalog-max-bytes".to_string(), "8".to_string()]);
    let mut process = ServerProcess::spawn(&args, &[]);
    let output = process.wait(WAIT).await;
    assert!(
        !output.status.success(),
        "over-byte catalog must fail startup"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("catalog"), "{stderr}");
    assert!(
        !stderr.contains("unsupported option"),
        "the failure must come from catalog validation: {stderr}"
    );
    assert_port_closed(api).await;
    assert_port_closed(management).await;
}

#[tokio::test]
async fn pre_rename_failure_preserves_previous_bytes_and_visible_state() {
    if unsafe { libc::geteuid() } == 0 {
        eprintln!("skipping: chmod-based save refusal is not meaningful as root");
        return;
    }
    let catalog = TempCatalog::new("pre-rename");
    let (process, api, _management) = start(&catalog).await;
    let response = post_function(api, &external_body("kept", "http://127.0.0.1:1/")).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let before = catalog.bytes();

    let directory = catalog.directory();
    fs::set_permissions(directory, fs::Permissions::from_mode(0o555))
        .expect("make the catalog directory read-only");
    let blocked = post_function(api, &external_body("blocked", "http://127.0.0.1:1/")).await;
    assert_eq!(blocked.status, 503, "{}", blocked.text());
    assert_eq!(blocked.json()["error"], "SERVICE_UNAVAILABLE");
    assert_eq!(
        catalog.bytes(),
        before,
        "a pre-rename failure must leave the previous catalog byte-for-byte intact"
    );
    let get_blocked = request(api, "GET", "/v1/functions/blocked", &[], &[]).await;
    assert_eq!(
        get_blocked.status, 404,
        "a failed save must not publish the mutation"
    );
    let get_kept = request(api, "GET", "/v1/functions/kept", &[], &[]).await;
    assert_eq!(get_kept.status, 200);

    fs::set_permissions(directory, fs::Permissions::from_mode(0o755))
        .expect("restore the catalog directory permissions");
    let recovered = post_function(api, &external_body("blocked", "http://127.0.0.1:1/")).await;
    assert_eq!(recovered.status, 201, "{}", recovered.text());
    stop(process).await;
}

#[tokio::test]
async fn acknowledged_registration_survives_abrupt_process_kill() {
    let catalog = TempCatalog::new("kill-after-ack");
    let (mut first, api, _management) = start(&catalog).await;
    let response = post_function(api, &external_body("acked", "http://127.0.0.1:1/")).await;
    assert_eq!(response.status, 201, "{}", response.text());
    // SIGKILL after the HTTP acknowledgement: this proves the acknowledged
    // write reached the filesystem, not physical power-loss durability.
    first.sigkill();
    let output = first.wait(WAIT).await;
    assert!(!output.status.success());

    let (second, api, _management) = start(&catalog).await;
    let get = request(api, "GET", "/v1/functions/acked", &[], &[]).await;
    assert_eq!(get.status, 200, "{}", get.text());
    stop(second).await;
}

#[tokio::test]
async fn registry_environment_selects_the_default_catalog_path() {
    let catalog = TempCatalog::new("env-path");
    let (api, management) = free_addr_pair();
    let args = vec![
        "--listen".to_string(),
        api.to_string(),
        "--management-listen".to_string(),
        management.to_string(),
    ];
    let process = ServerProcess::spawn(
        &args,
        &[("NANOFAAS_REGISTRY_PATH", catalog.path.to_str().unwrap())],
    );
    wait_until_ready(management).await;
    let response = post_function(api, &external_body("env", "http://127.0.0.1:1/")).await;
    assert_eq!(response.status, 201, "{}", response.text());
    assert!(
        catalog.path.exists(),
        "NANOFAAS_REGISTRY_PATH must map to the catalog path"
    );
    stop(process).await;
}

#[tokio::test]
async fn experimental_volatile_mode_never_touches_an_explicit_catalog_path() {
    let catalog = TempCatalog::new("ambiguous");
    let (api, management) = free_addr_pair();
    let args = vec![
        "--experimental-in-memory".to_string(),
        "--listen".to_string(),
        api.to_string(),
        "--management-listen".to_string(),
        management.to_string(),
        "--catalog-path".to_string(),
        catalog.path.to_string_lossy().into_owned(),
    ];
    let mut process = ServerProcess::spawn(&args, &[]);
    let output = process.wait(WAIT).await;
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("catalog-path"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_port_closed(api).await;
    assert_port_closed(management).await;
    assert!(!catalog.path.exists());
}

/// Adding a volatile removal marker must not silently change admission for an
/// existing application-unavailable recovery record at its accepted byte cap.
#[tokio::test]
async fn managed_recovery_restore_preserves_existing_exact_registry_budget() {
    use nanofaas_control_plane::{AppState, Config};

    let catalog = TempCatalog::new("managed-exact-budget");
    catalog.write(&managed_catalog());
    let original = catalog.bytes();
    let config = Config {
        experimental_in_memory: false,
        catalog_path: catalog.path.clone(),
        ..common::direct_default()
    };
    let first = AppState::new(config.clone())
        .await
        .expect("baseline restore");
    let stats = first.registry_stats();
    assert_eq!(stats.functions, 1, "hidden recovery still owns its slot");
    // Pinned pre-D23 accounting: 264 serialized response bytes + 64 overhead.
    assert_eq!(
        stats.bytes, 328,
        "existing application-unavailable accounting"
    );
    drop(first);

    let exact = AppState::new(Config {
        max_registry_bytes: stats.bytes,
        ..config.clone()
    })
    .await
    .expect("existing recovery record fits its exact byte budget");
    assert_eq!(exact.registry_stats().bytes, stats.bytes);
    assert_eq!(exact.registry_stats().functions, 1);
    drop(exact);

    let too_small = AppState::new(Config {
        max_registry_bytes: stats.bytes - 1,
        ..config
    })
    .await;
    assert!(too_small.is_err(), "one byte below the bound must reject");
    assert_eq!(
        catalog.bytes(),
        original,
        "restore must preserve recovery data"
    );
}
