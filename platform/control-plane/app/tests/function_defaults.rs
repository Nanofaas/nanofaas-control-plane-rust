//! M2 Task 5b3d — configured function defaults (D13).
//!
//! These are real-process checks: the canonical CLI/environment inputs are
//! selected by the startup layer, invalid defaults fail before either listener
//! binds or a catalog is touched, and omitted registration fields resolve from
//! the configured defaults while explicit fields win. Restart and PATCH checks
//! use the real durable catalog.
#![cfg(unix)]

mod common;

use common::process::{isolated_command, spawn_isolated};

use common::process::{
    ServerProcess, assert_port_closed, free_addr_pair, persistent_args, volatile_args,
    wait_until_ready,
};
use common::request;
use serde_json::{Value, json};
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(10);

fn dump(args: &[&str], environment: &[(&str, &str)]) -> Output {
    let mut child = spawn_isolated(
        isolated_command(env!("CARGO_BIN_EXE_nanofaas-control-plane"))
            .envs(environment.iter().copied())
            .args(args)
            .arg("--dump-config")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("configuration dump did not exit before starting the server");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn dump_value(args: &[&str], environment: &[(&str, &str)]) -> Value {
    let output = dump(args, environment);
    assert!(
        output.status.success(),
        "dump failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

async fn register_local(api: SocketAddr, body: &Value) -> common::HttpResponse {
    request(
        api,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(body).expect("registration JSON"),
    )
    .await
}

fn omitted_local(name: &str) -> Value {
    json!({"name": name, "image": "unused", "executionMode": "ECHO"})
}

fn explicit_local(
    name: &str,
    timeout_ms: i32,
    concurrency: i32,
    queue_size: i32,
    max_retries: i32,
) -> Value {
    json!({
        "name": name,
        "image": "unused",
        "executionMode": "ECHO",
        "timeoutMs": timeout_ms,
        "concurrency": concurrency,
        "queueSize": queue_size,
        "maxRetries": max_retries
    })
}

fn assert_defaults(function: &Value, timeout: i32, concurrency: i32, queue: i32, retries: i32) {
    assert_eq!(function["timeoutMs"], timeout, "timeoutMs");
    assert_eq!(function["concurrency"], concurrency, "concurrency");
    assert_eq!(function["queueSize"], queue, "queueSize");
    assert_eq!(function["maxRetries"], retries, "maxRetries");
}

struct TempCatalog {
    path: PathBuf,
}

impl TempCatalog {
    fn new(label: &str) -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "nanofaas-function-defaults-{label}-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&directory).expect("create temporary catalog directory");
        Self {
            path: directory.join("functions.json"),
        }
    }

    fn bytes(&self) -> Vec<u8> {
        fs::read(&self.path).expect("read catalog file")
    }
}

impl Drop for TempCatalog {
    fn drop(&mut self) {
        if let Some(directory) = self.path.parent() {
            let _ = fs::remove_dir_all(directory);
        }
    }
}

async fn start_volatile(environment: &[(&str, &str)]) -> (ServerProcess, SocketAddr, SocketAddr) {
    let (api, management) = free_addr_pair();
    let process = ServerProcess::spawn(&volatile_args(api, management), environment);
    wait_until_ready(management).await;
    (process, api, management)
}

async fn start_persistent(
    catalog: &TempCatalog,
    environment: &[(&str, &str)],
) -> (ServerProcess, SocketAddr, SocketAddr) {
    let (api, management) = free_addr_pair();
    let process = ServerProcess::spawn(
        &persistent_args(api, management, &catalog.path),
        environment,
    );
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

fn catalog_entry<'a>(catalog: &'a Value, name: &str) -> &'a Value {
    catalog["functions"]
        .as_array()
        .expect("catalog functions")
        .iter()
        .find(|entry| entry["spec"]["name"] == name)
        .unwrap_or_else(|| panic!("catalog entry {name}"))
}

// ---------------------------------------------------------------------------
// Startup selection: unchanged defaults, canonical CLI/environment, precedence.
// ---------------------------------------------------------------------------

#[test]
fn defaults_are_unchanged_without_configuration() {
    let config = dump_value(&[], &[]);
    assert_eq!(config["function_defaults"]["timeout_ms"], 30_000);
    assert_eq!(config["function_defaults"]["concurrency"], 4);
    assert_eq!(config["function_defaults"]["queue_size"], 100);
    assert_eq!(config["function_defaults"]["max_retries"], 3);
}

#[test]
fn every_canonical_environment_key_configures_its_default() {
    let config = dump_value(
        &[],
        &[
            ("NANOFAAS_DEFAULTS_TIMEOUTMS", "0x10"),
            ("NANOFAAS_DEFAULTS_CONCURRENCY", " 7 "),
            ("NANOFAAS_DEFAULTS_QUEUESIZE", "#9"),
            ("NANOFAAS_DEFAULTS_MAXRETRIES", "2"),
        ],
    );
    assert_eq!(config["function_defaults"]["timeout_ms"], 16);
    assert_eq!(config["function_defaults"]["concurrency"], 7);
    assert_eq!(config["function_defaults"]["queue_size"], 9);
    assert_eq!(config["function_defaults"]["max_retries"], 2);
}

#[test]
fn canonical_cli_properties_configure_defaults_and_win_over_environment() {
    let config = dump_value(
        &[
            "--nanofaas.defaults.timeout-ms=1111",
            "--nanofaas.defaults.concurrency",
            "6",
            "--nanofaas.defaults.queue-size=12",
            "--nanofaas.defaults.max-retries",
            "2",
        ],
        &[
            ("NANOFAAS_DEFAULTS_TIMEOUTMS", "2222"),
            ("NANOFAAS_DEFAULTS_CONCURRENCY", "8"),
            ("NANOFAAS_DEFAULTS_QUEUESIZE", "90"),
            ("NANOFAAS_DEFAULTS_MAXRETRIES", "9"),
        ],
    );
    assert_eq!(config["function_defaults"]["timeout_ms"], 1111);
    assert_eq!(config["function_defaults"]["concurrency"], 6);
    assert_eq!(config["function_defaults"]["queue_size"], 12);
    assert_eq!(config["function_defaults"]["max_retries"], 2);
}

#[test]
fn last_cli_occurrence_wins_and_malformed_lower_environment_is_not_parsed() {
    let config = dump_value(
        &[
            "--nanofaas.defaults.timeout-ms=1111",
            "--nanofaas.defaults.timeout-ms",
            "1234",
            "--nanofaas.defaults.max-retries=1",
        ],
        &[
            ("NANOFAAS_DEFAULTS_TIMEOUTMS", "invalid"),
            ("NANOFAAS_DEFAULTS_MAXRETRIES", "invalid"),
        ],
    );
    assert_eq!(config["function_defaults"]["timeout_ms"], 1234);
    assert_eq!(config["function_defaults"]["max_retries"], 1);
}

// ---------------------------------------------------------------------------
// Malformed, empty and out-of-int32 inputs fail closed and name the source.
// ---------------------------------------------------------------------------

#[test]
fn empty_malformed_and_out_of_i32_inputs_fail_closed() {
    for (key, value) in [
        ("NANOFAAS_DEFAULTS_TIMEOUTMS", ""),
        ("NANOFAAS_DEFAULTS_TIMEOUTMS", " "),
        ("NANOFAAS_DEFAULTS_TIMEOUTMS", "2147483648"),
        ("NANOFAAS_DEFAULTS_TIMEOUTMS", "0x80000000"),
        ("NANOFAAS_DEFAULTS_TIMEOUTMS", "not-an-int"),
        ("NANOFAAS_DEFAULTS_CONCURRENCY", "2147483648"),
        ("NANOFAAS_DEFAULTS_QUEUESIZE", ""),
        ("NANOFAAS_DEFAULTS_MAXRETRIES", "0x+10"),
    ] {
        let output = dump(&[], &[(key, value)]);
        assert!(!output.status.success(), "{key}={value:?} must fail");
        assert!(output.stdout.is_empty(), "{key}={value:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(key), "{key}={value:?}: {stderr}");
    }

    for (flag, value) in [
        ("--nanofaas.defaults.timeout-ms", ""),
        ("--nanofaas.defaults.concurrency", "2147483648"),
        ("--nanofaas.defaults.queue-size", "nope"),
        ("--nanofaas.defaults.max-retries", ""),
    ] {
        let output = dump(&[flag, value], &[]);
        assert!(!output.status.success(), "{flag}={value:?} must fail");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(flag), "{flag}={value:?}: {stderr}");
    }
}

// ---------------------------------------------------------------------------
// D13 boundaries: timeout/concurrency/queueSize >= 1, maxRetries >= 0.
// ---------------------------------------------------------------------------

#[test]
fn zero_and_negative_boundaries_follow_d13() {
    // A negative maxRetries is rejected; zero is the accepted lower bound.
    for (key, value, property) in [
        (
            "NANOFAAS_DEFAULTS_MAXRETRIES",
            "-1",
            "nanofaas.defaults.max-retries",
        ),
        (
            "NANOFAAS_DEFAULTS_TIMEOUTMS",
            "0",
            "nanofaas.defaults.timeout-ms",
        ),
        (
            "NANOFAAS_DEFAULTS_TIMEOUTMS",
            "-1",
            "nanofaas.defaults.timeout-ms",
        ),
        (
            "NANOFAAS_DEFAULTS_CONCURRENCY",
            "0",
            "nanofaas.defaults.concurrency",
        ),
        (
            "NANOFAAS_DEFAULTS_CONCURRENCY",
            "-1",
            "nanofaas.defaults.concurrency",
        ),
        (
            "NANOFAAS_DEFAULTS_QUEUESIZE",
            "0",
            "nanofaas.defaults.queue-size",
        ),
        (
            "NANOFAAS_DEFAULTS_QUEUESIZE",
            "-1",
            "nanofaas.defaults.queue-size",
        ),
    ] {
        let output = dump(&[], &[(key, value)]);
        assert!(!output.status.success(), "{key}={value} must fail");
        assert!(output.stdout.is_empty(), "{key}={value}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(property),
            "{key}={value}: the error must name {property}: {stderr}"
        );
    }

    // maxRetries 0 is valid and is applied to an omitted field.
    let config = dump_value(&[], &[("NANOFAAS_DEFAULTS_MAXRETRIES", "0")]);
    assert_eq!(config["function_defaults"]["max_retries"], 0);
}

#[tokio::test]
async fn invalid_defaults_fail_before_binding_or_touching_the_catalog() {
    for (key, value, property) in [
        (
            "NANOFAAS_DEFAULTS_TIMEOUTMS",
            "0",
            "nanofaas.defaults.timeout-ms",
        ),
        (
            "NANOFAAS_DEFAULTS_CONCURRENCY",
            "-1",
            "nanofaas.defaults.concurrency",
        ),
        (
            "NANOFAAS_DEFAULTS_QUEUESIZE",
            "0",
            "nanofaas.defaults.queue-size",
        ),
        (
            "NANOFAAS_DEFAULTS_MAXRETRIES",
            "-1",
            "nanofaas.defaults.max-retries",
        ),
    ] {
        let catalog = TempCatalog::new("invalid-default");
        let (api, management) = free_addr_pair();
        let args = persistent_args(api, management, &catalog.path);
        let mut process = ServerProcess::spawn(&args, &[(key, value)]);
        let output = process.wait(WAIT).await;
        assert!(!output.status.success(), "{key}={value} must fail startup");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(property),
            "{key}={value}: the startup error must name {property}: {stderr}"
        );
        assert_port_closed(api).await;
        assert_port_closed(management).await;
        assert!(
            !catalog.path.exists(),
            "{key}={value}: startup validation must not create the catalog"
        );
    }
}

#[tokio::test]
async fn valid_max_boundary_defaults_start_without_a_cross_budget_failure() {
    // timeout x (maxRetries + 1) equals the default max-lifetime. Startup must
    // accept this configuration: the budget is only checked per resolved
    // function, where an explicit request value can override it.
    let config = dump_value(
        &[],
        &[
            ("NANOFAAS_DEFAULTS_TIMEOUTMS", "1800000"),
            ("NANOFAAS_DEFAULTS_MAXRETRIES", "0"),
        ],
    );
    assert_eq!(config["function_defaults"]["timeout_ms"], 1_800_000);
    assert_eq!(config["function_defaults"]["max_retries"], 0);

    let (process, api, _management) = start_volatile(&[
        ("NANOFAAS_DEFAULTS_TIMEOUTMS", "1800000"),
        ("NANOFAAS_DEFAULTS_MAXRETRIES", "0"),
    ])
    .await;

    let rejected = register_local(api, &omitted_local("boundary")).await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert!(
        rejected.json()["message"]
            .as_str()
            .unwrap()
            .contains("must be shorter"),
        "{}",
        rejected.text()
    );

    let accepted = register_local(api, &explicit_local("boundary-override", 1, 1, 1, 0)).await;
    assert_eq!(accepted.status, 201, "{}", accepted.text());
    assert_defaults(&accepted.json(), 1, 1, 1, 0);
    stop(process).await;
}

// ---------------------------------------------------------------------------
// Registration: omitted fields use the configured defaults; explicit fields win.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn registration_uses_all_four_configured_defaults_and_explicit_values_win() {
    let (process, api, _management) = start_volatile(&[
        ("NANOFAAS_DEFAULTS_TIMEOUTMS", "4321"),
        ("NANOFAAS_DEFAULTS_CONCURRENCY", "6"),
        ("NANOFAAS_DEFAULTS_QUEUESIZE", "12"),
        ("NANOFAAS_DEFAULTS_MAXRETRIES", "2"),
    ])
    .await;

    let omitted = register_local(api, &omitted_local("configured")).await;
    assert_eq!(omitted.status, 201, "{}", omitted.text());
    assert_defaults(&omitted.json(), 4321, 6, 12, 2);

    let explicit = register_local(api, &explicit_local("explicit", 5000, 1, 2, 1)).await;
    assert_eq!(explicit.status, 201, "{}", explicit.text());
    assert_defaults(&explicit.json(), 5000, 1, 2, 1);

    let get = request(api, "GET", "/v1/functions/configured", &[], &[]).await;
    assert_eq!(get.status, 200);
    assert_defaults(&get.json(), 4321, 6, 12, 2);
    stop(process).await;
}

// ---------------------------------------------------------------------------
// Persistence: restarting with different defaults never rewrites stored specs.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn restart_with_different_defaults_keeps_the_stored_resolved_spec() {
    let catalog = TempCatalog::new("restart-defaults");

    let (first, api, _management) = start_persistent(
        &catalog,
        &[
            ("NANOFAAS_DEFAULTS_TIMEOUTMS", "1111"),
            ("NANOFAAS_DEFAULTS_CONCURRENCY", "5"),
            ("NANOFAAS_DEFAULTS_QUEUESIZE", "6"),
            ("NANOFAAS_DEFAULTS_MAXRETRIES", "1"),
        ],
    )
    .await;
    let stored = register_local(api, &omitted_local("stored")).await;
    assert_eq!(stored.status, 201, "{}", stored.text());
    assert_defaults(&stored.json(), 1111, 5, 6, 1);
    let published = catalog.bytes();
    stop(first).await;

    let (second, api, _management) = start_persistent(
        &catalog,
        &[
            ("NANOFAAS_DEFAULTS_TIMEOUTMS", "9999"),
            ("NANOFAAS_DEFAULTS_CONCURRENCY", "9"),
            ("NANOFAAS_DEFAULTS_QUEUESIZE", "90"),
            ("NANOFAAS_DEFAULTS_MAXRETRIES", "0"),
        ],
    )
    .await;

    // Reading the restored function must not rewrite the catalog.
    let restored = request(api, "GET", "/v1/functions/stored", &[], &[]).await;
    assert_eq!(restored.status, 200, "{}", restored.text());
    assert_defaults(&restored.json(), 1111, 5, 6, 1);
    assert_eq!(
        catalog.bytes(),
        published,
        "a read must not rewrite the stored resolved spec"
    );

    // The new defaults are active for a fresh registration...
    let fresh = register_local(api, &omitted_local("fresh")).await;
    assert_eq!(fresh.status, 201, "{}", fresh.text());
    assert_defaults(&fresh.json(), 9999, 9, 90, 0);

    // ...but the earlier entry keeps its resolved values in the durable file.
    let durable: Value = serde_json::from_slice(&catalog.bytes()).expect("catalog JSON");
    let stored_spec = &catalog_entry(&durable, "stored")["spec"];
    assert_defaults(stored_spec, 1111, 5, 6, 1);
    let fresh_spec = &catalog_entry(&durable, "fresh")["spec"];
    assert_defaults(fresh_spec, 9999, 9, 90, 0);

    let stored_again = request(api, "GET", "/v1/functions/stored", &[], &[]).await;
    assert_defaults(&stored_again.json(), 1111, 5, 6, 1);
    stop(second).await;
}

#[tokio::test]
async fn unrelated_patch_keeps_default_resolved_fields_and_survives_restart() {
    let catalog = TempCatalog::new("patch-defaults");

    let (first, api, _management) = start_persistent(
        &catalog,
        &[
            ("NANOFAAS_DEFAULTS_TIMEOUTMS", "2222"),
            ("NANOFAAS_DEFAULTS_CONCURRENCY", "4"),
            ("NANOFAAS_DEFAULTS_QUEUESIZE", "8"),
            ("NANOFAAS_DEFAULTS_MAXRETRIES", "1"),
        ],
    )
    .await;
    let registered = register_local(api, &omitted_local("patched")).await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let patched = request(
        api,
        "PATCH",
        "/v1/functions/patched",
        &json_headers(),
        br#"{"concurrency":7}"#,
    )
    .await;
    assert_eq!(patched.status, 200, "{}", patched.text());
    assert_defaults(&patched.json(), 2222, 7, 8, 1);
    stop(first).await;

    // A restart with different configured defaults must not alter the stored
    // resolved fields, including the PATCHed concurrency.
    let (second, api, _management) = start_persistent(
        &catalog,
        &[
            ("NANOFAAS_DEFAULTS_TIMEOUTMS", "7777"),
            ("NANOFAAS_DEFAULTS_CONCURRENCY", "1"),
            ("NANOFAAS_DEFAULTS_QUEUESIZE", "2"),
            ("NANOFAAS_DEFAULTS_MAXRETRIES", "0"),
        ],
    )
    .await;
    let restored = request(api, "GET", "/v1/functions/patched", &[], &[]).await;
    assert_eq!(restored.status, 200, "{}", restored.text());
    assert_defaults(&restored.json(), 2222, 7, 8, 1);
    stop(second).await;

    let durable: Value = serde_json::from_slice(&catalog.bytes()).expect("catalog JSON");
    assert_defaults(&catalog_entry(&durable, "patched")["spec"], 2222, 7, 8, 1);
}

// Independent upper-bound check: no i32 multiplication overflow or global
// startup budget check before a function can override the valid defaults.
#[tokio::test]
async fn root_i32_max_defaults_can_be_overridden_by_a_small_function() {
    let (process, api, _) = start_volatile(&[
        ("NANOFAAS_DEFAULTS_TIMEOUTMS", "2147483647"),
        ("NANOFAAS_DEFAULTS_CONCURRENCY", "2147483647"),
        ("NANOFAAS_DEFAULTS_QUEUESIZE", "2147483647"),
        ("NANOFAAS_DEFAULTS_MAXRETRIES", "2147483647"),
    ])
    .await;
    let rejected = register_local(api, &omitted_local("max-defaults")).await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert!(
        rejected.json()["message"]
            .as_str()
            .unwrap()
            .contains("4611686016279904256"),
        "{}",
        rejected.text()
    );
    let accepted = register_local(api, &explicit_local("small-override", 1, 1, 1, 0)).await;
    assert_eq!(accepted.status, 201, "{}", accepted.text());
    assert_defaults(&accepted.json(), 1, 1, 1, 0);
    stop(process).await;
}
