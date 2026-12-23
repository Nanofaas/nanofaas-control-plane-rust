// Codex updates/source findings: .local/m2-task5b3b-review-required.md
//! Independent process checks for M2 Task 5b3b duration inputs.
mod common;

use common::process::{isolated_command, spawn_isolated};

use common::process::{BINARY, ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::request;
use serde_json::{Value, json};
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

fn dump(args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut child = spawn_isolated(
        isolated_command(BINARY)
            .envs(envs.iter().copied())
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
            panic!("duration dump must exit before starting the server");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn value(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn canonical_duration_inputs_preserve_precision_and_clamp_sync_ttl_exactly() {
    let config = value(dump(
        &[],
        &[
            ("NANOFAAS_EXECUTIONSTORE_TTL", "PT1.000000001S"),
            ("NANOFAAS_EXECUTIONSTORE_SYNCTTL", "2s"),
            ("NANOFAAS_EXECUTIONSTORE_MAXLIFETIME", "3m"),
            ("NANOFAAS_RETRY_INITIALBACKOFF", "500us"),
            ("NANOFAAS_RETRY_MAXBACKOFF", "1ms"),
        ],
    ));
    assert_eq!(config["ttl"], json!({"secs":1,"nanos":1}));
    assert_eq!(config["sync_outcome_ttl"], config["ttl"]);
    assert_eq!(config["max_lifetime"], json!({"secs":180,"nanos":0}));
    assert_eq!(
        config["retry_initial_backoff"],
        json!({"secs":0,"nanos":500_000})
    );
    assert_eq!(
        config["retry_max_backoff"],
        json!({"secs":0,"nanos":1_000_000})
    );
    assert!(
        config.get("ttl_ms").is_none(),
        "dump must expose precise effective durations"
    );
}

#[test]
fn repeated_canonical_duration_flags_override_invalid_environment() {
    let config = value(dump(
        &[
            "--nanofaas.execution-store.ttl=2s",
            "--nanofaas.execution-store.ttl=1234ms",
            "--nanofaas.retry.initial-backoff",
            "5ms",
        ],
        &[
            ("NANOFAAS_EXECUTIONSTORE_TTL", "invalid"),
            ("NANOFAAS_RETRY_INITIALBACKOFF", "invalid"),
        ],
    ));
    assert_eq!(config["ttl"], json!({"secs":1,"nanos":234_000_000}));
    assert_eq!(config["sync_outcome_ttl"], config["ttl"]);
    assert_eq!(
        config["retry_initial_backoff"],
        json!({"secs":0,"nanos":5_000_000})
    );
    let config = value(dump(
        &[
            "--nanofaas.execution-store.ttl=1234ms",
            "--nanofaas.execution-store.ttl=2s",
        ],
        &[],
    ));
    assert_eq!(config["ttl"], json!({"secs":2,"nanos":0}));
}

#[test]
fn duration_normalization_distinguishes_store_defaults_from_strict_retry() {
    let config = value(dump(
        &[],
        &[
            ("NANOFAAS_EXECUTIONSTORE_TTL", "-1ns"),
            ("NANOFAAS_EXECUTIONSTORE_SYNCTTL", "0"),
            ("NANOFAAS_EXECUTIONSTORE_MAXLIFETIME", ""),
            ("NANOFAAS_RETRY_INITIALBACKOFF", ""),
            ("NANOFAAS_RETRY_MAXBACKOFF", ""),
        ],
    ));
    assert_eq!(config["ttl"], json!({"secs":300,"nanos":0}));
    assert_eq!(config["sync_outcome_ttl"], json!({"secs":30,"nanos":0}));
    assert_eq!(config["max_lifetime"], json!({"secs":1800,"nanos":0}));
    assert_eq!(
        config["retry_initial_backoff"],
        json!({"secs":0,"nanos":100_000_000})
    );
    assert_eq!(config["retry_max_backoff"], json!({"secs":2,"nanos":0}));
    for (key, input) in [
        ("NANOFAAS_RETRY_INITIALBACKOFF", "0ns"),
        ("NANOFAAS_RETRY_INITIALBACKOFF", "-1ns"),
        ("NANOFAAS_RETRY_MAXBACKOFF", "50ms"),
        ("NANOFAAS_EXECUTIONSTORE_TTL", "1.5s"),
        ("NANOFAAS_EXECUTIONSTORE_TTL", "9223372036854775808s"),
    ] {
        let output = dump(&[], &[(key, input)]);
        assert!(!output.status.success(), "{key}={input} must fail");
        assert!(output.stdout.is_empty());
    }
}

#[tokio::test]
async fn function_attempt_budget_keeps_java_millisecond_floor_comparison() {
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(
        &volatile_args(api, management),
        &[("NANOFAAS_EXECUTIONSTORE_MAXLIFETIME", "PT0.001000001S")],
    );
    wait_until_ready(management).await;
    let response = request(api, "POST", "/v1/functions", &[("Content-Type".into(), "application/json".into())],
        br#"{"name":"duration-review","image":"unused","executionMode":"ECHO","timeoutMs":1,"maxRetries":0}"#).await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert!(
        response.text().contains("must be shorter"),
        "{}",
        response.text()
    );
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}

#[test]
fn store_duration_range_follows_java_initialization_after_normalization() {
    let config = value(dump(
        &[],
        &[("NANOFAAS_EXECUTIONSTORE_TTL", "9223372036854775807ns")],
    ));
    assert_eq!(
        config["ttl"],
        json!({"secs":9_223_372_036_u64,"nanos":854_775_807})
    );
    for key in [
        "NANOFAAS_EXECUTIONSTORE_TTL",
        "NANOFAAS_EXECUTIONSTORE_MAXLIFETIME",
    ] {
        let output = dump(&[], &[(key, "PT9223372036.854775808S")]);
        assert!(
            !output.status.success(),
            "{key} must fit Java IdempotencyStore.toNanos"
        );
        assert!(output.stdout.is_empty());
    }
    let config = value(dump(
        &[],
        &[
            ("NANOFAAS_EXECUTIONSTORE_SYNCTTL", "9223372036854775807s"),
            ("NANOFAAS_RETRY_MAXBACKOFF", "9223372036854775807s"),
        ],
    ));
    assert_eq!(config["sync_outcome_ttl"], json!({"secs":300,"nanos":0}));
    assert_eq!(
        config["retry_max_backoff"],
        json!({"secs":9_223_372_036_854_775_807_u64,"nanos":0})
    );
}

#[test]
fn rejects_retired_duration_and_key_limit_flags() {
    for name in [
        "ttl-ms",
        "retry-initial-backoff-ms",
        "retry-max-backoff-ms",
        "max-keys",
    ] {
        let output = dump(&[&format!("--{name}=5")], &[]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{name} was accepted");
        assert!(
            stderr.contains(&format!("unsupported option --{name}")),
            "{stderr}"
        );
    }
}
