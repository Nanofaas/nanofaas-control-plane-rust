// Codex review update: see .local/m2-task5b3a-review-required.md.
// The original brief incorrectly exempted registration from canonical ingress.
// The pinned Java global codec customizer proves otherwise; expectations below
// were corrected from that source, not from the Rust implementation.
//! Independent startup-input and real-process checks for M2 Task 5b3a.
mod common;

use common::process::{isolated_command, spawn_isolated};

use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::request;
use serde_json::{Value, json};
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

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

fn value(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn canonical_environment_configures_existing_limits_and_derived_outcome_bytes() {
    let config = value(dump(
        &[],
        &[
            ("SERVER_PORT", "18090"),
            ("MANAGEMENT_SERVER_PORT", "18091"),
            ("NANOFAAS_METRICS_PROFILE", " SoAk "),
            ("NANOFAAS_EXECUTIONSTORE_MAXKEYS", "0x7"),
            ("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "3"),
            ("NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSGLOBAL", "17"),
            ("NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSPERFUNCTION", "7"),
            (
                "NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESGLOBAL",
                "4 096",
            ),
            (
                "NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESPERFUNCTION",
                "2048",
            ),
            (
                "NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXBYTESPEREXECUTION",
                "1024",
            ),
            ("NANOFAAS_INVOCATIONCAPACITY_WAITERSGLOBAL", "9"),
            ("NANOFAAS_INVOCATIONCAPACITY_WAITERSPERFUNCTION", "3"),
            ("NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB", "2"),
        ],
    ));
    for (field, expected) in [
        ("api_listen", json!("127.0.0.1:18090")),
        ("management_listen", json!("127.0.0.1:18091")),
        ("metrics_profile", json!("soak")),
        ("max_keys", json!(7)),
        ("outcome_bytes", json!(348)),
        ("executions_global", json!(17)),
        ("executions_per_function", json!(7)),
        ("input_bytes_global", json!(4096)),
        ("input_bytes_per_function", json!(2048)),
        ("retained_input_max_bytes", json!(1024)),
        ("waiters_global", json!(9)),
        ("waiters_per_function", json!(3)),
        ("max_response_body_bytes", json!(2 * 1024 * 1024)),
    ] {
        assert_eq!(config[field], expected, "{field}");
    }
}

#[test]
fn cli_overrides_invalid_lower_priority_environment_without_catalog_io() {
    let root = std::env::temp_dir().join(format!("nanofaas-config-no-io-{}", std::process::id()));
    assert!(!root.exists());
    let catalog = root.join("functions.json");
    let config = value(dump(
        &[
            "--listen",
            "127.0.0.1:0",
            "--nanofaas.execution-store.max-keys=9",
            "--nanofaas.execution-store.max-keys",
            "7",
            "--catalog-path",
            catalog.to_str().unwrap(),
        ],
        &[
            ("SERVER_PORT", "invalid"),
            ("NANOFAAS_EXECUTIONSTORE_MAXKEYS", "invalid"),
            ("NANOFAAS_REGISTRY_PATH", ""),
        ],
    ));
    assert_eq!(config["api_listen"], "127.0.0.1:0");
    assert_eq!(config["max_keys"], 7);
    assert_eq!(config["catalog_path"], catalog.to_str().unwrap());
    assert!(
        !root.exists(),
        "dump must not create or inspect the catalog"
    );
    for (args, expected) in [
        (
            vec!["--listen", "127.0.0.2:1", "--server.port=0"],
            "127.0.0.2:0",
        ),
        (
            vec!["--server.port=0", "--listen", "127.0.0.2:1"],
            "127.0.0.2:1",
        ),
    ] {
        let config = value(dump(&args, &[("SERVER_PORT", "invalid")]));
        assert_eq!(config["api_listen"], expected);
    }
}

#[test]
fn canonical_count_normalization_and_explicit_byte_budget_follow_java() {
    let defaults = value(dump(
        &[],
        &[
            ("NANOFAAS_EXECUTIONSTORE_MAXKEYS", "0"),
            ("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "-2"),
            ("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMEBYTES", "-1"),
            ("NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB", "0"),
        ],
    ));
    assert_eq!(defaults["max_keys"], 100_000);
    assert_eq!(defaults["outcome_bytes"], 11_600_000);
    assert_eq!(defaults["max_response_body_bytes"], 16 * 1024 * 1024);
    let explicit = value(dump(
        &["--nanofaas.execution-store.max-outcome-bytes=1000"],
        &[("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "9223372036854775807")],
    ));
    assert_eq!(explicit["outcome_bytes"], 1000);
    let overflow = dump(
        &[],
        &[("NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES", "9223372036854775807")],
    );
    assert!(!overflow.status.success());
    assert!(overflow.stdout.is_empty());
}

#[tokio::test]
async fn configured_ingress_limit_affects_real_invocations() {
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(
        &volatile_args(api, management),
        &[("NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES", "96")],
    );
    wait_until_ready(management).await;
    let headers = vec![("Content-Type".into(), "application/json".into())];
    let registration = serde_json::to_vec(&json!({
        "name": "config-review", "image": "unused", "executionMode": "ECHO",
        "maxRetries": 0
    }))
    .unwrap();
    assert!(registration.len() <= 96);
    assert_eq!(
        request(api, "POST", "/v1/functions", &headers, &registration)
            .await
            .status,
        201
    );
    let oversized = serde_json::to_vec(&json!({"input": "x".repeat(100)})).unwrap();
    let rejected = request(
        api,
        "POST",
        "/v1/functions/config-review:invoke",
        &headers,
        &oversized,
    )
    .await;
    assert_eq!(rejected.status, 413);
    assert!(rejected.body.is_empty());
    let accepted = request(
        api,
        "POST",
        "/v1/functions/config-review:invoke",
        &headers,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(accepted.status, 200, "{}", accepted.text());
    assert_eq!(accepted.json()["output"], 1);
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}

// InvocationCapacityConfiguration applies the canonical limit to the global
// JSON codecs too. The invocation filter is not the only enforcement point.
#[tokio::test]
async fn canonical_ingress_limit_also_bounds_registration_patch_and_callback() {
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(
        &volatile_args(api, management),
        &[("NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES", "96")],
    );
    wait_until_ready(management).await;
    let headers = vec![("Content-Type".into(), "application/json".into())];
    let registration =
        br#"{"name":"config-review","image":"unused","executionMode":"ECHO","maxRetries":0}"#;
    assert!(registration.len() <= 96);
    assert_eq!(
        request(api, "POST", "/v1/functions", &headers, registration)
            .await
            .status,
        201
    );
    for (method, path, body) in [
        (
            "POST",
            "/v1/functions",
            br#"{"name":"oversized","image":"unused","executionMode":"ECHO","maxRetries":0}"#
                .as_slice(),
        ),
        (
            "PATCH",
            "/v1/functions/config-review",
            br#"{"timeoutMs":1000}"#.as_slice(),
        ),
        (
            "POST",
            "/v1/internal/executions/unknown:complete",
            br#"{"output":1}"#.as_slice(),
        ),
    ] {
        // JSON whitespace counts toward the decoder's buffer limit.
        let mut oversized = body.to_vec();
        oversized.extend_from_slice(&[b' '; 100]);
        let rejected = request(api, method, path, &headers, &oversized).await;
        assert_eq!(rejected.status, 413, "{method} {path}: {}", rejected.text());
        assert_eq!(
            rejected.json(),
            json!({"error":"CONTENT_TOO_LARGE", "message":"Request error"}),
            "{method} {path}"
        );
    }
    assert_eq!(
        request(api, "GET", "/v1/functions/oversized", &[], &[])
            .await
            .status,
        404
    );
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}

#[test]
fn canonical_ingress_can_exceed_the_provisional_drain_default() {
    let config = value(dump(
        &[],
        &[("NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES", "33554432")],
    ));
    assert_eq!(config["ingress_body_bytes"], 33_554_432);
    assert!(config["ingress_drain_bytes"].as_u64().unwrap() >= 33_554_432);
}

#[test]
fn canonical_metrics_uses_java_string_trim_not_unicode_whitespace() {
    let config = value(dump(
        &[],
        &[("NANOFAAS_METRICS_PROFILE", "\u{0001}SoAk\u{001f}")],
    ));
    assert_eq!(config["metrics_profile"], "soak");
    for (input, expected) in [("ſoak", "soak"), ("basıc", "basic")] {
        let config = value(dump(&[], &[("NANOFAAS_METRICS_PROFILE", input)]));
        assert_eq!(config["metrics_profile"], expected);
    }
    for value in ["\u{00a0}soak", "soak\u{2003}"] {
        let output = dump(&[], &[("NANOFAAS_METRICS_PROFILE", value)]);
        assert!(
            !output.status.success(),
            "Java String.trim must not erase {value:?}"
        );
        assert!(output.stdout.is_empty());
    }
}

#[tokio::test]
async fn raising_canonical_ingress_also_raises_the_json_codec_limit() {
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(
        &volatile_args(api, management),
        &[("NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES", "2097152")],
    );
    wait_until_ready(management).await;
    let headers = vec![("Content-Type".into(), "application/json".into())];
    let mut registration =
        br#"{"name":"config-review","image":"unused","executionMode":"ECHO","maxRetries":0}"#
            .to_vec();
    registration.extend_from_slice(&vec![b' '; 1_048_576]);
    let registered = request(api, "POST", "/v1/functions", &headers, &registration).await;
    assert_eq!(registered.status, 201, "{}", registered.text());
    let mut callback = br#"{"output":1}"#.to_vec();
    callback.extend_from_slice(&vec![b' '; 1_048_576]);
    let completed = request(
        api,
        "POST",
        "/v1/internal/executions/unknown:complete",
        &headers,
        &callback,
    )
    .await;
    assert_eq!(completed.status, 204, "{}", completed.text());
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}

#[test]
fn empty_nullable_http_settings_use_defaults_but_primitive_limits_reject_empty() {
    let config = value(dump(
        &[],
        &[
            ("NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB", ""),
            ("NANOFAAS_HTTPCLIENT_MAXIDLETIMEMS", ""),
        ],
    ));
    assert_eq!(config["max_response_body_bytes"], 16 * 1024 * 1024);
    assert_eq!(config["http_pool_idle_timeout_ms"], 30_000);
    for key in [
        "NANOFAAS_EXECUTIONSTORE_MAXKEYS",
        "NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSGLOBAL",
    ] {
        assert!(!dump(&[], &[(key, "")]).status.success());
    }
    assert!(
        !dump(&[], &[("NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB", " ")])
            .status
            .success()
    );
}
