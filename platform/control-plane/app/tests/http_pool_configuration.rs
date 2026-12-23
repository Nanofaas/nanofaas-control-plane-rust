//! Slice 4: canonical outbound HTTP pool configuration.
//!
//! These checks use the real binary for dump/precedence behavior, the published
//! 82-case Java Binder oracle for normalization, and real loopback sockets for
//! the configured pool timers. No remote application or SDK is involved.

mod common;

use common::process::{isolated_command, spawn_isolated};

#[path = "support/http_pool_fixture.rs"]
mod http_pool_fixture;

use common::process::{BINARY, ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::request;
use http_pool_fixture::{Fixture, Mode};
use serde_json::{Value, json};
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::time::sleep;

fn dump(args: &[&str], environment: &[(&str, &str)]) -> Output {
    let mut child = spawn_isolated(
        isolated_command(BINARY)
            .envs(environment.iter().copied())
            .args(args)
            .arg("--dump-config")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    )
    .expect("spawn configuration dump");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if child.try_wait().expect("poll configuration dump").is_some() {
            return child
                .wait_with_output()
                .expect("collect configuration dump");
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
    serde_json::from_slice(&output.stdout).expect("dump JSON")
}

fn env_name(key: &str) -> &'static str {
    match key {
        "connect-timeout-ms" => "NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS",
        "max-connections" => "NANOFAAS_HTTPCLIENT_MAXCONNECTIONS",
        "pending-acquire-max-count" => "NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT",
        "pending-acquire-timeout-ms" => "NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS",
        "max-life-time-ms" => "NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS",
        "eviction-interval-ms" => "NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS",
        "inactive-pool-dispose-interval-ms" => "NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS",
        "pool-inactivity-ms" => "NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS",
        other => panic!("unexpected oracle property {other}"),
    }
}

fn parse_properties(expected: &str) -> std::collections::HashMap<String, i64> {
    let body = expected
        .strip_prefix("HttpClientProperties[")
        .and_then(|body| body.strip_suffix(']'))
        .expect("oracle properties object");
    body.split(", ")
        .map(|entry| {
            let (name, value) = entry.split_once('=').expect("oracle property pair");
            (
                name.to_string(),
                value.parse::<i64>().expect("oracle integer value"),
            )
        })
        .collect()
}

#[test]
fn canonical_pool_defaults_are_dumped() {
    let config = value(dump(&[], &[]));
    for (field, expected) in [
        ("http_pool_connect_timeout_ms", 5_000),
        ("http_pool_max_connections", 500),
        ("http_pool_pending_acquire_max_count", 1_000),
        ("http_pool_pending_acquire_timeout_ms", 45_000),
        ("http_pool_idle_timeout_ms", 30_000),
        ("http_pool_max_life_time_ms", 0),
        ("http_pool_eviction_interval_ms", 5_000),
        ("http_pool_inactive_scan_interval_ms", 5_000),
        ("http_pool_inactivity_ms", 30_000),
    ] {
        assert_eq!(config[field], expected, "{field}");
    }
}

#[test]
fn canonical_pool_cli_overrides_environment_and_last_occurrence_wins() {
    let config = value(dump(
        &[
            "--nanofaas.http-client.connect-timeout-ms=11",
            "--nanofaas.http-client.connect-timeout-ms",
            "12",
            "--nanofaas.http-client.max-connections=13",
            "--nanofaas.http-client.pending-acquire-max-count=14",
            "--nanofaas.http-client.pending-acquire-timeout-ms=15",
            "--nanofaas.http-client.max-life-time-ms=16",
            "--nanofaas.http-client.eviction-interval-ms=17",
            "--nanofaas.http-client.inactive-pool-dispose-interval-ms=18",
            "--nanofaas.http-client.pool-inactivity-ms=19",
        ],
        &[
            ("NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS", "invalid"),
            ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "invalid"),
            ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", "invalid"),
            ("NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS", "invalid"),
            ("NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS", "invalid"),
            ("NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS", "invalid"),
            (
                "NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS",
                "invalid",
            ),
            ("NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS", "invalid"),
        ],
    ));
    for (field, expected) in [
        ("http_pool_connect_timeout_ms", 12),
        ("http_pool_max_connections", 13),
        ("http_pool_pending_acquire_max_count", 14),
        ("http_pool_pending_acquire_timeout_ms", 15),
        ("http_pool_max_life_time_ms", 16),
        ("http_pool_eviction_interval_ms", 17),
        ("http_pool_inactive_scan_interval_ms", 18),
        ("http_pool_inactivity_ms", 19),
    ] {
        assert_eq!(config[field], expected, "{field}");
    }

    let environment = value(dump(
        &[],
        &[
            ("NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS", "0x10"),
            ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "7"),
            ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", "9"),
            ("NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS", "32"),
            ("NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS", "-1"),
            ("NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS", "123"),
            ("NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS", "456"),
            ("NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS", "789"),
        ],
    ));
    assert_eq!(environment["http_pool_connect_timeout_ms"], 16);
    assert_eq!(environment["http_pool_max_connections"], 7);
    assert_eq!(environment["http_pool_pending_acquire_max_count"], 9);
    assert_eq!(environment["http_pool_pending_acquire_timeout_ms"], 32);
    assert_eq!(environment["http_pool_max_life_time_ms"], 0);
    assert_eq!(environment["http_pool_eviction_interval_ms"], 123);
    assert_eq!(environment["http_pool_inactive_scan_interval_ms"], 456);
    assert_eq!(environment["http_pool_inactivity_ms"], 789);
}

#[test]
fn nullable_empty_uses_fallback_but_whitespace_is_malformed() {
    let empty = value(dump(
        &[],
        &[
            ("NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS", ""),
            ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", ""),
            ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", ""),
            ("NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS", ""),
            ("NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS", ""),
            ("NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS", ""),
            ("NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS", ""),
            ("NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS", ""),
        ],
    ));
    for (field, expected) in [
        ("http_pool_connect_timeout_ms", 5_000),
        ("http_pool_max_connections", 500),
        ("http_pool_pending_acquire_max_count", 1_000),
        ("http_pool_pending_acquire_timeout_ms", 45_000),
        ("http_pool_max_life_time_ms", 0),
        ("http_pool_eviction_interval_ms", 5_000),
        ("http_pool_inactive_scan_interval_ms", 5_000),
        ("http_pool_inactivity_ms", 30_000),
    ] {
        assert_eq!(empty[field], expected, "{field}");
    }

    for key in [
        "NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS",
        "NANOFAAS_HTTPCLIENT_MAXCONNECTIONS",
        "NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT",
        "NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS",
        "NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS",
        "NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS",
        "NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS",
        "NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS",
    ] {
        let output = dump(&[], &[(key, " ")]);
        assert_eq!(output.status.code(), Some(1), "{key}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(key), "{key}: {stderr}");
        assert!(
            stderr.contains("requires a Java integer"),
            "{key}: {stderr}"
        );
    }
}

#[test]
fn derived_pending_capacity_overflow_fails_and_explicit_pending_bypasses() {
    for max in ["1073741824", "2147483647"] {
        let output = dump(&[], &[("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", max)]);
        assert_eq!(output.status.code(), Some(1), "max={max}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("nanofaas.http-client.pending-acquire-max-count"),
            "max={max}: {stderr}"
        );
        assert!(stderr.contains("overflow"), "max={max}: {stderr}");
    }

    let explicit = value(dump(
        &[],
        &[
            ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "2147483647"),
            ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", "1"),
        ],
    ));
    assert_eq!(explicit["http_pool_max_connections"], 2_147_483_647);
    assert_eq!(explicit["http_pool_pending_acquire_max_count"], 1);

    let boundary = value(dump(
        &[],
        &[("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", "1073741823")],
    ));
    assert_eq!(
        boundary["http_pool_pending_acquire_max_count"],
        2_147_483_646
    );
}

#[test]
fn published_java_binder_oracle_rows_match_startup_normalization() {
    let tsv = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../tools/java-oracles/http-pool-properties-results.tsv"
    ))
    .expect("published Java Binder oracle");
    let mut rows = 0;
    for line in tsv.lines() {
        if line.is_empty() {
            continue;
        }
        rows += 1;
        let (input, expected) = line.split_once('\t').expect("oracle TSV row");
        let environment: Vec<(&str, &str)> = if let Some(fallback) = input.strip_prefix("fallback ")
        {
            let (max, pending) = fallback.split_once(',').expect("fallback oracle row");
            let max = max.strip_prefix("max=").expect("fallback max");
            let pending = pending.strip_prefix("pending=").expect("fallback pending");
            vec![
                ("NANOFAAS_HTTPCLIENT_MAXCONNECTIONS", max),
                ("NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT", pending),
            ]
        } else {
            let (key, value) = input.split_once('=').expect("oracle property row");
            vec![(env_name(key), value)]
        };

        if expected == "ERROR BindException" {
            let output = dump(&[], &environment);
            assert_eq!(output.status.code(), Some(1), "{input}");
            continue;
        }

        let properties = parse_properties(expected);
        let pending = properties["pendingAcquireMaxCount"];
        if pending < 0 {
            // The Java record observes the signed-int overflow; the Reactor
            // builder rejects the negative queue size. Rust fails startup.
            let output = dump(&[], &environment);
            assert_eq!(output.status.code(), Some(1), "{input}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("nanofaas.http-client.pending-acquire-max-count"),
                "{input}: {stderr}"
            );
            assert!(stderr.contains("overflow"), "{input}: {stderr}");
            continue;
        }

        let config = value(dump(&[], &environment));
        let expected_fields = [
            (
                "http_pool_connect_timeout_ms",
                properties["connectTimeoutMs"],
            ),
            ("http_pool_max_connections", properties["maxConnections"]),
            (
                "http_pool_pending_acquire_max_count",
                properties["pendingAcquireMaxCount"],
            ),
            (
                "http_pool_pending_acquire_timeout_ms",
                properties["pendingAcquireTimeoutMs"],
            ),
            ("http_pool_idle_timeout_ms", properties["maxIdleTimeMs"]),
            ("http_pool_max_life_time_ms", properties["maxLifeTimeMs"]),
            (
                "http_pool_eviction_interval_ms",
                properties["evictionIntervalMs"],
            ),
            (
                "http_pool_inactive_scan_interval_ms",
                properties["inactivePoolDisposeIntervalMs"],
            ),
            ("http_pool_inactivity_ms", properties["poolInactivityMs"]),
            (
                "max_response_body_bytes",
                properties["maxInMemorySizeMb"] * 1024 * 1024,
            ),
        ];
        for (field, expected_value) in expected_fields {
            assert_eq!(config[field], expected_value, "{input}: {field}");
        }
    }
    assert_eq!(rows, 82, "the published oracle has 82 executed rows");
}

async fn metric(management: std::net::SocketAddr, name: &str) -> u64 {
    let response = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
    assert_eq!(response.status, 200, "{}", response.text());
    let text = response.text();
    text.lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            if fields.next() == Some(name) {
                fields.next().and_then(|value| value.parse().ok())
            } else {
                None
            }
        })
        .unwrap_or_else(|| panic!("missing metric {name} in:\n{text}"))
}

async fn wait_metric(
    management: std::net::SocketAddr,
    name: &str,
    predicate: impl Fn(u64) -> bool,
    label: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let value = metric(management, name).await;
        if predicate(value) {
            return;
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for {label}; {name}={value}");
        }
        sleep(Duration::from_millis(10)).await;
    }
}

fn external_registration(name: &str, endpoint: &str, timeout_ms: i32) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "name": name,
        "image": "unused",
        "executionMode": "EXTERNAL",
        "endpointUrl": endpoint,
        "timeoutMs": timeout_ms,
        "concurrency": 2,
        "queueSize": 4,
        "maxRetries": 0
    }))
    .expect("registration JSON")
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

async fn register(api: std::net::SocketAddr, name: &str, endpoint: &str, timeout_ms: i32) {
    let response = request(
        api,
        "POST",
        "/v1/functions",
        &json_headers(),
        &external_registration(name, endpoint, timeout_ms),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
}

async fn invoke(api: std::net::SocketAddr, name: &str) -> common::HttpResponse {
    let mut headers = json_headers();
    headers.push(("X-Timeout-Ms".into(), "15000".into()));
    request(
        api,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        br#"{"input":1}"#,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_eviction_and_inactive_timers_dispose_real_idle_connections() {
    let fixture = Fixture::start(Mode::Normal).await;
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    for flag in [
        "--nanofaas.http-client.max-connections=1",
        "--nanofaas.http-client.pending-acquire-max-count=1",
        "--nanofaas.http-client.pending-acquire-timeout-ms=5000",
        "--nanofaas.http-client.max-idle-time-ms=100",
        "--nanofaas.http-client.max-life-time-ms=0",
        "--nanofaas.http-client.eviction-interval-ms=100",
        "--nanofaas.http-client.inactive-pool-dispose-interval-ms=100",
        "--nanofaas.http-client.pool-inactivity-ms=100",
    ] {
        args.push(flag.to_string());
    }
    // Fail on the canonical flags before waiting for a server that cannot start.
    let config = value(dump(
        &args.iter().map(String::as_str).collect::<Vec<_>>(),
        &[],
    ));
    assert_eq!(config["http_pool_eviction_interval_ms"], 100);

    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    register(api, "pool_cfg_evict", &fixture.url("/evict"), 3_000).await;
    assert_eq!(invoke(api, "pool_cfg_evict").await.status, 200);

    wait_metric(
        management,
        "nanofaas_http_pool_idle_connections",
        |value| value == 1,
        "the first request to leave one idle connection",
    )
    .await;
    wait_metric(
        management,
        "nanofaas_http_pool_idle_connections",
        |value| value == 0,
        "configured idle expiry and eviction to drop the idle connection",
    )
    .await;
    wait_metric(
        management,
        "nanofaas_http_pool_destinations",
        |value| value == 0,
        "configured inactive scan and inactivity to dispose the destination",
    )
    .await;

    let eof_deadline = Instant::now() + Duration::from_secs(2);
    while fixture.eofs() == 0 {
        assert!(
            Instant::now() < eof_deadline,
            "expired idle socket must close before server shutdown"
        );
        sleep(Duration::from_millis(5)).await;
    }

    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_max_life_time_forces_a_real_reconnection() {
    let fixture = Fixture::start(Mode::Normal).await;
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    for flag in [
        "--nanofaas.http-client.max-connections=1",
        "--nanofaas.http-client.pending-acquire-max-count=1",
        "--nanofaas.http-client.pending-acquire-timeout-ms=5000",
        "--nanofaas.http-client.max-idle-time-ms=30000",
        "--nanofaas.http-client.max-life-time-ms=100",
        "--nanofaas.http-client.eviction-interval-ms=5000",
        "--nanofaas.http-client.inactive-pool-dispose-interval-ms=5000",
        "--nanofaas.http-client.pool-inactivity-ms=30000",
    ] {
        args.push(flag.to_string());
    }
    let config = value(dump(
        &args.iter().map(String::as_str).collect::<Vec<_>>(),
        &[],
    ));
    assert_eq!(config["http_pool_max_life_time_ms"], 100);

    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    register(api, "pool_cfg_life", &fixture.url("/life"), 3_000).await;
    assert_eq!(invoke(api, "pool_cfg_life").await.status, 200);
    assert_eq!(fixture.accepts(), 1);
    sleep(Duration::from_millis(150)).await;
    assert_eq!(invoke(api, "pool_cfg_life").await.status, 200);
    assert_eq!(
        fixture.accepts(),
        2,
        "an expired maximum lifetime must not be reused"
    );

    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_pending_acquire_timeout_is_used_by_a_real_dispatch() {
    let (release_tx, release_rx) = watch::channel(false);
    let fixture = Fixture::start(Mode::Hold(release_rx)).await;
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    for flag in [
        "--nanofaas.http-client.max-connections=1",
        "--nanofaas.http-client.pending-acquire-max-count=1",
        "--nanofaas.http-client.pending-acquire-timeout-ms=100",
        "--nanofaas.http-client.max-idle-time-ms=30000",
        "--nanofaas.http-client.max-life-time-ms=0",
        "--nanofaas.http-client.eviction-interval-ms=5000",
        "--nanofaas.http-client.inactive-pool-dispose-interval-ms=5000",
        "--nanofaas.http-client.pool-inactivity-ms=30000",
    ] {
        args.push(flag.to_string());
    }
    let config = value(dump(
        &args.iter().map(String::as_str).collect::<Vec<_>>(),
        &[],
    ));
    assert_eq!(config["http_pool_pending_acquire_timeout_ms"], 100);

    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    register(api, "pool_cfg_hold", &fixture.url("/hold"), 3_000).await;

    let first = tokio::spawn(async move { invoke(api, "pool_cfg_hold").await });
    let deadline = Instant::now() + Duration::from_secs(2);
    while fixture.paths().is_empty() {
        assert!(Instant::now() < deadline, "the held dispatch must connect");
        sleep(Duration::from_millis(5)).await;
    }

    let pending_started = Instant::now();
    let pending = invoke(api, "pool_cfg_hold").await;
    assert!(
        pending_started.elapsed() < Duration::from_millis(750),
        "configured 100 ms pool timeout must win well before the 3000 ms function deadline"
    );
    assert_eq!(pending.status, 504, "{}", pending.text());
    assert_eq!(pending.json()["error"]["code"], "EXTERNAL_TIMEOUT");
    assert_eq!(
        pending.json()["error"]["message"],
        "External request timed out after 3000ms"
    );

    release_tx.send(true).expect("release held upstream");
    let first = first.await.expect("first invocation task");
    assert_eq!(first.status, 200, "{}", first.text());

    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
    fixture.shutdown().await;
}
