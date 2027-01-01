//! Minimal real metrics and effective configuration needed by local footprint runs.
#[path = "../../../app/tests/common/mod.rs"]
mod common;

use common::process::isolated_command;
use common::{TestServer, request};
use nanofaas_control_plane::config::{Config, MetricsExport, MetricsProfile};
use serde_json::Value;
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

fn configuration_command(args: &[&str]) -> Output {
    let mut child = isolated_command(env!("CARGO_BIN_EXE_nanofaas-control-plane"))
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("configuration command started a server instead of exiting");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn dump_config_reports_effective_values_without_binding_ports() {
    let api = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let management = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let api_address = api.local_addr().unwrap().to_string();
    let management_address = management.local_addr().unwrap().to_string();
    let result = configuration_command(&[
        "--experimental-in-memory",
        "--listen",
        &api_address,
        "--management-listen",
        &management_address,
        "--metrics-profile",
        "soak",
        "--dump-config",
    ]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["api_listen"], api_address);
    assert_eq!(value["management_listen"], management_address);
    assert_eq!(value["metrics_profile"], "soak");
    assert_eq!(value["experimental_in_memory"], true);
    assert_eq!(value["input_bytes_global"], 134_217_728);
    assert_eq!(value["ttl"], serde_json::json!({"secs": 300, "nanos": 0}));
    assert_eq!(
        value["sync_outcome_ttl"],
        serde_json::json!({"secs": 30, "nanos": 0})
    );
    assert_eq!(value["max_keys"], 100_000);
    assert_eq!(value["max_response_body_bytes"], 16 * 1024 * 1024);
}

#[test]
fn dump_config_reports_idempotency_limits() {
    let result = configuration_command(&[
        "--experimental-in-memory",
        "--nanofaas.execution-store.ttl",
        "1234",
        "--nanofaas.execution-store.max-keys",
        "7",
        "--dump-config",
    ]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(
        value["ttl"],
        serde_json::json!({"secs": 1, "nanos": 234_000_000})
    );
    assert_eq!(value["max_keys"], 7);
}

#[test]
fn dump_config_keeps_startup_validation() {
    // Persistent mode is the default now: a dump must succeed without the
    // volatile flag and report the effective Java catalog path mapping.
    let result = configuration_command(&["--dump-config"]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["experimental_in_memory"], false);
    assert_eq!(value["catalog_path"], "build/nanofaas/functions.json");
    assert_eq!(value["catalog_max_bytes"], 8 * 1024 * 1024);

    for args in [
        vec![
            "--experimental-in-memory",
            "--catalog-path",
            "/tmp/nanofaas-ambiguous.json",
            "--dump-config",
        ],
        vec![
            "--experimental-in-memory",
            "--metrics-profile=unknown",
            "--dump-config",
        ],
        vec!["--catalog-max-bytes", "0", "--dump-config"],
        vec!["--catalog-path", "", "--dump-config"],
    ] {
        let result = configuration_command(&args);
        assert!(!result.status.success(), "{args:?}");
        assert!(result.stdout.is_empty());
    }
}

#[tokio::test]
async fn basic_metrics_are_management_only_and_omit_soak_metrics() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    let response = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(response.status, 200);
    assert!(
        response
            .header("content-type")
            .unwrap()
            .starts_with("text/plain")
    );
    assert!(
        response
            .text()
            .lines()
            .any(|line| line == "execution_store_size 0")
    );
    assert!(
        response
            .text()
            .lines()
            .any(|line| line == "execution_in_flight_records 0")
    );
    assert!(
        !response
            .text()
            .contains("invocation_execution_reservations")
    );
    // Wake-up gauges are basic metrics only when a managed provider is active.
    for metric in [
        "deployment_wakeups_in_flight",
        "deployment_wakeup_protected_functions",
        "deployment_wakeup_tracked_generations",
    ] {
        if cfg!(any(
            feature = "container-deployment-provider",
            feature = "k8s-deployment-provider"
        )) {
            assert!(
                response
                    .text()
                    .lines()
                    .any(|line| line == format!("{metric} 0")),
                "{metric}"
            );
        } else {
            assert!(!response.text().contains(metric), "{metric}");
        }
    }
    assert_eq!(
        request(server.api_addr, "GET", "/actuator/prometheus", &[], &[])
            .await
            .status,
        404
    );
    server.shutdown().await;
}

#[tokio::test]
async fn soak_metrics_track_live_owners_and_release_after_completion() {
    for profile in [
        MetricsProfile::Basic,
        MetricsProfile::Advanced,
        MetricsProfile::Soak,
    ] {
        assert_owner_metrics_for_profile(profile).await;
    }
}

async fn assert_owner_metrics_for_profile(profile: MetricsProfile) {
    use common::{FakeUpstream, FakeUpstreamConfig};
    use serde_json::json;
    use tokio::sync::watch;
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: b"1".to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: profile,
        ..Config::default()
    })
    .await;
    let registered = request(server.api_addr, "POST", "/v1/functions",
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&json!({"name":"metrics","image":"test","executionMode":"EXTERNAL","maxRetries":0,"endpointUrl":upstream.url()})).unwrap()).await;
    assert_eq!(registered.status, 201);
    let address = server.api_addr;
    let caller = tokio::spawn(async move {
        request(
            address,
            "POST",
            "/v1/functions/metrics:invoke",
            &[("Content-Type".into(), "application/json".into())],
            br#"{"input":1}"#,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while upstream.request_count() != 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("upstream must be holding the admitted execution");
    let during = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(metric(during.text(), "execution_store_size"), 0);
    assert_eq!(metric(during.text(), "execution_in_flight_records"), 1);
    let owner_gauges = [
        ("invocation_execution_reservations", 1),
        ("invocation_canonical_input_bytes", 65),
        ("execution_waiters_retained", 1),
    ];
    for (name, occupied) in owner_gauges {
        if profile != MetricsProfile::Basic {
            assert_eq!(metric(during.text(), name), occupied);
        } else {
            assert!(!during.text().contains(name), "{profile:?} exposes {name}");
        }
    }
    release.send(true).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), caller)
            .await
            .unwrap()
            .unwrap()
            .status,
        200
    );
    let after = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(metric(after.text(), "execution_store_size"), 1);
    assert_eq!(metric(after.text(), "execution_in_flight_records"), 0);
    if profile != MetricsProfile::Basic {
        for (name, _) in owner_gauges {
            assert_eq!(metric(after.text(), name), 0, "{name} remains owned");
        }
    }
    server.shutdown().await;
    upstream.shutdown().await;
}

fn metric(body: &str, name: &str) -> usize {
    body.lines()
        .find_map(|line| {
            let (key, value) = line.split_once(' ')?;
            (key == name).then(|| value.parse().unwrap())
        })
        .unwrap_or_else(|| panic!("missing metric {name}: {body}"))
}

#[tokio::test]
async fn scraping_metrics_does_not_perform_retention_maintenance() {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use common::{FakeUpstream, FakeUpstreamConfig};
    use nanofaas_control_plane::{AppState, management_router, router};
    use serde_json::json;
    use tower::ServiceExt;

    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: b"1".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    // Deliberately omit the maintenance task. A scrape must expose this failure,
    // not silently repair it and make a load/drain measurement look healthy.
    let state = AppState::new(Config {
        experimental_in_memory: true,
        sync_outcome_ttl: Duration::from_millis(10),
        ..Config::default()
    })
    .await
    .unwrap();
    let api = router(state.clone());
    let registration = api.clone().oneshot(Request::builder()
        .method("POST").uri("/v1/functions").header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&json!({"name":"scrape","image":"test","executionMode":"EXTERNAL","maxRetries":0,"endpointUrl":upstream.url()})).unwrap())).unwrap()).await.unwrap();
    assert_eq!(registration.status(), 201);
    let response = api
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/functions/scrape:invoke")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let metrics = management_router(state.clone())
        .oneshot(
            Request::builder()
                .uri("/actuator/prometheus")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = to_bytes(metrics.into_body(), 64 * 1024).await.unwrap();
    let observed = metric(std::str::from_utf8(&body).unwrap(), "execution_store_size");
    state.begin_shutdown();
    upstream.shutdown().await;
    assert_eq!(
        observed, 1,
        "scraping must not evict an expired but still retained outcome"
    );
}

/// Families and label names follow a Java 0.24.0 scrape of the same requests.
#[tokio::test]
async fn http_server_metrics_match_the_java_series() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
        ..Config::default()
    })
    .await;
    for (method, path, status) in [
        ("GET", "/v1/functions", 200),
        ("GET", "/v1/functions/none", 404),
        ("POST", "/v1/functions/none:invoke", 404),
        ("PUT", "/v1/functions", 405),
        ("GET", "/nope", 404),
        ("GET", "/openapi.yaml", 200),
    ] {
        let body: &[u8] = if method == "POST" {
            br#"{"input":1}"#
        } else {
            b""
        };
        let headers = [("Content-Type".to_owned(), "application/json".to_owned())];
        let response = request(server.api_addr, method, path, &headers, body).await;
        assert_eq!(response.status, status, "{method} {path}");
    }
    let probe = "/actuator/health/readiness";
    request(server.management_addr, "GET", probe, &[], &[]).await;
    let scrape = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    let text = scrape.text();
    for (method, outcome, status, uri) in [
        ("GET", "SUCCESS", 200, "/v1/functions"),
        ("GET", "CLIENT_ERROR", 404, "/v1/functions/{name}"),
        ("POST", "CLIENT_ERROR", 404, "/v1/functions/{name}:invoke"),
        ("PUT", "CLIENT_ERROR", 405, "UNKNOWN"),
        ("GET", "CLIENT_ERROR", 404, "/**"),
        ("GET", "SUCCESS", 200, "/**"),
        ("GET", "SUCCESS", 200, "/actuator/health/{*path}"),
    ] {
        let series = format!(
            "http_server_requests_seconds_count{{error=\"none\",exception=\"none\",method=\"{method}\",outcome=\"{outcome}\",status=\"{status}\",uri=\"{uri}\"}}"
        );
        assert_eq!(metric(text, &series), 1, "{series}");
    }
    // Only the API listener feeds the connection-level families, as in Java.
    let address = format!("local_address=\"{}\",uri=\"http\"", server.api_addr);
    metric(
        text,
        &format!("reactor_netty_http_server_connections{{{address}}}"),
    );
    assert_eq!(
        metric(
            text,
            &format!("reactor_netty_http_server_connections_active{{{address}}}")
        ),
        0
    );
    let received = "reactor_netty_http_server_data_received_bytes";
    assert_eq!(
        metric(text, &format!("{received}_count{{uri=\"nanofaas\"}}")),
        6
    );
    assert_eq!(
        metric(text, &format!("{received}_sum{{uri=\"nanofaas\"}}")),
        11
    );
    let responses = "reactor_netty_http_server_response_time_seconds_count";
    assert_eq!(
        metric(
            text,
            &format!("{responses}{{method=\"GET\",status=\"404\",uri=\"nanofaas\"}}")
        ),
        2
    );
    server.shutdown().await;
}

#[tokio::test]
async fn process_metrics_report_this_process() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Soak,
        ..Config::default()
    })
    .await;
    let read = || {
        request(
            server.management_addr,
            "GET",
            "/actuator/prometheus",
            &[],
            &[],
        )
    };
    let first = read().await;
    let value = |text: &str, name: &str| -> f64 {
        let sample = text
            .lines()
            .filter(|line| !line.starts_with('#'))
            .find_map(|line| {
                let (series, value) = line.rsplit_once(' ')?;
                (series.split('{').next() == Some(name)).then_some(value)
            });
        sample
            .unwrap_or_else(|| panic!("missing {name}"))
            .parse()
            .unwrap()
    };
    let cpu = "process_cpu_time_ns_total";
    let used = |second: &str| value(second, cpu) - value(first.text(), cpu);
    // On a busy machine 200 ms of CPU take longer than 200 ms.
    let started = Instant::now();
    let second = loop {
        let spin = Instant::now();
        while spin.elapsed() < Duration::from_millis(100) {
            std::hint::black_box(0);
        }
        let second = read().await;
        if used(second.text()) >= 200_000_000.0 || started.elapsed() > Duration::from_secs(10) {
            break second;
        }
    };
    let (first, second) = (first.text(), second.text());
    assert!(value(second, "process_uptime_seconds") > value(first, "process_uptime_seconds"));
    assert!(used(second) >= 200_000_000.0);
    let usage = value(second, "process_cpu_usage");
    assert!(
        usage > 0.0 && usage <= 1.0,
        "a fraction of the available CPUs: {usage}"
    );
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let started = value(second, "process_start_time_seconds");
    assert!((now - started - value(second, "process_uptime_seconds")).abs() < 1.0);
    for name in [
        "process_files_open_files",
        "process_files_max_files",
        "system_cpu_count",
        "disk_total_bytes",
        "disk_free_bytes",
        "application_started_time_seconds",
        "application_ready_time_seconds",
    ] {
        assert!(value(second, name) > 0.0, "{name}");
    }
    assert!(value(second, "system_load_average_1m") >= 0.0);
    assert_eq!(
        metric(second, "nanofaas_gc_metrics_source{source=\"unavailable\"}"),
        1
    );
    assert_eq!(metric(second, "execution_expiry_queue_depth"), 0);
    assert_eq!(metric(second, "function_capacity_retired_generations"), 0);
    value(second, "logback_events_total");
    // A Rust process has no JVM or Netty allocator. Their families stay absent.
    for prefix in [
        "jvm_",
        "executor_",
        "reactor_netty_bytebuf",
        "reactor_netty_eventloop",
    ] {
        assert!(!second.contains(prefix), "fabricated {prefix}");
    }
    server.shutdown().await;
}

#[tokio::test]
async fn a_metric_to_keep_is_measured_although_prometheus_does_not_see_it() {
    let timer = "function_completion_latency_ms_seconds_count"; // advanced
    let requests = "http_server_requests_seconds_count";
    let mut config = Config {
        experimental_in_memory: true,
        metrics_keep: [timer, requests].map(str::to_owned).into(),
        ..common::direct_default()
    };
    config.metrics_export.prometheus_enabled = false;
    let server = TestServer::start(config).await;
    let headers = [("Content-Type".to_owned(), "application/json".to_owned())];
    let call = async |method: &str, path: &str, body: &str| {
        request(server.api_addr, method, path, &headers, body.as_bytes()).await
    };
    let function = r#"{"name":"f","image":"i","executionMode":"EXTERNAL","maxRetries":0,
                       "endpointUrl":"http://127.0.0.1:9"}"#;
    assert_eq!(call("POST", "/v1/functions", function).await.status, 201);
    // The first reading comes within five seconds and the second one five seconds later.
    let deadline = Instant::now() + Duration::from_secs(20);
    for question in [
        format!("name={timer}&function=f&path=sync&outcome=error"),
        format!("name={requests}&uri=/v1/functions/{{name}}:invoke&method=POST"),
    ] {
        loop {
            call("POST", "/v1/functions/f:invoke", r#"{"input":1}"#).await;
            let answer = call("GET", &format!("/v1/metrics?step=5s&{question}"), "").await;
            let answer = answer.json();
            let rows = answer["rows"].as_array().into_iter().flatten();
            if rows
                .clone()
                .any(|row| row["values"][0].as_f64() > Some(0.0))
            {
                break;
            }
            assert!(Instant::now() < deadline, "{question}: {answer}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    server.shutdown().await;
}

#[tokio::test]
async fn metrics_can_be_switched_off_whole_or_by_group() {
    async fn scrape(edit: impl FnOnce(&mut MetricsExport)) -> (u16, u16, String) {
        let mut config = Config {
            experimental_in_memory: true,
            ..common::direct_default()
        };
        edit(&mut config.metrics_export);
        let server = TestServer::start(config).await;
        let api = request(server.api_addr, "GET", "/v1/functions", &[], &[]).await;
        assert_eq!(api.status, 200);
        let management = server.management_addr;
        let health = request(management, "GET", "/actuator/health", &[], &[]).await;
        let metrics = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
        let text = metrics.text().to_string();
        server.shutdown().await;
        (health.status, metrics.status, text)
    }
    let off = scrape(|export| export.prometheus_enabled = false).await;
    assert_eq!((off.0, off.1), (200, 404));
    let only_metrics = scrape(|export| export.exposure_include = vec!["prometheus".into()]).await;
    assert_eq!((only_metrics.0, only_metrics.1), (404, 200));
    let none = scrape(|export| {
        export.enable.insert("all".into(), false);
    })
    .await;
    assert_eq!((none.1, none.2.as_str()), (200, ""));
    let (_, _, partial) = scrape(|export| {
        export.enable.insert("http".into(), false);
    })
    .await;
    assert!(!partial.contains("http_server_requests_seconds"));
    assert!(partial.contains("reactor_netty_http_server_connections{"));
    assert!(partial.contains("process_uptime_seconds "));
}
