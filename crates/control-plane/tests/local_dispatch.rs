//! M2 Task 5a: LOCAL identity dispatch over the real HTTP surface.
//!
//! These tests exercise the actual Axum router and, where persistence matters,
//! the real child process. LOCAL must reuse the accepted admission, ownership,
//! idempotency and retention machinery; returning the input before those steps
//! would be a shortcut, not Java parity.

mod common;

#[cfg(unix)]
use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::sync::watch;

fn in_memory_config() -> Config {
    Config {
        experimental_in_memory: true,
        ..Config::default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

async fn post_function(server: &TestServer, body: &Value) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(body).expect("registration JSON"),
    )
    .await
}

async fn register_local(server: &TestServer, name: &str) -> HttpResponse {
    post_function(
        server,
        &json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "LOCAL",
            "maxRetries": 0
        }),
    )
    .await
}

async fn invoke(
    server: &TestServer,
    name: &str,
    idempotency_key: Option<&str>,
    body: &[u8],
) -> HttpResponse {
    let mut headers = json_headers();
    if let Some(key) = idempotency_key {
        headers.push(("Idempotency-Key".to_string(), key.to_string()));
    }
    request(
        server.api_addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        body,
    )
    .await
}

async fn get_status(server: &TestServer, execution_id: &str) -> HttpResponse {
    request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{execution_id}"),
        &[],
        &[],
    )
    .await
}

fn execution_id(response: &HttpResponse) -> String {
    response.json()["executionId"]
        .as_str()
        .expect("executionId must be a string")
        .to_string()
}

#[cfg(unix)]
#[tokio::test]
async fn local_dispatch_logs_use_the_current_invocation_context() {
    let service = "edge-test\u{2028}second";
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(
        &volatile_args(api, management),
        &[
            ("NANOFAAS_LOG_FORMAT", "json"),
            ("NANOFAAS_LOG_LEVEL", "DEBUG"),
            ("NANOFAAS_LOG_SERVICE", service),
        ],
    );
    wait_until_ready(management).await;
    let registration = request(
        api,
        "POST",
        "/v1/functions",
        &json_headers(),
        br#"{"name":"identity","image":"img:latest","executionMode":"LOCAL","maxRetries":0}"#,
    )
    .await;
    assert_eq!(registration.status, 201);

    let mut headers = json_headers();
    headers.push(("X-Trace-Id".to_string(), "trace-first".to_string()));
    let input = br#"{"input":{"private":"must not appear in logs"}}"#;
    let first = request(
        api,
        "POST",
        "/v1/functions/identity:invoke",
        &headers,
        input,
    )
    .await;
    let second = request(
        api,
        "POST",
        "/v1/functions/identity:invoke",
        &json_headers(),
        input,
    )
    .await;
    assert_eq!((first.status, second.status), (200, 200));
    let (first_id, second_id) = (execution_id(&first), execution_id(&second));
    assert_ne!(first_id, second_id);

    server.sigterm();
    let output = server.wait(Duration::from_secs(5)).await;
    assert!(output.status.success());
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    assert!(!stdout.contains("must not appear in logs"));
    assert!(!stdout.contains('\u{2028}'));
    let events: Vec<Value> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("one JSON object per log line"))
        .collect();
    // A queued invocation also reports its admission and dispatch. Preserve
    // every other line so unexpected log events still fail this assertion.
    let events: Vec<_> = events
        .into_iter()
        .filter(|event| {
            if event["logger"] == "it.unimib.datai.nanofaas.execution.QueueObservation" {
                assert!(cfg!(queue_runtime));
                assert_eq!(event["message"], "queue observation");
                return false;
            }
            true
        })
        .collect();
    assert_eq!(events.len(), 2, "{stdout}");
    for (event, expected_id) in events.iter().zip([first_id, second_id]) {
        assert_eq!(event["schemaVersion"], 1);
        assert_eq!(event["service"], service);
        assert_eq!(event["level"], "DEBUG");
        assert_eq!(event["event"], "dispatch-local");
        assert_eq!(event["message"], "dispatch-local");
        assert_eq!(event["executionId"], expected_id);
        assert_eq!(event["functionName"], "identity");
        assert_eq!(event["attempt"], 1);
        assert!(event["timestamp"].as_str().unwrap().ends_with('Z'));
    }
    assert_eq!(events[0]["traceId"], "trace-first");
    assert!(events[1].get("traceId").is_none());
}

#[tokio::test]
async fn local_registration_requires_no_endpoint_and_reports_local() {
    let server = TestServer::start(in_memory_config()).await;
    let response = register_local(&server, "identity").await;
    assert_eq!(
        response.status,
        201,
        "LOCAL registration must not be refused: {}",
        response.text()
    );
    let body = response.json();
    assert_eq!(body["name"], "identity");
    assert_eq!(body["requestedExecutionMode"], "LOCAL");
    assert_eq!(body["effectiveExecutionMode"], "LOCAL");
    assert!(
        body.get("endpointUrl").is_none(),
        "LOCAL registration must not invent an endpoint: {body}"
    );
    assert!(
        body.get("deploymentBackend").is_none(),
        "LOCAL must not carry provider recovery metadata: {body}"
    );

    let fetched = request(server.api_addr, "GET", "/v1/functions/identity", &[], &[]).await;
    assert_eq!(fetched.status, 200, "{}", fetched.text());
    assert_eq!(fetched.json()["effectiveExecutionMode"], "LOCAL");

    server.shutdown().await;
}

#[tokio::test]
async fn local_invoke_preserves_raw_arbitrary_precision_input_and_ignores_endpoint() {
    // A controlled upstream proves LOCAL never performs an outbound request,
    // even when the registration carries an endpointUrl.
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(in_memory_config()).await;
    let registration = post_function(
        &server,
        &json!({
            "name": "identity",
            "image": "img:latest",
            "executionMode": "LOCAL",
            "endpointUrl": upstream.url(),
            "maxRetries": 0
        }),
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());
    assert_eq!(registration.json()["effectiveExecutionMode"], "LOCAL");

    let input = r#"{"big":9007199254740993,"exponent":1e400,"scale":0.050,"nested":{"a":[1,true,"x",null]},"neg":-12345678901234567890,"flag":false,"text":"é"}"#;
    let body = format!(r#"{{"input":{input}}}"#);
    let response = invoke(&server, "identity", None, body.as_bytes()).await;
    assert_eq!(response.status, 200, "{}", response.text());
    let envelope = response.json();
    assert_eq!(envelope["status"], "success");
    assert!(
        envelope["output"].as_object().is_some(),
        "LOCAL must echo the input object: {envelope}"
    );
    assert_eq!(envelope["error"], Value::Null);
    assert_eq!(envelope["statusCode"], Value::Null);
    assert_eq!(envelope["headers"], Value::Null);
    assert_eq!(envelope["encoding"], Value::Null);
    assert_eq!(
        envelope["output"],
        serde_json::from_str::<Value>(input).expect("input JSON"),
        "the output must preserve every numeric lexeme and nested value"
    );
    // The raw lexeme must survive serialization, not only numeric equality.
    assert!(
        response.text().contains(input),
        "the output must embed the original input lexeme: {}",
        response.text()
    );
    assert!(
        response.header("x-execution-id").is_some(),
        "the invocation envelope keeps the execution id header"
    );
    assert!(
        response.header("x-nanofaas-function-status").is_none(),
        "LOCAL has no function-selected status envelope"
    );

    // Give a wrongly-dispatched request a chance to reach the controlled
    // upstream before asserting zero outbound requests.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        upstream.request_count(),
        0,
        "LOCAL must never contact endpointUrl"
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn local_keyed_replay_keeps_one_outcome_and_original_output() {
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(register_local(&server, "identity").await.status, 201);

    let first_body = br#"{"input":{"variant":"first","big":9007199254740993}}"#;
    let first = invoke(&server, "identity", Some("replay-key"), first_body).await;
    assert_eq!(first.status, 200, "{}", first.text());
    let first_id = execution_id(&first);
    let first_output = first.json()["output"].clone();
    assert_eq!(first.json()["status"], "success");

    // The replacement body differs; the archived outcome must still win.
    let replacement_body = br#"{"input":{"variant":"second","big":1}}"#;
    let second = invoke(&server, "identity", Some("replay-key"), replacement_body).await;
    assert_eq!(second.status, 200, "{}", second.text());
    assert_eq!(
        execution_id(&second),
        first_id,
        "the idempotency key must replay the original execution"
    );
    assert_eq!(
        second.json()["output"],
        first_output,
        "the replacement input must not replace the archived outcome"
    );

    let status = get_status(&server, &first_id).await;
    assert_eq!(status.status, 200, "{}", status.text());
    let status = status.json();
    assert_eq!(status["status"], "success");
    assert_eq!(
        status["output"], first_output,
        "a keyed execution retains its full readable outcome"
    );
    assert_eq!(status["coldStart"], false);
    assert_eq!(status["initDurationMs"], Value::Null);

    server.shutdown().await;
}

#[tokio::test]
async fn readable_raw_outcomes_are_bounded_by_bytes_for_deep_and_wide_json() {
    let server = TestServer::start(Config {
        outcome_bytes: 4096,
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&server, "identity").await.status, 201);

    let small = json!([[[[[["fits"]]]]]]);
    let small_body = serde_json::to_vec(&json!({"input": small})).unwrap();
    let first = invoke(&server, "identity", Some("small"), &small_body).await;
    assert_eq!(first.status, 200);
    let small_id = execution_id(&first);
    let baseline = server.state.invocation_snapshot();
    assert_eq!(baseline.outcomes, 1);
    assert!(baseline.outcome_bytes >= small.to_string().len());

    let large = "x".repeat(8192);
    let deep = json!([[[[[[large]]]]]]);
    let mut wide = vec![Value::Null; 256];
    wide.push(json!(large));
    for (key, payload) in [("deep", deep), ("wide", Value::Array(wide))] {
        let body = serde_json::to_vec(&json!({"input": payload})).unwrap();
        let first = invoke(&server, "identity", Some(key), &body).await;
        assert_eq!(first.status, 200, "{}", first.text());
        assert_eq!(first.json()["output"], payload);
        let id = execution_id(&first);
        assert_eq!(get_status(&server, &id).await.status, 404);
        let replay = invoke(&server, "identity", Some(key), br#"{"input":0}"#).await;
        assert_eq!(replay.status, 410, "{}", replay.text());
        assert_eq!(replay.header("x-execution-id"), Some(id.as_str()));
        assert_eq!(
            server.state.invocation_snapshot().outcome_bytes,
            baseline.outcome_bytes
        );
    }

    let status = get_status(&server, &small_id).await;
    assert_eq!(status.status, 200);
    assert_eq!(status.json()["output"], small);
    assert_eq!(server.state.invocation_snapshot().outcomes, 1);
    server.shutdown().await;
}

#[tokio::test]
async fn local_keyless_status_is_compact_and_drains() {
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(register_local(&server, "identity").await.status, 201);

    let response = invoke(&server, "identity", None, br#"{"input":[1,2,3]}"#).await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(response.json()["status"], "success");
    assert_eq!(response.json()["output"], json!([1, 2, 3]));
    let id = execution_id(&response);

    let status = get_status(&server, &id).await;
    assert_eq!(status.status, 200, "{}", status.text());
    let status = status.json();
    assert_eq!(status["status"], "success");
    assert_eq!(
        status["output"],
        Value::Null,
        "a plain synchronous keyless outcome is compact"
    );
    assert_eq!(status["coldStart"], false);
    assert_eq!(status["initDurationMs"], Value::Null);
    assert_eq!(status["statusCode"], Value::Null);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_concurrent_same_key_yields_one_shared_execution() {
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(register_local(&server, "identity").await.status, 201);

    let (first, second) = tokio::join!(
        invoke(
            &server,
            "identity",
            Some("concurrent-key"),
            br#"{"input":{"variant":"a"}}"#
        ),
        invoke(
            &server,
            "identity",
            Some("concurrent-key"),
            br#"{"input":{"variant":"b"}}"#
        ),
    );
    assert_eq!(first.status, 200, "{}", first.text());
    assert_eq!(second.status, 200, "{}", second.text());
    assert_eq!(
        execution_id(&first),
        execution_id(&second),
        "one key must produce one shared execution"
    );
    assert_eq!(
        first.json()["output"],
        second.json()["output"],
        "both callers must receive the same archived outcome"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn local_validation_and_quota_admission_are_not_bypassed() {
    let server = TestServer::start(in_memory_config()).await;
    assert_eq!(register_local(&server, "identity").await.status, 201);

    let null_input = invoke(&server, "identity", None, br#"{"input":null}"#).await;
    assert_eq!(null_input.status, 400, "{}", null_input.text());
    let missing_input = invoke(&server, "identity", None, br#"{"metadata":{}}"#).await;
    assert_eq!(missing_input.status, 400, "{}", missing_input.text());

    server.shutdown().await;

    // An input that exceeds the retained-input byte limit is rejected before
    // any LOCAL answer can be produced.
    let limited = TestServer::start(Config {
        retained_input_max_bytes: 100,
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&limited, "identity").await.status, 201);
    let oversized = invoke(
        &limited,
        "identity",
        None,
        br#"{"input":"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"}"#,
    )
    .await;
    assert_eq!(oversized.status, 400, "{}", oversized.text());
    assert!(
        oversized.text().contains("byte_limit"),
        "{}",
        oversized.text()
    );
    limited.shutdown().await;

    // Admission quotas still run: the retained-input estimate includes the
    // Java holder overhead, so a one-byte input accounts for 65 bytes. Java
    // requires the retained per-execution limit to fit inside the per-function
    // canonical-input budget, so a single execution can never exceed its own
    // budget; the quota is observed with two live executions against a gated
    // upstream.
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        release: Some(release_rx),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let quota = TestServer::start(Config {
        input_bytes_global: 100,
        input_bytes_per_function: 100,
        retained_input_max_bytes: 100,
        ..in_memory_config()
    })
    .await;
    let registration = post_function(
        &quota,
        &json!({
            "name": "quota",
            "image": "img:latest",
            "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(),
            "maxRetries": 0
        }),
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());
    let addr = quota.api_addr;
    let first = tokio::spawn(async move {
        let headers = json_headers();
        request(
            addr,
            "POST",
            "/v1/functions/quota:invoke",
            &headers,
            br#"{"input":1}"#,
        )
        .await
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while upstream.request_count() == 0 {
        assert!(
            Instant::now() < deadline,
            "first invocation never reached the gated upstream"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        quota.state.invocation_snapshot().input_bytes_global,
        65,
        "a one-byte structured input accounts for the 64-byte holder overhead"
    );
    // Keep this a LOCAL admission regression: the EXTERNAL call only holds
    // the shared input budget while the identity function tries to enter.
    assert_eq!(register_local(&quota, "identity").await.status, 201);
    let rejected = invoke(&quota, "identity", None, br#"{"input":1}"#).await;
    assert_eq!(rejected.status, 429, "{}", rejected.text());
    let body = rejected.json();
    assert_eq!(body["error"], "INVOCATION_QUOTA_EXCEEDED");
    assert_eq!(body["resource"], "input");
    release_tx.send(true).expect("release upstream gate");
    assert_eq!(first.await.unwrap().status, 200);
    quota.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn repeated_local_invocations_return_every_ownership_slot_to_zero() {
    let server = TestServer::start(Config {
        rate_max_per_second: 100_000,
        ..in_memory_config()
    })
    .await;
    assert_eq!(register_local(&server, "identity").await.status, 201);

    for _ in 0..100 {
        let response = invoke(&server, "identity", None, br#"{"input":"warmup"}"#).await;
        assert_eq!(response.status, 200, "{}", response.text());
    }
    for value in 0..1_000 {
        let body = format!(r#"{{"input":{{"n":{value}}}}}"#);
        let response = invoke(&server, "identity", None, body.as_bytes()).await;
        assert_eq!(response.status, 200, "{}", response.text());
        assert_eq!(response.json()["output"]["n"], value);
    }
    assert_eq!(server.state.invocation_snapshot().idempotency_keys_held, 0);
    for key in 0..20 {
        let body = format!(r#"{{"input":{{"n":{key}}}}}"#);
        let response = invoke(
            &server,
            "identity",
            Some(&format!("drain-key-{key}")),
            body.as_bytes(),
        )
        .await;
        assert_eq!(response.status, 200, "{}", response.text());
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = server.state.invocation_snapshot();
        if snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.waiters_global == 0
            && snapshot.concurrency_by_generation.is_empty()
            && snapshot.retry_waiting == 0
        {
            assert!(
                snapshot.outcome_bytes <= Config::default().outcome_bytes,
                "retained outcomes must stay inside the byte budget"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "LOCAL ownership did not drain: {snapshot:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    server.shutdown().await;
}

#[cfg(unix)]
mod persistence {
    use super::*;
    use common::process::{ServerProcess, free_addr_pair, persistent_args, wait_until_ready};
    use std::fs;
    use std::net::SocketAddr;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    const WAIT: Duration = Duration::from_secs(10);

    struct TempCatalog {
        path: PathBuf,
    }

    impl TempCatalog {
        fn new(label: &str) -> Self {
            static SEQUENCE: AtomicU64 = AtomicU64::new(0);
            let directory = std::env::temp_dir().join(format!(
                "nanofaas-local-{label}-{}-{}",
                std::process::id(),
                SEQUENCE.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&directory).expect("create temporary catalog directory");
            Self {
                path: directory.join("functions.json"),
            }
        }

        fn directory(&self) -> &Path {
            self.path.parent().expect("catalog parent")
        }

        fn write(&self, contents: &str) {
            fs::write(&self.path, contents).expect("write catalog file");
        }
    }

    impl Drop for TempCatalog {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(self.directory());
        }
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

    async fn request_json(
        addr: SocketAddr,
        method: &str,
        path: &str,
        body: &Value,
    ) -> HttpResponse {
        request(
            addr,
            method,
            path,
            &json_headers(),
            &serde_json::to_vec(body).expect("JSON body"),
        )
        .await
    }

    async fn invoke_local(addr: SocketAddr, name: &str, body: &[u8]) -> HttpResponse {
        request(
            addr,
            "POST",
            &format!("/v1/functions/{name}:invoke"),
            &json_headers(),
            body,
        )
        .await
    }

    #[tokio::test]
    async fn restored_local_record_becomes_available_without_an_endpoint() {
        let catalog = TempCatalog::new("restored");
        catalog.write(
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"restored","image":"img:latest",
              "executionMode":"LOCAL","timeoutMs":30000,"concurrency":4,"queueSize":100,
              "maxRetries":0},"deploymentMetadata":null}]}"#,
        );
        let (process, api, _management) = start(&catalog).await;

        // Invoke first: before Task 5a this answered 409
        // FUNCTION_APPLICATION_PENDING from the Task 4b unavailable marker.
        let invoked = invoke_local(api, "restored", br#"{"input":{"n":9007199254740993}}"#).await;
        assert_eq!(
            invoked.status,
            200,
            "a restored valid LOCAL record must be invocable: {}",
            invoked.text()
        );
        assert_eq!(invoked.json()["status"], "success");
        assert_eq!(invoked.json()["output"]["n"], json!(9007199254740993u64));

        let fetched = request(api, "GET", "/v1/functions/restored", &[], &[]).await;
        assert_eq!(
            fetched.status,
            200,
            "a restored valid LOCAL record must be publicly available: {}",
            fetched.text()
        );
        assert_eq!(fetched.json()["requestedExecutionMode"], "LOCAL");
        assert_eq!(fetched.json()["effectiveExecutionMode"], "LOCAL");

        stop(process).await;
    }

    #[tokio::test]
    async fn local_registration_and_patch_survive_child_restart_without_outbound_requests() {
        let catalog = TempCatalog::new("restart");
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            status: 500,
            ..FakeUpstreamConfig::default()
        })
        .await;

        let (process, api, _management) = start(&catalog).await;
        let registration = request_json(
            api,
            "POST",
            "/v1/functions",
            &json!({
                "name": "identity",
                "image": "img:latest",
                "executionMode": "LOCAL",
                "endpointUrl": upstream.url(),
                "maxRetries": 0
            }),
        )
        .await;
        assert_eq!(registration.status, 201, "{}", registration.text());
        let invoked = invoke_local(api, "identity", br#"{"input":{"phase":"before"}}"#).await;
        assert_eq!(invoked.status, 200, "{}", invoked.text());
        let patched = request_json(
            api,
            "PATCH",
            "/v1/functions/identity",
            &json!({"concurrency": 7, "timeoutMs": 5000, "maxRetries": 1}),
        )
        .await;
        assert_eq!(patched.status, 200, "{}", patched.text());
        assert_eq!(patched.json()["effectiveExecutionMode"], "LOCAL");
        assert_eq!(patched.json()["concurrency"], 7);
        stop(process).await;

        let (process, api, _management) = start(&catalog).await;
        let fetched = request(api, "GET", "/v1/functions/identity", &[], &[]).await;
        assert_eq!(fetched.status, 200, "{}", fetched.text());
        let fetched = fetched.json();
        assert_eq!(fetched["effectiveExecutionMode"], "LOCAL");
        assert_eq!(fetched["concurrency"], 7);
        assert_eq!(fetched["timeoutMs"], 5000);
        assert_eq!(fetched["maxRetries"], 1);

        let invoked = invoke_local(api, "identity", br#"{"input":{"phase":"after"}}"#).await;
        assert_eq!(invoked.status, 200, "{}", invoked.text());
        assert_eq!(invoked.json()["status"], "success");
        assert_eq!(invoked.json()["output"]["phase"], "after");
        stop(process).await;

        assert_eq!(
            upstream.request_count(),
            0,
            "LOCAL must never contact the configured endpoint, before or after restart"
        );
        upstream.shutdown().await;
    }
}
