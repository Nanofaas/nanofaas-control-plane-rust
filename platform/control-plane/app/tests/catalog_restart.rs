//! Local child-process persistence tests for M2 Task 4b.
//!
//! Every test starts the real binary, uses a unique temporary catalog and
//! verifies the durable file plus the visible HTTP state. No VM, remote
//! application testing or mocked persistence is used.
#![cfg(unix)]

mod common;

// Shared with the Engine adapter tests so both suites exercise the same HTTP
// transport fixture. This test uses only successful, bounded replies.
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "support/docker_engine_fixture.rs"]
mod docker_engine_fixture;

#[cfg(target_os = "linux")]
#[path = "support/one_shot_runtime.rs"]
mod one_shot_runtime;

use common::process::{
    ServerProcess, assert_port_closed, free_addr, free_addr_pair, persistent_args, wait_until_ready,
};
use common::{FakeUpstream, FakeUpstreamConfig, HttpResponse, request};
use serde_json::{Value, json};
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);

#[cfg(all(target_os = "linux", feature = "container-deployment-provider"))]
#[tokio::test]
async fn binary_docker_replica_target_logs_only_accepted_requests() {
    use docker_engine_fixture::{FakeDocker, version_response};

    let fake = FakeDocker::start(vec![version_response()]).await;
    let catalog = TempCatalog::new("managed-docker-scale-logging");
    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    args.push("--nanofaas.container-local.runtime-adapter=docker-java".into());
    let docker_host = format!("unix://{}", fake.socket().display());
    let mut process = ServerProcess::spawn(
        &args,
        &[
            ("DOCKER_HOST", &docker_host),
            ("NANOFAAS_LOG_FORMAT", "json"),
        ],
    );
    wait_until_ready(management).await;
    let result = post_function(
        api,
        &json!({
            "name":"scale\u{2028}target", "image":"nanofaas/echo:1", "executionMode":"DEPLOYMENT",
            "scalingConfig":{"strategy":"INTERNAL","minReplicas":0,"maxReplicas":3},
        }),
    )
    .await;
    assert_eq!(result.status, 201, "{result:?}");
    for (body, status) in [
        (br#"{"replicas":-1}"#.as_slice(), 400),
        (br#"{"replicas":0}"#.as_slice(), 200),
    ] {
        let response = request(
            api,
            "PUT",
            "/v1/functions/scale%E2%80%A8target/replicas",
            &json_headers(),
            body,
        )
        .await;
        assert_eq!(response.status, status, "{response:?}");
    }

    process.sigterm();
    let output = process.wait(WAIT).await;
    assert!(output.status.success());
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    assert_eq!(stdout.lines().count(), 1, "{stdout}");
    assert!(!stdout.contains('\u{2028}'));
    let event: Value = serde_json::from_str(stdout).unwrap();
    assert_eq!(event["level"], "INFO");
    assert_eq!(
        event["message"],
        r"Set replicas for function scale\u2028target to 0"
    );
    assert_eq!(
        fake.requests().len(),
        1,
        "an unchanged target never calls Engine"
    );
}

#[cfg(all(
    target_os = "linux",
    feature = "autoscaler",
    feature = "async-queue",
    feature = "container-deployment-provider"
))]
#[tokio::test]
#[ignore = "requires isolated named-network hosts entries"]
async fn binary_docker_autoscaler_wakes_zero_replica_function() {
    run_binary_docker_zero(false).await;
}

#[cfg(all(
    target_os = "linux",
    feature = "autoscaler",
    feature = "async-queue",
    feature = "container-deployment-provider"
))]
#[tokio::test]
#[ignore = "requires isolated named-network hosts entries and the production idle interval"]
async fn binary_docker_scale_zero_round_trip() {
    run_binary_docker_zero(true).await;
}

#[cfg(all(
    target_os = "linux",
    feature = "autoscaler",
    feature = "async-queue",
    feature = "container-deployment-provider"
))]
async fn run_binary_docker_zero(round_trip: bool) {
    use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};
    use http_pool_fixture::{Fixture as Runtime, Mode};

    let mut replies = vec![
        version_response(),
        ResponseSpec::stalled(200, r#"{"status":"Pulled"}"#, Duration::from_millis(150)),
        ResponseSpec::json(201, r#"{"Id":"engine-woken"}"#),
        ResponseSpec::empty(204),
    ];
    if round_trip {
        replies.extend([
            ResponseSpec::empty(204),
            ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
            ResponseSpec::json(201, r#"{"Id":"engine-rewoken"}"#),
            ResponseSpec::empty(204),
        ]);
    }
    let fake = FakeDocker::start(replies).await;
    let runtime = Runtime::start_at(Mode::Normal, SocketAddr::from(([127, 0, 0, 37], 8080))).await;
    let catalog = TempCatalog::new("zero-docker");
    let docker_host = format!("unix://{}", fake.socket().display());
    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    args.extend([
        "--nanofaas.container-local.runtime-adapter=docker-java".to_owned(),
        "--nanofaas.container-local.network-name=probe-network".to_owned(),
        "--nanofaas.scaling.poll-interval-ms=250".to_owned(),
    ]);
    let process = ServerProcess::spawn_binary(
        Path::new(common::process::BINARY),
        &args,
        &[("DOCKER_HOST", &docker_host)],
    );
    wait_until_ready(management).await;
    let registered = post_function(
        api,
        &json!({
            "name":"echo", "image":"nanofaas/echo:1", "executionMode":"DEPLOYMENT",
            "maxRetries":0, "scalingConfig":{"strategy":"INTERNAL","minReplicas":0,"maxReplicas":3}
        }),
    )
    .await;
    assert_eq!(registered.status, 201, "{registered:?}");
    let status = request(api, "GET", "/v1/functions/echo/replicas", &[], &[]).await;
    assert_eq!(
        status.json(),
        json!({"name":"echo","desiredReplicas":0,"readyReplicas":0})
    );
    assert_eq!(
        fake.requests().len(),
        1,
        "registration must not create a replica"
    );

    let headers = json_headers();
    let (invoked, enqueued) = tokio::join!(
        request(
            api,
            "POST",
            "/v1/functions/echo:invoke",
            &headers,
            br#"{"input":1}"#
        ),
        request(
            api,
            "POST",
            "/v1/functions/echo:enqueue",
            &headers,
            br#"{"input":2}"#
        ),
    );
    assert_eq!(invoked.status, 200, "{invoked:?}");
    assert_eq!(invoked.json()["status"], "success");
    assert_eq!(enqueued.status, 202, "{enqueued:?}");
    let queued = enqueued.json();
    let execution_id = queued["executionId"].as_str().unwrap();
    let execution_path = format!("/v1/executions/{execution_id}");
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let result = request(api, "GET", &execution_path, &[], &[]).await;
            assert_eq!(result.status, 200);
            match result.json()["status"].as_str() {
                Some("success") => break,
                Some("error") => panic!("queued invocation failed: {result:?}"),
                _ => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .expect("queued invocation should use the woken replica");
    assert_eq!(
        runtime
            .paths()
            .iter()
            .filter(|path| path.as_str() == "/invoke")
            .count(),
        2
    );
    assert_eq!(fake.requests().len(), 4);
    let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
    assert_eq!(
        stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        1
    );
    if round_trip {
        tokio::time::timeout(Duration::from_secs(75), async {
            loop {
                let status = request(api, "GET", "/v1/functions/echo/replicas", &[], &[]).await;
                if status.json() == json!({"name":"echo","desiredReplicas":0,"readyReplicas":0})
                    && fake.requests().len() == 5
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .expect("idle function should scale to zero");
        let removed = &fake.requests()[4];
        assert_eq!(removed.method, "DELETE");
        assert!(removed.path.contains("/containers/engine-woken?"));
        let invoked = request(
            api,
            "POST",
            "/v1/functions/echo:invoke",
            &headers,
            br#"{"input":3}"#,
        )
        .await;
        assert_eq!(invoked.status, 200);
        assert_eq!(invoked.json()["status"], "success");
        assert_eq!(fake.requests().len(), 8);
        let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
        assert_eq!(
            stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
            1
        );
    }
    stop(process).await;
}

#[cfg(all(
    target_os = "linux",
    feature = "autoscaler",
    feature = "container-deployment-provider"
))]
#[tokio::test]
#[ignore = "requires isolated named-network hosts entries"]
async fn binary_docker_autoscaler_persists_a_positive_replica_target() {
    run_binary_docker_autoscaler(false).await;
}

#[cfg(all(
    target_os = "linux",
    feature = "autoscaler",
    feature = "container-deployment-provider"
))]
#[tokio::test]
#[ignore = "requires isolated named-network hosts entries"]
async fn binary_docker_autoscaler_retries_committed_target_after_engine_error() {
    run_binary_docker_autoscaler(true).await;
}

#[cfg(all(
    target_os = "linux",
    feature = "autoscaler",
    feature = "container-deployment-provider"
))]
async fn run_binary_docker_autoscaler(fail_first_removal: bool) {
    use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};
    use http_pool_fixture::{Fixture as Runtime, Mode};

    const REPLICAS: &str = "/v1/functions/echo/replicas";
    let mut replies = vec![
        version_response(),
        ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
        ResponseSpec::json(201, r#"{"Id":"engine-one"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
        ResponseSpec::json(201, r#"{"Id":"engine-two"}"#),
        ResponseSpec::empty(204),
    ];
    if fail_first_removal {
        replies.push(ResponseSpec::json(
            500,
            r#"{"message":"temporary Engine failure"}"#,
        ));
    }
    replies.push(ResponseSpec::empty(204));
    let expected_requests = replies.len();
    let fake = FakeDocker::start(replies).await;
    let _first = Runtime::start_at(Mode::Normal, SocketAddr::from(([127, 0, 0, 37], 8080))).await;
    let _second = Runtime::start_at(Mode::Normal, SocketAddr::from(([127, 0, 0, 38], 8080))).await;
    let catalog = TempCatalog::new("autoscaling-docker");
    let docker_host = format!("unix://{}", fake.socket().display());
    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    args.extend([
        "--nanofaas.container-local.runtime-adapter=docker-java".to_owned(),
        "--nanofaas.container-local.network-name=probe-network".to_owned(),
        "--nanofaas.scaling.poll-interval-ms=50".to_owned(),
    ]);
    let process = ServerProcess::spawn_binary(
        Path::new(common::process::BINARY),
        &args,
        &[("DOCKER_HOST", &docker_host)],
    );
    wait_until_ready(management).await;
    let registered = post_function(
        api,
        &json!({
            "name":"echo", "image":"nanofaas/echo:1", "executionMode":"DEPLOYMENT",
            "scalingConfig":{"strategy":"INTERNAL","minReplicas":1,"maxReplicas":3}
        }),
    )
    .await;
    assert_eq!(registered.status, 201, "{registered:?}");
    let scaled = request(api, "PUT", REPLICAS, &json_headers(), br#"{"replicas":2}"#).await;
    assert_eq!(scaled.status, 200, "{scaled:?}");
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let status = request(api, "GET", REPLICAS, &[], &[]).await;
            if status.json() == json!({"name":"echo","desiredReplicas":1,"readyReplicas":1})
                && fake.requests().len() == expected_requests
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("periodic autoscaler should restore one ready replica");
    let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
    assert_eq!(
        stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
        1
    );
    let requests = fake.requests();
    assert_eq!(requests.len(), expected_requests);
    let removals = &requests[7..];
    assert!(removals.iter().all(|request| {
        request.method == "DELETE" && request.path.contains("/containers/engine-two?")
    }));
    stop(process).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires the Docker provider build and isolated named-network hosts entries"]
async fn binary_docker_routes_each_colliding_slug_to_its_own_runtime() {
    use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};
    use http_pool_fixture::{Fixture as Runtime, Mode};

    let pairs: [[(String, String); 2]; 4] = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/local-provider/docker-identity-http.json"
    ))
    .unwrap();
    let first = Runtime::start_at(Mode::Normal, SocketAddr::from(([127, 0, 0, 57], 8080))).await;
    let second = Runtime::start_at(Mode::Normal, SocketAddr::from(([127, 0, 0, 58], 8080))).await;
    let invoke_counts = || {
        [&first, &second].map(|runtime| {
            runtime
                .paths()
                .iter()
                .filter(|path| path.as_str() == "/invoke")
                .count()
        })
    };

    for pair in pairs {
        let fake = FakeDocker::start(vec![
            version_response(),
            ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
            ResponseSpec::json(201, r#"{"Id":"first-id"}"#),
            ResponseSpec::empty(204),
            ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
            ResponseSpec::json(201, r#"{"Id":"second-id"}"#),
            ResponseSpec::empty(204),
        ])
        .await;
        let catalog = TempCatalog::new("docker-colliding-names");
        let (api, management) = free_addr_pair();
        let mut args = persistent_args(api, management, &catalog.path);
        args.extend([
            "--nanofaas.container-local.runtime-adapter=docker-java".to_owned(),
            "--nanofaas.container-local.network-name=probe-network".to_owned(),
        ]);
        let docker_host = format!("unix://{}", fake.socket().display());
        let process = ServerProcess::spawn_binary(
            Path::new(common::process::BINARY),
            &args,
            &[("DOCKER_HOST", &docker_host)],
        );
        wait_until_ready(management).await;

        for (name, _) in &pair {
            let registered = post_function(
                api,
                &json!({
                    "name": name, "image":"nanofaas/echo:1", "executionMode":"DEPLOYMENT",
                    "maxRetries":0
                }),
            )
            .await;
            assert_eq!(registered.status, 201, "{name}: {registered:?}");
        }
        let mut expected = invoke_counts();
        for (index, (name, _)) in pair.iter().enumerate() {
            let encoded: String = url::form_urlencoded::byte_serialize(name.as_bytes()).collect();
            let path = format!("/v1/functions/{encoded}:invoke");
            for _ in 0..6 {
                let invoked = request(api, "POST", &path, &json_headers(), br#"{"input":1}"#).await;
                assert_eq!(invoked.status, 200, "{name}: {invoked:?}");
            }
            expected[index] += 6;
            assert_eq!(invoke_counts(), expected, "wrong backend for {name}");
        }

        let requests = fake.requests();
        assert_eq!(requests.len(), 7, "{requests:?}");
        for ((name, suffix), request) in pair.iter().zip([&requests[2], &requests[5]]) {
            assert_eq!(request.method, "POST");
            assert_eq!(
                request.path,
                format!("/v1.44/containers/create?name=nanofaas-{suffix}-r1")
            );
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["Labels"]["io.nanofaas.function"], name.as_str());
        }
        stop(process).await;
    }
    first.shutdown().await;
    second.shutdown().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires the Docker provider build and isolated named-network hosts entries"]
async fn binary_docker_runs_and_restores_a_named_network_function() {
    use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};
    use http_pool_fixture::{Fixture as Runtime, Mode};

    const PREFIX: &str = "nanofaas-echo-092c79e8f80e559e";
    const REPLICAS: &str = "/v1/functions/echo/replicas";
    const INVOKE: &str = "/v1/functions/echo:invoke";
    let running = json!([{
        "Id": "engine-one",
        "Names": [format!("/{PREFIX}-r1")],
        "State": "running",
        "Ports": []
    }]);
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
        ResponseSpec::json(201, r#"{"Id":"engine-one"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
        ResponseSpec::json(201, r#"{"Id":"engine-two"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        version_response(),
        ResponseSpec::json(500, r#"{"message":"simulated startup inventory failure"}"#),
        ResponseSpec::json(200, running.to_string()),
        ResponseSpec::inspected_timeout(30_000),
        ResponseSpec::json(200, running.to_string()),
        ResponseSpec::json(500, r#"{"message":"simulated removal failure"}"#),
        ResponseSpec::json(200, running.to_string()),
        ResponseSpec::empty(204),
    ])
    .await;
    let (release_invocation, response_ready) = tokio::sync::watch::channel(true);
    let first = Runtime::start_at(
        Mode::Hold(response_ready),
        SocketAddr::from(([127, 0, 0, 37], 8080)),
    )
    .await;
    let (release_ready, ready) = tokio::sync::watch::channel(false);
    let second =
        Runtime::start_at(Mode::Hold(ready), SocketAddr::from(([127, 0, 0, 38], 8080))).await;
    let catalog = TempCatalog::new("managed-docker");
    let docker_host = format!("unix://{}", fake.socket().display());
    let measurement_binary = std::env::var_os("NANOFAAS_MEASURE_DOCKER_BINARY").map(PathBuf::from);
    let server_binary = measurement_binary
        .as_deref()
        .unwrap_or_else(|| Path::new(common::process::BINARY));
    let spawn = || {
        let (api, management) = free_addr_pair();
        let mut args = persistent_args(api, management, &catalog.path);
        args.extend([
            "--nanofaas.container-local.runtime-adapter=docker-java".to_owned(),
            "--nanofaas.container-local.network-name=probe-network".to_owned(),
            "--nanofaas.registry.restore-retry-interval=20ms".to_owned(),
        ]);
        let process =
            ServerProcess::spawn_binary(server_binary, &args, &[("DOCKER_HOST", &docker_host)]);
        (process, api, management)
    };

    let (process, api, management) = spawn();
    wait_until_ready(management).await;
    let spec = json!({
        "name":"echo", "image":"nanofaas/echo:1", "executionMode":"DEPLOYMENT", "maxRetries":0
    });
    let registered = post_function(api, &spec).await;
    assert_eq!(registered.status, 201, "{registered:?}");
    assert_eq!(registered.json()["deploymentBackend"], "container-local");
    let mut before_restore = None;
    for (count, invoke_count) in [(2, 2), (1, 1)] {
        let body = serde_json::to_vec(&json!({"replicas":count})).unwrap();
        let scaling =
            tokio::spawn(
                async move { request(api, "PUT", REPLICAS, &json_headers(), &body).await },
            );
        if count == 2 {
            tokio::time::timeout(WAIT, async {
                while !second.paths().iter().any(|path| path == "/health") {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("second replica reached the held readiness probe");

            let during = request(api, "GET", REPLICAS, &[], &[]).await;
            assert_eq!(during.status, 200, "{during:?}");
            assert_eq!(
                during.json(),
                json!({"name":"echo","desiredReplicas":2,"readyReplicas":1})
            );
            let invoked = request(api, "POST", INVOKE, &json_headers(), br#"{"input":1}"#).await;
            assert_eq!(invoked.status, 200, "{invoked:?}");
            assert!(first.paths().iter().any(|path| path == "/invoke"));
            assert!(!second.paths().iter().any(|path| path == "/invoke"));
            assert!(!scaling.is_finished());
            release_ready.send_replace(true);
        }
        let scaled = tokio::time::timeout(WAIT, scaling).await.unwrap().unwrap();
        assert_eq!(scaled.status, 200, "{scaled:?}");
        let status = request(api, "GET", REPLICAS, &[], &[]).await;
        assert_eq!(status.status, 200, "{status:?}");
        assert_eq!(
            status.json(),
            json!({"name":"echo","desiredReplicas":count,"readyReplicas":count})
        );
        for _ in 0..invoke_count {
            let invoked = request(api, "POST", INVOKE, &json_headers(), br#"{"input":1}"#).await;
            assert_eq!(invoked.status, 200, "{invoked:?}");
        }
        let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
        let metadata = &stored["functions"][0]["deploymentMetadata"];
        assert_eq!(metadata["desiredReplicas"], count);
        assert_eq!(metadata["deploymentObjects"]["containerNamePrefix"], PREFIX);
        let target = metadata["deploymentObjects"]["invocationTargetInstance"]
            .as_str()
            .expect("catalog stores the invocation target");
        if let Some(previous) = &before_restore {
            assert_eq!(
                target, previous,
                "live scaling preserves the invocation target"
            );
        }
        before_restore = Some(target.to_owned());
    }
    assert!(first.paths().iter().any(|path| path == "/invoke"));
    assert!(second.paths().iter().any(|path| path == "/invoke"));
    stop(process).await;

    let (process, api, management) = spawn();
    wait_until_ready(management).await;
    let restored = tokio::time::timeout(WAIT, async {
        loop {
            let response = request(api, "GET", REPLICAS, &[], &[]).await;
            if response.status == 200 {
                break response;
            }
            assert_eq!(response.status, 409, "{response:?}");
            assert_eq!(response.json()["error"], "FUNCTION_APPLICATION_PENDING");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("catalog restore retry makes the existing container available");
    assert_eq!(
        restored.json(),
        json!({"name":"echo","desiredReplicas":1,"readyReplicas":1})
    );
    let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
    assert_ne!(
        stored["functions"][0]["deploymentMetadata"]["deploymentObjects"]["invocationTargetInstance"],
        before_restore.unwrap()
    );
    let invoked = request(api, "POST", INVOKE, &json_headers(), br#"{"input":1}"#).await;
    assert_eq!(invoked.status, 200, "{invoked:?}");
    if measurement_binary.is_some() {
        measure_managed_dispatch(&process, api, false).await;
    }

    let invokes_seen = || {
        first
            .paths()
            .iter()
            .filter(|path| path.as_str() == "/invoke")
            .count()
    };
    let before_held = invokes_seen();
    release_invocation.send_replace(false);
    let held = tokio::spawn(async move {
        request(api, "POST", INVOKE, &json_headers(), br#"{"input":2}"#).await
    });
    let bound = Duration::from_secs(2);
    tokio::time::timeout(bound, async {
        while invokes_seen() == before_held {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("runtime received the held invocation");

    let before_delete = fake.requests().len();
    let delete =
        tokio::spawn(async move { request(api, "DELETE", "/v1/functions/echo", &[], &[]).await });
    tokio::time::timeout(bound, async {
        loop {
            let function = request(api, "GET", "/v1/functions/echo", &[], &[]).await;
            if function.status == 404 {
                break;
            }
            assert_eq!(function.status, 200, "{function:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("DELETE detached the function while the runtime response was held");
    let late = request(api, "POST", INVOKE, &json_headers(), br#"{"input":3}"#).await;
    assert_eq!(late.status, 404, "{late:?}");
    assert_eq!(invokes_seen(), before_held + 1);
    assert_eq!(fake.requests().len(), before_delete);
    assert!(!delete.is_finished());
    assert!(!held.is_finished());

    release_invocation.send_replace(true);
    let finished = tokio::time::timeout(bound, held).await.unwrap().unwrap();
    assert_eq!(finished.status, 200, "{finished:?}");
    let failed = tokio::time::timeout(bound, delete).await.unwrap().unwrap();
    assert_eq!(failed.status, 409, "{failed:?}");
    assert_eq!(failed.json()["error"], "FUNCTION_REMOVAL_PENDING");
    let blocked = request(api, "POST", INVOKE, &json_headers(), br#"{"input":1}"#).await;
    assert_eq!(blocked.status, 409, "{blocked:?}");
    assert_eq!(blocked.json()["error"], "FUNCTION_REMOVAL_PENDING");
    let pending_bytes = catalog.bytes();
    let before_rejected_mutations = fake.requests().len();
    let duplicate = post_function(api, &spec).await;
    assert_eq!(duplicate.status, 409, "{duplicate:?}");
    assert_eq!(duplicate.json()["error"], "FUNCTION_REMOVAL_PENDING");
    let scale = request(api, "PUT", REPLICAS, &json_headers(), br#"{"replicas":4}"#).await;
    assert_eq!(scale.status, 409, "{scale:?}");
    assert_eq!(scale.json()["error"], "FUNCTION_REMOVAL_PENDING");
    assert_eq!(fake.requests().len(), before_rejected_mutations);
    assert_eq!(catalog.bytes(), pending_bytes);

    let pending: Value = serde_json::from_slice(&pending_bytes).unwrap();
    assert_eq!(
        pending["functions"][0]["deploymentMetadata"]["deploymentObjects"]["containerNamePrefix"],
        PREFIX
    );

    let deleted = request(api, "DELETE", "/v1/functions/echo", &[], &[]).await;
    assert_eq!(deleted.status, 204, "{deleted:?}");
    let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
    assert_eq!(stored["functions"], json!([]));
    stop(process).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 16, "{requests:?}");
    assert_eq!(requests[9].method, "GET");
    assert!(requests[9].path.starts_with("/v1.44/containers/json?"));
    assert_eq!(requests[10].path, requests[9].path);
    assert_eq!(requests[11].path, "/v1.44/containers/engine-one/json");
    let creates: Vec<_> = requests
        .iter()
        .filter(|request| request.path.contains("/containers/create?"))
        .collect();
    assert_eq!(creates.len(), 2);
    for (index, request) in (1..=2).zip(creates) {
        assert!(request.path.ends_with(&format!("name={PREFIX}-r{index}")));
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["HostConfig"]["NetworkMode"], "probe-network");
        assert_eq!(body["Labels"]["io.nanofaas.function"], "echo");
    }
    let deletes: Vec<_> = requests
        .iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path.as_str())
        .collect();
    assert_eq!(
        deletes,
        [
            "/v1.44/containers/engine-two?force=1",
            "/v1.44/containers/engine-one?force=1",
            "/v1.44/containers/engine-one?force=1",
        ]
    );
    first.shutdown().await;
    second.shutdown().await;
}

#[cfg(all(target_os = "linux", feature = "container-deployment-provider"))]
#[tokio::test]
async fn binary_docker_cli_restores_only_with_the_identified_adapter() {
    use one_shot_runtime::OneShotRuntime;

    const INVOKE: &str = "/v1/functions/echo:invoke";
    const FUNCTION: &str = "/v1/functions/echo";
    let catalog = TempCatalog::new("docker-cli");
    let make_cli = |name| {
        let directory = catalog.directory().join(name);
        fs::create_dir(&directory).unwrap();
        let program = directory.join("container-cli");
        std::os::unix::fs::symlink(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/support/fake-container-cli.sh"
            ),
            &program,
        )
        .unwrap();
        (directory, program)
    };
    let script_responses = |directory: &Path, first: usize, replies: &[&str]| {
        for (index, reply) in (first..).zip(replies) {
            fs::write(directory.join(format!("stdout-{index}")), reply).unwrap();
            fs::write(directory.join(format!("stderr-{index}")), "").unwrap();
            fs::write(directory.join(format!("exit-{index}")), "0").unwrap();
        }
    };
    let (active_dir, active_cli) = make_cli("active");
    let (other_dir, other_cli) = make_cli("other");
    script_responses(&active_dir, 1, &["", "", "cli-replica\n", ""]);
    script_responses(&other_dir, 1, &["", ""]);
    let spawn = |executable: &Path| {
        let (api, management) = free_addr_pair();
        let mut args = persistent_args(api, management, &catalog.path);
        args.push(format!(
            "--nanofaas.container-local.runtime-adapter={}",
            executable.display()
        ));
        args.push("--nanofaas.registry.restore-retry-interval=20ms".to_owned());
        let process = ServerProcess::spawn(&args, &[("PATH", "/usr/bin:/bin")]);
        (process, api, management)
    };
    let (process, api, management) = spawn(&active_cli);
    wait_until_ready(management).await;
    let serve_runtime = async {
        let port = tokio::time::timeout(WAIT, async {
            loop {
                let argv = fs::read_to_string(active_dir.join("argv.log")).unwrap_or_default();
                if let Some(binding) = argv
                    .lines()
                    .find(|line| line.starts_with("create\x1f"))
                    .and_then(|line| line.split('\x1f').skip_while(|arg| *arg != "-p").nth(1))
                {
                    break binding
                        .strip_prefix("127.0.0.1:")
                        .unwrap()
                        .strip_suffix(":8080")
                        .unwrap()
                        .parse::<u16>()
                        .unwrap();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("CLI received container create");
        let runtime = OneShotRuntime::start_at(SocketAddr::from(([127, 0, 0, 1], port))).await;
        runtime.allow_response();
        runtime.allow_release();
        (runtime, port)
    };
    let spec =
        json!({"name":"echo", "image":"img:latest", "executionMode":"DEPLOYMENT", "maxRetries":0});
    let (registered, (runtime, port)) = tokio::join!(post_function(api, &spec), serve_runtime);
    assert_eq!(registered.status, 201, "{registered:?}");
    assert_eq!(
        request(api, "POST", INVOKE, &json_headers(), br#"{"input":1}"#)
            .await
            .status,
        200
    );
    stop(process).await;

    let saved: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
    let objects = &saved["functions"][0]["deploymentMetadata"]["deploymentObjects"];
    assert_eq!(
        objects["containerRuntimeAdapter"],
        active_cli.to_str().unwrap()
    );
    let mut legacy = saved.clone();
    legacy["functions"][0]["deploymentMetadata"]["deploymentObjects"]
        .as_object_mut()
        .unwrap()
        .remove("containerRuntimeAdapter");
    for rejected_catalog in [&saved, &legacy] {
        catalog.write(&rejected_catalog.to_string());
        let (process, api, management) = spawn(&other_cli);
        wait_until_ready(management).await;
        let denied = request(api, "DELETE", FUNCTION, &[], &[]).await;
        assert_eq!(denied.status, 503, "{denied:?}");
        assert_eq!(denied.json()["error"], "SERVICE_UNAVAILABLE");
        assert!(
            denied.json()["message"]
                .as_str()
                .unwrap()
                .contains("runtime adapter")
        );
        stop(process).await;
        assert_eq!(
            &serde_json::from_slice::<Value>(&catalog.bytes()).unwrap(),
            rejected_catalog
        );
    }
    assert_eq!(
        fs::read_to_string(other_dir.join("argv.log")).unwrap(),
        "version\x1f\nversion\x1f\n"
    );

    catalog.write(&saved.to_string());
    let prefix = objects["containerNamePrefix"].as_str().unwrap();
    let running = format!("cli-replica\t{prefix}-r1\trunning\n");
    let binding = format!("127.0.0.1:{port}\n");
    script_responses(
        &active_dir,
        5,
        &[
            "",
            &running,
            &binding,
            r#"{"Image":"img:latest","Env":["TIMEOUT_MS=30000"]}"#,
            &running,
            &binding,
            "",
        ],
    );
    let (process, api, management) = spawn(&active_cli);
    wait_until_ready(management).await;
    assert_eq!(
        request(api, "POST", INVOKE, &json_headers(), br#"{"input":2}"#)
            .await
            .status,
        200
    );
    assert_eq!(request(api, "DELETE", FUNCTION, &[], &[]).await.status, 204);
    stop(process).await;
    let argv = fs::read_to_string(active_dir.join("argv.log")).unwrap();
    assert_eq!(
        argv.lines()
            .filter(|line| line.starts_with("create\x1f"))
            .count(),
        1
    );
    assert!(
        argv.lines()
            .any(|line| line == "rm\x1f-f\x1fcli-replica\x1f")
    );
    assert_eq!(runtime.invoke_count(), 2);
    runtime.shutdown().await;
}

#[cfg(all(target_os = "linux", feature = "container-deployment-provider"))]
#[tokio::test]
async fn binary_docker_publishes_and_restores_a_loopback_function() {
    docker_loopback_publication(false).await;
}

#[cfg(all(target_os = "linux", feature = "container-deployment-provider"))]
#[tokio::test]
async fn binary_docker_publishes_and_restores_a_loopback_one_shot() {
    docker_loopback_publication(true).await;
}

#[cfg(all(target_os = "linux", feature = "container-deployment-provider"))]
async fn docker_loopback_publication(one_shot: bool) {
    use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};
    use one_shot_runtime::OneShotRuntime;

    const PREFIX: &str = "nanofaas-echo-092c79e8f80e559e";
    const INVOKE: &str = "/v1/functions/echo:invoke";
    let daemon = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
        ResponseSpec::json(201, r#"{"Id":"host-replica"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let catalog = TempCatalog::new("docker-host-publication");
    let bind_ip = std::net::Ipv4Addr::new(127, 0, 0, if one_shot { 37 } else { 1 });
    let spawn = |daemon: &FakeDocker| {
        let host = format!("unix://{}", daemon.socket().display());
        let (api, management) = free_addr_pair();
        let mut args = persistent_args(api, management, &catalog.path);
        args.push("--nanofaas.container-local.runtime-adapter=docker-java".to_owned());
        if one_shot {
            args.push(format!("--nanofaas.container-local.bind-host={bind_ip}"));
        }
        let process = ServerProcess::spawn_binary(
            Path::new(common::process::BINARY),
            &args,
            &[("DOCKER_HOST", &host)],
        );
        (process, api, management)
    };

    let (process, api, management) = spawn(&daemon);
    wait_until_ready(management).await;
    let spec = json!({
        "name":"echo", "image":"nanofaas/echo:1", "executionMode":"DEPLOYMENT",
        "maxRetries":0, "concurrency":1, "imagePullSecrets":[],
        "resources":{"limits":{"memoryMiB":256}},
        "env":{"NANOFAAS_ONE_SHOT_PROFILE":one_shot.to_string()}
    });
    let mut unsupported = spec.clone();
    unsupported["imagePullSecrets"] = json!(["registry-secret"]);
    let engine_requests = daemon.requests().len();
    let rejected = post_function(api, &unsupported).await;
    assert_eq!(rejected.status, 400, "{rejected:?}");
    let error: Value = serde_json::from_slice(&rejected.body).unwrap();
    assert_eq!(
        error,
        json!({
            "error":"BAD_REQUEST",
            "message":"imagePullSecrets are not supported by the Docker provider"
        })
    );
    assert_eq!(daemon.requests().len(), engine_requests);
    let serve_runtime = async {
        let port = tokio::time::timeout(WAIT, async {
            loop {
                if let Some(create) = daemon
                    .requests()
                    .into_iter()
                    .find(|request| request.path.contains("/containers/create?"))
                {
                    let body: Value = serde_json::from_slice(&create.body).unwrap();
                    let host = &body["HostConfig"];
                    let binding = &host["PortBindings"]["8080/tcp"][0];
                    assert_eq!(binding["HostIp"], bind_ip.to_string());
                    assert!(host.get("NetworkMode").is_none());
                    assert_eq!(host["Memory"], 256 * 1024 * 1024);
                    assert!(
                        host.get("MemorySwap").is_none(),
                        "omitting strict-memory must leave Docker's swap policy unset"
                    );
                    let port: u16 = binding["HostPort"].as_str().unwrap().parse().unwrap();
                    assert_ne!(port, 0);
                    break port;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Engine received container create");
        let runtime = OneShotRuntime::start_at(SocketAddr::from((bind_ip, port))).await;
        runtime.allow_response();
        runtime.allow_release();
        (runtime, port)
    };
    let (registered, (runtime, port)) = tokio::join!(post_function(api, &spec), serve_runtime);
    assert_eq!(registered.status, 201, "{registered:?}");
    assert!(registered.json()["endpointUrl"].is_null());
    assert!(runtime.paths().iter().any(|path| path == "/health"));
    let invoked = request(api, "POST", INVOKE, &json_headers(), br#"{"input":1}"#).await;
    assert_eq!(invoked.status, 200, "{invoked:?}");
    stop(process).await;

    // Older versions accepted Docker registrations with unused pull secrets.
    let mut existing: Value =
        serde_json::from_slice(&std::fs::read(&catalog.path).unwrap()).unwrap();
    existing["functions"][0]["spec"]["imagePullSecrets"] = json!(["legacy-secret"]);
    std::fs::write(&catalog.path, serde_json::to_vec(&existing).unwrap()).unwrap();

    let original_target = existing["functions"][0]["deploymentMetadata"]["deploymentObjects"]
        ["invocationTargetInstance"].clone();
    assert!(original_target.is_string());
    let original_paths = runtime.paths();

    let restored_runtime = OneShotRuntime::start_at(SocketAddr::from((bind_ip, 0))).await;
    restored_runtime.allow_response();
    restored_runtime.allow_release();
    assert_ne!(restored_runtime.addr.port(), port);
    let running = json!([{
        "Id":"host-replica", "Names":[format!("/{PREFIX}-r1")], "State":"running",
        "Ports":[{"IP":bind_ip.to_string(), "PrivatePort":8080, "PublicPort":restored_runtime.addr.port(), "Type":"tcp"}]
    }]);
    let daemon = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, running.to_string()),
        ResponseSpec::inspected_timeout(30_000),
        ResponseSpec::json(200, running.to_string()),
        ResponseSpec::empty(204),
    ])
    .await;
    let (process, api, management) = spawn(&daemon);
    wait_until_ready(management).await;
    let invoked = request(api, "POST", INVOKE, &json_headers(), br#"{"input":2}"#).await;
    assert_eq!(invoked.status, 200, "{invoked:?}");
    let existing: Value = serde_json::from_slice(&std::fs::read(&catalog.path).unwrap()).unwrap();
    assert_eq!(
        existing["functions"][0]["spec"]["imagePullSecrets"],
        json!(["legacy-secret"])
    );
    let objects = &existing["functions"][0]["deploymentMetadata"]["deploymentObjects"];
    assert_eq!(objects["containerNamePrefix"], PREFIX);
    assert_ne!(objects["invocationTargetInstance"], original_target);
    let restored = request(api, "GET", "/v1/functions/echo", &[], &[]).await;
    assert_eq!(restored.status, 200);
    assert!(restored.json()["endpointUrl"].is_null());
    assert_eq!(
        request(api, "DELETE", "/v1/functions/echo", &[], &[])
            .await
            .status,
        204
    );
    stop(process).await;
    assert!(
        daemon
            .requests()
            .iter()
            .all(|request| !request.path.contains("/containers/create?"))
    );
    assert!(
        daemon
            .requests()
            .iter()
            .any(|request| request.method == "DELETE"
                && request.path == "/v1.44/containers/host-replica?force=1")
    );
    assert_eq!(runtime.invoke_count(), 1);
    assert_eq!(runtime.paths(), original_paths);
    assert_eq!(restored_runtime.invoke_count(), 1);
    let restored_paths = restored_runtime.paths();
    assert!(restored_paths.iter().any(|path| path == "/health"));
    if one_shot {
        assert!(
            restored_paths
                .iter()
                .any(|path| path.starts_with("/runtime/executions/"))
        );
    }
    restored_runtime.shutdown().await;
    runtime.shutdown().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires the Docker provider build and isolated named-network hosts entries"]
async fn binary_docker_partial_scaling_keeps_survivors_and_retries_only_missing_work() {
    use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};
    use http_pool_fixture::{Fixture as Runtime, Mode};

    const REPLICAS: &str = "/v1/functions/echo/replicas";
    let pull = || ResponseSpec::json(200, r#"{"status":"Pulled"}"#);
    let create = |id| ResponseSpec::json(201, json!({"Id":id}).to_string());
    let done = || ResponseSpec::empty(204);
    let fake = FakeDocker::start(vec![
        version_response(),
        pull(),
        create("id-1"),
        done(),
        pull(),
        create("id-2"),
        done(),
        ResponseSpec::json(500, r#"{"message":"cannot create replica 3"}"#),
        pull(),
        create("id-3"),
        done(),
        done(),
        ResponseSpec::json(500, r#"{"message":"cannot remove replica 2"}"#),
        done(),
        ResponseSpec::json(500, r#"{"message":"cannot remove replica 1"}"#),
        done(),
    ])
    .await;
    let mut runtimes = Vec::new();
    for host in 37..=39 {
        runtimes.push(
            Runtime::start_at(Mode::Normal, SocketAddr::from(([127, 0, 0, host], 8080))).await,
        );
    }
    let invoke_counts = || {
        runtimes
            .iter()
            .map(|runtime| {
                runtime
                    .paths()
                    .iter()
                    .filter(|path| path.as_str() == "/invoke")
                    .count()
            })
            .collect::<Vec<_>>()
    };
    let catalog = TempCatalog::new("managed-docker-partial-scale");
    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    args.extend([
        "--nanofaas.container-local.runtime-adapter=docker-java".to_owned(),
        "--nanofaas.container-local.network-name=probe-network".to_owned(),
    ]);
    let docker_host = format!("unix://{}", fake.socket().display());
    let process = ServerProcess::spawn_binary(
        Path::new(common::process::BINARY),
        &args,
        &[("DOCKER_HOST", &docker_host)],
    );
    wait_until_ready(management).await;
    let registered = post_function(
        api,
        &json!({
            "name":"echo", "image":"nanofaas/echo:1", "executionMode":"DEPLOYMENT", "maxRetries":0,
        }),
    )
    .await;
    assert_eq!(registered.status, 201, "{registered:?}");
    let metadata = || {
        let catalog: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
        catalog["functions"][0]["deploymentMetadata"].clone()
    };
    let original_target = metadata()["deploymentObjects"]["invocationTargetInstance"].clone();
    assert!(original_target.is_string());

    for (desired, response_code, ready) in [
        (3, 500, 2),
        (3, 200, 3),
        (1, 500, 2),
        (1, 200, 1),
        (0, 500, 1),
        (0, 200, 0),
    ] {
        let body = serde_json::to_vec(&json!({"replicas":desired})).unwrap();
        let scaled = request(api, "PUT", REPLICAS, &json_headers(), &body).await;
        assert_eq!(scaled.status, response_code, "{scaled:?}");
        if response_code == 500 {
            assert_eq!(scaled.json()["error"], "INTERNAL_ERROR");
        }
        let status = request(api, "GET", REPLICAS, &[], &[]).await;
        assert_eq!(status.status, 200, "{status:?}");
        assert_eq!(
            status.json(),
            json!({"name":"echo","desiredReplicas":desired,"readyReplicas":ready})
        );
        let persisted = metadata();
        assert_eq!(persisted["desiredReplicas"], desired);
        assert_eq!(
            persisted["deploymentObjects"]["invocationTargetInstance"],
            original_target
        );

        if ready == 0 {
            continue;
        }
        let previous = invoke_counts();
        for _ in 0..6 {
            let invoked = request(
                api,
                "POST",
                "/v1/functions/echo:invoke",
                &json_headers(),
                br#"{"input":1}"#,
            )
            .await;
            assert_eq!(invoked.status, 200, "{invoked:?}");
        }
        let current = invoke_counts();
        for (index, (&old, &new)) in previous.iter().zip(&current).enumerate() {
            assert_eq!(
                new > old,
                index < ready as usize,
                "r{} at target {desired}",
                index + 1
            );
        }
        assert_eq!(
            current.iter().sum::<usize>() - previous.iter().sum::<usize>(),
            6
        );
    }

    stop(process).await;
    let requests = fake.requests();
    let container_changes: Vec<_> = requests
        .iter()
        .filter(|request| request.path.contains("/containers/"))
        .map(|request| (request.method.as_str(), request.path.as_str()))
        .collect();
    assert_eq!(
        container_changes,
        [
            (
                "POST",
                "/v1.44/containers/create?name=nanofaas-echo-092c79e8f80e559e-r1"
            ),
            ("POST", "/v1.44/containers/id-1/start"),
            (
                "POST",
                "/v1.44/containers/create?name=nanofaas-echo-092c79e8f80e559e-r2"
            ),
            ("POST", "/v1.44/containers/id-2/start"),
            (
                "POST",
                "/v1.44/containers/create?name=nanofaas-echo-092c79e8f80e559e-r3"
            ),
            (
                "POST",
                "/v1.44/containers/create?name=nanofaas-echo-092c79e8f80e559e-r3"
            ),
            ("POST", "/v1.44/containers/id-3/start"),
            ("DELETE", "/v1.44/containers/id-3?force=1"),
            ("DELETE", "/v1.44/containers/id-2?force=1"),
            ("DELETE", "/v1.44/containers/id-2?force=1"),
            ("DELETE", "/v1.44/containers/id-1?force=1"),
            ("DELETE", "/v1.44/containers/id-1?force=1"),
        ]
    );
    for runtime in runtimes {
        runtime.shutdown().await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires the Docker provider build and isolated named-network hosts entries"]
async fn binary_docker_retries_a_partial_timeout_patch_and_recovers_after_restart() {
    use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};
    use http_pool_fixture::{Fixture as Runtime, Mode};

    const PREFIX: &str = "nanofaas-echo-092c79e8f80e559e";
    const FUNCTION: &str = "/v1/functions/echo";
    const REPLICAS: &str = "/v1/functions/echo/replicas";
    let server_binary = std::env::var_os("NANOFAAS_MEASURE_DOCKER_BINARY")
        .map_or_else(|| PathBuf::from(common::process::BINARY), PathBuf::from);
    let (respond, responses_enabled) = tokio::sync::watch::channel(true);
    let mut runtimes = Vec::new();
    for host in 37..=39 {
        runtimes.push(
            Runtime::start_at(
                Mode::Hold(responses_enabled.clone()),
                SocketAddr::from(([127, 0, 0, host], 8080)),
            )
            .await,
        );
    }

    let invokes_seen = || {
        runtimes
            .iter()
            .map(|runtime| {
                runtime
                    .paths()
                    .iter()
                    .filter(|path| path.as_str() == "/invoke")
                    .count()
            })
            .sum::<usize>()
    };

    for restart in [false, true] {
        let pull = || ResponseSpec::json(200, r#"{"status":"Pulled"}"#);
        let create = |id| ResponseSpec::json(201, json!({"Id":id}).to_string());
        let done = || ResponseSpec::empty(204);
        let mut responses = vec![
            version_response(),
            pull(),
            create("initial-1"),
            done(),
            pull(),
            create("initial-2"),
            done(),
            create("initial-3"),
            done(),
            pull(),
            done(),
            create("updated-3"),
            done(),
            done(),
            create("failed-2"),
            ResponseSpec::empty(500),
            done(),
        ];
        if restart {
            responses.extend([
                version_response(),
                ResponseSpec::json(
                    200,
                    json!([
                        {"Id":"initial-1","Names":[format!("/{PREFIX}-r1")],"State":"running"},
                        {"Id":"updated-3","Names":[format!("/{PREFIX}-r3")],"State":"running"}
                    ])
                    .to_string(),
                ),
                ResponseSpec::inspected_timeout(500),
                ResponseSpec::inspected_timeout(5000),
                done(),
                pull(),
                create("updated-1"),
                done(),
                create("updated-2"),
                done(),
            ]);
        } else {
            responses.extend([
                pull(),
                create("updated-2"),
                done(),
                done(),
                create("updated-1"),
                done(),
            ]);
        }
        let fake = FakeDocker::start(responses).await;
        let catalog = TempCatalog::new("managed-docker-rolling");
        let docker_host = format!("unix://{}", fake.socket().display());
        let spawn = || {
            let (api, management) = free_addr_pair();
            let mut args = persistent_args(api, management, &catalog.path);
            args.extend([
                "--nanofaas.container-local.runtime-adapter=docker-java".to_owned(),
                "--nanofaas.container-local.network-name=probe-network".to_owned(),
            ]);
            (
                ServerProcess::spawn_binary(
                    &server_binary,
                    &args,
                    &[("DOCKER_HOST", &docker_host)],
                ),
                api,
                management,
            )
        };
        let (process, api, management) = spawn();
        wait_until_ready(management).await;
        let registered = post_function(api, &json!({
            "name":"echo", "image":"nanofaas/echo:1", "executionMode":"DEPLOYMENT","maxRetries":0,"timeoutMs":500
        })).await;
        assert_eq!(registered.status, 201, "{registered:?}");
        let scaled = request(api, "PUT", REPLICAS, &json_headers(), br#"{"replicas":3}"#).await;
        assert_eq!(scaled.status, 200, "{scaled:?}");

        let before_timeout = invokes_seen();
        respond.send_replace(false);
        let expired = tokio::time::timeout(
            Duration::from_secs(2),
            request(
                api,
                "POST",
                "/v1/functions/echo:invoke",
                &json_headers(),
                br#"{"input":1}"#,
            ),
        )
        .await
        .expect("the original HTTP budget still applies after scale-up");
        respond.send_replace(true);
        assert!(
            invokes_seen() > before_timeout,
            "runtime received the timed out invocation"
        );
        assert_eq!(expired.status, 408, "{expired:?}");
        assert_eq!(expired.json()["status"], "timeout");

        let before = fake.requests().len();
        let concurrency = request(
            api,
            "PATCH",
            FUNCTION,
            &json_headers(),
            br#"{"concurrency":2}"#,
        )
        .await;
        assert_eq!(concurrency.status, 200, "{concurrency:?}");
        assert_eq!(
            fake.requests().len(),
            before,
            "concurrency does not restart containers"
        );

        let patch = br#"{"timeoutMs":5000,"concurrency":4}"#;
        let failed = request(api, "PATCH", FUNCTION, &json_headers(), patch).await;
        assert_eq!(failed.status, 500, "{failed:?}");
        let status = request(api, "GET", REPLICAS, &[], &[]).await;
        assert_eq!(
            status.json(),
            json!({"name":"echo","desiredReplicas":3,"readyReplicas":2})
        );
        let json_before: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
        let target = &json_before["functions"][0]["deploymentMetadata"]["deploymentObjects"]["invocationTargetInstance"];
        assert_eq!(json_before["functions"][0]["spec"]["timeoutMs"], 5000);
        assert_eq!(json_before["functions"][0]["spec"]["concurrency"], 4);

        let (process, api) = if restart {
            stop(process).await;
            let (process, api, management) = spawn();
            wait_until_ready(management).await;
            (process, api)
        } else {
            let repaired = request(api, "PATCH", FUNCTION, &json_headers(), patch).await;
            assert_eq!(repaired.status, 200, "{repaired:?}");
            let json_after: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
            assert_eq!(
                &json_after["functions"][0]["deploymentMetadata"]["deploymentObjects"]["invocationTargetInstance"],
                target
            );
            (process, api)
        };

        let recovered = request(api, "GET", REPLICAS, &[], &[]).await;
        assert_eq!(recovered.status, 200, "{recovered:?}");
        assert_eq!(
            recovered.json(),
            json!({"name":"echo","desiredReplicas":3,"readyReplicas":3})
        );
        let count = fake.requests().len();
        let repeated = request(api, "PATCH", FUNCTION, &json_headers(), patch).await;
        assert_eq!(repeated.status, 200, "{repeated:?}");
        assert_eq!(fake.requests().len(), count);
        let before_invoke = invokes_seen();
        respond.send_replace(false);
        let mut invocation = tokio::spawn(async move {
            request(
                api,
                "POST",
                "/v1/functions/echo:invoke",
                &json_headers(),
                br#"{"input":1}"#,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while invokes_seen() == before_invoke {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("runtime received the invocation");
        assert!(
            tokio::time::timeout(Duration::from_millis(750), &mut invocation)
                .await
                .is_err(),
            "old 500 ms function budget cut the held invocation"
        );
        respond.send_replace(true);
        let invoked = tokio::time::timeout(Duration::from_secs(2), invocation)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(invoked.status, 200, "{invoked:?}");
        stop(process).await;

        let requests = fake.requests();
        let deletes: Vec<_> = requests
            .iter()
            .filter(|item| item.method == "DELETE")
            .map(|item| item.path.as_str())
            .collect();
        assert_eq!(
            deletes,
            [
                "/v1.44/containers/initial-3?force=1",
                "/v1.44/containers/initial-2?force=1",
                "/v1.44/containers/failed-2?force=1",
                "/v1.44/containers/initial-1?force=1",
            ]
        );
        let creates: Vec<_> = requests
            .iter()
            .skip(before)
            .filter(|item| item.path.starts_with("/v1.44/containers/create?"))
            .collect();
        let order = if restart { [3, 2, 1, 2] } else { [3, 2, 2, 1] };
        assert_eq!(creates.len(), order.len());
        for (request, index) in creates.into_iter().zip(order) {
            assert!(request.path.ends_with(&format!("name={PREFIX}-r{index}")));
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert!(
                body["Env"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("TIMEOUT_MS=5000"))
            );
        }
    }

    for runtime in runtimes {
        runtime.shutdown().await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires the Docker provider build and isolated named-network hosts entries"]
async fn binary_docker_holds_a_named_network_one_shot_after_an_early_callback() {
    use docker_engine_fixture::{FakeDocker, ResponseSpec, version_response};
    use one_shot_runtime::OneShotRuntime;

    const PREFIX: &str = "nanofaas-echo-092c79e8f80e559e";
    const INVOKE: &str = "/v1/functions/echo:invoke";
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(200, r#"{"status":"Pulled"}"#),
        ResponseSpec::json(201, r#"{"Id":"engine-one"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = OneShotRuntime::start_at(SocketAddr::from(([127, 0, 0, 37], 8080))).await;
    let catalog = TempCatalog::new("one-shot-docker");
    let docker_host = format!("unix://{}", fake.socket().display());
    let measurement_binary = std::env::var_os("NANOFAAS_MEASURE_DOCKER_BINARY").map(PathBuf::from);
    let server_binary = measurement_binary
        .as_deref()
        .unwrap_or_else(|| Path::new(common::process::BINARY));
    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    args.extend([
        "--nanofaas.container-local.runtime-adapter=docker-java".to_owned(),
        "--nanofaas.container-local.network-name=probe-network".to_owned(),
    ]);
    let process =
        ServerProcess::spawn_binary(server_binary, &args, &[("DOCKER_HOST", &docker_host)]);
    wait_until_ready(management).await;

    let registered = post_function(
        api,
        &json!({
            "name":"echo",
            "image":"nanofaas/echo:1",
            "executionMode":"DEPLOYMENT",
            "maxRetries":0, "concurrency":1,
            "env":{"NANOFAAS_ONE_SHOT_PROFILE":"true"}
        }),
    )
    .await;
    assert_eq!(registered.status, 201, "{registered:?}");
    assert_eq!(registered.json()["deploymentBackend"], "container-local");
    let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
    assert_eq!(
        stored["functions"][0]["deploymentMetadata"]["deploymentObjects"]["containerNamePrefix"],
        PREFIX
    );

    let first = tokio::spawn(async move {
        request(api, "POST", INVOKE, &json_headers(), br#"{"input":1}"#).await
    });
    let execution_id = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(execution_id) = runtime.first_execution() {
                break execution_id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first invocation reached the runtime");
    assert!(!execution_id.is_empty());

    let callback = request(
        api,
        "POST",
        &format!("/v1/internal/executions/{execution_id}:complete"),
        &json_headers(),
        br#"{"success":true,"output":"early-callback","statusCode":200}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{callback:?}");
    let first = tokio::time::timeout(WAIT, first).await.unwrap().unwrap();
    assert_eq!(first.status, 200, "{first:?}");
    assert_eq!(first.json()["output"], "early-callback");

    let occupied = request(api, "POST", INVOKE, &json_headers(), br#"{"input":2}"#).await;
    assert_eq!(occupied.status, 429, "{occupied:?}");
    assert_eq!(runtime.invoke_count(), 1);

    // Completing HTTP frees the transport capacity. The ACTIVE receipt still
    // prevents another request from entering the one-shot runtime.
    runtime.allow_response();
    let occupied = tokio::time::timeout(WAIT, async {
        loop {
            let response = request(api, "POST", INVOKE, &json_headers(), br#"{"input":2}"#).await;
            if response.status != 429 {
                break response;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the logical callback must not hold transport capacity");
    assert_eq!(occupied.status, 503, "{occupied:?}");
    assert_eq!(
        occupied.json()["error"]["code"],
        "RUNTIME_HANDLER_SATURATED"
    );
    assert_eq!(runtime.invoke_count(), 1);

    runtime.allow_release();
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let retried = request(api, "POST", INVOKE, &json_headers(), br#"{"input":2}"#).await;
        if retried.status == 200 {
            break;
        }
        assert_eq!(retried.status, 503, "{retried:?}");
        assert!(
            std::time::Instant::now() < deadline,
            "the observer must release the slot before the retry deadline"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(runtime.invoke_count(), 2);

    let deleted = request(api, "DELETE", "/v1/functions/echo", &[], &[]).await;
    assert_eq!(deleted.status, 204, "{deleted:?}");
    if measurement_binary.is_some() {
        let status_path = PathBuf::from(format!("/proc/{}/status", process.pid()));
        println!(
            "{}",
            json!({
                "scenario": "docker-one-shot-early-callback",
                "kernelHwmKiB": memory_kib(&status_path, "VmHWM:")
            })
        );
    }
    let runtime_paths = runtime.paths();
    stop(process).await;
    runtime.shutdown().await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 6, "{requests:?}");
    assert!(
        requests[4].path.starts_with("/v1.44/containers/json?"),
        "DELETE must inspect the owned inventory before removal"
    );
    assert_eq!(requests[5].path, "/v1.44/containers/engine-one?force=1");
    assert!(
        runtime_paths
            .iter()
            .any(|path| path.starts_with("/runtime/executions/")),
        "{runtime_paths:?}"
    );
}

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

    #[cfg(not(feature = "k8s-deployment-provider"))]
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
async fn function_patch_logs_only_the_applied_update_as_one_record() {
    let name = "first\r\nsecond\u{0085}third\u{2028}fourth\u{2029}fifth";
    let route_name = "first%0D%0Asecond%C2%85third%E2%80%A8fourth%E2%80%A9fifth";
    let expected = r"Updated function first\r\nsecond\u0085third\u2028fourth\u2029fifth (concurrency=2, timeoutMs=1500, maxRetries=0)";
    for (format, persistent) in [("text", false), ("json", true)] {
        let catalog = TempCatalog::new("function-patch-logging");
        let (api, management) = free_addr_pair();
        let args = if persistent {
            persistent_args(api, management, &catalog.path)
        } else {
            common::process::volatile_args(api, management)
        };
        let mut process = ServerProcess::spawn(&args, &[("NANOFAAS_LOG_FORMAT", format)]);
        wait_until_ready(management).await;
        let registered = post_function(
            api,
            &json!({
                "name":name, "image":"img", "executionMode":"ECHO",
                "timeoutMs":1500, "maxRetries":0,
            }),
        )
        .await;
        assert_eq!(registered.status, 201);
        for (concurrency, expected_status) in [(2, 200), (2, 200), (0, 400)] {
            let patched =
                patch_function(api, route_name, &json!({"concurrency":concurrency})).await;
            assert_eq!(patched.status, expected_status, "{patched:?}");
        }
        process.sigterm();
        let output = process.wait(WAIT).await;
        assert!(output.status.success());
        let stdout = std::str::from_utf8(&output.stdout).unwrap();
        assert_eq!(stdout.lines().count(), 1, "{stdout}");
        assert!(!stdout.contains(['\r', '\u{0085}', '\u{2028}', '\u{2029}']));
        if format == "json" {
            let event: Value = serde_json::from_str(stdout).unwrap();
            assert_eq!(event["level"], "INFO");
            assert_eq!(
                event["logger"],
                "it.unimib.datai.nanofaas.controlplane.registry.FunctionService"
            );
            assert_eq!(event["message"], expected);
        } else {
            assert!(stdout.trim_end().ends_with(expected), "{stdout}");
        }
    }
}

#[tokio::test]
async fn an_hpa_that_cannot_see_its_metric_is_reported_at_every_registration_and_restart() {
    let catalog = TempCatalog::new("hidden-hpa-metric");
    let hidden = "--management.metrics.enable.function_dispatch_total=false";
    let expected = "Function scaled scales on rps through the HPA, which cannot see \
        function_dispatch_total: set management.metrics.enable.function_dispatch_total=true";
    for restarted in [false, true] {
        let (api, management) = free_addr_pair();
        let mut args = persistent_args(api, management, &catalog.path);
        args.push(hidden.into());
        let mut process = ServerProcess::spawn(&args, &[("NANOFAAS_LOG_FORMAT", "json")]);
        wait_until_ready(management).await;
        if !restarted {
            let body = json!({
                "name":"scaled", "image":"img", "executionMode":"ECHO",
                "scalingConfig":{"strategy":"HPA","minReplicas":1,"maxReplicas":2,
                    "metrics":[{"type":"rps","target":"5"}]},
            });
            assert_eq!(post_function(api, &body).await.status, 201);
            let patched = patch_function(api, "scaled", &json!({"concurrency":2})).await;
            assert_eq!(patched.status, 200, "{patched:?}");
        }
        process.sigterm();
        let output = process.wait(WAIT).await;
        assert!(output.status.success());
        let times = if restarted { 1 } else { 2 };
        assert_eq!(logged_warnings(&output.stdout), vec![expected; times]);
    }
}

fn logged_warnings(stdout: &[u8]) -> Vec<String> {
    std::str::from_utf8(stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["level"] == "WARN")
        .map(|event| event["message"].as_str().unwrap().to_owned())
        .collect()
}

/// The functions that scale through the HPA are the ones a cluster out of reach hides.
#[cfg(not(feature = "k8s-deployment-provider"))]
#[tokio::test]
async fn an_unavailable_function_is_reported_too_when_its_hpa_cannot_see_the_metric() {
    let catalog = TempCatalog::new("hidden-hpa-metric-unavailable");
    catalog.write(&managed_catalog().replace(
        r#""scalingConfig":null"#,
        r#""scalingConfig":{"strategy":"HPA","minReplicas":1,"maxReplicas":2,
            "metrics":[{"type":"rps","target":"5"}]}"#,
    ));
    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    args.push("--management.metrics.enable.all=false".into());
    let mut process = ServerProcess::spawn(&args, &[("NANOFAAS_LOG_FORMAT", "json")]);
    wait_until_ready(management).await;
    process.sigterm();
    let output = process.wait(WAIT).await;
    assert!(output.status.success());
    let warnings = logged_warnings(&output.stdout);
    let expected = "Function managed scales on rps through the HPA";
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].starts_with(expected), "{warnings:?}");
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
            "concurrencyControl":{"mode":"BUDGETED","weight":0.75}}
    });
    let response = post_function(api, &body).await;
    assert_eq!(response.status, 201, "{}", response.text());
    let created = response.json();
    assert_eq!(
        created["scalingConfig"]["concurrencyControl"]["weight"],
        0.75
    );
    let original = fs::metadata(&catalog.path).unwrap().ino();

    let patched = patch_function(
        api,
        "patched",
        &json!({"concurrency":5,"concurrencyControl":{"mode":"STATIC_PER_POD","targetInFlightPerPod":6}}),
    )
    .await;
    assert_eq!(patched.status, 200, "{}", patched.text());
    let patched_file = fs::metadata(&catalog.path).unwrap().ino();
    assert_ne!(
        patched_file, original,
        "a real PATCH replaces the catalog file"
    );
    let before = catalog.bytes();
    let noop = patch_function(api, "patched", &json!({"concurrency":5})).await;
    assert_eq!(noop.status, 200, "{}", noop.text());
    assert_eq!(
        fs::metadata(&catalog.path).unwrap().ino(),
        patched_file,
        "an equal PATCH must keep the same file"
    );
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
    let control = &function["scalingConfig"]["concurrencyControl"];
    assert_eq!(control["mode"], "STATIC_PER_POD");
    assert_eq!(control["minTargetInFlightPerPod"], 1);
    assert_eq!(control["maxTargetInFlightPerPod"], 8);
    assert_eq!(
        function["scalingConfig"]["concurrencyControl"]["targetInFlightPerPod"],
        6
    );
    assert!(function["scalingConfig"]["concurrencyControl"]["weight"].is_null());
    stop(second).await;
}

#[tokio::test]
async fn get_retains_degraded_function_metadata_after_catalog_save_and_restart() {
    let catalog = TempCatalog::new("degraded-deployment");
    let endpoint = "http://127.0.0.1:1/degraded";
    let reason = "Provider unavailable for echo in the restored catalog";
    catalog.write(
        &json!({
            "schemaVersion": 1,
            "functions": [{
                "spec": external_body("echo", "http://127.0.0.1:1/invoke"),
                "deploymentMetadata": {
                    "requestedExecutionMode": "DEPLOYMENT",
                    "effectiveExecutionMode": "EXTERNAL",
                    "degradationReason": reason,
                    "effectiveEndpointUrl": endpoint,
                    "deploymentObjects": {}
                }
            }]
        })
        .to_string(),
    );

    for rewrite_catalog in [true, false] {
        let before_start = catalog.bytes();
        let (server, api, _management) = start(&catalog).await;
        let response = request(api, "GET", "/v1/functions/echo", &[], &[]).await;
        assert_eq!(response.status, 200, "{}", response.text());
        let function = response.json();
        assert_eq!(function["name"], "echo");
        assert_eq!(function["requestedExecutionMode"], "DEPLOYMENT");
        assert_eq!(function["effectiveExecutionMode"], "EXTERNAL");
        assert_eq!(function["endpointUrl"], endpoint);
        assert_eq!(function["degradationReason"], reason);
        assert!(function.get("deploymentBackend").is_none());
        assert!(function.get("deploymentObjects").is_none());

        assert_eq!(
            catalog.bytes(),
            before_start,
            "GET must not rewrite the catalog"
        );

        if rewrite_catalog {
            let response = post_function(api, &external_body("unrelated", endpoint)).await;
            assert_eq!(response.status, 201, "{}", response.text());
            let saved: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
            assert_eq!(saved["functions"].as_array().unwrap().len(), 2);
        }
        stop(server).await;
    }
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

#[cfg(not(feature = "k8s-deployment-provider"))]
#[tokio::test]
async fn an_unknown_backend_id_that_java_keeps_cannot_be_forgotten_by_delete() {
    let catalog = TempCatalog::new("unknown-nonbreaking-backend");
    catalog.write(&managed_catalog().replace(
        r#""deploymentBackend":"k8s""#,
        r#""deploymentBackend":"\u00a0""#,
    ));
    let before = catalog.bytes();
    let (server, api, _management) = start(&catalog).await;
    let removed = request(api, "DELETE", "/v1/functions/managed", &[], &[]).await;
    assert_eq!(removed.status, 503, "{}", removed.text());
    assert_eq!(removed.json()["error"], "SERVICE_UNAVAILABLE");
    assert_eq!(catalog.bytes(), before);
    stop(server).await;
}

#[cfg(not(feature = "k8s-deployment-provider"))]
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
    let responses = [
        post_function(api, &external_body("blocked", "http://127.0.0.1:1/")).await,
        request(
            api,
            "PATCH",
            "/v1/functions/kept",
            &[("Content-Type".into(), "application/json".into())],
            br#"{"concurrency":2}"#,
        )
        .await,
        request(api, "DELETE", "/v1/functions/kept", &[], &[]).await,
    ];
    fs::set_permissions(directory, fs::Permissions::from_mode(0o755))
        .expect("restore the catalog directory permissions");
    for (method, blocked) in ["POST", "PATCH", "DELETE"].into_iter().zip(responses) {
        assert_eq!(blocked.status, 503, "{method}: {}", blocked.text());
        assert_eq!(blocked.header("content-type"), Some("application/json"));
        let error = blocked.json();
        assert_eq!(error["error"], "SERVICE_UNAVAILABLE");
        assert!(
            error["message"]
                .as_str()
                .unwrap()
                .starts_with("Function catalog could not be written: "),
            "{method}: {error}"
        );
    }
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
    assert_eq!(get_kept.json(), response.json());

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
#[cfg(not(feature = "k8s-deployment-provider"))]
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

#[cfg(any(feature = "k8s-deployment-provider", target_os = "linux"))]
#[path = "support/http_pool_fixture.rs"]
mod http_pool_fixture;
#[cfg(feature = "k8s-deployment-provider")]
#[path = "support/kubernetes_http_fixture.rs"]
mod kubernetes_http_fixture;

#[cfg(feature = "k8s-deployment-provider")]
fn write_loopback_kubeconfig(catalog: &TempCatalog, addr: SocketAddr) -> PathBuf {
    let kubeconfig = catalog.directory().join("kubeconfig.json");
    fs::write(&kubeconfig, json!({
            "apiVersion":"v1", "kind":"Config",
            "current-context":"local",
            "clusters":[{"name":"local","cluster":{"server":format!("http://{addr}")}}],
            "contexts":[{"name":"local","context":{"cluster":"local","user":"local","namespace":"client-context"}}],
            "users":[{"name":"local","user":{"token":"loopback-fixture"}}]
        }).to_string()).unwrap();
    kubeconfig
}

#[cfg(feature = "k8s-deployment-provider")]
async fn run_management_cli(cli: &Path, api: SocketAddr, home: &Path, args: &[&str]) -> Vec<u8> {
    let output = tokio::time::timeout(
        WAIT,
        tokio::process::Command::from(common::process::isolated_command(cli))
            .kill_on_drop(true)
            .env("HOME", home)
            .arg("--endpoint")
            .arg(format!("http://{api}"))
            .args(args)
            .output(),
    )
    .await
    .expect("CLI command timed out")
    .expect("launch CLI");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness() {
    run_binary_kubernetes_wake(KubernetesWakeCase::Readiness).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
#[ignore = "uses the production autoscaler idle window"]
async fn binary_kubernetes_scale_zero_round_trip() {
    run_binary_kubernetes_wake(KubernetesWakeCase::RoundTrip).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_wake_up_uses_the_configured_deadline() {
    run_binary_kubernetes_wake(KubernetesWakeCase::Timeout).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_wake_up_times_out_during_its_first_provider_read() {
    run_binary_kubernetes_wake(KubernetesWakeCase::FirstReadTimeout).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_wake_up_times_out_before_a_long_poll_interval() {
    run_binary_kubernetes_wake(KubernetesWakeCase::LongPollTimeout).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_autoscaler_exports_wide_ratio_and_retires_gauges() {
    run_binary_kubernetes_wake(KubernetesWakeCase::Metrics).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_fails_the_first_read_without_a_ready_observation() {
    run_binary_kubernetes_wake(KubernetesWakeCase::InitialReadFailure).await;
    run_binary_kubernetes_wake(KubernetesWakeCase::PreScaleReadFailure).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_wake_up_recovers_after_a_scale_write_failure() {
    run_binary_kubernetes_wake(KubernetesWakeCase::ScaleWriteFailure).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_holds_an_always_on_deployment_until_first_readiness() {
    run_binary_kubernetes_wake(KubernetesWakeCase::FirstReadinessInternal).await;
    run_binary_kubernetes_wake(KubernetesWakeCase::FirstReadinessHpa).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_skips_wake_up_for_unmanaged_functions() {
    run_binary_kubernetes_wake(KubernetesWakeCase::Unmanaged).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_skips_wake_up_after_removal_before_first_readiness() {
    run_binary_kubernetes_wake(KubernetesWakeCase::RemovedBeforeReadiness).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_warm_invocations_do_not_repeat_readiness_checks() {
    run_binary_kubernetes_wake(KubernetesWakeCase::WarmLoad).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_one_hundred_callers_share_the_held_wake_up() {
    run_binary_kubernetes_wake(KubernetesWakeCase::FanIn).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_wake_up_keeps_a_concurrent_replica_target() {
    run_binary_kubernetes_wake(KubernetesWakeCase::ConcurrentReplicaTarget).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_wake_up_preserves_a_higher_provider_target() {
    run_binary_kubernetes_wake(KubernetesWakeCase::HigherProviderTarget).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_wake_up_requires_a_new_attempt_after_remote_target_falls_to_zero() {
    run_binary_kubernetes_wake(KubernetesWakeCase::RemoteTargetFallsToZero).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_delete_cancels_the_waiter_before_replacement() {
    run_binary_kubernetes_wake(KubernetesWakeCase::ReplaceDuringReadiness).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_shutdown_closes_a_held_readiness_probe() {
    run_binary_kubernetes_wake(KubernetesWakeCase::ShutdownDuringReadiness).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_late_scale_completion_keeps_the_wake_up_timeout() {
    run_binary_kubernetes_wake(KubernetesWakeCase::ScaleCompletionAfterTimeout).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[tokio::test]
async fn binary_kubernetes_a_removed_wake_up_cannot_scale_a_cold_replacement() {
    run_binary_kubernetes_wake(KubernetesWakeCase::ReplaceColdTarget).await;
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum KubernetesWakeCase {
    Readiness,
    RoundTrip,
    Timeout,
    FirstReadTimeout,
    LongPollTimeout,
    Metrics,
    InitialReadFailure,
    PreScaleReadFailure,
    ScaleWriteFailure,
    FirstReadinessInternal,
    FirstReadinessHpa,
    Unmanaged,
    RemovedBeforeReadiness,
    WarmLoad,
    FanIn,
    ConcurrentReplicaTarget,
    HigherProviderTarget,
    RemoteTargetFallsToZero,
    ReplaceDuringReadiness,
    ShutdownDuringReadiness,
    ScaleCompletionAfterTimeout,
    ReplaceColdTarget,
}

#[cfg(all(feature = "k8s-deployment-provider", feature = "autoscaler"))]
async fn run_binary_kubernetes_wake(case: KubernetesWakeCase) {
    use http_pool_fixture::{Fixture as Runtime, Mode};
    use kubernetes_http_fixture::{Fixture as Kube, Gate, Reply};
    use std::sync::{Arc, atomic::AtomicUsize};

    const DEPLOYMENTS: &str = "/apis/apps/v1/namespaces/probe/deployments";
    const DEPLOYMENT: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-echo";
    const SCALE: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-echo/scale";
    const SERVICES: &str = "/api/v1/namespaces/probe/services";
    const PODS: &str = "/api/v1/namespaces/probe/pods";
    const IMAGE_CHECK: &str = "/api/v1/namespaces/probe/pods/validate-echo";
    const INVOKE: &str = "/v1/functions/echo:invoke";
    let round_trip = case == KubernetesWakeCase::RoundTrip;
    let target_falls_to_zero = case == KubernetesWakeCase::RemoteTargetFallsToZero;
    let fan_in = case == KubernetesWakeCase::FanIn;
    let warm_load = case == KubernetesWakeCase::WarmLoad;
    const FAN_IN_CALLERS: usize = 100;
    const WARM_CALLS: usize = 2_000;
    let metrics = case == KubernetesWakeCase::Metrics;
    let first_read_timeout = case == KubernetesWakeCase::FirstReadTimeout;
    let long_poll_timeout = case == KubernetesWakeCase::LongPollTimeout;
    let read_failure = matches!(
        case,
        KubernetesWakeCase::InitialReadFailure | KubernetesWakeCase::PreScaleReadFailure
    );
    let scale_write_failure = case == KubernetesWakeCase::ScaleWriteFailure;
    let hpa = case == KubernetesWakeCase::FirstReadinessHpa;
    let first_readiness = hpa || case == KubernetesWakeCase::FirstReadinessInternal;
    let removed_before_readiness = case == KubernetesWakeCase::RemovedBeforeReadiness;
    let replace_cold_target = case == KubernetesWakeCase::ReplaceColdTarget;
    let replace_during_readiness =
        replace_cold_target || case == KubernetesWakeCase::ReplaceDuringReadiness;
    let shutdown_during_readiness = case == KubernetesWakeCase::ShutdownDuringReadiness;
    let awaiting_first_readiness = first_readiness
        || removed_before_readiness
        || case == KubernetesWakeCase::ReplaceDuringReadiness
        || shutdown_during_readiness;
    let initial_replicas =
        i32::from(awaiting_first_readiness || case == KubernetesWakeCase::InitialReadFailure);
    let initial_ready = if awaiting_first_readiness {
        0
    } else {
        initial_replicas
    };

    let (release_response, response_signal) = tokio::sync::watch::channel(false);
    let runtime = Runtime::from_listener(
        if metrics {
            Mode::Hold(response_signal)
        } else {
            Mode::Normal
        },
        kubernetes_http_fixture::pod_listener().await,
    );
    let kube = Kube::start().await;
    let catalog = TempCatalog::new("kubernetes-wake-up");
    let kubeconfig = write_loopback_kubeconfig(&catalog, kube.addr);
    // Hand-edited catalogs accept nonnegative bounds independently. The bad
    // record must not stop the autoscaler before the valid metrics test.
    const INVALID_DEPLOYMENT: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-invalid-bounds";
    if metrics {
        let mut document: Value = serde_json::from_str(&managed_catalog()).unwrap();
        let record = &mut document["functions"][0];
        record["spec"]["name"] = json!("invalid-bounds");
        record["spec"]["scalingConfig"] = json!({
            "strategy": "INTERNAL", "minReplicas": 2, "maxReplicas": 1,
            "metrics": [{"type": "in_flight", "target": "1"}]
        });
        record["deploymentMetadata"]["deploymentObjects"] = json!({
            "namespace": "probe", "deployment": "fn-invalid-bounds", "service": "fn-invalid-bounds"
        });
        catalog.write(&document.to_string());
        kube.set_method_reply("GET", INVALID_DEPLOYMENT, Reply::Json(200, json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "fn-invalid-bounds", "namespace": "probe", "generation": 1},
            "spec": {"replicas": 1, "selector": {}, "template": {"spec": {
                "containers": [{"name": "function", "image": "unused", "env": [
                    {"name": "FUNCTION_NAME", "value": "invalid-bounds"},
                    {"name": "WARM", "value": "true"},
                    {"name": "TIMEOUT_MS", "value": "1000"},
                    {"name": "NANOFAAS_HANDLER_TIMEOUT", "value": "1000"}
                ]}]
            }}},
            "status": {"readyReplicas": 1, "observedGeneration": 1}
        })));
        kube.set_method_reply(
            "GET",
            &format!("{SERVICES}/fn-invalid-bounds"),
            Reply::Json(
                200,
                json!({
                    "apiVersion": "v1", "kind": "Service",
                    "metadata": {"name": "fn-invalid-bounds", "namespace": "probe"},
                    "spec": {"clusterIP": "None"}
                }),
            ),
        );
        kube.set_method_reply(
            "GET",
            "/apis/autoscaling/v2/namespaces/probe/horizontalpodautoscalers/fn-invalid-bounds",
            Reply::Status(404),
        );
    }
    let deployment = |generation, observed, desired, ready| {
        json!({
            "apiVersion":"apps/v1","kind":"Deployment",
            "metadata":{"name":"fn-echo","namespace":"probe","generation":generation},
            "spec":{"replicas":desired,"selector":{},"template":{"spec":{
                "containers":[{"name":"function","image":"nanofaas/echo:1"}]
            }}},
            "status":{"readyReplicas":ready,"observedGeneration":observed}
        })
    };
    let scale = |count| {
        json!({
            "apiVersion":"autoscaling/v1","kind":"Scale","metadata":{"name":"fn-echo","namespace":"probe"},
            "spec":{"replicas":count},"status":{"replicas":count}
        })
    };
    let image = json!({
        "apiVersion":"v1","kind":"Pod","metadata":{"name":"validate-echo","namespace":"probe","uid":"image-check"},
        "status":{"phase":"Running"}
    });
    let provision = |generation, ready| {
        kube.push("POST", PODS, Reply::Json(201, image.clone()));
        kube.push("GET", IMAGE_CHECK, Reply::Json(200, image.clone()));
        kube.push("DELETE", IMAGE_CHECK, Reply::Status(200));
        kube.push("GET", DEPLOYMENT, Reply::Status(404));
        kube.push("GET", &format!("{SERVICES}/fn-echo"), Reply::Status(404));
        kube.push(
            "POST",
            DEPLOYMENTS,
            Reply::Json(
                201,
                deployment(generation, generation, initial_replicas, ready),
            ),
        );
        kube.push("POST", SERVICES, Reply::Json(201, json!({
        "apiVersion":"v1","kind":"Service","metadata":{"name":"fn-echo","namespace":"probe"},"spec":{"clusterIP":"None"}
    })));
    };
    provision(1, initial_ready);
    kube.set_method_reply(
        "GET",
        DEPLOYMENT,
        Reply::Json(200, deployment(1, 1, initial_replicas, initial_ready)),
    );
    if hpa {
        const HPAS: &str = "/apis/autoscaling/v2/namespaces/probe/horizontalpodautoscalers";
        kube.push("GET", &format!("{HPAS}/fn-echo"), Reply::Status(404));
        kube.push("POST", HPAS, Reply::Json(201, json!({
            "apiVersion":"autoscaling/v2","kind":"HorizontalPodAutoscaler",
            "metadata":{"name":"fn-echo","namespace":"probe"},
            "spec":{"minReplicas":1,"maxReplicas":3,
                "scaleTargetRef":{"apiVersion":"apps/v1","kind":"Deployment","name":"fn-echo"}}
        })));
    }
    let provider_scale = if case == KubernetesWakeCase::HigherProviderTarget {
        10
    } else {
        0
    };
    kube.push("GET", SCALE, Reply::Json(200, scale(provider_scale)));
    if case == KubernetesWakeCase::HigherProviderTarget {
        kube.push("PUT", SCALE, Reply::Status(403));
    }
    if scale_write_failure {
        kube.push("PUT", SCALE, Reply::Status(403));
        kube.push("GET", SCALE, Reply::Json(200, scale(0)));
    }
    let gate = Arc::new(Gate::new(2));
    let written_replicas = if case == KubernetesWakeCase::ConcurrentReplicaTarget {
        3
    } else {
        1
    };
    kube.push(
        "PUT",
        SCALE,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, scale(written_replicas))),
        },
    );
    let scale_down = Arc::new(Gate::new(2));
    if round_trip {
        kube.push("GET", SCALE, Reply::Json(200, scale(1)));
        kube.push("GET", SCALE, Reply::Json(200, scale(0)));
        kube.push(
            "PUT",
            SCALE,
            Reply::Gate {
                gate: Arc::clone(&scale_down),
                response: Box::new(Reply::Json(200, scale(0))),
            },
        );
        kube.push("PUT", SCALE, Reply::Json(200, scale(1)));
    }
    let mut slices = json!({
        "apiVersion":"discovery.k8s.io/v1","kind":"EndpointSliceList","metadata":{"resourceVersion":"1"},
        "items":[{"apiVersion":"discovery.k8s.io/v1","kind":"EndpointSlice",
            "metadata":{"name":"echo","namespace":"probe","resourceVersion":"1","labels":{"kubernetes.io/service-name":"fn-echo"}},
            "addressType":"IPv4","ports":[],"endpoints":[{"addresses":[runtime.addr.ip().to_string()],"conditions":{"ready":true}}]
        }]
    });
    if metrics {
        let mut invalid = slices["items"][0].clone();
        invalid["metadata"]["name"] = json!("invalid-bounds");
        invalid["metadata"]["labels"]["kubernetes.io/service-name"] = json!("fn-invalid-bounds");
        slices["items"].as_array_mut().unwrap().push(invalid);
    }
    kube.set_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Json(200, slices),
    );
    kube.set_contains(
        "GET",
        "watch=true",
        Reply::Watch {
            events: vec![],
            hold: Some(Arc::new(AtomicUsize::new(0))),
        },
    );

    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    let poll_ms = match case {
        KubernetesWakeCase::Metrics => 50,
        KubernetesWakeCase::RoundTrip => 500,
        _ => 60_000,
    };
    args.push(format!("--nanofaas.scaling.poll-interval-ms={poll_ms}"));
    if fan_in {
        args.extend([
            "--nanofaas.admission.profile=DIRECT".into(),
            "--metrics-profile=soak".into(),
        ]);
    }
    if case == KubernetesWakeCase::Timeout || target_falls_to_zero {
        args.extend([
            "--nanofaas.deployment.wakeup.timeout=1500ms".into(),
            "--nanofaas.deployment.wakeup.poll-interval=25ms".into(),
        ]);
    }
    if case == KubernetesWakeCase::ScaleCompletionAfterTimeout {
        args.push("--nanofaas.deployment.wakeup.timeout=1500ms".into());
    }
    if first_read_timeout || long_poll_timeout {
        args.extend([
            "--nanofaas.deployment.wakeup.timeout=1s".into(),
            "--nanofaas.deployment.wakeup.poll-interval=10s".into(),
        ]);
    }
    let tested_binary = std::env::var_os("NANOFAAS_TEST_K8S_AUTOSCALER_BINARY").map(PathBuf::from);
    let process = ServerProcess::spawn_binary(
        tested_binary
            .as_deref()
            .unwrap_or_else(|| Path::new(common::process::BINARY)),
        &args,
        &[
            ("KUBECONFIG", kubeconfig.to_str().unwrap()),
            ("NANOFAAS_K8S_NAMESPACE", "probe"),
        ],
    );
    wait_until_ready(management).await;
    if metrics {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let reads = kube
                    .requests()
                    .iter()
                    .filter(|request| {
                        request.method == "GET" && request.path() == INVALID_DEPLOYMENT
                    })
                    .count();
                // The first GET is startup reconcile. A later GET exercises
                // this record in an actual autoscaler cycle.
                if reads >= 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("autoscaler should observe the restored invalid record");
    }
    let assert_wakeups = |waiting, protected, tracked| async move {
        let response = request(management, "GET", "/actuator/prometheus", &[], &[]).await;
        assert_eq!(response.status, 200);
        for (metric, expected) in [
            ("deployment_wakeups_in_flight", waiting),
            ("deployment_wakeup_protected_functions", protected),
            ("deployment_wakeup_tracked_generations", tracked),
        ] {
            let sample = format!("{metric} {expected}");
            let metric_type = format!("# TYPE {metric} gauge");
            let type_prefix = format!("# TYPE {metric} ");
            let scrape = response.text();
            assert_eq!(
                scrape
                    .lines()
                    .filter(|line| line.starts_with(&type_prefix))
                    .collect::<Vec<_>>(),
                [metric_type.as_str()],
            );
            assert_eq!(
                scrape
                    .lines()
                    .filter(|line| {
                        line.strip_prefix(metric)
                            .is_some_and(|suffix| suffix.starts_with([' ', '{']))
                    })
                    .collect::<Vec<_>>(),
                [sample.as_str()],
                "wake-up metrics must have one global sample per gauge"
            );
        }
    };
    let invoke = move || async move {
        request(api, "POST", INVOKE, &json_headers(), br#"{"input":1}"#).await
    };
    if case == KubernetesWakeCase::Unmanaged {
        let before = kube.requests().len();
        let mut external = external_body("external", &runtime.url("/invoke"));
        external["scalingConfig"] = json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":3});
        let local = json!({"name":"local","image":"unused","executionMode":"ECHO",
            "scalingConfig":{"strategy":"INTERNAL","minReplicas":0,"maxReplicas":3}});
        for (name, body) in [("local", local), ("external", external)] {
            let registered = post_function(api, &body).await;
            assert_eq!(registered.status, 201, "{registered:?}");
            let response = request(
                api,
                "POST",
                &format!("/v1/functions/{name}:invoke"),
                &json_headers(),
                br#"{"input":1}"#,
            )
            .await;
            assert_eq!(response.json()["status"], "success", "{response:?}");
            assert_wakeups(0, 0, 0).await;
        }
        assert_eq!(runtime.paths(), ["/invoke"]);
        assert_eq!(kube.requests().len(), before);
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    let scaling = if metrics {
        json!({"strategy":"INTERNAL","minReplicas":0,"maxReplicas":1,
            "metrics":[{"type":"in_flight","target":"0.0000004"}]})
    } else {
        let strategy = if hpa { "HPA" } else { "INTERNAL" };
        json!({"strategy":strategy,"minReplicas":initial_replicas,"maxReplicas":3})
    };
    let mut spec = json!({
        "name":"echo","image":"nanofaas/echo:1","executionMode":"DEPLOYMENT","maxRetries":0,
        "scalingConfig":scaling
    });
    if fan_in {
        spec["concurrency"] = json!(FAN_IN_CALLERS);
    }
    let added = post_function(api, &spec).await;
    assert_eq!(added.status, 201, "{added:?}");
    if removed_before_readiness {
        const FUNCTION: &str = "/v1/functions/echo";
        let registered = request(api, "GET", FUNCTION, &[], &[]).await;
        assert_eq!(registered.status, 200, "{registered:?}");
        let service = format!("{SERVICES}/fn-echo");
        for path in [DEPLOYMENT, service.as_str()] {
            kube.set_method_reply("DELETE", path, Reply::Status(200));
        }
        let removed = request(api, "DELETE", FUNCTION, &[], &[]).await;
        assert_eq!(removed.status, 204, "{removed:?}");
        let requests = kube.requests();
        assert!(
            requests
                .iter()
                .any(|r| r.method == "DELETE" && r.path() == DEPLOYMENT)
        );
        let response = invoke().await;
        assert_eq!(response.status, 404, "{response:?}");
        assert!(response.body.is_empty());
        assert!(runtime.paths().is_empty());
        assert_wakeups(0, 0, 0).await;
        assert_eq!(kube.requests().len(), requests.len());
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    let deployment_reads = || {
        kube.requests()
            .iter()
            .filter(|request| request.method == "GET" && request.path() == DEPLOYMENT)
            .count()
    };
    let scale_writes = || {
        kube.requests()
            .iter()
            .filter(|r| r.method == "PUT" && r.path() == SCALE)
            .map(|r| r.json()["spec"]["replicas"].as_i64().unwrap())
            .collect::<Vec<_>>()
    };
    if case == KubernetesWakeCase::ScaleCompletionAfterTimeout {
        let first = tokio::spawn(invoke());
        tokio::time::timeout(WAIT, async {
            while scale_writes().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the accepted scale request must reach Kubernetes before the wake-up times out");
        assert_eq!(scale_writes(), [1]);
        assert_wakeups(1, 1, 1).await;

        let timed_out = tokio::time::timeout(WAIT, first).await.unwrap().unwrap();
        let body = timed_out.json();
        assert_eq!(body["error"]["code"], "DEPLOYMENT_WAKE_UP_FAILED");
        assert_eq!(body["error"]["message"], "DEPLOYMENT_WAKE_UP_TIMEOUT");
        let execution_path = format!("/v1/executions/{}", body["executionId"].as_str().unwrap());
        let archived = request(api, "GET", &execution_path, &[], &[]).await;
        assert_eq!(archived.status, 200, "{archived:?}");
        assert_eq!(archived.json()["error"], body["error"]);
        assert!(runtime.paths().is_empty());
        assert_wakeups(0, 0, 1).await;

        let before = deployment_reads();
        kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 2, 1, 1)));
        tokio::time::timeout(WAIT, gate.arrive_and_wait())
            .await
            .expect("release the PUT after the invocation has expired");
        tokio::time::timeout(WAIT, async {
            while deployment_reads() == before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the catalog's scale operation continues to its verification GET");
        let replicas = request(api, "GET", "/v1/functions/echo/replicas", &[], &[]).await;
        assert_eq!(replicas.status, 200, "{replicas:?}");
        assert_eq!(replicas.json()["desiredReplicas"], 1);
        assert_eq!(replicas.json()["readyReplicas"], 1);
        let after_scale = request(api, "GET", &execution_path, &[], &[]).await;
        assert_eq!(after_scale.status, 200, "{after_scale:?}");
        assert_eq!(after_scale.json(), archived.json());
        assert!(runtime.paths().is_empty());
        let next = invoke().await;
        assert_eq!(next.json()["status"], "success", "{next:?}");
        assert_eq!(runtime.paths(), ["/invoke"]);
        assert_eq!(scale_writes(), [1]);
        let after = request(api, "GET", &execution_path, &[], &[]).await;
        assert_eq!(after.status, 200, "{after:?}");
        assert_eq!(after.json(), archived.json());
        assert_wakeups(0, 0, 0).await;
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    if replace_during_readiness || shutdown_during_readiness {
        let late = Arc::new(Gate::new(2));
        let closed = Arc::new(AtomicUsize::new(0));
        let held = if replace_cold_target {
            Reply::Gate {
                gate: Arc::clone(&late),
                response: Box::new(Reply::Json(200, deployment(1, 1, 1, 1))),
            }
        } else {
            Reply::HoldWithCounter(Arc::clone(&closed))
        };
        kube.push("GET", DEPLOYMENT, held);
        let before = deployment_reads();
        let old = tokio::spawn(async move {
            common::try_request(api, "POST", INVOKE, &json_headers(), br#"{"input":"old"}"#).await
        });
        tokio::time::timeout(WAIT, async {
            while deployment_reads() == before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the old generation must enter its first readiness probe");
        assert_wakeups(1, 1, 1).await;
        assert!(runtime.paths().is_empty());
        assert!(!old.is_finished());
        let wait_for_probe_close = || {
            tokio::time::timeout(WAIT, async {
                while closed.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
        };

        if shutdown_during_readiness {
            assert_eq!(closed.load(std::sync::atomic::Ordering::SeqCst), 0);
            stop(process).await;
            wait_for_probe_close()
                .await
                .expect("the held Kubernetes socket must close on SIGTERM");
            let interrupted = tokio::time::timeout(WAIT, old).await.unwrap().unwrap();
            match interrupted {
                Ok(response) => assert_eq!(response.status, 502, "{response:?}"),
                Err(error) => assert!(
                    error.kind() == std::io::ErrorKind::ConnectionReset
                        || (error.kind() == std::io::ErrorKind::InvalidData
                            && error.to_string() == "missing HTTP header terminator"),
                    "expected the caller connection to close at shutdown: {error}"
                ),
            }
            assert!(runtime.paths().is_empty());
        } else {
            const FUNCTION: &str = "/v1/functions/echo";
            for path in [DEPLOYMENT, &format!("{SERVICES}/fn-echo")] {
                kube.set_method_reply("DELETE", path, Reply::Status(200));
            }
            let removed = request(api, "DELETE", FUNCTION, &[], &[]).await;
            assert_eq!(removed.status, 204, "{removed:?}");
            assert_eq!(invoke().await.status, 404);
            assert_wakeups(0, 0, 0).await;
            let discarded = tokio::time::timeout(WAIT, old)
                .await
                .expect("DELETE must finish the old waiter without the held Kubernetes response")
                .unwrap()
                .unwrap();
            assert_eq!(discarded.json()["status"], "error", "{discarded:?}");
            assert_eq!(
                discarded.json()["error"]["code"],
                "DEPLOYMENT_WAKE_UP_FAILED"
            );
            assert_eq!(
                discarded.json()["error"]["message"],
                "DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE"
            );
            if !replace_cold_target {
                wait_for_probe_close()
                    .await
                    .expect("DELETE must close the held Kubernetes socket");
            }

            provision(2, initial_replicas);
            kube.set_method_reply(
                "GET",
                DEPLOYMENT,
                Reply::Json(200, deployment(2, 2, initial_replicas, initial_replicas)),
            );
            spec["image"] = json!("nanofaas/echo:2");
            let replacement = post_function(api, &spec).await;
            assert_eq!(replacement.status, 201, "{replacement:?}");
            if !replace_cold_target {
                let response = invoke().await;
                assert_eq!(response.json()["status"], "success", "{response:?}");
                assert_eq!(runtime.paths(), ["/invoke"]);
            }

            if replace_cold_target {
                tokio::time::timeout(WAIT, late.arrive_and_wait())
                    .await
                    .expect("release the old positive readiness result");
            }
            assert_wakeups(0, 0, 0).await;
            let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
            assert_eq!(stored["functions"].as_array().unwrap().len(), 1);
            assert_eq!(stored["functions"][0]["spec"]["image"], "nanofaas/echo:2");
            assert!(scale_writes().is_empty());
            if replace_cold_target {
                assert_eq!(
                    stored["functions"][0]["deploymentMetadata"]["desiredReplicas"],
                    0
                );
                assert!(runtime.paths().is_empty());
                let fresh = tokio::spawn(invoke());
                tokio::time::timeout(WAIT, gate.arrive_and_wait())
                    .await
                    .expect("only the replacement invocation may issue the scale write");
                assert!(runtime.paths().is_empty());
                kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(3, 3, 1, 1)));
                let response = tokio::time::timeout(WAIT, fresh).await.unwrap().unwrap();
                assert_eq!(response.json()["status"], "success", "{response:?}");
                assert_eq!(scale_writes(), [1]);
                assert_wakeups(0, 0, 0).await;
            }
            assert_eq!(runtime.paths(), ["/invoke"]);
            stop(process).await;
        }
        if !replace_cold_target {
            assert!(
                kube.requests()
                    .iter()
                    .all(|request| request.path() != SCALE)
            );
        }
        kube.shutdown().await;
        return;
    }
    if matches!(
        case,
        KubernetesWakeCase::ConcurrentReplicaTarget
            | KubernetesWakeCase::HigherProviderTarget
            | KubernetesWakeCase::RemoteTargetFallsToZero
    ) {
        let stored_replicas = || {
            let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
            stored["functions"][0]["deploymentMetadata"]["desiredReplicas"].as_i64()
        };
        assert_eq!(stored_replicas(), Some(0));
        if case == KubernetesWakeCase::ConcurrentReplicaTarget {
            let initial = Arc::new(Gate::new(2));
            kube.push(
                "GET",
                DEPLOYMENT,
                Reply::Gate {
                    gate: Arc::clone(&initial),
                    response: Box::new(Reply::Json(200, deployment(1, 1, 0, 0))),
                },
            );
            let before = deployment_reads();
            let pending = tokio::spawn(invoke());
            tokio::time::timeout(WAIT, async {
                while deployment_reads() == before {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the wake-up should first observe the zero target");
            assert!(scale_writes().is_empty());
            assert!(runtime.paths().is_empty());
            assert_wakeups(1, 1, 1).await;

            let manual = tokio::spawn(async move {
                request(
                    api,
                    "PUT",
                    "/v1/functions/echo/replicas",
                    &json_headers(),
                    br#"{"replicas":3}"#,
                )
                .await
            });
            tokio::time::timeout(WAIT, gate.arrive_and_wait())
                .await
                .expect("manual update must issue the scale write before the wake-up continues");
            kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 2, 3, 1)));
            let scaled = tokio::time::timeout(WAIT, manual).await.unwrap().unwrap();
            assert_eq!(scaled.status, 200, "{scaled:?}");
            assert_eq!(stored_replicas(), Some(3));
            assert_eq!(scale_writes(), [3]);
            assert!(!pending.is_finished());
            assert!(runtime.paths().is_empty());

            tokio::time::timeout(WAIT, initial.arrive_and_wait())
                .await
                .unwrap();
            let response = tokio::time::timeout(WAIT, pending).await.unwrap().unwrap();
            assert_eq!(response.json()["status"], "success", "{response:?}");
            assert_eq!(scale_writes(), [3]);
            assert_eq!(stored_replicas(), Some(3));
        } else {
            let ready = Arc::new(Gate::new(2));
            let next_status = if target_falls_to_zero {
                deployment(3, 3, 0, 0)
            } else {
                deployment(2, 2, 10, 1)
            };
            kube.push("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 2, 10, 0)));
            kube.push(
                "GET",
                DEPLOYMENT,
                Reply::Gate {
                    gate: Arc::clone(&ready),
                    response: Box::new(Reply::Json(200, next_status.clone())),
                },
            );
            kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, next_status));
            let before = deployment_reads();
            let pending = tokio::spawn(invoke());
            tokio::time::timeout(WAIT, async {
                while deployment_reads() < before + 2 {
                    assert!(
                        !pending.is_finished(),
                        "the invocation must wait for readiness"
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert!(scale_writes().is_empty());
            assert!(runtime.paths().is_empty());
            assert_eq!(stored_replicas(), Some(0));
            tokio::time::timeout(WAIT, ready.arrive_and_wait())
                .await
                .unwrap();
            let response = tokio::time::timeout(WAIT, pending).await.unwrap().unwrap();
            assert_eq!(stored_replicas(), Some(0));
            let writes = scale_writes();
            assert!(
                writes.is_empty(),
                "the wake-up must preserve the provider target of ten; attempted writes {writes:?}; invoke returned {}",
                response.text()
            );
            if target_falls_to_zero {
                assert_eq!(
                    response.json()["error"]["message"],
                    "DEPLOYMENT_WAKE_UP_TIMEOUT",
                    "{response:?}"
                );
                assert!(runtime.paths().is_empty());
                let fresh = tokio::spawn(invoke());
                tokio::time::timeout(WAIT, gate.arrive_and_wait())
                    .await
                    .expect("only a fresh wake-up may raise the new zero target");
                kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(4, 4, 1, 1)));
                let response = tokio::time::timeout(WAIT, fresh).await.unwrap().unwrap();
                assert_eq!(response.json()["status"], "success", "{response:?}");
                assert_eq!(scale_writes(), [1]);
                assert_eq!(stored_replicas(), Some(1));
            } else {
                assert_eq!(response.json()["status"], "success", "{response:?}");
            }
        }
        assert_eq!(runtime.paths(), ["/invoke"]);
        assert_wakeups(0, 0, 0).await;
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    if first_readiness {
        let ready = Arc::new(Gate::new(2));
        kube.push("GET", DEPLOYMENT, Reply::Json(200, deployment(1, 1, 1, 0)));
        kube.push(
            "GET",
            DEPLOYMENT,
            Reply::Gate {
                gate: Arc::clone(&ready),
                response: Box::new(Reply::Json(200, deployment(1, 1, 1, 1))),
            },
        );
        let before = kube.requests().len();
        let initial_reads = deployment_reads();
        let waiting = tokio::spawn(invoke());
        tokio::time::timeout(WAIT, async {
            while deployment_reads() < initial_reads + 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a second observation should follow not-ready");
        assert!(!waiting.is_finished());
        assert!(runtime.paths().is_empty());
        assert_wakeups(1, 1, 1).await;
        tokio::time::timeout(WAIT, ready.arrive_and_wait())
            .await
            .expect("release the held readiness reply");
        let response = tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
        assert_eq!(response.json()["status"], "success", "{response:?}");
        assert_wakeups(0, 0, 0).await;
        let response = invoke().await;
        assert_eq!(response.json()["status"], "success", "{response:?}");
        assert_eq!(runtime.paths(), ["/invoke", "/invoke"]);
        assert_wakeups(0, 0, 0).await;
        assert_eq!(deployment_reads(), initial_reads + 2);
        assert!(kube.requests()[before..].iter().all(|r| r.path() != SCALE));
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    if first_read_timeout || long_poll_timeout {
        let closed = Arc::new(AtomicUsize::new(0));
        if first_read_timeout {
            kube.push(
                "GET",
                DEPLOYMENT,
                Reply::HoldWithCounter(Arc::clone(&closed)),
            );
        }
        let before = kube.requests().len();
        let invocation = tokio::spawn(invoke());
        if long_poll_timeout {
            tokio::time::timeout(WAIT, gate.arrive_and_wait())
                .await
                .expect("scale request must begin before the wake-up deadline");
        }
        let response = tokio::time::timeout(Duration::from_secs(3), invocation)
            .await
            .expect("wake-up must terminate before the poll interval")
            .unwrap();
        let body = response.json();
        assert_eq!(body["error"]["code"], "DEPLOYMENT_WAKE_UP_FAILED");
        assert_eq!(body["error"]["message"], "DEPLOYMENT_WAKE_UP_TIMEOUT");
        assert!(runtime.paths().is_empty());
        assert_wakeups(0, 0, 0).await;
        let requests = kube.requests();
        let after_invoke = &requests[before..];
        let scale_writes: Vec<_> = after_invoke
            .iter()
            .filter(|r| r.method == "PUT" && r.path() == SCALE)
            .collect();
        let observation_reads = after_invoke
            .iter()
            .filter(|r| r.method == "GET" && r.path() == DEPLOYMENT)
            .count();
        if first_read_timeout {
            assert_eq!(
                observation_reads, 1,
                "the initial GET must reach the provider"
            );
            assert!(scale_writes.is_empty());
            tokio::time::timeout(WAIT, async {
                while closed.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the timed-out provider read must close before shutdown");
        } else {
            assert_eq!(scale_writes.len(), 1);
            assert_eq!(scale_writes[0].json()["spec"]["replicas"], 1);
            let after_scale = after_invoke
                .iter()
                .skip_while(|r| r.method != "PUT" || r.path() != SCALE);
            assert!(
                after_scale
                    .skip(1)
                    .any(|r| r.method == "GET" && r.path() == DEPLOYMENT),
                "wake-up must observe readiness after scaling"
            );
        }
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    if read_failure || scale_write_failure {
        if read_failure {
            kube.set_method_reply("GET", DEPLOYMENT, Reply::Status(403));
        }
        let failed = tokio::time::timeout(Duration::from_secs(2), invoke())
            .await
            .expect("provider rejection should end the attempt before the wake-up deadline");
        assert_eq!(
            failed.json()["error"]["code"],
            "DEPLOYMENT_WAKE_UP_FAILED",
            "{failed:?}"
        );
        assert_eq!(
            failed.json()["error"]["message"],
            if scale_write_failure {
                "DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE"
            } else {
                "DEPLOYMENT_WAKE_UP_REPLICA_STATUS_UNAVAILABLE"
            }
        );
        assert!(runtime.paths().is_empty());
        let requested_replicas = || {
            kube.requests()
                .iter()
                .filter(|r| r.method == "PUT" && r.path() == SCALE)
                .map(|r| r.json()["spec"]["replicas"].clone())
                .collect::<Vec<_>>()
        };
        let expected_replicas = if scale_write_failure {
            vec![json!(1)]
        } else {
            Vec::new()
        };
        assert_eq!(requested_replicas(), expected_replicas);
        assert_wakeups(0, 0, 0).await;

        kube.set_method_reply(
            "GET",
            DEPLOYMENT,
            Reply::Json(200, deployment(1, 1, initial_replicas, initial_replicas)),
        );
        let retry = tokio::spawn(invoke());
        if initial_replicas == 0 {
            tokio::time::timeout(WAIT, gate.arrive_and_wait())
                .await
                .unwrap();
            assert!(runtime.paths().is_empty());
            kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 2, 1, 1)));
        }
        let retried = tokio::time::timeout(WAIT, retry).await.unwrap().unwrap();
        assert_eq!(retried.json()["status"], "success", "{retried:?}");
        assert_eq!(runtime.paths(), ["/invoke"]);
        if scale_write_failure {
            assert_eq!(requested_replicas(), [json!(1), json!(1)]);
        }
        assert_wakeups(0, 0, 0).await;
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    if fan_in {
        let readback = Arc::new(Gate::new(2));
        let readiness = Arc::new(Gate::new(2));
        kube.push("GET", DEPLOYMENT, Reply::Json(200, deployment(1, 1, 0, 0)));
        kube.push(
            "GET",
            DEPLOYMENT,
            Reply::Gate {
                gate: Arc::clone(&readback),
                response: Box::new(Reply::Json(200, deployment(2, 2, 1, 1))),
            },
        );
        kube.push(
            "GET",
            DEPLOYMENT,
            Reply::Gate {
                gate: Arc::clone(&readiness),
                response: Box::new(Reply::Json(200, deployment(2, 2, 1, 1))),
            },
        );
        let before = deployment_reads();
        let short = tokio::spawn(async move {
            let mut headers = json_headers();
            headers.push(("X-Timeout-Ms".into(), "5000".into()));
            request(api, "POST", INVOKE, &headers, br#"{"input":1}"#).await
        });
        tokio::time::timeout(WAIT, gate.arrive_and_wait())
            .await
            .expect("exactly one wake-up must reach scale");
        tokio::time::timeout(WAIT, async {
            while deployment_reads() < before + 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the provider must reach the held GET following the scale write");

        let waiters_reach = |expected| async move {
            let mut peak = 0;
            tokio::time::timeout(WAIT, async {
                loop {
                    let metrics =
                        request(management, "GET", "/actuator/prometheus", &[], &[]).await;
                    let waiters: usize = metrics
                        .text()
                        .lines()
                        .find_map(|line| line.strip_prefix("execution_waiters_retained "))
                        .expect("soak metrics must expose retained waiters")
                        .parse()
                        .unwrap();
                    peak = peak.max(waiters);
                    if waiters == expected {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("expected {expected} retained waiters, observed a peak of {peak}")
            });
        };
        let mut followers = tokio::task::JoinSet::new();
        for _ in 1..FAN_IN_CALLERS {
            followers.spawn(invoke());
        }
        tokio::select! {
            () = async {
                waiters_reach(FAN_IN_CALLERS).await;
                assert_wakeups(1, 1, 1).await;
                let timed_out = tokio::time::timeout(WAIT, short).await.unwrap().unwrap();
                assert_eq!(timed_out.status, 408, "{timed_out:?}");
                waiters_reach(FAN_IN_CALLERS - 1).await;
            } => {}
            ended = followers.join_next() => match ended {
                Some(Ok(response)) => panic!(
                    "follower ended before readiness: HTTP {} {}",
                    response.status, response.text()
                ),
                other => panic!("follower ended before readiness: {other:?}"),
            },
        }
        assert_eq!(deployment_reads(), before + 2);
        assert!(runtime.paths().is_empty());
        assert_wakeups(1, 1, 1).await;

        kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 2, 1, 1)));
        tokio::time::timeout(WAIT, readback.arrive_and_wait())
            .await
            .expect("the scale write must finish its readback");
        tokio::time::timeout(WAIT, async {
            while deployment_reads() < before + 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the waiters must reach the shared readiness probe");
        waiters_reach(FAN_IN_CALLERS - 1).await;
        assert!(runtime.paths().is_empty());
        assert_eq!(deployment_reads(), before + 3);
        tokio::time::timeout(WAIT, readiness.arrive_and_wait())
            .await
            .expect("release the shared readiness response");
        tokio::time::timeout(WAIT, async {
            while let Some(response) = followers.join_next().await {
                let response = response.unwrap();
                assert_eq!(response.json()["status"], "success", "{response:?}");
            }
            loop {
                let sent = runtime.paths().len();
                assert!(sent <= FAN_IN_CALLERS);
                if sent == FAN_IN_CALLERS {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("followers and the first execution must finish dispatching");
        assert_eq!(deployment_reads(), before + 3);
        assert_eq!(
            kube.requests()
                .iter()
                .filter(|r| r.method == "PUT" && r.path() == SCALE)
                .count(),
            1
        );
        waiters_reach(0).await;
        assert_wakeups(0, 0, 0).await;
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    let writes_before = scale_writes().len();
    let first = tokio::spawn(invoke());
    tokio::time::timeout(WAIT, async {
        while scale_writes().len() == writes_before {
            assert!(
                !first.is_finished(),
                "the initial zero target must trigger a scale write"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("wake-up requested one replica");
    kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 1, 1, 1)));
    tokio::time::timeout(WAIT, gate.arrive_and_wait())
        .await
        .expect("wake-up requested one replica");
    if metrics {
        const SCRAPE: &str = "/actuator/prometheus";
        const RATIO: &str = r#"function_scaling_ratio_milli{function="echo"} 2500000000"#;
        kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 2, 1, 1)));
        let scrape = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let response = request(management, "GET", SCRAPE, &[], &[]).await;
                if response.text().lines().any(|line| line == RATIO) {
                    break response;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("positive ratio above i32::MAX should appear in Prometheus");
        for line in [
            r#"function_scaling_recommended_replicas{function="echo"} 2500000"#,
            r#"function_scaling_desired_replicas{function="echo"} 1"#,
            r#"function_scaling_limited{function="echo"} 1"#,
        ] {
            assert!(scrape.text().lines().any(|sample| sample == line), "{line}");
        }
        release_response.send(true).unwrap();
        let invoked = tokio::time::timeout(WAIT, first).await.unwrap().unwrap();
        assert_eq!(invoked.json()["status"], "success", "{invoked:?}");
        for path in [DEPLOYMENT, "/api/v1/namespaces/probe/services/fn-echo"] {
            kube.set_method_reply("DELETE", path, Reply::Status(200));
        }
        let removed = request(api, "DELETE", "/v1/functions/echo", &[], &[]).await;
        assert_eq!(removed.status, 204, "{removed:?}");
        let after = request(management, "GET", SCRAPE, &[], &[]).await;
        assert!(!after.text().contains("function_scaling_"));
        stop(process).await;
        kube.shutdown().await;
        return;
    }
    let minimum_reads = if case == KubernetesWakeCase::Timeout {
        6
    } else {
        3
    };
    tokio::time::timeout(WAIT, async {
        loop {
            let requests = kube.requests();
            let after_scale = requests
                .iter()
                .skip_while(|r| r.method != "PUT" || r.path() != SCALE);
            if after_scale
                .filter(|r| r.method == "GET" && r.path() == DEPLOYMENT)
                .count()
                >= minimum_reads
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("wake-up rejected stale readiness and polled again");
    assert!(runtime.paths().is_empty());

    if case == KubernetesWakeCase::Timeout {
        let before = deployment_reads();
        kube.push("GET", DEPLOYMENT, Reply::Hold);
        tokio::time::timeout(WAIT, async {
            while deployment_reads() == before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the first caller took ownership of the held probe");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let second = tokio::spawn(invoke());
        let response = tokio::time::timeout(Duration::from_secs(3), first)
            .await
            .expect("wake-up must use the configured timeout instead of the default")
            .unwrap();
        assert_eq!(
            response.json()["error"]["code"],
            "DEPLOYMENT_WAKE_UP_FAILED"
        );
        assert_eq!(
            response.json()["error"]["message"],
            "DEPLOYMENT_WAKE_UP_TIMEOUT"
        );
        assert!(runtime.paths().is_empty());
        assert_wakeups(1, 1, 1).await;
        kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 2, 1, 1)));
        let response = tokio::time::timeout(WAIT, second).await.unwrap().unwrap();
        assert_eq!(response.json()["status"], "success", "{response:?}");
        assert_eq!(runtime.paths(), ["/invoke"]);
        assert_wakeups(0, 0, 0).await;
        stop(process).await;
        kube.shutdown().await;
        return;
    }

    let shared_probe = if case == KubernetesWakeCase::Readiness || warm_load {
        let held = Arc::new(Gate::new(2));
        let before = deployment_reads();
        kube.push("GET", DEPLOYMENT, Reply::Status(403));
        kube.push(
            "GET",
            DEPLOYMENT,
            Reply::Gate {
                gate: Arc::clone(&held),
                response: Box::new(Reply::Json(200, deployment(2, 2, 1, 1))),
            },
        );
        tokio::time::timeout(WAIT, async {
            while deployment_reads() < before + 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a failed readiness poll must be followed by another GET");
        Some((held, deployment_reads()))
    } else {
        None
    };
    let mut second = tokio::spawn(invoke());
    let premature = tokio::time::timeout(Duration::from_millis(600), &mut second).await;
    assert!(
        premature.is_err(),
        "later invocation escaped while readiness was stale: {premature:?}"
    );
    assert!(runtime.paths().is_empty());
    assert_wakeups(1, 1, 1).await;
    kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(2, 2, 1, 1)));
    if let Some((held, reads)) = &shared_probe {
        assert_eq!(
            deployment_reads(),
            *reads,
            "both invocations must share the held GET"
        );
        tokio::time::timeout(WAIT, held.arrive_and_wait())
            .await
            .unwrap();
    }
    for result in [first, second] {
        let response = tokio::time::timeout(WAIT, result).await.unwrap().unwrap();
        assert_eq!(response.json()["status"], "success", "{response:?}");
    }
    if let Some((_, reads)) = shared_probe {
        assert_eq!(
            deployment_reads(),
            reads,
            "both invocations use the same result"
        );
    }
    assert_eq!(runtime.paths(), ["/invoke", "/invoke"]);
    assert_wakeups(0, 0, 0).await;
    let puts: Vec<_> = kube
        .requests()
        .into_iter()
        .filter(|r| r.method == "PUT" && r.path() == SCALE)
        .collect();
    assert_eq!(puts.len(), 1);
    assert_eq!(puts[0].json()["spec"]["replicas"], 1);
    if warm_load {
        let before = kube.requests().len();
        for completed in 1..=WARM_CALLS {
            let response = invoke().await;
            assert_eq!(
                response.json()["status"],
                "success",
                "warm call {completed}: {response:?}"
            );
            if completed % 100 == 0 {
                assert_wakeups(0, 0, 0).await;
            }
        }
        assert_eq!(runtime.paths().len(), WARM_CALLS + 2);
        assert!(
            kube.requests()[before..]
                .iter()
                .all(|request| { request.path() != DEPLOYMENT && request.path() != SCALE })
        );
    }
    if round_trip {
        let started_idle = tokio::time::Instant::now();
        let reduction = tokio::time::timeout(Duration::from_secs(75), async {
            loop {
                if let Some(request) = kube
                    .requests()
                    .into_iter()
                    .filter(|r| r.method == "PUT" && r.path() == SCALE)
                    .nth(1)
                {
                    break request;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("idle function should request zero replicas");
        assert_eq!(reduction.json()["spec"]["replicas"], 0);
        assert_wakeups(0, 0, 1).await;
        assert!(
            reduction
                .received_at
                .saturating_duration_since(started_idle)
                >= Duration::from_secs(59)
        );
        let desired_replicas = || {
            let stored: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
            stored["functions"][0]["deploymentMetadata"]["desiredReplicas"].as_i64()
        };
        assert_eq!(desired_replicas(), Some(0));

        kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(3, 3, 0, 0)));
        tokio::time::timeout(WAIT, scale_down.arrive_and_wait())
            .await
            .unwrap();
        const REPLICAS: &str = "/v1/functions/echo/replicas";
        let status = request(api, "GET", REPLICAS, &[], &[]).await;
        assert_eq!(
            status.json(),
            json!({"name":"echo","desiredReplicas":0,"readyReplicas":0})
        );
        assert_eq!(runtime.paths(), ["/invoke", "/invoke"]);

        let next = tokio::spawn(invoke());
        tokio::time::timeout(WAIT, async {
            loop {
                if kube
                    .requests()
                    .iter()
                    .filter(|r| r.method == "PUT" && r.path() == SCALE)
                    .count()
                    >= 3
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("new invocation should request one replica");
        let targets: Vec<_> = kube
            .requests()
            .into_iter()
            .filter(|r| r.method == "PUT" && r.path() == SCALE)
            .map(|r| r.json()["spec"]["replicas"].as_i64().unwrap())
            .collect();
        assert_eq!(targets, [1, 0, 1]);
        assert_eq!(desired_replicas(), Some(1));
        assert_eq!(runtime.paths(), ["/invoke", "/invoke"]);
        kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment(4, 4, 1, 1)));
        let invoked = tokio::time::timeout(WAIT, next).await.unwrap().unwrap();
        assert_eq!(invoked.json()["status"], "success", "{invoked:?}");
        assert_eq!(runtime.paths(), ["/invoke", "/invoke", "/invoke"]);
        assert_wakeups(0, 0, 0).await;
    }
    stop(process).await;
    kube.shutdown().await;
}

#[cfg(feature = "k8s-deployment-provider")]
#[tokio::test]
async fn binary_managed_lifecycle_keeps_the_api_responsive_during_provider_io() {
    use kubernetes_http_fixture::{Fixture, Gate, Reply};
    use std::sync::Arc;

    const FUNCTIONS: &str = "/v1/functions";
    const FUNCTION: &str = "/v1/functions/echo";
    const REPLICAS: &str = "/v1/functions/echo/replicas";
    const DEPLOYMENTS: &str = "/apis/apps/v1/namespaces/probe/deployments";
    const DEPLOYMENT: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-echo";
    const SCALE: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-echo/scale";
    const SERVICES: &str = "/api/v1/namespaces/probe/services";
    const SERVICE: &str = "/api/v1/namespaces/probe/services/fn-echo";
    const PODS: &str = "/api/v1/namespaces/probe/pods";
    const IMAGE_CHECK: &str = "/api/v1/namespaces/probe/pods/validate-echo";

    let kube = Fixture::start().await;
    let catalog = TempCatalog::new("managed-lifecycle-responsive");
    let kubeconfig = write_loopback_kubeconfig(&catalog, kube.addr);
    let pod = json!({
        "apiVersion":"v1","kind":"Pod","metadata":{"name":"validate-echo","uid":"validated"},
        "status":{"phase":"Running"}
    });
    let metadata = json!({"name":"fn-echo","namespace":"probe","generation":1});
    let deployment = json!({
        "apiVersion":"apps/v1","kind":"Deployment","metadata":metadata,
        "spec":{"replicas":1,"selector":{},"template":{"spec":{
            "containers":[{"name":"function","image":"nanofaas/echo:1"}]
        }}},
        "status":{"readyReplicas":0,"observedGeneration":1}
    });
    let scale = |replicas| {
        json!({
            "apiVersion":"autoscaling/v1","kind":"Scale","metadata":metadata,
            "spec":{"replicas":replicas},"status":{"replicas":0}
        })
    };
    kube.push("POST", PODS, Reply::Json(201, pod.clone()));
    kube.push("GET", IMAGE_CHECK, Reply::Json(200, pod));
    kube.push("DELETE", IMAGE_CHECK, Reply::Status(200));
    kube.push("GET", DEPLOYMENT, Reply::Status(404));
    kube.push("GET", SERVICE, Reply::Status(404));
    kube.set_method_reply("GET", DEPLOYMENT, Reply::Json(200, deployment.clone()));
    kube.push("GET", SCALE, Reply::Json(200, scale(1)));
    kube.push(
        "POST",
        SERVICES,
        Reply::Json(
            201,
            json!({
                "apiVersion":"v1","kind":"Service","metadata":metadata,"spec":{"clusterIP":"None"}
            }),
        ),
    );
    kube.set_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Json(
            200,
            json!({
                "apiVersion":"discovery.k8s.io/v1","kind":"EndpointSliceList",
                "metadata":{"resourceVersion":"1"},"items":[]
            }),
        ),
    );
    kube.set_contains(
        "GET",
        "watch=true",
        Reply::Watch {
            events: vec![],
            hold: Some(Arc::new(std::sync::atomic::AtomicUsize::new(0))),
        },
    );

    let (api, management) = free_addr_pair();
    let mut args = persistent_args(api, management, &catalog.path);
    #[cfg(feature = "autoscaler")]
    args.push("--nanofaas.scaling.poll-interval-ms=60000".into());
    let process = ServerProcess::spawn(
        &args,
        &[
            ("KUBECONFIG", kubeconfig.to_str().unwrap()),
            ("NANOFAAS_K8S_NAMESPACE", "probe"),
        ],
    );
    wait_until_ready(management).await;
    let local = post_function(
        api,
        &json!({
            "name":"local","image":"unused","executionMode":"ECHO"
        }),
    )
    .await;
    assert_eq!(local.status, 201, "{local:?}");

    let operations = [
        (
            "POST",
            FUNCTIONS,
            r#"{"name":"echo","image":"nanofaas/echo:1","executionMode":"DEPLOYMENT"}"#,
            "POST",
            DEPLOYMENTS,
            Reply::Json(201, deployment.clone()),
            201,
        ),
        (
            "PATCH",
            FUNCTION,
            r#"{"timeoutMs":4000}"#,
            "PATCH",
            DEPLOYMENT,
            Reply::Json(200, deployment.clone()),
            200,
        ),
        (
            "PUT",
            REPLICAS,
            r#"{"replicas":2}"#,
            "PUT",
            SCALE,
            Reply::Json(200, scale(2)),
            200,
        ),
        (
            "GET",
            REPLICAS,
            "",
            "GET",
            DEPLOYMENT,
            Reply::Json(200, deployment),
            200,
        ),
        (
            "DELETE",
            FUNCTION,
            "",
            "DELETE",
            DEPLOYMENT,
            Reply::Status(200),
            204,
        ),
    ];
    for (method, path, body, provider_method, provider_path, reply, status) in operations {
        let gate = Arc::new(Gate::new(2));
        kube.push(
            provider_method,
            provider_path,
            Reply::Gate {
                gate: Arc::clone(&gate),
                response: Box::new(reply),
            },
        );
        let operation = tokio::spawn(async move {
            request(api, method, path, &json_headers(), body.as_bytes()).await
        });
        tokio::time::timeout(WAIT, gate.wait_for_arrivals(1))
            .await
            .unwrap_or_else(|_| panic!("{method} {path} must reach the held provider response"));
        let probe = tokio::time::timeout(
            WAIT,
            request(
                api,
                "POST",
                "/v1/functions/local:invoke",
                &json_headers(),
                br#"{"input":"responsive"}"#,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("API blocked by {method} {path}"));
        assert_eq!(probe.status, 200, "{probe:?}");
        assert_eq!(probe.json()["output"], "responsive");
        assert!(
            !operation.is_finished(),
            "{method} {path} ended before the provider replied"
        );
        gate.arrive_and_wait().await;
        let result = tokio::time::timeout(WAIT, operation)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.status, status, "{method} {path}: {result:?}");
    }
    stop(process).await;
    kube.shutdown().await;
}

#[cfg(feature = "k8s-deployment-provider")]
#[tokio::test]
async fn binary_kubeconfig_runs_managed_function_in_both_catalog_modes() {
    use http_pool_fixture::{Fixture as Runtime, Mode};
    use kubernetes_http_fixture::{Fixture as Kube, Reply};

    const DEPLOYMENTS: &str = "/apis/apps/v1/namespaces/probe/deployments";
    const SERVICES: &str = "/api/v1/namespaces/probe/services";
    const PODS: &str = "/api/v1/namespaces/probe/pods";
    const IMAGE_CHECK: &str = "/api/v1/namespaces/probe/pods/validate-echo";
    const HPA: &str = "/apis/autoscaling/v2/namespaces/probe/horizontalpodautoscalers/fn-echo";
    const REPLICAS: &str = "/v1/functions/echo/replicas";

    let measurement_binary = std::env::var_os("NANOFAAS_MEASURE_K8S_BINARY").map(PathBuf::from);
    let cli = std::env::var_os("NANOFAAS_CLI_BINARY").map(PathBuf::from);
    let server_binary = measurement_binary
        .as_deref()
        .unwrap_or_else(|| Path::new(common::process::BINARY));
    let runtime =
        Runtime::from_listener(Mode::Normal, kubernetes_http_fixture::pod_listener().await);
    for volatile in [false, true] {
        let kube = Kube::start().await;
        let catalog = TempCatalog::new("managed-kubeconfig");
        let kubeconfig = write_loopback_kubeconfig(&catalog, kube.addr);

        let deployment = format!("{DEPLOYMENTS}/fn-echo");
        let service = format!("{SERVICES}/fn-echo");
        let scale = format!("{deployment}/scale");
        let metadata = json!({"name":"fn-echo","namespace":"probe","generation":1});
        let deployment_object = json!({
            "apiVersion":"apps/v1","kind":"Deployment","metadata":metadata,
            "spec":{"replicas":1,"selector":{},"template":{"spec":{
                "containers":[{"name":"function","image":"nanofaas/echo:1"}]
            }}},
            "status":{"readyReplicas":1,"observedGeneration":1}
        });
        let service_object = json!({
            "apiVersion":"v1","kind":"Service","metadata":metadata,"spec":{"clusterIP":"None"}
        });
        let validation_pod = json!({
            "apiVersion":"v1","kind":"Pod",
            "metadata":{"name":"validate-echo","namespace":"probe","uid":"image-check"},
            "status":{"phase":"Running"}
        });
        kube.push("POST", PODS, Reply::Json(201, validation_pod.clone()));
        kube.push("GET", IMAGE_CHECK, Reply::Json(200, validation_pod));
        kube.push("DELETE", IMAGE_CHECK, Reply::Status(200));
        kube.push("GET", &deployment, Reply::Status(404));
        kube.push("GET", &service, Reply::Status(404));
        kube.set_method_reply(
            "GET",
            &deployment,
            Reply::Json(200, deployment_object.clone()),
        );
        kube.set_method_reply("GET", &service, Reply::Json(200, service_object.clone()));
        kube.push(
            "POST",
            DEPLOYMENTS,
            Reply::Json(201, deployment_object.clone()),
        );
        kube.push(
            "PATCH",
            &deployment,
            Reply::Json(200, deployment_object.clone()),
        );
        kube.push("POST", SERVICES, Reply::Json(201, service_object));
        kube.set_method_reply("DELETE", HPA, Reply::Status(200));
        kube.push("DELETE", &service, Reply::Status(403));
        kube.set_method_reply("DELETE", &service, Reply::Status(200));
        kube.set_method_reply("DELETE", &deployment, Reply::Status(200));
        for (method, count) in [("GET", 1), ("PUT", 2)] {
            kube.push(
                method,
                &scale,
                Reply::Json(
                    200,
                    json!({
                        "apiVersion":"autoscaling/v1","kind":"Scale","metadata":metadata,
                        "spec":{"replicas":count},"status":{"replicas":count}
                    }),
                ),
            );
        }
        kube.set_contains("GET", "endpointslices?&labelSelector", Reply::Json(200, json!({
            "apiVersion":"discovery.k8s.io/v1","kind":"EndpointSliceList",
            "metadata":{"resourceVersion":"1"},
            "items":[{"apiVersion":"discovery.k8s.io/v1","kind":"EndpointSlice",
                "metadata":{"name":"echo","namespace":"probe","resourceVersion":"1",
                    "labels":{"kubernetes.io/service-name":"fn-echo"}},
                "addressType":"IPv4","ports":[],
                "endpoints":[{"addresses":[runtime.addr.ip().to_string()],"conditions":{"ready":true}}]
            }]
        })));
        kube.set_contains(
            "GET",
            "watch=true",
            Reply::Watch {
                events: vec![],
                hold: Some(std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0))),
            },
        );

        let (api, management) = free_addr_pair();
        let mut args = if volatile {
            vec![
                "--listen".into(),
                api.to_string(),
                "--management-listen".into(),
                management.to_string(),
                "--experimental-in-memory".into(),
            ]
        } else {
            persistent_args(api, management, &catalog.path)
        };
        if measurement_binary.is_none() {
            let max_age = if volatile { "150ms" } else { "5s" };
            args.push(format!(
                "--nanofaas.deployment.wakeup.ready-observation-max-age={max_age}"
            ));
        }
        let envs = [
            ("KUBECONFIG", kubeconfig.to_str().unwrap()),
            ("NANOFAAS_K8S_NAMESPACE", "probe"),
        ];
        let mut process = ServerProcess::spawn_binary(server_binary, &args, &envs);
        wait_until_ready(management).await;
        let added = post_function(
            api,
            &json!({
                "name":"echo","image":"nanofaas/echo:1","executionMode":"DEPLOYMENT","maxRetries":0
            }),
        )
        .await;
        assert_eq!(added.status, 201, "{added:?}");
        let status = if let Some(cli) = &cli {
            let body = run_management_cli(
                cli,
                api,
                catalog.directory(),
                &["fn", "replicas", "get", "echo"],
            )
            .await;
            serde_json::from_slice::<Value>(&body).unwrap()
        } else {
            let status = request(api, "GET", REPLICAS, &[], b"").await;
            assert_eq!(status.status, 200, "{status:?}");
            status.json()
        };
        assert_eq!(
            status,
            json!({"name":"echo","desiredReplicas":1,"readyReplicas":1})
        );

        let deployment_reads = || {
            kube.requests()
                .iter()
                .filter(|request| request.method == "GET" && request.path() == deployment)
                .count()
        };
        let reads_before = deployment_reads();
        if measurement_binary.is_none() && volatile {
            tokio::time::sleep(Duration::from_millis(220)).await;
            // A failed refresh can fall back to the last positive observation.
            kube.push("GET", &deployment, Reply::Status(403));
        }
        let before = runtime.paths().len();
        let invocation = request(
            api,
            "POST",
            "/v1/functions/echo:invoke",
            &json_headers(),
            br#"{"input":1}"#,
        )
        .await;
        assert_eq!(invocation.status, 200, "{invocation:?}");
        assert_eq!(&runtime.paths()[before..], ["/invoke"]);
        if measurement_binary.is_none() {
            assert_eq!(deployment_reads() - reads_before, usize::from(volatile));
        }
        #[cfg(target_os = "linux")]
        if measurement_binary.is_some() {
            measure_managed_dispatch(&process, api, volatile).await;
        }
        let patched = if let Some(cli) = &cli {
            let file = catalog.directory().join("patch.yaml");
            fs::write(&file, "timeoutMs: 45000\n").unwrap();
            let stdout = run_management_cli(
                cli,
                api,
                catalog.directory(),
                &["fn", "update", "echo", "-f", file.to_str().unwrap()],
            )
            .await;
            assert!(stdout.is_empty());
            request(api, "GET", "/v1/functions/echo", &[], b"").await
        } else {
            patch_function(api, "echo", &json!({"timeoutMs": 45000})).await
        };
        assert_eq!(patched.status, 200, "{patched:?}");
        assert_eq!(patched.json()["timeoutMs"], 45000);
        let requests = kube.requests();
        let patch = requests
            .iter()
            .find(|r| r.method == "PATCH" && r.path() == deployment)
            .expect("patch reached the managed Deployment")
            .json();
        assert_eq!(patch[0]["path"], "/spec/template/spec/containers/0/env");
        assert!(
            patch[0]["value"]
                .as_array()
                .unwrap()
                .iter()
                .any(|env| env["name"] == "TIMEOUT_MS" && env["value"] == "45000")
        );
        let applied_env = patch[0].clone();
        for invalid in [json!({}), json!({"replicas": -1})] {
            let response = request(
                api,
                "PUT",
                REPLICAS,
                &json_headers(),
                &serde_json::to_vec(&invalid).unwrap(),
            )
            .await;
            assert_eq!(response.status, 400, "{response:?}");
            assert_eq!(response.json()["error"], "VALIDATION_ERROR");
        }
        assert!(!kube.requests().iter().any(|r| r.path() == scale));
        let scaled = if let Some(cli) = &cli {
            let body = run_management_cli(
                cli,
                api,
                catalog.directory(),
                &["fn", "replicas", "set", "echo", "2"],
            )
            .await;
            serde_json::from_slice::<Value>(&body).unwrap()
        } else {
            let scaled = request(api, "PUT", REPLICAS, &json_headers(), br#"{"replicas":2}"#).await;
            assert_eq!(scaled.status, 200, "{scaled:?}");
            scaled.json()
        };
        assert_eq!(scaled, json!({"function":"echo","replicas":2}));
        assert_eq!(catalog.path.exists(), !volatile);
        if !volatile {
            let saved: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
            assert_eq!(
                saved["functions"][0]["deploymentMetadata"]["desiredReplicas"],
                2
            );
        }
        if !volatile {
            stop(process).await;
            let mut scaled_deployment = deployment_object;
            scaled_deployment["spec"]["replicas"] = json!(2);
            let mut observed_deployment = scaled_deployment.clone();
            let env = |timeout| {
                json!([
                    {"name": "TIMEOUT_MS", "value": timeout},
                    {"name": "NANOFAAS_HANDLER_TIMEOUT", "value": timeout}
                ])
            };
            scaled_deployment["spec"]["template"]["spec"]["containers"][0]["env"] = env("45000");
            if measurement_binary.is_none() {
                scaled_deployment["metadata"]["generation"] = json!(2);
                // Model a Deployment that still has the old env when the
                // process loads the persisted 45000 ms catalog value.
                observed_deployment["metadata"]["resourceVersion"] = json!("31");
                observed_deployment["metadata"]["generation"] = json!(2);
                observed_deployment["spec"]["template"]["spec"]["containers"][0]["env"] =
                    env("30000");
                scaled_deployment["metadata"]["resourceVersion"] = json!("32");
                kube.push(
                    "PATCH",
                    &deployment,
                    Reply::Json(200, scaled_deployment.clone()),
                );
            } else {
                observed_deployment = scaled_deployment.clone();
            }
            kube.set_method_reply("GET", &deployment, Reply::Json(200, observed_deployment));
            kube.set_method_reply("GET", HPA, Reply::Status(404));
            let before_restart = kube.requests().len();
            process = ServerProcess::spawn_binary(server_binary, &args, &envs);
            wait_until_ready(management).await;
            let restored = request(api, "GET", REPLICAS, &[], b"").await;
            assert_eq!(restored.status, 200, "{restored:?}");
            assert_eq!(restored.json()["desiredReplicas"], 2);
            if measurement_binary.is_none() {
                let requests = kube.requests();
                let patch = requests[before_restart..]
                    .iter()
                    .find(|r| r.method == "PATCH" && r.path() == deployment)
                    .expect("startup reapplies the persisted timeout")
                    .json();
                assert_eq!(
                    patch[0],
                    json!({"op":"add","path":"/metadata/resourceVersion","value":"31"})
                );
                assert_eq!(
                    patch[1], applied_env,
                    "restore must replay the complete live template"
                );
                // The EndpointSlice still advertises a reachable endpoint, while
                // the controller has yet to observe the replacement Deployment.
                let before = runtime.paths().len();
                let scale_writes = || {
                    kube.requests()
                        .iter()
                        .filter(|r| r.method == "PUT" && r.path() == scale)
                        .count()
                };
                let previous_writes = scale_writes();
                let mut invocation = tokio::spawn(async move {
                    request(
                        api,
                        "POST",
                        "/v1/functions/echo:invoke",
                        &json_headers(),
                        br#"{"input":1}"#,
                    )
                    .await
                });
                assert!(
                    tokio::time::timeout(Duration::from_millis(600), &mut invocation)
                        .await
                        .is_err(),
                    "restored function dispatched before the current Deployment was ready"
                );
                assert_eq!(runtime.paths().len(), before);
                scaled_deployment["status"]["observedGeneration"] = json!(2);
                kube.set_method_reply("GET", &deployment, Reply::Json(200, scaled_deployment));
                let response = tokio::time::timeout(WAIT, invocation)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(response.json()["status"], "success", "{response:?}");
                assert_eq!(&runtime.paths()[before..], ["/invoke"]);
                assert_eq!(scale_writes(), previous_writes);
            }
        }
        let partial = request(api, "DELETE", "/v1/functions/echo", &[], b"").await;
        assert_eq!(partial.status, 409, "{partial:?}");
        assert_eq!(partial.json()["error"], "FUNCTION_REMOVAL_PENDING");

        let removed = request(api, "DELETE", "/v1/functions/echo", &[], b"").await;
        assert_eq!(removed.status, 204, "{removed:?}");
        assert!(
            kube.requests().iter().any(|r| r.method == "PUT"
                && r.path() == scale
                && r.json()["spec"]["replicas"] == 2)
        );
        assert!(kube.requests().iter().any(|r| r.method == "POST"
            && r.path() == DEPLOYMENTS
            && r.authorization.as_deref() == Some("Bearer loopback-fixture")));
        stop(process).await;
        kube.shutdown().await;
    }
    runtime.shutdown().await;
}

#[cfg(feature = "k8s-deployment-provider")]
#[tokio::test]
async fn listeners_open_only_after_managed_reconciliation_finishes() {
    use kubernetes_http_fixture::{Fixture, Gate, Reply};
    use std::sync::{Arc, atomic::AtomicUsize};

    const DEPLOYMENT: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-managed";
    let kube = Fixture::start().await;
    kube.set_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Json(
            200,
            json!({
                "apiVersion":"discovery.k8s.io/v1", "kind":"EndpointSliceList",
                "metadata":{"resourceVersion":"1"}, "items":[]
            }),
        ),
    );
    kube.set_contains(
        "GET",
        "watch=true",
        Reply::Watch {
            events: vec![],
            hold: Some(Arc::new(AtomicUsize::new(0))),
        },
    );
    let catalog = TempCatalog::new("managed-startup-fence");
    let kubeconfig = write_loopback_kubeconfig(&catalog, kube.addr);
    let env = [
        ("KUBECONFIG", kubeconfig.to_str().unwrap()),
        ("NANOFAAS_K8S_NAMESPACE", "probe"),
    ];
    let mut snapshot: Value = serde_json::from_str(&managed_catalog()).unwrap();
    snapshot["functions"][0]["deploymentMetadata"]["deploymentObjects"] = json!({
        "namespace":"probe", "deployment":"fn-managed", "service":"fn-managed"
    });
    let entries = snapshot["functions"].as_array_mut().unwrap();
    entries.push(json!({"spec":{"name":"local","image":"unused","executionMode":"ECHO"}}));
    entries.push(json!({"spec":external_body("external", "http://127.0.0.1:1/invoke")}));
    catalog.write(&snapshot.to_string());

    kube.push("GET", DEPLOYMENT, Reply::Status(403));
    let (api, management) = free_addr_pair();
    let first = ServerProcess::spawn(&persistent_args(api, management, &catalog.path), &env);
    wait_until_ready(management).await;
    let list = request(api, "GET", "/v1/functions", &[], &[]).await.json();
    let names = |list: &Value| {
        list.as_array()
            .unwrap()
            .iter()
            .map(|record| record["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&list), ["external", "local"]);
    let unavailable = request(
        api,
        "POST",
        "/v1/functions/managed:invoke",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(unavailable.status, 409);
    assert_eq!(unavailable.json()["error"], "FUNCTION_APPLICATION_PENDING");
    let saved: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
    assert_eq!(saved["functions"].as_array().unwrap().len(), 3);
    stop(first).await;

    let gate = Arc::new(Gate::new(2));
    kube.push(
        "GET",
        DEPLOYMENT,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(
                200,
                json!({
                    "apiVersion":"apps/v1","kind":"Deployment",
                    "metadata":{"name":"fn-managed","namespace":"probe"},
                    "spec":{"replicas":1,"selector":{},"template":{"spec":{"containers":[{
                        "name":"function","image":"unused","env":[
                            {"name":"FUNCTION_NAME","value":"managed"},
                            {"name":"WARM","value":"true"},
                            {"name":"TIMEOUT_MS","value":"1000"},
                            {"name":"NANOFAAS_HANDLER_TIMEOUT","value":"1000"}
                        ]
                    }]}}},
                    "status":{"readyReplicas":1}
                }),
            )),
        },
    );
    kube.set_method_reply(
        "GET",
        "/api/v1/namespaces/probe/services/fn-managed",
        Reply::Json(
            200,
            json!({
                "apiVersion":"v1","kind":"Service","metadata":{"name":"fn-managed"},
                "spec":{"clusterIP":"None"}
            }),
        ),
    );
    kube.set_method_reply(
        "GET",
        "/apis/autoscaling/v2/namespaces/probe/horizontalpodautoscalers/fn-managed",
        Reply::Status(404),
    );
    let previous_requests = kube.requests().len();
    let (api, management) = free_addr_pair();
    let second = ServerProcess::spawn(&persistent_args(api, management, &catalog.path), &env);
    tokio::time::timeout(WAIT, async {
        while !kube
            .requests()
            .iter()
            .skip(previous_requests)
            .any(|request| request.path() == DEPLOYMENT)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_port_closed(api).await;
    assert_port_closed(management).await;
    gate.arrive_and_wait().await;
    wait_until_ready(management).await;
    let response = request(api, "GET", "/v1/functions", &[], &[]).await;
    assert_eq!(response.status, 200, "{response:?}");
    let list = response.json();
    assert_eq!(names(&list), ["external", "local", "managed"]);
    for (record, mode, backend) in [
        (&list[0], "EXTERNAL", None),
        (&list[1], "ECHO", None),
        (&list[2], "DEPLOYMENT", Some("k8s")),
    ] {
        assert_eq!(record["requestedExecutionMode"], mode);
        assert_eq!(record["effectiveExecutionMode"], mode);
        assert_eq!(
            record.get("deploymentBackend"),
            backend.map(Value::from).as_ref()
        );
    }
    stop(second).await;
    kube.shutdown().await;
}

#[cfg(feature = "k8s-deployment-provider")]
#[tokio::test]
async fn binary_image_validation_uses_the_client_namespace_then_default() {
    use kubernetes_http_fixture::{Fixture as Kube, Reply};

    for (with_context_namespace, expected) in [(true, "client-context"), (false, "default")] {
        let kube = Kube::start().await;
        let catalog = TempCatalog::new("image-validation-namespace");
        let kubeconfig = write_loopback_kubeconfig(&catalog, kube.addr);
        let mut env = vec![("KUBECONFIG", kubeconfig.to_str().unwrap())];
        if with_context_namespace {
            env.extend([
                ("NANOFAAS_K8S_NAMESPACE", "  "),
                ("POD_NAMESPACE", "deployment-only"),
            ]);
        } else {
            let mut config: Value =
                serde_json::from_slice(&fs::read(&kubeconfig).unwrap()).unwrap();
            config["contexts"][0]["context"]
                .as_object_mut()
                .unwrap()
                .remove("namespace");
            fs::write(&kubeconfig, serde_json::to_vec(&config).unwrap()).unwrap();
        }

        let path = format!("/api/v1/namespaces/{expected}/pods");
        // A conflict stops registration at the image validation step.
        kube.push("POST", &path, Reply::Status(409));
        let (api, management) = free_addr_pair();
        let args = persistent_args(api, management, &catalog.path);
        let process = ServerProcess::spawn(&args, &env);
        wait_until_ready(management).await;
        let image = "nanofaas/echo:1";
        let response = post_function(
            api,
            &json!({"name":"echo","image":image,"executionMode":"DEPLOYMENT"}),
        )
        .await;
        assert_eq!(response.status, 500, "{response:?}");
        let requests = kube.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[0].path(), path);
        let pod: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(pod["kind"], "Pod");
        assert_eq!(pod["spec"]["containers"][0]["image"], image);
        stop(process).await;
        kube.shutdown().await;
    }
}

#[cfg(feature = "k8s-deployment-provider")]
#[tokio::test]
async fn binary_rejects_unusable_selected_kubeconfig_before_binding() {
    let catalog = TempCatalog::new("invalid-kubeconfig");
    let kubeconfig = catalog.directory().join("kubeconfig.yaml");
    fs::write(&kubeconfig, " \n  \n").unwrap();
    let (api, management) = free_addr_pair();
    let args = persistent_args(api, management, &catalog.path);
    let mut process = ServerProcess::spawn(&args, &[("KUBECONFIG", kubeconfig.to_str().unwrap())]);
    let output = process.wait(WAIT).await;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("WhitespaceOnlyKubeconfig"), "{stderr}");
    assert!(stderr.contains("kubeconfig.yaml"), "{stderr}");
    assert_port_closed(api).await;
    assert_port_closed(management).await;
    assert!(!catalog.path.exists());
}

#[cfg(target_os = "linux")]
fn memory_kib(status_path: &Path, field: &str) -> u64 {
    let status = fs::read_to_string(status_path).unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .and_then(|value| value.split_whitespace().next())
        .unwrap()
        .parse()
        .unwrap()
}

#[cfg(target_os = "linux")]
async fn measure_managed_dispatch(process: &ServerProcess, api: SocketAddr, volatile: bool) {
    use tokio::time::{Instant, sleep_until};

    let status_path = PathBuf::from(format!("/proc/{}/status", process.pid()));
    let memory_kib = |field: &str| memory_kib(&status_path, field);

    let interval = Duration::from_millis(100);
    let mut idle_peak = 0;
    let idle_start = Instant::now();
    for index in 0..10 {
        sleep_until(idle_start + interval * index).await;
        idle_peak = idle_peak.max(memory_kib("VmRSS:"));
    }
    sleep_until(idle_start + Duration::from_secs(1)).await;
    let idle_high_water = memory_kib("VmHWM:");
    let mut load_peak = 0;
    let load_start = Instant::now();
    for index in 0..20 {
        sleep_until(load_start + interval * index).await;
        let response = request(
            api,
            "POST",
            "/v1/functions/echo:invoke",
            &json_headers(),
            br#"{"input":1}"#,
        )
        .await;
        assert_eq!(response.status, 200, "{response:?}");
        let result = response.json();
        assert_eq!(result["status"], "success", "{result}");
        assert_eq!(result["encoding"], "base64", "{result}");
        assert_eq!(result["output"], "b2s=", "{result}");
        load_peak = load_peak.max(memory_kib("VmRSS:"));
    }
    println!(
        "{}",
        json!({
            "volatile": volatile,
            "requestsCompleted": 20,
            "idleSampledRssPeakKiB": idle_peak,
            "idleKernelHwmKiB": idle_high_water,
            "loadSampledRssPeakKiB": load_peak,
            "loadKernelHwmKiB": memory_kib("VmHWM:")
        })
    );
}

#[cfg(feature = "k8s-deployment-provider")]
#[tokio::test]
async fn binary_refuses_delete_in_a_different_kubernetes_namespace() {
    use kubernetes_http_fixture::{Fixture, Reply};

    let kube = Fixture::start().await;
    kube.set_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Json(
            200,
            json!({
                "apiVersion":"discovery.k8s.io/v1","kind":"EndpointSliceList",
                "metadata":{"resourceVersion":"1"},"items":[]
            }),
        ),
    );
    kube.set_contains(
        "GET",
        "watch=true",
        Reply::Watch {
            events: vec![],
            hold: Some(std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0))),
        },
    );
    let catalog = TempCatalog::new("managed-other-namespace");
    let kubeconfig = write_loopback_kubeconfig(&catalog, kube.addr);
    let mut snapshot: Value = serde_json::from_str(&managed_catalog()).unwrap();
    snapshot["functions"][0]["deploymentMetadata"]["deploymentObjects"] = json!({
        "namespace":"old-probe","deployment":"fn-managed","service":"fn-managed"
    });
    catalog.write(&snapshot.to_string());
    let (api, management) = free_addr_pair();
    let process = ServerProcess::spawn(
        &persistent_args(api, management, &catalog.path),
        &[
            ("KUBECONFIG", kubeconfig.to_str().unwrap()),
            ("NANOFAAS_K8S_NAMESPACE", "probe"),
        ],
    );
    wait_until_ready(management).await;
    let removed = request(api, "DELETE", "/v1/functions/managed", &[], &[]).await;
    assert_eq!(removed.status, 503, "{removed:?}");
    assert_eq!(removed.json()["error"], "SERVICE_UNAVAILABLE");
    assert!(
        kube.requests()
            .iter()
            .all(|request| request.method == "GET")
    );
    let saved: Value = serde_json::from_slice(&catalog.bytes()).unwrap();
    assert_eq!(saved, snapshot);

    stop(process).await;
    kube.shutdown().await;
}
