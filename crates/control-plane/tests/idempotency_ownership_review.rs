//! Independent HTTP acceptance for keyed execution ownership (M2 Task 3b).
mod common;

use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::json;
use tokio::sync::watch;
use tokio::time::{Duration, sleep, timeout};

fn headers(key: &str) -> Vec<(String, String)> {
    vec![
        ("Content-Type".into(), "application/json".into()),
        ("Idempotency-Key".into(), key.into()),
    ]
}

async fn register(server: &TestServer, upstream: &FakeUpstream, name: &str) {
    let answer = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers(""),
        &serde_json::to_vec(
            &json!({"name":name,"image":"unused","executionMode":"EXTERNAL",
            "endpointUrl":upstream.url(),"maxRetries":0,"concurrency":8,"timeoutMs":5000}),
        )
        .unwrap(),
    )
    .await;
    assert_eq!(answer.status, 201, "{}", answer.text());
}

async fn start(upstream: &FakeUpstream) -> TestServer {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    register(&server, upstream, "key-review").await;
    server
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_keyed_waiters_share_one_execution_and_replay_original_payload() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"answer":9007199254740993}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        waiters_global: 8,
        waiters_per_function: 8,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "key-review").await;
    let addr = server.api_addr;
    let mut callers = tokio::task::JoinSet::new();
    for _ in 0..8 {
        callers.spawn(async move {
            request(
                addr,
                "POST",
                "/v1/functions/key-review:invoke",
                &headers("shared"),
                br#"{"input":1}"#,
            )
            .await
        });
    }
    assert!(
        upstream.wait_for_requests(1, Duration::from_secs(2)).await,
        "keyed invocation never dispatched"
    );
    timeout(Duration::from_secs(2), async {
        loop {
            if server.state.invocation_snapshot().waiters_global == 8 {
                break;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("eight independent waiters were not admitted");
    let occupied = server.state.invocation_snapshot();
    assert_eq!(occupied.waiters_by_name["key-review"], 8);
    assert_eq!(occupied.executions_global, 1);
    assert_eq!(occupied.live, 1);
    assert_eq!(occupied.outcomes, 0);
    for _ in 0..100 {
        let refused = request(
            addr,
            "POST",
            "/v1/functions/key-review:invoke",
            &headers("shared"),
            br#"{"input":2}"#,
        )
        .await;
        assert_eq!(refused.status, 429);
        assert_eq!(refused.json()["resource"], "waiter");
        assert_eq!(server.state.invocation_snapshot(), occupied);
    }
    assert_eq!(upstream.request_count(), 1);
    release.send(true).unwrap();
    let mut original = None;
    while let Some(answer) = callers.join_next().await {
        let answer = answer.unwrap();
        assert_eq!(answer.status, 200, "{}", answer.text());
        assert!(answer.text().contains("9007199254740993"));
        let body = answer.json();
        if let Some(expected) = &original {
            assert_eq!(&body, expected);
        } else {
            original = Some(body);
        }
    }
    // Java keys do not hash or compare the request payload. A later payload
    // must return the original keyed result, without executing again.
    for _ in 0..8 {
        callers.spawn(async move {
            request(
                addr,
                "POST",
                "/v1/functions/key-review:invoke",
                &headers("shared"),
                br#"{"input":999}"#,
            )
            .await
        });
    }
    while let Some(replay) = callers.join_next().await {
        let replay = replay.unwrap();
        assert_eq!(replay.status, 200);
        assert_eq!(Some(replay.json()), original);
    }
    assert_eq!(upstream.request_count(), 1);
    timeout(Duration::from_secs(2), async {
        loop {
            let snapshot = server.state.invocation_snapshot();
            if snapshot.waiters_global == 0
                && snapshot.live == 0
                && snapshot.input_bytes_global == 0
            {
                break;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("all started deliveries and the physical attempt must drain");
    let drained = server.state.invocation_snapshot();
    assert_eq!(drained.waiters_global, 0);
    assert_eq!(drained.executions_global, 0);
    assert_eq!(drained.live, 0);
    assert_eq!(drained.input_bytes_global, 0);
    assert_eq!(drained.outcomes, 1);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timed_out_keyed_waiter_does_not_cancel_execution_or_its_replay() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#""kept""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = start(&upstream).await;
    let mut short_headers = headers("survives");
    short_headers.push(("X-Timeout-Ms".into(), "50".into()));
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &short_headers,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(first.status, 408, "{}", first.text());
    let id = first.json()["executionId"].as_str().unwrap().to_owned();
    assert_eq!(upstream.request_count(), 1);
    assert_eq!(server.state.invocation_snapshot().executions_global, 1);
    assert_eq!(server.state.invocation_snapshot().waiters_global, 0);
    let addr = server.api_addr;
    let second = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/key-review:invoke",
            &headers("survives"),
            br#"{"input":2}"#,
        )
        .await
    });
    timeout(Duration::from_secs(2), async {
        while server.state.invocation_snapshot().waiters_global != 1 {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    release.send(true).unwrap();
    let second = second.await.unwrap();
    assert_eq!(second.status, 200);
    assert_eq!(second.json()["executionId"], id);
    assert_eq!(second.json()["output"], "kept");
    assert_eq!(upstream.request_count(), 1);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn delimiter_collisions_do_not_share_keys_between_functions() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig::default()).await;
    let server = start(&upstream).await;
    register(&server, &upstream, "a:b").await;
    register(&server, &upstream, "a").await;
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/a:b:invoke",
        &headers("c"),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(first.status, 200, "{}", first.text());
    let second = request(
        server.api_addr,
        "POST",
        "/v1/functions/a:invoke",
        &headers("b:c"),
        br#"{"input":2}"#,
    )
    .await;
    assert_eq!(second.status, 200, "{}", second.text());
    assert_ne!(first.json()["executionId"], second.json()["executionId"]);
    assert_eq!(upstream.request_count(), 2);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn byte_evicted_result_keeps_key_tombstone_and_replay_returns_gone() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#"{"large":"result exceeds one byte"}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        outcome_bytes: 1,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "key-review").await;
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("tombstone"),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(first.status, 200, "{}", first.text());
    let id = first.json()["executionId"].as_str().unwrap().to_owned();
    assert_eq!(first.json()["output"]["large"], "result exceeds one byte");
    let replay = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("tombstone"),
        br#"{"input":2}"#,
    )
    .await;
    assert_eq!(replay.status, 410, "{}", replay.text());
    assert!(replay.body.is_empty());
    assert_eq!(replay.header("x-execution-id"), Some(id.as_str()));
    let status = request(
        server.api_addr,
        "GET",
        &format!("/v1/executions/{id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(status.status, 404);
    assert_eq!(
        upstream.request_count(),
        1,
        "an evicted result must not make its key reclaimable"
    );
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn replay_does_not_readmit_or_reestimate_the_replacement_input() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig::default()).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        retained_input_max_bytes: 128,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "key-review").await;
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("original"),
        br#"{"input":0}"#,
    )
    .await;
    assert_eq!(first.status, 200, "{}", first.text());
    let replacement = serde_json::to_vec(&json!({"input":"x".repeat(1024)})).unwrap();
    // InvocationExecutionFactory estimates input only when creating a fresh
    // record; an existing key bypasses that admission, but not HTTP parsing.
    let replay = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("original"),
        &replacement,
    )
    .await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.json(), first.json());
    let fresh = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("new-key"),
        &replacement,
    )
    .await;
    assert_eq!(fresh.status, 400);
    assert_eq!(upstream.request_count(), 1);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evicted_callback_result_is_gone_even_while_original_transport_is_still_held() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        outcome_bytes: 1,
        ..Config::default()
    })
    .await;
    register(&server, &upstream, "key-review").await;
    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/key-review:invoke",
            &headers("callback"),
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let callback = request(
        addr,
        "POST",
        &format!("/v1/internal/executions/{id}:complete"),
        &[
            ("Content-Type".into(), "application/json".into()),
            ("X-Dispatch-Attempt".into(), "1".into()),
        ],
        br#"{"success":true,"output":"callback-result","statusCode":200}"#,
    )
    .await;
    assert_eq!(callback.status, 204);
    let first = first.await.unwrap();
    assert_eq!(first.status, 200);
    assert_eq!(first.json()["output"], "callback-result");
    let snapshot = server.state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 0);
    assert!(snapshot.input_bytes_global > 0);
    assert_eq!(
        snapshot.concurrency_by_generation.values().sum::<usize>(),
        1
    );
    let replay = timeout(
        Duration::from_secs(2),
        request(
            addr,
            "POST",
            "/v1/functions/key-review:invoke",
            &headers("callback"),
            br#"{"input":2}"#,
        ),
    )
    .await
    .expect("completed physical record was mistaken for a live keyed result");
    assert_eq!(replay.status, 410, "{}", replay.text());
    assert!(replay.body.is_empty());
    assert_eq!(replay.header("x-execution-id"), Some(id.as_str()));
    assert_eq!(upstream.request_count(), 1);
    release.send(true).unwrap();
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyed_callback_replay_preserves_payload_but_normalizes_archived_zero_status() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = start(&upstream).await;
    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/key-review:invoke",
            &headers("kept-callback"),
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let completed = request(addr, "POST", &format!("/v1/internal/executions/{id}:complete"),
        &[("Content-Type".into(), "application/json".into())],
        br#"{"success":true,"output":{"number":9007199254740993},"statusCode":0,"headers":{"X-Result":"same"},"encoding":"custom"}"#).await;
    assert_eq!(completed.status, 204);
    let first = first.await.unwrap();
    assert_eq!(first.status, 200);
    assert_eq!(first.json()["statusCode"], 0);
    let replay = timeout(
        Duration::from_secs(2),
        request(
            addr,
            "POST",
            "/v1/functions/key-review:invoke",
            &headers("kept-callback"),
            br#"{"input":2}"#,
        ),
    )
    .await
    .expect("replay waited for a transport after callback completion");
    assert_eq!(replay.status, 200);
    let mut expected = first.json();
    expected["statusCode"] = serde_json::Value::Null;
    assert_eq!(replay.json(), expected);
    assert!(replay.text().contains("9007199254740993"));
    assert_eq!(replay.json()["headers"]["x-result"], "same");
    assert_eq!(replay.json()["encoding"], "custom");
    assert_eq!(upstream.request_count(), 1);
    release.send(true).unwrap();
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn function_recreation_does_not_silently_change_existing_key_identity() {
    let old_upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#""old-generation""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let new_upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#""new-generation""#.to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = start(&old_upstream).await;
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("kept-key"),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(first.status, 200, "{}", first.text());
    let removed = request(
        server.api_addr,
        "DELETE",
        "/v1/functions/key-review",
        &[],
        &[],
    )
    .await;
    assert_eq!(removed.status, 204);
    register(&server, &new_upstream, "key-review").await;
    // Java keys are scoped to the function name, not registry generation.
    // Physical ownership is generation-fenced, but deduplication remains valid
    // for the original key throughout its retained terminal lifetime.
    let replay = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("kept-key"),
        br#"{"input":2}"#,
    )
    .await;
    assert_eq!(replay.status, 200);
    assert_eq!(replay.json(), first.json());
    assert_eq!(new_upstream.request_count(), 0);
    let fresh = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("fresh-key"),
        br#"{"input":3}"#,
    )
    .await;
    assert_eq!(fresh.status, 200);
    assert_eq!(fresh.json()["output"], "new-generation");
    assert_ne!(fresh.json()["executionId"], first.json()["executionId"]);
    assert_eq!(old_upstream.request_count(), 1);
    assert_eq!(new_upstream.request_count(), 1);
    server.shutdown().await;
    old_upstream.shutdown().await;
    new_upstream.shutdown().await;
}

#[tokio::test]
async fn non_ascii_header_keys_are_neither_ignored_nor_lossily_merged() {
    async fn invoke(addr: std::net::SocketAddr, key: &[u8]) -> serde_json::Value {
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("http://{addr}/v1/functions/key-review:invoke"))
            .header("Content-Type", "application/json")
            .header(
                "Idempotency-Key",
                axum::http::HeaderValue::from_bytes(key).unwrap(),
            )
            .body(r#"{"input":1}"#)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body = response.bytes().await.unwrap();
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        serde_json::from_slice(&body).unwrap()
    }
    let upstream = FakeUpstream::start(FakeUpstreamConfig::default()).await;
    let server = start(&upstream).await;
    let mut identities = std::collections::HashSet::new();
    // Netty's HTTP header decoder maps byte values to Latin-1 characters.
    // NBSP is not Java isBlank whitespace, and invalid UTF-8 bytes must not
    // collapse into the same replacement character or silently drop the key.
    for key in [b"\xa0".as_slice(), b"\xff".as_slice(), b"\xfe".as_slice()] {
        let first = invoke(server.api_addr, key).await;
        let replay = invoke(server.api_addr, key).await;
        assert_eq!(replay, first);
        assert!(identities.insert(first["executionId"].as_str().unwrap().to_owned()));
    }
    let captured = upstream.requests();
    let forwarded: Vec<_> = captured
        .iter()
        .map(|request| request.header("idempotency-key"))
        .collect();
    assert_eq!(forwarded, [Some("\u{a0}"), Some("ÿ"), Some("þ")]);
    assert_eq!(upstream.request_count(), 3);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn repeated_key_headers_follow_spring_string_binding_instead_of_using_only_the_first() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig::default()).await;
    let server = start(&upstream).await;
    let mut repeated = headers("left");
    repeated.push(("Idempotency-Key".into(), "right".into()));
    // Spring WebFlux resolves repeated @RequestHeader values to a collection;
    // its String converter joins that collection with a comma, without spaces.
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &repeated,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(first.status, 200, "{}", first.text());
    let replay = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("left,right"),
        br#"{"input":2}"#,
    )
    .await;
    assert_eq!(replay.status, 200);
    assert_eq!(replay.json(), first.json());
    let distinct = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("left"),
        br#"{"input":3}"#,
    )
    .await;
    assert_eq!(distinct.status, 200);
    assert_ne!(distinct.json()["executionId"], first.json()["executionId"]);
    assert_eq!(upstream.request_count(), 2);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_replay_still_respects_global_waiter_capacity() {
    replay_waiter_capacity(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gone_replay_still_respects_global_waiter_capacity() {
    replay_waiter_capacity(true).await;
}

async fn replay_waiter_capacity(evict: bool) {
    let fast = FakeUpstream::start(FakeUpstreamConfig::default()).await;
    let (release, gate) = watch::channel(false);
    let blocked = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let mut config = Config {
        experimental_in_memory: true,
        waiters_global: 1,
        waiters_per_function: 1,
        ..Config::default()
    };
    if evict {
        config.outcome_bytes = 1;
    }
    let server = TestServer::start(config).await;
    register(&server, &fast, "key-review").await;
    register(&server, &blocked, "blocked").await;
    let first = request(
        server.api_addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("kept"),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(first.status, 200, "{}", first.text());
    let id = first.json()["executionId"].as_str().unwrap().to_owned();
    let addr = server.api_addr;
    let blocking = tokio::spawn(async move {
        request(
            addr,
            "POST",
            "/v1/functions/blocked:invoke",
            &[("Content-Type".into(), "application/json".into())],
            br#"{"input":1}"#,
        )
        .await
    });
    assert!(blocked.wait_for_requests(1, Duration::from_secs(2)).await);
    assert_eq!(server.state.invocation_snapshot().waiters_global, 1);
    let refused = request(
        addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("kept"),
        br#"{"input":2}"#,
    )
    .await;
    assert_eq!(
        refused.status,
        429,
        "settled/gone replay bypassed waiter admission: {}",
        refused.text()
    );
    assert_eq!(refused.json()["resource"], "waiter");
    release.send(true).unwrap();
    assert_eq!(blocking.await.unwrap().status, 200);
    let replay = request(
        addr,
        "POST",
        "/v1/functions/key-review:invoke",
        &headers("kept"),
        br#"{"input":3}"#,
    )
    .await;
    if evict {
        assert_eq!(replay.status, 410);
        assert!(replay.body.is_empty());
        assert_eq!(replay.header("x-execution-id"), Some(id.as_str()));
    } else {
        assert_eq!(replay.status, 200);
        assert_eq!(replay.json(), first.json());
    }
    assert_eq!(fast.request_count(), 1);
    assert_eq!(blocked.request_count(), 1);
    server.shutdown().await;
    fast.shutdown().await;
    blocked.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_keyed_batches_drain_keys_results_and_execution_ownership() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        max_keys: 8,
        ttl: Duration::from_millis(100),
        // This regression is about keyed ownership, not admission pressure.
        // A sync-only artifact defaults to SYNC_QUEUE; keep its depth cap but
        // skip the estimated-wait filter so all 32 callers join.
        #[cfg(feature = "sync-queue")]
        sync_queue: nanofaas_control_plane::config::SyncQueueConfig {
            admission_enabled: false,
            ..nanofaas_control_plane::config::SyncQueueConfig::default()
        },
        ..Config::default()
    })
    .await;
    for cycle in 0..5 {
        let (release, gate) = watch::channel(false);
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            release: Some(gate),
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: br#"{"answer":9007199254740993}"#.to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        register(&server, &upstream, "key-review").await;
        let mut callers = tokio::task::JoinSet::new();
        for key in 0..8 {
            for _ in 0..4 {
                let addr = server.api_addr;
                callers.spawn(async move {
                    let response = request(
                        addr,
                        "POST",
                        "/v1/functions/key-review:invoke",
                        &headers(&format!("cycle-{cycle}-key-{key}")),
                        br#"{"input":1}"#,
                    )
                    .await;
                    (key, response)
                });
            }
        }
        timeout(Duration::from_secs(3), async {
            while server.state.invocation_snapshot().waiters_global != 32 {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("all keyed callers must join before terminal TTL starts");
        assert!(upstream.wait_for_requests(8, Duration::from_secs(2)).await);
        assert_eq!(upstream.request_count(), 8);
        release.send(true).unwrap();
        let mut identities = std::collections::BTreeMap::new();
        while let Some(joined) = callers.join_next().await {
            let (key, response) = joined.unwrap();
            assert_eq!(response.status, 200, "{}", response.text());
            assert!(response.text().contains("9007199254740993"));
            let id = response.json()["executionId"].as_str().unwrap().to_owned();
            if let Some(previous) = identities.insert(key, id.clone()) {
                assert_eq!(id, previous);
            }
        }
        assert_eq!(identities.len(), 8);
        // Observation only: no status GET or request drives the cleanup.
        timeout(Duration::from_secs(3), async {
            loop {
                let s = server.state.invocation_snapshot();
                if s.idempotency_keys_held == 0
                    && s.outcomes == 0
                    && s.live == 0
                    && s.executions_global == 0
                    && s.input_bytes_global == 0
                    && s.waiters_global == 0
                {
                    break;
                }
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("background maintenance and transport drain must release every batch");
        assert_eq!(upstream.request_count(), 8);
        let deleted = request(
            server.api_addr,
            "DELETE",
            "/v1/functions/key-review",
            &[],
            &[],
        )
        .await;
        assert_eq!(deleted.status, 204);
        upstream.shutdown().await;
    }
    server.shutdown().await;
}
