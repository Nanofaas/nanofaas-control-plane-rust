//! Independent source-derived archived cold-start metadata contracts.
mod common;
use common::{FakeUpstream, FakeUpstreamConfig, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};

#[tokio::test]
async fn archived_init_duration_follows_java_completion_and_outcome_sentinel() {
    // AttemptCompletion only marks cold-start metadata if coldStart=true;
    // missing duration then becomes zero. Outcome.NO_INIT=-1 maps to null.
    let mut failures = Vec::new();
    for (cold, duration, expected) in [
        (true, Some("-1"), Value::Null),
        (true, None, json!(0)),
        (true, Some("invalid"), json!(0)),
        (true, Some("0"), json!(0)),
        (true, Some("-2"), json!(-2)),
        (false, Some("42"), Value::Null),
    ] {
        let mut upstream_headers = vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-Cold-Start".into(), cold.to_string()),
        ];
        if let Some(duration) = duration {
            upstream_headers.push(("X-Init-Duration-Ms".into(), duration.into()));
        }
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            headers: upstream_headers,
            body: b"{}".to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        let server = TestServer::start(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await;
        let headers = vec![("Content-Type".into(), "application/json".into())];
        let registered=request(server.api_addr,"POST","/v1/functions",&headers,&serde_json::to_vec(&json!({"name":"metadata-review","image":"unused","executionMode":"EXTERNAL","endpointUrl":upstream.url(),"maxRetries":0})).unwrap()).await;
        assert_eq!(registered.status, 201, "{}", registered.text());
        for key in [None, Some("keyed")] {
            let mut invocation_headers = headers.clone();
            if let Some(key) = key {
                invocation_headers.push(("Idempotency-Key".into(), key.into()));
            }
            let answer = request(
                server.api_addr,
                "POST",
                "/v1/functions/metadata-review:invoke",
                &invocation_headers,
                br#"{"input":1}"#,
            )
            .await;
            assert_eq!(answer.status, 200, "{}", answer.text());
            let id = answer.json()["executionId"].as_str().unwrap().to_string();
            // Wait for physical ownership to drain so this observes archived,
            // rather than transient live, metadata.
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while server.state.invocation_snapshot().live != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let archived = request(
                server.api_addr,
                "GET",
                &format!("/v1/executions/{id}"),
                &[],
                &[],
            )
            .await;
            assert_eq!(archived.status, 200);
            let actual = archived.json();
            if actual["initDurationMs"] != expected || actual["coldStart"] != cold {
                failures.push(format!("cold={cold} duration={duration:?} key={key:?}: expected init={expected}, received {actual}"));
            }
        }
        server.shutdown().await;
        upstream.shutdown().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
