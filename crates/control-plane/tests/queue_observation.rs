//! Check the actual process log stream, independently of event delivery order.
#![cfg(all(unix, feature = "async-queue"))]

mod common;
use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::{FakeUpstream, FakeUpstreamConfig, request};
use serde_json::Value;
use std::time::Duration;

#[tokio::test]
async fn queue_observation_is_opt_in() {
    for (level, enabled) in [("INFO", false), ("WARN", true), ("INFO", true)] {
        let (api, management) = free_addr_pair();
        let mut args = volatile_args(api, management);
        if enabled {
            args.push("--nanofaas.queue-observation=true".into());
        }
        let mut server = ServerProcess::spawn(
            &args,
            &[
                ("NANOFAAS_LOG_FORMAT", "json"),
                ("NANOFAAS_LOG_LEVEL", level),
            ],
        );
        wait_until_ready(management).await;
        let headers = [("Content-Type".to_owned(), "application/json".to_owned())];
        let unknown = request(
            api,
            "POST",
            "/v1/functions/missing:enqueue",
            &headers,
            br#"{"input":{}}"#,
        )
        .await;
        assert_eq!(unknown.status, 404);
        let upstream = FakeUpstream::start(FakeUpstreamConfig {
            status: 503,
            body: b"{}".to_vec(),
            ..FakeUpstreamConfig::default()
        })
        .await;
        let function = serde_json::json!({"name":"identity","image":"fixture","executionMode":"EXTERNAL",
          "endpointUrl":format!("{}/invoke",upstream.url()),"maxRetries":1});
        let registration = request(
            api,
            "POST",
            "/v1/functions",
            &headers,
            &serde_json::to_vec(&function).unwrap(),
        )
        .await;
        assert_eq!(registration.status, 201);
        let queued = request(
            api,
            "POST",
            "/v1/functions/identity:enqueue",
            &headers,
            br#"{"input":{}}"#,
        )
        .await;
        assert_eq!(queued.status, 202);
        let id = queued.json()["executionId"].as_str().unwrap().to_owned();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = request(api, "GET", &format!("/v1/executions/{id}"), &[], &[]).await;
                if status.json()["status"] == "error" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(upstream.request_count(), 2);
        server.sigterm();
        let output = server.wait(Duration::from_secs(5)).await;
        assert!(output.status.success());
        let events: Vec<Value> = std::str::from_utf8(&output.stdout)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|event| event["message"] == "queue observation")
            .collect();
        if !enabled {
            assert!(events.is_empty(), "{events:?}");
            continue;
        }
        assert_eq!(events.len(), 4, "{events:?}");
        for event in &events {
            assert_eq!(
                event["logger"],
                "it.unimib.datai.nanofaas.scheduler.QueueObservation"
            );
            assert_eq!(event["level"], "INFO");
            assert_eq!(event["attributes"]["executionId"], id);
            assert_eq!(
                event["attributes"]["processId"],
                events[0]["attributes"]["processId"]
            );
        }
        for attempt in 1..=2 {
            let stamp = |kind: &str| {
                events
                    .iter()
                    .find(|e| {
                        e["attributes"]["event"] == kind && e["attributes"]["attempt"] == attempt
                    })
                    .unwrap()["attributes"]["monotonicNanos"]
                    .as_u64()
                    .unwrap()
            };
            assert!(stamp("QUEUED") <= stamp("DISPATCH"));
        }
    }
}
