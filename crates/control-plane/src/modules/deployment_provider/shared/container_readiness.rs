pub(crate) use nanofaas_execution_runtime::container_readiness::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kubernetes_http_fixture::{Fixture, Reply};
    use serde_json::json;
    use std::time::Duration;

    #[tokio::test]
    async fn health_checks_retry_until_the_runtime_responds_successfully() {
        let runtime = Fixture::start().await;
        runtime.push("GET", "/health", Reply::Status(503));
        runtime.push(
            "GET",
            "/health",
            Reply::StatusWithHeaders(302, vec![("Location".into(), "/decoy".into())]),
        );
        runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
        let probe = ReadinessProbe::new().unwrap();
        let base = format!("http://{}", runtime.addr);
        assert!(
            probe
                .wait_ready(&base, Duration::from_secs(2), Duration::from_millis(5))
                .await
        );
        assert_eq!(
            runtime
                .requests()
                .iter()
                .map(|request| request.path())
                .collect::<Vec<_>>(),
            ["/health", "/health", "/health"]
        );
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn a_success_status_with_a_stalled_body_cannot_finish_readiness() {
        let runtime = Fixture::start().await;
        runtime.push(
            "GET",
            "/health",
            Reply::DelayedJson {
                code: 200,
                value: json!({"status":"up"}),
                delay: Duration::from_secs(1),
            },
        );
        let probe = ReadinessProbe::new().unwrap();
        let base = format!("http://{}", runtime.addr);
        let ready = tokio::time::timeout(
            Duration::from_millis(500),
            probe.wait_ready(&base, Duration::from_millis(80), Duration::from_millis(5)),
        )
        .await
        .expect("the configured readiness deadline must interrupt the body read");
        assert!(!ready);
        assert_eq!(runtime.requests().len(), 1);
        runtime.shutdown().await;
    }
    #[tokio::test]
    async fn one_shot_adoption_requires_an_idle_runtime_with_physical_release_proof() {
        let runtime = Fixture::start().await;
        let path = "/runtime/status";
        let idle = json!({
            "schemaVersion": 1,
            "maxConcurrentHandlers": 1,
            "activeHandlers": 0,
            "physicalReleaseProof": true,
            "incarnation": "process-1"
        });
        runtime.push("GET", path, Reply::Json(200, idle.clone()));
        let base = format!("http://{}", runtime.addr);
        let probe = ReadinessProbe::new().unwrap();
        assert_eq!(
            probe.idle_incarnation(&base).await.as_deref(),
            Some("process-1")
        );
        for (field, value) in [
            ("activeHandlers", json!(1)),
            ("schemaVersion", json!(1.0)),
            ("schemaVersion", json!(1.9)),
            ("maxConcurrentHandlers", json!(1.9)),
            ("activeHandlers", json!(0.9)),
            ("activeHandlers", json!("0")),
            ("physicalReleaseProof", json!("true")),
            ("incarnation", json!(123)),
            ("incarnation", json!(" ")),
            ("incarnation", json!("😀".repeat(129))),
            ("extra", json!("x".repeat(64 * 1024))),
        ] {
            let mut invalid = idle.clone();
            invalid[field] = value;
            runtime.push("GET", path, Reply::Json(200, invalid));
            assert_eq!(probe.idle_incarnation(&base).await, None, "field {field}");
        }
        runtime.shutdown().await;
    }
    #[tokio::test]
    async fn a_release_receipt_must_match_the_runtime_execution_and_attempt() {
        let runtime = Fixture::start().await;
        let path = "/runtime/executions/id%20%2F%2B%3F";
        let released = json!({
            "state": "RELEASED", "incarnation": "process-1", "executionId": "id /+?",
            "dispatchAttempt": "2", "handlerStarted": true, "occupancySeconds": 0.125
        });
        runtime.push("GET", path, Reply::Json(200, released.clone()));
        let mut active = released.clone();
        active["state"] = json!("ACTIVE");
        active.as_object_mut().unwrap().remove("occupancySeconds");
        runtime.push("GET", path, Reply::Json(200, active));
        for (field, value) in [
            ("incarnation", json!("other-process")),
            ("executionId", json!("different-execution")),
            ("dispatchAttempt", json!("1")),
            ("occupancySeconds", json!(-0.1)),
            ("occupancySeconds", json!("0.125")),
            ("occupancySeconds", serde_json::from_str("1e999").unwrap()),
        ] {
            let mut invalid = released.clone();
            invalid[field] = value;
            runtime.push("GET", path, Reply::Json(200, invalid));
        }
        let base = format!("http://{}", runtime.addr);
        let probe = ReadinessProbe::new().unwrap();
        let observe = || probe.observe_execution(&base, "id /+?", Some("2"), "process-1");
        assert_eq!(
            observe().await,
            Some(ExecutionProof::Released {
                handler_started: true
            })
        );
        assert_eq!(
            observe().await,
            Some(ExecutionProof::Active {
                handler_started: true
            })
        );
        for _ in 0..6 {
            assert_eq!(observe().await, None);
        }
        assert!(
            runtime
                .requests()
                .iter()
                .all(|request| request.path() == path)
        );
        runtime.shutdown().await;
    }
}
