//! HTTP readiness for locally managed replicas.

use std::time::Duration;

use crate::body_buffer::append_within_limit;
use crate::java_text::java_is_blank;
use reqwest::{Client, StatusCode, Url, redirect::Policy};
use serde::Deserialize;
use tokio::time::{sleep, timeout};

const MAX_RUNTIME_STATUS_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RuntimeStatus {
    schema_version: i32,
    max_concurrent_handlers: i32,
    active_handlers: i32,
    physical_release_proof: bool,
    incarnation: String,
}

pub(crate) struct ReadinessProbe(Client);

impl ReadinessProbe {
    pub(crate) fn new() -> Result<Self, reqwest::Error> {
        Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .map(Self)
    }

    pub(crate) async fn wait_ready(
        &self,
        base_url: &str,
        deadline: Duration,
        poll_interval: Duration,
    ) -> bool {
        let Ok(url) = Url::parse(base_url).and_then(|base| base.join("/health")) else {
            return false;
        };
        let pause = poll_interval.max(Duration::from_millis(1));
        timeout(deadline, async {
            loop {
                if self.is_ready(&url).await {
                    return true;
                }
                sleep(pause).await;
            }
        })
        .await
        .unwrap_or(false)
    }

    /// One-shot recovery is permitted only with positive evidence from the
    /// runtime. A transport or decoding error never grants an incarnation.
    pub(crate) async fn idle_incarnation(&self, base_url: &str) -> Option<String> {
        let endpoint = Url::parse(base_url).ok()?.join("/runtime/status").ok()?;
        let mut response = self.0.get(endpoint).send().await.ok()?;
        if response.status() != StatusCode::OK
            || response
                .content_length()
                .is_some_and(|length| length > MAX_RUNTIME_STATUS_BYTES as u64)
        {
            return None;
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if chunk.len() > MAX_RUNTIME_STATUS_BYTES - bytes.len() {
                return None;
            }
            append_within_limit(&mut bytes, &chunk, MAX_RUNTIME_STATUS_BYTES);
        }
        let status: RuntimeStatus = serde_json::from_slice(&bytes).ok()?;
        if status.schema_version != 1
            || status.max_concurrent_handlers != 1
            || status.active_handlers != 0
            || !status.physical_release_proof
            || java_is_blank(&status.incarnation)
            || status.incarnation.encode_utf16().count() > 256
        {
            return None;
        }
        Some(status.incarnation)
    }

    async fn is_ready(&self, url: &Url) -> bool {
        let Ok(mut response) = self.0.get(url.clone()).send().await else {
            return false;
        };
        if !response.status().is_success() {
            return false;
        }
        // Complete the response without accumulating the health payload.
        loop {
            match response.chunk().await {
                Ok(Some(_)) => {}
                Ok(None) => return true,
                Err(_) => return false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kubernetes_http_fixture::{Fixture, Reply};
    use serde_json::json;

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
        for (field, value) in [
            ("activeHandlers", json!(1)),
            ("schemaVersion", json!(1.0)),
            ("physicalReleaseProof", json!("true")),
            ("incarnation", json!(" ")),
            ("incarnation", json!("😀".repeat(129))),
            ("extra", json!("x".repeat(64 * 1024))),
        ] {
            let mut invalid = idle.clone();
            invalid[field] = value;
            runtime.push("GET", path, Reply::Json(200, invalid));
        }
        let base = format!("http://{}", runtime.addr);
        let probe = ReadinessProbe::new().unwrap();
        assert_eq!(
            probe.idle_incarnation(&base).await.as_deref(),
            Some("process-1")
        );
        for _ in 0..6 {
            assert_eq!(probe.idle_incarnation(&base).await, None);
        }
        runtime.shutdown().await;
    }
}
