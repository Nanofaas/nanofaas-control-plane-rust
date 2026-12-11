//! HTTP readiness for locally managed replicas.

use std::time::Duration;

use crate::body_buffer::append_within_limit;
use crate::java_text::java_is_blank;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Client, StatusCode, Url, redirect::Policy};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::time::{sleep, timeout};

const MAX_RUNTIME_OBSERVATION_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RuntimeStatus {
    schema_version: i32,
    max_concurrent_handlers: i32,
    active_handlers: i32,
    physical_release_proof: bool,
    incarnation: String,
}

const EXECUTION_PATH_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'*');

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ExecutionProof {
    Active { handler_started: bool },
    Released { handler_started: bool },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecutionStatus {
    state: String,
    incarnation: String,
    execution_id: String,
    dispatch_attempt: Value,
    #[serde(default)]
    handler_started: Value,
    #[serde(default)]
    occupancy_seconds: Value,
}

#[derive(Clone)]
pub(crate) struct ReadinessProbe {
    client: Client,
    /// Test-only loopback rewrite. Production probes always use the observed
    /// replica URL.
    #[cfg(all(test, unix))]
    loopback_port: Option<u16>,
}

impl ReadinessProbe {
    pub(crate) fn new() -> Result<Self, reqwest::Error> {
        Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .map(|client| Self {
                client,
                #[cfg(all(test, unix))]
                loopback_port: None,
            })
    }

    /// Test seam: named-network replica URLs are rewritten to the loopback
    /// readiness fixture. No production address authority is added.
    #[cfg(all(test, unix))]
    pub(crate) fn loopback(port: u16) -> Result<Self, reqwest::Error> {
        let mut probe = Self::new()?;
        probe.loopback_port = Some(port);
        Ok(probe)
    }

    #[cfg(all(test, unix, feature = "forecasting", offload_profiles))]
    pub(crate) fn test_invocation_endpoint(&self, url: &str) -> Option<String> {
        self.endpoint(url, "").map(Into::into)
    }

    fn endpoint(&self, base_url: &str, path: &str) -> Option<Url> {
        let url = Url::parse(base_url).ok()?.join(path).ok()?;
        #[cfg(all(test, unix))]
        if let Some(port) = self.loopback_port {
            let mut url = url;
            url.set_host(Some("127.0.0.1")).ok()?;
            url.set_port(Some(port)).ok()?;
            return Some(url);
        }
        Some(url)
    }

    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub(crate) async fn ready_now(&self, base_url: &str) -> bool {
        match self.endpoint(base_url, "/health") {
            Some(url) => self.is_ready(&url).await,
            None => false,
        }
    }

    pub(crate) async fn wait_ready(
        &self,
        base_url: &str,
        deadline: Duration,
        poll_interval: Duration,
    ) -> bool {
        let Some(url) = self.endpoint(base_url, "/health") else {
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
        let status = self.runtime_status(base_url).await?;
        (status.active_handlers == 0).then_some(status.incarnation)
    }

    /// Verify the same installed runtime. An occupied but healthy slot still
    /// contributes capacity; quiescing is checked by the slot owner.
    pub(crate) async fn observes_installed_runtime(
        &self,
        base_url: &str,
        incarnation: &str,
    ) -> bool {
        let Some(health) = self.endpoint(base_url, "/health") else {
            return false;
        };
        self.is_ready(&health).await
            && self
                .runtime_status(base_url)
                .await
                .is_some_and(|status| status.incarnation == incarnation)
    }

    async fn runtime_status(&self, base_url: &str) -> Option<RuntimeStatus> {
        let endpoint = self.endpoint(base_url, "/runtime/status")?;
        let status: RuntimeStatus = self.read_observation(endpoint).await?;
        (status.schema_version == 1
            && status.max_concurrent_handlers == 1
            && (0..=1).contains(&status.active_handlers)
            && status.physical_release_proof
            && !java_is_blank(&status.incarnation)
            && status.incarnation.encode_utf16().take(257).count() <= 256)
            .then_some(status)
    }

    /// Observations are usable only for the specific physical lease queried.
    pub(crate) async fn observe_execution(
        &self,
        base_url: &str,
        execution_id: &str,
        dispatch_attempt: Option<&str>,
        incarnation: &str,
    ) -> Option<ExecutionProof> {
        if matches!(execution_id, "" | "." | "..") {
            return None;
        }
        let encoded = utf8_percent_encode(execution_id, EXECUTION_PATH_SEGMENT);
        let endpoint = self.endpoint(base_url, &format!("/runtime/executions/{encoded}"))?;
        let status: ExecutionStatus = self.read_observation(endpoint).await?;
        let attempt_matches = match &status.dispatch_attempt {
            Value::Null => dispatch_attempt.is_none(),
            Value::String(received) => dispatch_attempt == Some(received),
            Value::Number(received) => dispatch_attempt == Some(received.as_str()),
            _ => false,
        };
        if status.incarnation != incarnation
            || status.execution_id != execution_id
            || !attempt_matches
        {
            return None;
        }
        let handler_started = status.handler_started.as_bool().unwrap_or(false);
        match status.state.as_str() {
            "ACTIVE" => Some(ExecutionProof::Active { handler_started }),
            "RELEASED"
                if status
                    .occupancy_seconds
                    .as_f64()
                    .is_some_and(|seconds| seconds.is_finite() && seconds >= 0.0) =>
            {
                Some(ExecutionProof::Released { handler_started })
            }
            _ => None,
        }
    }

    async fn read_observation<T: DeserializeOwned>(&self, endpoint: Url) -> Option<T> {
        let mut response = self.client.get(endpoint).send().await.ok()?;
        if response.status() != StatusCode::OK
            || response
                .content_length()
                .is_some_and(|length| length > MAX_RUNTIME_OBSERVATION_BYTES as u64)
        {
            return None;
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if chunk.len() > MAX_RUNTIME_OBSERVATION_BYTES - bytes.len() {
                return None;
            }
            append_within_limit(&mut bytes, &chunk, MAX_RUNTIME_OBSERVATION_BYTES);
        }
        serde_json::from_slice(&bytes).ok()
    }

    async fn is_ready(&self, url: &Url) -> bool {
        let Ok(mut response) = self.client.get(url.clone()).send().await else {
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
