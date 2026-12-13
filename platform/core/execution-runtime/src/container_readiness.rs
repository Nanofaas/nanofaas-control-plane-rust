//! HTTP readiness for locally managed replicas.

use std::time::Duration;

use crate::body_buffer::append_within_limit;
use nanofaas_core_api::java_text::java_is_blank;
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
pub enum ExecutionProof {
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
pub struct ReadinessProbe {
    client: Client,
    /// Test-only loopback rewrite. Production probes always use the observed
    /// replica URL.
    #[cfg(all(unix, any(test, feature = "container-runtime-test")))]
    loopback_port: Option<u16>,
}

impl ReadinessProbe {
    pub fn new() -> Result<Self, reqwest::Error> {
        Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .map(|client| Self {
                client,
                #[cfg(all(unix, any(test, feature = "container-runtime-test")))]
                loopback_port: None,
            })
    }

    /// Test seam: named-network replica URLs are rewritten to the loopback
    /// readiness fixture. No production address authority is added.
    #[cfg(all(unix, any(test, feature = "container-runtime-test")))]
    pub fn loopback(port: u16) -> Result<Self, reqwest::Error> {
        let mut probe = Self::new()?;
        probe.loopback_port = Some(port);
        Ok(probe)
    }

    #[cfg(all(unix, any(test, feature = "container-runtime-test")))]
    pub fn test_invocation_endpoint(&self, url: &str) -> Option<String> {
        self.endpoint(url, "").map(Into::into)
    }

    fn endpoint(&self, base_url: &str, path: &str) -> Option<Url> {
        let url = Url::parse(base_url).ok()?.join(path).ok()?;
        #[cfg(all(unix, any(test, feature = "container-runtime-test")))]
        if let Some(port) = self.loopback_port {
            let mut url = url;
            url.set_host(Some("127.0.0.1")).ok()?;
            url.set_port(Some(port)).ok()?;
            return Some(url);
        }
        Some(url)
    }

    pub async fn ready_now(&self, base_url: &str) -> bool {
        match self.endpoint(base_url, "/health") {
            Some(url) => self.is_ready(&url).await,
            None => false,
        }
    }

    pub async fn wait_ready(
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
    pub async fn idle_incarnation(&self, base_url: &str) -> Option<String> {
        let status = self.runtime_status(base_url).await?;
        (status.active_handlers == 0).then_some(status.incarnation)
    }

    /// Verify the same installed runtime. An occupied but healthy slot still
    /// contributes capacity; quiescing is checked by the slot owner.
    pub async fn observes_installed_runtime(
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
    pub async fn observe_execution(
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
