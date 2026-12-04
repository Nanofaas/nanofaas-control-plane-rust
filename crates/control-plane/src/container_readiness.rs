//! HTTP readiness for locally managed replicas.

use std::time::Duration;

use reqwest::{Client, Url, redirect::Policy};
use tokio::time::{sleep, timeout};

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
}
