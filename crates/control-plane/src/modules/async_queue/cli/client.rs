use super::*;

impl ControlPlaneClient {
    pub(crate) async fn require_async_invocation(&self) -> Result<(), ClientError> {
        self.require_capability(
            |caps| caps.async_invocation,
            "Asynchronous invocation is not supported by this control-plane build",
        )
        .await
    }

    pub(crate) async fn enqueue(
        &self,
        name: &str,
        input: Value,
        options: InvocationOptions,
        idempotency_key: Option<&str>,
        trace_id: Option<&str>,
    ) -> Result<InvocationResponse, ClientError> {
        let (url, response) = self
            .post_invocation(
                name,
                input,
                options,
                idempotency_key,
                trace_id,
                InvocationMode::Enqueue,
            )
            .await?;
        if response.status != 202 {
            return Err(http_error(
                response.status,
                "enqueue function",
                &url,
                &response.body,
            ));
        }
        serde_json::from_slice(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse JSON"))
    }
}
