use super::*;

impl ControlPlaneClient {
    pub(crate) async fn require_runtime_config(&self) -> Result<(), ClientError> {
        self.require_capability(
            |caps| caps.runtime_config,
            "Runtime configuration is not supported by this control-plane build",
        )
        .await
    }

    pub(crate) async fn runtime_config(
        &self,
        method: Method,
        namespace: Option<&str>,
        body: Option<Value>,
    ) -> Result<Value, ClientError> {
        let mut path = RUNTIME_CONFIG.to_string();
        if let Some(namespace) = namespace {
            path.push('/');
            path.push_str(&encode_path_segment(namespace));
        }
        if method == Method::POST {
            path.push_str("/validate");
        }
        let url = self.endpoint(&path)?;
        let body = body
            .map(|body| serde_json::to_vec(&body))
            .transpose()
            .map_err(|_| ClientError::Parse("Failed to serialize runtime config JSON"))?;
        let response = self
            .send(method, url.clone(), body, &[], MANAGEMENT_TIMEOUT)
            .await?;
        if response.status != 200 {
            return Err(runtime_config_error(&url, response));
        }
        serde_json::from_slice(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse runtime config JSON"))
    }
}
const RUNTIME_CONFIG: &str = "v1/admin/runtime-config";
fn runtime_config_error(url: &Url, response: Response) -> ClientError {
    let status = response.status;
    let message = match status {
        404 => "Runtime configuration administration is disabled, or the namespace does not exist. Check the namespace spelling, or enable the admin API with nanofaas.admin.runtime-config.enabled=true on the control plane.".to_string(),
        409 => {
            let body = serde_json::from_slice::<Value>(&response.body).unwrap_or_default();
            if let Some(revision) = body["currentRevision"].as_i64() {
                format!("Runtime configuration changed concurrently; the expected revision is stale (current revision is {revision}). Re-read the config and retry.")
            } else {
                "Runtime configuration changed concurrently; re-read the current revision and retry.".to_string()
            }
        }
        422 => {
            let body = serde_json::from_slice::<Value>(&response.body).unwrap_or_default();
            let errors = body["errors"].as_array().into_iter()
                .flatten().filter_map(Value::as_str).collect::<Vec<_>>().join("; ");
            format!("Runtime configuration is invalid: {errors}")
        }
        _ => return http_error(status, "administer runtime config", url, &response.body),
    };
    ClientError::Http { status, message }
}
