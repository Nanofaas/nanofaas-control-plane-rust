use crate::CliError;
use crate::input::{MAX_BODY_BYTES, encode_path_segment};
use crate::spec::{
    FunctionPatch, FunctionSummary, InvocationRequest, InvocationResponse, ReplicaStatus, Spec,
};
use nanofaas_protocol::FunctionResponse;
use reqwest::{Client, Method, Url};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::time::Duration;

const MANAGEMENT_TIMEOUT: Duration = Duration::from_secs(30);
const INVOKE_TIMEOUT: Duration = Duration::from_secs(300);
#[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
const RUNTIME_CONFIG: &str = "v1/admin/runtime-config";

pub struct ControlPlaneClient {
    base: Url,
    http: Client,
}

#[derive(Debug)]
pub enum ClientError {
    Runtime(String),
    Http { status: u16, message: String },
    Parse(&'static str),
    BodyTooLarge,
}

impl ClientError {
    pub fn into_cli(self) -> CliError {
        CliError::Runtime(self.message())
    }

    pub(crate) fn message(self) -> String {
        match self {
            Self::Runtime(message) | Self::Http { message, .. } => message,
            Self::Parse(message) => message.to_string(),
            Self::BodyTooLarge => format!("Response body exceeds {MAX_BODY_BYTES}-byte limit"),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct InvocationOptions {
    pub metadata: std::collections::BTreeMap<String, String>,
    pub show_routing: bool,
}

pub struct InvokeOutcome {
    pub http_status: u16,
    pub response: InvocationResponse,
}

struct Response {
    status: u16,
    headers: reqwest::header::HeaderMap,
    body: Vec<u8>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Capabilities {
    function_update: bool,
    replicas: bool,
    async_invocation: bool,
    pub(crate) build_metadata: bool,
    runtime_config: bool,
}

impl Capabilities {
    fn from_openapi(document: &[u8]) -> Result<Self, ClientError> {
        let spec: Value = serde_yaml::from_slice(document)
            .map_err(|_| ClientError::Parse("Failed to parse OpenAPI document"))?;
        let paths = &spec["paths"];
        let has = |path: &str, method: &str| paths[path].get(method).is_some();
        let replicas = "/v1/functions/{name}/replicas";
        Ok(Self {
            function_update: has("/v1/functions/{name}", "patch"),
            replicas: has(replicas, "get") && has(replicas, "put"),
            async_invocation: paths["/v1/functions/{name}:enqueue"]["post"]["responses"]
                .get("202")
                .is_some(),
            build_metadata: has("/modules/build-metadata", "get"),
            runtime_config: has("/v1/admin/runtime-config", "get")
                && has("/v1/admin/runtime-config/{namespace}", "patch")
                && has("/v1/admin/runtime-config/{namespace}/validate", "post"),
        })
    }
}

enum InvocationMode {
    Sync(Option<i64>),
    #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
    Enqueue,
}

impl ControlPlaneClient {
    pub fn new(base: Url) -> Result<Self, CliError> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| CliError::Runtime(format!("Failed to create HTTP client: {error}")))?;
        Ok(Self { base, http })
    }

    pub async fn list_functions(&self) -> Result<Vec<FunctionSummary>, ClientError> {
        let url = self.endpoint("v1/functions")?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        if response.status != 200 {
            return Err(http_error(
                response.status,
                "list functions",
                &url,
                &response.body,
            ));
        }
        serde_json::from_slice(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse function list"))
    }

    pub async fn get_function_or_null(
        &self,
        name: &str,
    ) -> Result<Option<FunctionResponse>, ClientError> {
        let url = self.endpoint(&format!("v1/functions/{}", encode_path_segment(name)))?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        match response.status {
            404 => Ok(None),
            200 => serde_json::from_slice(&response.body)
                .map(Some)
                .map_err(|_| ClientError::Parse("Failed to parse JSON")),
            status => Err(http_error(status, "get function", &url, &response.body)),
        }
    }

    pub async fn delete_function(&self, name: &str) -> Result<(), ClientError> {
        let url = self.endpoint(&format!("v1/functions/{}", encode_path_segment(name)))?;
        let response = self
            .send(Method::DELETE, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        match response.status {
            204 | 404 => Ok(()),
            status => Err(http_error(status, "delete function", &url, &response.body)),
        }
    }

    pub(crate) async fn get_execution_body(
        &self,
        execution_id: &str,
    ) -> Result<Vec<u8>, ClientError> {
        let url = self.endpoint(&format!(
            "v1/executions/{}",
            encode_path_segment(execution_id)
        ))?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        if response.status != 200 {
            return Err(http_error(
                response.status,
                "get execution",
                &url,
                &response.body,
            ));
        }
        Ok(response.body)
    }

    pub(crate) async fn openapi(&self) -> Result<Vec<u8>, ClientError> {
        let url = self.endpoint("openapi.yaml")?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        if response.status != 200 {
            return Err(http_error(
                response.status,
                "get openapi",
                &url,
                &response.body,
            ));
        }
        Ok(response.body)
    }

    pub(crate) async fn capabilities(&self) -> Result<Capabilities, ClientError> {
        Capabilities::from_openapi(&self.openapi().await?)
    }

    #[cfg(any(not(feature = "recipe"), feature = "build-metadata"))]
    pub(crate) async fn build_metadata(
        &self,
    ) -> Result<Option<serde_json::Map<String, Value>>, ClientError> {
        let url = self.endpoint("modules/build-metadata")?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        match response.status {
            404 => Ok(None),
            200 => serde_json::from_slice(&response.body)
                .map_err(|_| ClientError::Parse("Failed to parse build metadata JSON")),
            status => Err(http_error(
                status,
                "get build metadata",
                &url,
                &response.body,
            )),
        }
    }

    #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
    pub(crate) async fn require_async_invocation(&self) -> Result<(), ClientError> {
        self.require_capability(
            |caps| caps.async_invocation,
            "Asynchronous invocation is not supported by this control-plane build",
        )
        .await
    }

    #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
    pub(crate) async fn require_runtime_config(&self) -> Result<(), ClientError> {
        self.require_capability(
            |caps| caps.runtime_config,
            "Runtime configuration is not supported by this control-plane build",
        )
        .await
    }

    pub(crate) async fn require_function_update(&self) -> Result<(), ClientError> {
        self.require_capability(
            |caps| caps.function_update,
            "Function updates are not supported by this control-plane build",
        )
        .await
    }

    pub(crate) async fn require_replica_management(&self) -> Result<(), ClientError> {
        self.require_capability(
            |caps| caps.replicas,
            "Replica management is not supported by this control-plane build",
        )
        .await
    }

    async fn require_capability(
        &self,
        available: impl FnOnce(Capabilities) -> bool,
        unavailable: &str,
    ) -> Result<(), ClientError> {
        if available(self.capabilities().await?) {
            Ok(())
        } else {
            Err(ClientError::Runtime(unavailable.to_owned()))
        }
    }

    pub(crate) async fn update_function(
        &self,
        name: &str,
        patch: &FunctionPatch,
    ) -> Result<(), ClientError> {
        let body = serde_json::to_vec(patch)
            .map_err(|_| ClientError::Parse("Failed to serialize function patch JSON"))?;
        self.function_management::<FunctionResponse>(
            Method::PATCH,
            name,
            "",
            Some(body),
            "update function",
        )
        .await
        .map(|_| ())
    }

    pub(crate) async fn get_replicas(&self, name: &str) -> Result<ReplicaStatus, ClientError> {
        self.function_management(Method::GET, name, "/replicas", None, "get replicas")
            .await
    }

    pub(crate) async fn set_replicas(
        &self,
        name: &str,
        replicas: i32,
    ) -> Result<serde_json::Map<String, Value>, ClientError> {
        let body = serde_json::to_vec(&serde_json::json!({"replicas":replicas}))
            .map_err(|_| ClientError::Parse("Failed to serialize replica count"))?;
        self.function_management(Method::PUT, name, "/replicas", Some(body), "set replicas")
            .await
    }

    async fn function_management<T: DeserializeOwned>(
        &self,
        method: Method,
        name: &str,
        suffix: &str,
        body: Option<Vec<u8>>,
        operation: &str,
    ) -> Result<T, ClientError> {
        let url = self.endpoint(&format!(
            "v1/functions/{}{suffix}",
            encode_path_segment(name)
        ))?;
        let response = self
            .send(method, url.clone(), body, &[], MANAGEMENT_TIMEOUT)
            .await?;
        if response.status != 200 {
            return Err(http_error(response.status, operation, &url, &response.body));
        }
        serde_json::from_slice(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse JSON"))
    }

    #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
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

    pub(crate) async fn admin(&self, request: crate::admin::Request) -> Result<Value, ClientError> {
        let url = self.endpoint(&request.path)?;
        let action = format!("{} {}", request.method, request.path);
        let response = self
            .send(
                request.method,
                url.clone(),
                request.body,
                &request.headers,
                MANAGEMENT_TIMEOUT,
            )
            .await?;
        if response.status != 200 {
            return Err(http_error(response.status, &action, &url, &response.body));
        }
        serde_json::from_slice(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse JSON"))
    }

    pub async fn invoke_sync(
        &self,
        name: &str,
        input: serde_json::Value,
        options: InvocationOptions,
        idempotency_key: Option<&str>,
        trace_id: Option<&str>,
        timeout_ms: Option<i64>,
    ) -> Result<InvokeOutcome, ClientError> {
        let (url, response) = self
            .post_invocation(
                name,
                input,
                options,
                idempotency_key,
                trace_id,
                InvocationMode::Sync(timeout_ms),
            )
            .await?;

        let function_decided = response
            .headers
            .get("x-nanofaas-function-status")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        if response.status != 200 && !function_decided {
            return Err(http_error(
                response.status,
                "invoke function",
                &url,
                &response.body,
            ));
        }

        let execution_id = response
            .headers
            .get("x-execution-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let invocation_response = if response.body.iter().all(|byte| byte.is_ascii_whitespace()) {
            InvocationResponse::synthesized(response.status, execution_id)
        } else {
            serde_json::from_slice(&response.body)
                .map_err(|_| ClientError::Parse("Failed to parse JSON"))?
        };

        Ok(InvokeOutcome {
            http_status: response.status,
            response: invocation_response,
        })
    }

    #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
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

    async fn post_invocation(
        &self,
        name: &str,
        input: Value,
        options: InvocationOptions,
        idempotency_key: Option<&str>,
        trace_id: Option<&str>,
        mode: InvocationMode,
    ) -> Result<(Url, Response), ClientError> {
        let (operation, request_timeout, timeout_ms) = match mode {
            InvocationMode::Sync(timeout) => ("invoke", INVOKE_TIMEOUT, timeout),
            #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
            InvocationMode::Enqueue => ("enqueue", MANAGEMENT_TIMEOUT, None),
        };
        let url = self.endpoint(&format!(
            "v1/functions/{}:{operation}",
            encode_path_segment(name)
        ))?;
        let request = InvocationRequest {
            input,
            metadata: (!options.metadata.is_empty()).then_some(options.metadata),
            headers: None,
        };
        let body = serde_json::to_vec(&request)
            .map_err(|_| ClientError::Parse("Failed to serialize JSON"))?;
        let mut headers = Vec::new();
        if let Some(key) = idempotency_key.filter(|key| !key.trim().is_empty()) {
            headers.push(("Idempotency-Key", key.to_string()));
        }
        if let Some(trace) = trace_id.filter(|trace| !trace.trim().is_empty()) {
            headers.push(("X-Trace-Id", trace.to_string()));
        }
        if let Some(timeout) = timeout_ms {
            headers.push(("X-Timeout-Ms", timeout.to_string()));
        }
        let response = self
            .send(
                Method::POST,
                url.clone(),
                Some(body),
                &headers,
                request_timeout,
            )
            .await?;
        let show = |name: &str| {
            if let Some(value) = response.headers.get(name).and_then(|v| v.to_str().ok()) {
                eprintln!("{name}: {value}");
            }
        };
        #[cfg(feature = "offload")]
        if options.show_routing {
            for name in [
                "X-NanoFaaS-Execution-Node",
                "X-NanoFaaS-Offloaded",
                "X-NanoFaaS-Terminal-Execution-Id",
            ] {
                show(name);
            }
        }
        if response.status == 429 {
            show("Retry-After");
            #[cfg(feature = "sync-queue")]
            if operation == "invoke" {
                show("X-Queue-Reject-Reason");
            }
        }
        Ok((url, response))
    }

    pub(crate) async fn register_function(
        &self,
        spec: &Spec,
    ) -> Result<FunctionResponse, ClientError> {
        let url = self.endpoint("v1/functions")?;
        let body =
            serde_json::to_vec(spec).map_err(|_| ClientError::Parse("Failed to serialize JSON"))?;
        let response = self
            .send(
                Method::POST,
                url.clone(),
                Some(body),
                &[],
                MANAGEMENT_TIMEOUT,
            )
            .await?;
        if response.status != 201 {
            let body = serde_json::from_slice::<Value>(&response.body).unwrap_or_default();
            let message = match body["error"].as_str() {
                Some("IMAGE_NOT_FOUND") => {
                    Some("Image not found in registry. Check image name/tag and retry.")
                }
                Some("IMAGE_PULL_AUTH_REQUIRED") => {
                    Some("Image pull authentication failed. Configure imagePullSecrets and retry.")
                }
                Some("IMAGE_REGISTRY_UNAVAILABLE") => {
                    Some("Registry unavailable while validating image. Retry later.")
                }
                _ => None,
            };
            if let Some(message) = message {
                return Err(ClientError::Http {
                    status: response.status,
                    message: message.to_owned(),
                });
            }
            return Err(http_error(
                response.status,
                "register function",
                &url,
                &response.body,
            ));
        }
        serde_json::from_slice(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse JSON"))
    }

    /// Builds a request URL from the configured base path and one relative
    /// path. The base path is preserved and only query/fragment are dropped,
    /// matching `URI.resolve` on a base normalized with a trailing slash.
    fn endpoint(&self, relative: &str) -> Result<Url, ClientError> {
        // URL parsing removes these segments and can address a different resource.
        if relative
            .split('/')
            .any(|segment| matches!(segment, "." | ".."))
        {
            return Err(ClientError::Runtime(
                "A resource identifier cannot be '.' or '..'".to_string(),
            ));
        }
        let mut base = self.base.clone();
        base.set_query(None);
        base.set_fragment(None);
        let base = base.as_str().trim_end_matches('/');
        Url::parse(&format!("{base}/{relative}"))
            .map_err(|_| ClientError::Runtime("Invalid control-plane endpoint".to_string()))
    }

    async fn send(
        &self,
        method: Method,
        url: Url,
        body: Option<Vec<u8>>,
        headers: &[(&str, String)],
        timeout: Duration,
    ) -> Result<Response, ClientError> {
        let mut request = self
            .http
            .request(method.clone(), url.clone())
            .timeout(timeout);
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        for (name, value) in headers {
            request = request.header(*name, value.as_str());
        }

        let mut response = request
            .send()
            .await
            .map_err(|error| transport_error(&method, &url, error))?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let mut body = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    if body.len().saturating_add(chunk.len()) > MAX_BODY_BYTES {
                        return Err(ClientError::BodyTooLarge);
                    }
                    body.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(error) => return Err(transport_error(&method, &url, error)),
            }
        }
        Ok(Response {
            status,
            headers,
            body,
        })
    }
}

fn transport_error(method: &Method, url: &Url, error: reqwest::Error) -> ClientError {
    let error = error.without_url();
    ClientError::Runtime(format!(
        "Failed to call control-plane ({method} {}): {error}",
        display_url(url)
    ))
}

fn http_error(status: u16, action: &str, url: &Url, body: &[u8]) -> ClientError {
    let mut message = format!(
        "Control-plane HTTP {status} during {action} ({})",
        display_url(url)
    );
    let body = String::from_utf8_lossy(body);
    let body = body.trim();
    if !body.is_empty() {
        message.push_str(": ");
        message.push_str(body);
    }
    ClientError::Http { status, message }
}

#[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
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

/// Avoids printing credentials embedded in an endpoint URL.
fn display_url(url: &Url) -> String {
    let mut sanitized = url.clone();
    if !sanitized.username().is_empty() {
        let _ = sanitized.set_username("redacted");
    }
    if sanitized.password().is_some() {
        let _ = sanitized.set_password(Some("redacted"));
    }
    sanitized.to_string()
}
