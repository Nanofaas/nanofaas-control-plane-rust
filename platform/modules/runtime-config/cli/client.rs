use serde_json::Value;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Method {
    Get,
    Post,
    Patch,
}

#[derive(Debug)]
pub struct Request {
    pub method: Method,
    pub path: String,
    pub body: Option<Value>,
}

impl Request {
    pub(super) fn new(method: Method, namespace: Option<String>, body: Option<Value>) -> Self {
        let mut path = "v1/admin/runtime-config".to_owned();
        if let Some(namespace) = namespace {
            path.push('/');
            path.push_str(&namespace);
        }
        if method == Method::Post {
            path.push_str("/validate");
        }
        Self { method, path, body }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum ResponseError {
    Http(Option<String>),
    Json,
}

pub fn response(status: u16, bytes: &[u8]) -> Result<Value, ResponseError> {
    if status == 200 {
        return serde_json::from_slice(bytes).map_err(|_| ResponseError::Json);
    }
    let body = serde_json::from_slice::<Value>(bytes).unwrap_or_default();
    let message = match status {
        404 if body["error"] != "RUNTIME_CONFIG_NAMESPACE_NOT_FOUND" => "Runtime configuration administration is disabled, or the namespace does not exist. Check the namespace spelling, or enable the admin API with nanofaas.admin.runtime-config.enabled=true on the control plane.".to_string(),
        400 | 404 | 503 => {
            let Some(message) = body["message"].as_str() else {
                return Err(ResponseError::Http(None));
            };
            match body["detail"].as_str() {
                Some(detail) => format!("{message}: {detail}"),
                None => message.to_owned(),
            }
        }
        409 => {
            if let Some(revision) = body["currentRevision"].as_i64() {
                format!("Runtime configuration changed concurrently; the expected revision is stale (current revision is {revision}). Re-read the config and retry.")
            } else {
                "Runtime configuration changed concurrently; re-read the current revision and retry.".to_string()
            }
        }
        422 => {
            let errors = body["errors"].as_array().into_iter()
                .flatten().filter_map(Value::as_str).collect::<Vec<_>>().join("; ");
            format!("Runtime configuration is invalid: {errors}")
        }
        _ => return Err(ResponseError::Http(None)),
    };
    Err(ResponseError::Http(Some(message)))
}
