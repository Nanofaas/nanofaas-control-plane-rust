//! P2P administrative command requests, independent of any HTTP client.
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Put,
    Patch,
    Delete,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub method: Method,
    pub path: String,
    pub body: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError(pub String);

pub fn parse(args: &[String]) -> Result<Request, ParseError> {
    let bad = || ParseError("Invalid p2p command arguments".into());
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let (method, path, body) = match args.as_slice() {
        [cmd, "list"] if *cmd == "peers" => (Method::Get, "v1/admin/p2p/peers".into(), None),
        [cmd, "mode", id, mode] if *cmd == "peers" => {
            if !["AUTO", "FORCE_ACTIVE", "EXCLUDED"].contains(&*mode) || id.trim().is_empty() {
                return Err(bad());
            }
            (
                Method::Put,
                format!("v1/admin/p2p/peers/{}", encode_segment(id)),
                Some(serde_json::json!({"mode":mode})),
            )
        }
        [cmd, "get"] if *cmd == "state" => (Method::Get, "v1/admin/p2p/state".into(), None),
        [cmd, "set", state] if *cmd == "state" => {
            if !["ACTIVE", "ISOLATED", "LEFT"].contains(&*state) {
                return Err(bad());
            }
            (
                Method::Put,
                "v1/admin/p2p/state".into(),
                Some(serde_json::json!({"state":state})),
            )
        }
        [cmd] if *cmd == "info" || *cmd == "information" => {
            (Method::Get, "v1/admin/p2p/information".into(), None)
        }
        [cmd, "peer", id] if *cmd == "info" || *cmd == "information" => (
            Method::Get,
            format!("v1/admin/p2p/peers/{}/information", encode_segment(id)),
            None,
        ),
        [cmd, "get"] if *cmd == "config" => (Method::Get, "v1/admin/p2p/config".into(), None),
        [cmd, "patch", text] if *cmd == "config" => {
            let value: Value = serde_json::from_str(text).map_err(|_| bad())?;
            if !value.is_object() {
                return Err(bad());
            }
            (Method::Patch, "v1/admin/p2p/config".into(), Some(value))
        }
        [cmd, "clear"] if *cmd == "overrides" => {
            (Method::Delete, "v1/admin/p2p/overrides".into(), None)
        }
        _ => return Err(bad()),
    };
    Ok(Request { method, path, body })
}

fn encode_segment(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}
