use serde_json::{Value, json};

pub const COMMAND: &str = "p2p";
pub const USAGE: &str = "p2p information [peer ID] | state get|set STATE | peers list|mode ID MODE | config get|patch JSON | overrides clear";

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

const BASE: &str = "v1/admin/p2p/";

pub fn parse(args: &[String]) -> Result<Request, ParseError> {
    parse_request(args, false, encode_segment)
        .map_err(|_| ParseError("Invalid p2p command arguments".into()))
}

/// The direct development CLI retains its detailed diagnostics.
pub fn parse_direct(
    args: &[String],
    encode: impl Fn(&str) -> String,
) -> Result<Request, ParseError> {
    parse_request(args, true, encode)
}

fn parse_request(
    args: &[String],
    direct: bool,
    encode: impl Fn(&str) -> String,
) -> Result<Request, ParseError> {
    let usage = || {
        ParseError("Usage: nanofaas p2p <peers|state|information|config|overrides> [<args>]".into())
    };
    let bad = |message: &str| ParseError(message.into());
    let segment = |id: &str| {
        if direct && (id.trim().is_empty() || matches!(id, "." | "..")) {
            return Err(bad("Expected a non-empty resource ID"));
        }
        Ok(encode(id))
    };
    let (method, path, body) = match args {
        [command, sub, rest @ ..] if command == "peers" && sub == "list" && rest.is_empty() => {
            (Method::Get, format!("{BASE}peers"), None)
        }
        [command, sub, id, mode] if command == "peers" && sub == "mode" => {
            let mode = enum_value(mode, &["AUTO", "FORCE_ACTIVE", "EXCLUDED"], "peer mode")?;
            if !direct && id.trim().is_empty() {
                return Err(bad("Expected a non-empty resource ID"));
            }
            (
                Method::Put,
                format!("{BASE}peers/{}", segment(id)?),
                Some(json!({"mode": mode})),
            )
        }
        [command, sub, rest @ ..] if command == "state" && sub == "get" && rest.is_empty() => {
            (Method::Get, format!("{BASE}state"), None)
        }
        [command, sub, state] if command == "state" && sub == "set" => {
            let state = enum_value(
                state,
                &["ACTIVE", "ISOLATED", "LEFT"],
                "participation state",
            )?;
            (
                Method::Put,
                format!("{BASE}state"),
                Some(json!({"state": state})),
            )
        }
        [command] if command == "information" || command == "info" => {
            (Method::Get, format!("{BASE}information"), None)
        }
        [command, sub, id] if (command == "information" || command == "info") && sub == "peer" => (
            Method::Get,
            format!("{BASE}peers/{}/information", segment(id)?),
            None,
        ),
        [command, sub, rest @ ..] if command == "config" && sub == "get" && rest.is_empty() => {
            (Method::Get, format!("{BASE}config"), None)
        }
        [command, sub, json_text] if command == "config" && sub == "patch" => {
            let value: Value = serde_json::from_str(json_text)
                .map_err(|_| bad("Config patch must be valid JSON."))?;
            if !value.is_object() {
                return Err(bad("Config patch must be a JSON object."));
            }
            (Method::Patch, format!("{BASE}config"), Some(value))
        }
        [command, sub] if command == "overrides" && sub == "clear" => {
            (Method::Delete, format!("{BASE}overrides"), None)
        }
        [] => return Err(usage()),
        _ => return Err(bad("Invalid p2p command arguments")),
    };
    Ok(Request { method, path, body })
}

fn enum_value<'a>(value: &'a str, allowed: &[&str], label: &str) -> Result<&'a str, ParseError> {
    if allowed.contains(&value) {
        Ok(value)
    } else {
        Err(ParseError(format!("Invalid {label}: '{value}'")))
    }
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
