pub(super) const COMMAND: super::Entry = (
    "p2p",
    "p2p information [peer ID] | state get|set STATE | peers list|mode ID MODE | config get|patch JSON | overrides clear",
    parse,
);
use super::{Request, segment};
use crate::CliError;
use reqwest::Method;
use serde_json::{Value, json};

const BASE: &str = "v1/admin/p2p/";

pub(super) fn parse(args: &[String]) -> Result<Request, CliError> {
    let usage = || {
        CliError::Usage(
            "Usage: nanofaas p2p <peers|state|information|config|overrides> [<args>]".into(),
        )
    };
    let bad = |message: &str| CliError::Usage(message.into());
    let (method, path, body) = match args {
        [command, sub, rest @ ..] if command == "peers" && sub == "list" && rest.is_empty() => {
            (Method::GET, format!("{BASE}peers"), None)
        }
        [command, sub, id, mode] if command == "peers" && sub == "mode" => {
            let mode = enum_value(mode, &["AUTO", "FORCE_ACTIVE", "EXCLUDED"], "peer mode")?;
            (
                Method::PUT,
                format!("{BASE}peers/{}", segment(id)?),
                Some(json!({"mode": mode})),
            )
        }
        [command, sub, rest @ ..] if command == "state" && sub == "get" && rest.is_empty() => {
            (Method::GET, format!("{BASE}state"), None)
        }
        [command, sub, state] if command == "state" && sub == "set" => {
            let state = enum_value(
                state,
                &["ACTIVE", "ISOLATED", "LEFT"],
                "participation state",
            )?;
            (
                Method::PUT,
                format!("{BASE}state"),
                Some(json!({"state": state})),
            )
        }
        [command] if command == "information" || command == "info" => {
            (Method::GET, format!("{BASE}information"), None)
        }
        [command, sub, id] if (command == "information" || command == "info") && sub == "peer" => (
            Method::GET,
            format!("{BASE}peers/{}/information", segment(id)?),
            None,
        ),
        [command, sub, rest @ ..] if command == "config" && sub == "get" && rest.is_empty() => {
            (Method::GET, format!("{BASE}config"), None)
        }
        [command, sub, json_text] if command == "config" && sub == "patch" => {
            let value: Value = serde_json::from_str(json_text)
                .map_err(|_| bad("Config patch must be valid JSON."))?;
            if !value.is_object() {
                return Err(bad("Config patch must be a JSON object."));
            }
            (Method::PATCH, format!("{BASE}config"), Some(value))
        }
        [command, sub] if command == "overrides" && sub == "clear" => {
            (Method::DELETE, format!("{BASE}overrides"), None)
        }
        [] => return Err(usage()),
        _ => return Err(bad("Invalid p2p command arguments")),
    };
    let request = Request::new(method, path);
    Ok(match body {
        Some(value) => request.json(value),
        None => request,
    })
}

fn enum_value<'a>(value: &'a str, allowed: &[&str], label: &str) -> Result<&'a str, CliError> {
    if allowed.contains(&value) {
        Ok(value)
    } else {
        Err(CliError::Usage(format!("Invalid {label}: '{value}'")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).into()).collect()
    }

    #[test]
    fn parses_routes_and_json_bodies() {
        let req = parse(&args(&["peers", "mode", "node/a", "FORCE_ACTIVE"])).unwrap();
        assert_eq!(req.method, Method::PUT);
        assert_eq!(req.path, "v1/admin/p2p/peers/node%2Fa");
        assert_eq!(
            serde_json::from_slice::<Value>(req.body.as_deref().unwrap()).unwrap(),
            json!({"mode":"FORCE_ACTIVE"})
        );
        let req = parse(&args(&["config", "patch", "{\"maxNeighbors\":4}"])).unwrap();
        assert_eq!(req.method, Method::PATCH);
        assert!(parse(&args(&["config", "patch", "[]"])).is_err());
    }
}
