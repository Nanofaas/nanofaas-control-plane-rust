//! Recipe-selected commands create a single request. Transport stays in client.
use crate::{CliError, Command};
use reqwest::Method;
#[cfg(any(
    feature = "forecasting",
    feature = "offload",
    feature = "p2p-discovery"
))]
use serde_json::Value;

#[cfg(feature = "forecasting")]
#[path = "../../../platform/modules/forecasting/cli/command.rs"]
mod forecast;
#[cfg(feature = "offload")]
#[path = "../../../platform/modules/offload/cli/command.rs"]
pub(crate) mod offload;
#[cfg(all(feature = "p2p-discovery", composed_modules))]
#[path = "../../../platform/modules/p2p-discovery/cli/host_command.rs"]
mod p2p_composed;
#[cfg(all(feature = "p2p-discovery", not(composed_modules)))]
#[path = "../../../platform/modules/p2p-discovery/cli/command.rs"]
mod p2p_direct;

#[cfg(feature = "build-metadata")]
#[cfg(composed_modules)]
use nanofaas_build_metadata::cli as build_metadata_cli;
#[cfg(feature = "build-metadata")]
#[path = "../../../platform/modules/build-metadata/cli/command.rs"]
mod build_metadata;
#[cfg(all(feature = "build-metadata", not(composed_modules)))]
#[path = "../../../platform/modules/build-metadata/cli/mod.rs"]
mod build_metadata_cli;

type Reply = Result<serde_json::Value, crate::ClientError>;
type Finish = fn(Reply) -> Result<(serde_json::Value, i32), CliError>;

#[derive(Debug)]
pub(crate) struct Request {
    pub method: Method,
    pub path: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Option<Vec<u8>>,
    finish: Finish,
}

#[cfg(any(
    feature = "forecasting",
    feature = "offload",
    feature = "p2p-discovery",
    feature = "build-metadata"
))]
impl Request {
    fn new(method: Method, path: impl Into<String>) -> Self {
        Self {
            method,
            path: path.into(),
            headers: Vec::new(),
            body: None,
            finish: |reply| {
                reply
                    .map(|body| (body, 0))
                    .map_err(crate::ClientError::into_cli)
            },
        }
    }

    #[cfg(any(feature = "forecasting", feature = "offload"))]
    fn header(mut self, name: &'static str, value: String) -> Self {
        self.headers.push((name, value));
        self
    }

    #[cfg(any(
        feature = "forecasting",
        feature = "offload",
        feature = "p2p-discovery"
    ))]
    fn bytes(mut self, body: Vec<u8>) -> Self {
        self.body = Some(body);
        self
    }

    #[cfg(feature = "p2p-discovery")]
    fn json(self, value: Value) -> Self {
        self.bytes(value.to_string().into_bytes())
    }
}

#[cfg(any(feature = "p2p-discovery", feature = "offload"))]
fn segment(id: &str) -> Result<String, CliError> {
    if id.trim().is_empty() || matches!(id, "." | "..") {
        return Err(CliError::Usage("Expected a non-empty resource ID".into()));
    }
    Ok(crate::input::encode_path_segment(id))
}

#[cfg(any(feature = "forecasting", feature = "offload"))]
fn document(path: &str) -> Result<Vec<u8>, CliError> {
    let bytes = crate::input::read_file_capped(
        std::path::Path::new(path),
        8 * 1024 * 1024,
        format!("Failed to read {path}"),
        "JSON file exceeds 8 MiB".into(),
    )?;
    if !matches!(
        serde_json::from_slice::<Value>(&bytes),
        Ok(Value::Object(_))
    ) {
        return Err(CliError::Usage("Expected a JSON object".into()));
    }
    Ok(bytes)
}

type Parser = fn(&[String]) -> Result<Request, CliError>;
type Entry = (&'static str, &'static str, Parser);
pub(super) const COMMANDS: &[Entry] = &[
    #[cfg(feature = "build-metadata")]
    build_metadata::COMMAND,
    #[cfg(feature = "forecasting")]
    forecast::COMMAND,
    #[cfg(feature = "p2p-discovery")]
    #[cfg(composed_modules)]
    p2p_composed::COMMAND,
    #[cfg(all(feature = "p2p-discovery", not(composed_modules)))]
    p2p_direct::COMMAND,
    #[cfg(feature = "offload")]
    offload::COMMAND,
];

pub(super) fn parse(name: &str, args: &[String]) -> Result<Command, CliError> {
    let (_, usage, parser) = COMMANDS
        .iter()
        .find(|(command, _, _)| *command == name)
        .ok_or_else(|| CliError::Usage(format!("Unknown command: '{name}'")))?;
    if args.iter().any(|a| matches!(a.as_str(), "-h" | "--help")) {
        return Ok(Command::AdminHelp(usage));
    }
    parser(args).map(Command::Admin)
}

pub(super) async fn run(client: crate::ControlPlaneClient, req: Request) -> Result<i32, CliError> {
    let finish = req.finish;
    let (result, exit) = finish(client.admin(req).await)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&result).map_err(|e| CliError::Runtime(e.to_string()))?
    );
    Ok(exit)
}
