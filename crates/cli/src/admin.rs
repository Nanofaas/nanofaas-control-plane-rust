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
mod forecast;
#[cfg(feature = "offload")]
mod offload;
#[cfg(feature = "p2p-discovery")]
mod p2p;

#[derive(Debug)]
pub(crate) struct Request {
    pub method: Method,
    pub path: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Option<Vec<u8>>,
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
pub(super) const COMMANDS: &[(&str, &str, Parser)] = &[
    #[cfg(feature = "build-metadata")]
    ("build-metadata", "build-metadata", |args| {
        if !args.is_empty() {
            return Err(CliError::Usage("Usage: nanofaas build-metadata".into()));
        }
        Ok(Request::new(Method::GET, "modules/build-metadata"))
    }),
    #[cfg(feature = "forecasting")]
    (
        "forecast",
        "forecast trace get | trace replace --revision N FILE",
        forecast::parse,
    ),
    #[cfg(feature = "p2p-discovery")]
    (
        "p2p",
        "p2p information [peer ID] | state get|set STATE | peers list|mode ID MODE | config get|patch JSON | overrides clear",
        p2p::parse,
    ),
    #[cfg(feature = "offload")]
    (
        "offload",
        "offload status | events EPOCH [--after N] [--limit N] | config --revision N -f FILE | profile ID --revision N -f FILE | clock-health -f FILE | prepare EPOCH -f FILE | drain-and-release | session start ID -f FILE | session prepare ID EPOCH -f FILE | session activate ID EPOCH",
        offload::parse,
    ),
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
    let status = req.path == "v1/admin/offload/one-shot/status";
    let release = req.path == "v1/admin/offload/one-shot/drain-and-release";
    let activation = req.path.ends_with("/activate") || req.path.ends_with("/prepare");
    let result = client.admin(req).await.map_err(|error| match error {
        crate::ClientError::Http { status: 404, .. } if status => CliError::Runtime(
            "One-shot offload status is unavailable (the offload admin API may be disabled)."
                .into(),
        ),
        other => other.into_cli(),
    })?;
    println!(
        "{}",
        serde_json::to_string_pretty(&result).map_err(|e| CliError::Runtime(e.to_string()))?
    );
    Ok(i32::from(
        (release && result != true) || (activation && result["status"] == "FAILED"),
    ))
}
