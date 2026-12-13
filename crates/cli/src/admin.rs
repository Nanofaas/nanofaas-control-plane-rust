//! Recipe-selected commands create a single request. Transport stays in client.
use crate::{CliError, Command};
use reqwest::Method;
#[cfg(any(feature = "forecasting", feature = "offload"))]
use serde_json::Value;

#[cfg(all(feature = "forecasting", composed_modules))]
use nanofaas_forecasting::cli as forecast;
#[cfg(all(feature = "forecasting", not(composed_modules)))]
#[path = "../../../platform/modules/forecasting/cli/mod.rs"]
mod forecast;

#[cfg(all(feature = "offload", composed_modules))]
pub(crate) use nanofaas_offload::cli as offload;
#[cfg(all(feature = "offload", not(composed_modules)))]
#[path = "../../../platform/modules/offload/cli/mod.rs"]
pub(crate) mod offload;

#[cfg(all(feature = "p2p-discovery", composed_modules))]
use nanofaas_p2p_discovery::cli as p2p;
#[cfg(all(feature = "p2p-discovery", not(composed_modules)))]
#[path = "../../../platform/modules/p2p-discovery/cli/mod.rs"]
#[allow(dead_code)]
mod p2p;

#[cfg(feature = "build-metadata")]
use crate::build_metadata;

#[derive(Debug)]
pub(crate) struct Request {
    pub method: Method,
    pub path: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Option<Vec<u8>>,
    #[cfg(feature = "offload")]
    response: offload::ResponsePolicy,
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
            #[cfg(feature = "offload")]
            response: offload::ResponsePolicy::Default,
        }
    }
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

#[cfg(feature = "build-metadata")]
fn build_metadata_request(args: &[String]) -> Result<Request, CliError> {
    build_metadata::validate_arguments(args).map_err(|error| CliError::Usage(error.into()))?;
    Ok(Request::new(Method::GET, build_metadata::REQUEST_PATH))
}

#[cfg(feature = "forecasting")]
fn forecast_request(args: &[String]) -> Result<Request, CliError> {
    let forecast::Request { path, replace } = forecast::request(args).map_err(CliError::Usage)?;
    match replace {
        Some(forecast::Replacement { file, header }) => {
            let mut request = Request::new(Method::PUT, path);
            request.headers.push(header);
            request.body = Some(document(file)?);
            Ok(request)
        }
        None => Ok(Request::new(Method::GET, path)),
    }
}

#[cfg(feature = "p2p-discovery")]
fn p2p_request(args: &[String]) -> Result<Request, CliError> {
    #[cfg(composed_modules)]
    let parsed = p2p::parse(args);
    #[cfg(not(composed_modules))]
    let parsed = p2p::parse_direct(args, crate::input::encode_path_segment);
    let p2p::Request { method, path, body } =
        parsed.map_err(|p2p::ParseError(message)| CliError::Usage(message))?;
    let method = match method {
        p2p::Method::Get => Method::GET,
        p2p::Method::Put => Method::PUT,
        p2p::Method::Patch => Method::PATCH,
        p2p::Method::Delete => Method::DELETE,
    };
    let mut request = Request::new(method, path);
    request.body = body.map(|body| body.to_string().into_bytes());
    Ok(request)
}

#[cfg(feature = "offload")]
fn offload_request(args: &[String]) -> Result<Request, CliError> {
    let offload::Request {
        method,
        path,
        upload,
        response,
    } = offload::parse(args, crate::input::encode_path_segment).map_err(CliError::Usage)?;
    let method = match method {
        offload::Method::Get => Method::GET,
        offload::Method::Put => Method::PUT,
        offload::Method::Post => Method::POST,
    };
    let mut request = Request::new(method, path);
    request.response = response;
    if let Some(upload) = upload {
        let body = document(upload.file)?;
        request.headers = upload.headers(&body);
        request.body = Some(body);
    }
    Ok(request)
}

type Parser = fn(&[String]) -> Result<Request, CliError>;
type Entry = (&'static str, &'static str, Parser);
pub(super) const COMMANDS: &[Entry] = &[
    #[cfg(feature = "build-metadata")]
    (
        build_metadata::COMMAND,
        build_metadata::USAGE,
        build_metadata_request,
    ),
    #[cfg(feature = "forecasting")]
    (forecast::COMMAND, forecast::USAGE, forecast_request),
    #[cfg(feature = "p2p-discovery")]
    (p2p::COMMAND, p2p::USAGE, p2p_request),
    #[cfg(feature = "offload")]
    (offload::COMMAND, offload::USAGE, offload_request),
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
    #[cfg(feature = "offload")]
    let policy = req.response;
    let reply = client.admin(req).await;
    #[cfg(feature = "offload")]
    if let Err(crate::ClientError::Http { status, .. }) = &reply
        && let Some(message) = policy.error_message(*status)
    {
        return Err(CliError::Runtime(message.into()));
    }
    let result = reply.map_err(crate::ClientError::into_cli)?;
    #[cfg(feature = "offload")]
    let exit = policy.exit_code(&result);
    #[cfg(not(feature = "offload"))]
    let exit = 0;
    println!(
        "{}",
        serde_json::to_string_pretty(&result).map_err(|e| CliError::Runtime(e.to_string()))?
    );
    Ok(exit)
}
