use crate::CliError;
use crate::client::{ClientError, ControlPlaneClient};
use crate::input::{MAX_INPUT_BYTES, read_file_capped};
use reqwest::Method;
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub(crate) enum Command {
    Get(Option<String>),
    Validate { namespace: String, file: PathBuf },
    Patch { namespace: String, file: PathBuf },
}

pub(crate) async fn run(client: ControlPlaneClient, command: Command) -> Result<i32, CliError> {
    client
        .require_runtime_config()
        .await
        .map_err(ClientError::into_cli)?;
    let response = match command {
        Command::Get(namespace) => {
            client
                .runtime_config(Method::GET, namespace.as_deref(), None)
                .await
        }
        Command::Validate { namespace, file } => {
            let (_, values) = read_values(&file)?;
            client
                .runtime_config(Method::POST, Some(&namespace), Some(Value::Object(values)))
                .await
        }
        Command::Patch { namespace, file } => {
            let (expected, values) = read_values(&file)?;
            let revision = match expected {
                Some(revision) => revision,
                None => client
                    .runtime_config(Method::GET, None, None)
                    .await
                    .map_err(ClientError::into_cli)?["revision"]
                    .as_i64()
                    .ok_or_else(|| {
                        input_error("Runtime config snapshot has no integer revision")
                    })?,
            };
            client
                .runtime_config(
                    Method::PATCH,
                    Some(&namespace),
                    Some(json!({
                        "expectedRevision": revision,
                        "values": values,
                    })),
                )
                .await
        }
    }
    .map_err(ClientError::into_cli)?;
    println!("{response}");
    Ok(0)
}

fn read_values(file: &Path) -> Result<(Option<i64>, Map<String, Value>), CliError> {
    let bytes = read_file_capped(
        file,
        MAX_INPUT_BYTES,
        format!("Failed to read runtime config: {}", file.display()),
        format!("Runtime config exceeds {MAX_INPUT_BYTES}-byte limit"),
    )?;
    let parsed = crate::runtime_config_shared_cli::parse_yaml(&bytes)
        .map_err(|error| input_error(&error))?;
    Ok((parsed.expected_revision, parsed.values))
}

fn input_error(message: &str) -> CliError {
    CliError::Runtime(message.to_string())
}

pub(crate) const HELP_CONFIG: &str = "\
Usage: nanofaas control-plane config <get|validate|patch> [<args>]
";
pub(crate) const HELP_CONFIG_GET: &str = "\
Usage: nanofaas control-plane config get [<namespace>]
";
pub(crate) const HELP_CONFIG_VALIDATE: &str = "\
Usage: nanofaas control-plane config validate <namespace> -f <values.yaml>
";
pub(crate) const HELP_CONFIG_PATCH: &str = "\
Usage: nanofaas control-plane config patch <namespace> -f <values.yaml>
";
