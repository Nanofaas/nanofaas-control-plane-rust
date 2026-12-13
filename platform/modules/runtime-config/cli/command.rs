use super::{Method, Request, parse_yaml};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub enum Command {
    Get(Option<String>),
    Validate { namespace: String, file: PathBuf },
    Patch { namespace: String, file: PathBuf },
}

pub async fn run<E>(
    command: Command,
    available: bool,
    read: impl Fn(&Path) -> Result<Vec<u8>, E>,
    encode_segment: impl Fn(&str) -> String,
    mut send: impl AsyncFnMut(Request) -> Result<Value, E>,
    runtime_error: impl Fn(String) -> E,
) -> Result<Value, E> {
    if !available {
        return Err(runtime_error(
            "Runtime configuration is not supported by this control-plane build".to_owned(),
        ));
    }
    let load = |file: &Path| parse_yaml(&read(file)?).map_err(&runtime_error);
    let request = match command {
        Command::Get(namespace) => {
            Request::new(Method::Get, namespace.as_deref().map(&encode_segment), None)
        }
        Command::Validate { namespace, file } => {
            let input = load(&file)?;
            Request::new(
                Method::Post,
                Some(encode_segment(&namespace)),
                Some(Value::Object(input.values)),
            )
        }
        Command::Patch { namespace, file } => {
            let input = load(&file)?;
            let revision = match input.expected_revision {
                Some(revision) => revision,
                None => send(Request::new(Method::Get, None, None)).await?["revision"]
                    .as_i64()
                    .ok_or_else(|| {
                        runtime_error("Runtime config snapshot has no integer revision".to_owned())
                    })?,
            };
            Request::new(
                Method::Patch,
                Some(encode_segment(&namespace)),
                Some(json!({
                    "expectedRevision": revision,
                    "values": input.values,
                })),
            )
        }
    };
    send(request).await
}

pub const HELP_CONFIG: &str = "\
Usage: nanofaas control-plane config <get|validate|patch> [<args>]
";
pub const HELP_CONFIG_GET: &str = "\
Usage: nanofaas control-plane config get [<namespace>]
";
pub const HELP_CONFIG_VALIDATE: &str = "\
Usage: nanofaas control-plane config validate <namespace> -f <values.yaml>
";
pub const HELP_CONFIG_PATCH: &str = "\
Usage: nanofaas control-plane config patch <namespace> -f <values.yaml>
";
