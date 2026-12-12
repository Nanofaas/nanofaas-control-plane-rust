use crate::{CliError, ClientError, ControlPlaneClient, client::InvocationOptions, input};
pub(crate) const HELP_ENQUEUE: &str = "\
Usage: nanofaas enqueue <name> -d <data> [options]

Options:
  -d, --data <data>          JSON payload, @file, or @- for stdin (required).
  --metadata KEY=VALUE       Request metadata (repeatable).
  --trace-id <id>            X-Trace-Id header.
  --idempotency-key <key>    Idempotency-Key header.
  --endpoint <url>           Control-plane base URL.
  --config <path>            Config file.
";

pub(crate) async fn run(
    client: ControlPlaneClient,
    name: String,
    data: String,
    trace_id: Option<String>,
    idempotency_key: Option<String>,
    options: InvocationOptions,
) -> Result<i32, CliError> {
    client
        .require_async_invocation()
        .await
        .map_err(ClientError::into_cli)?;
    let input = input::read_json_input(&data)?;
    let response = client
        .enqueue(
            &name,
            input,
            options,
            idempotency_key.as_deref(),
            trace_id.as_deref(),
        )
        .await
        .map_err(ClientError::into_cli)?;
    let json = serde_json::to_string(&response)
        .map_err(|error| CliError::Runtime(format!("Failed to serialize JSON: {error}")))?;
    println!("{json}");
    Ok(0)
}
