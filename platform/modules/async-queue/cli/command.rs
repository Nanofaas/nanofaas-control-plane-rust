use crate::{CliError, ClientError, ControlPlaneClient, client::InvocationOptions, input};
#[cfg(not(composed_modules))]
#[path = "mod.rs"]
mod help;
#[cfg(not(composed_modules))]
pub(crate) use help::HELP_ENQUEUE;
#[cfg(composed_modules)]
pub(crate) use nanofaas_async_queue::cli::HELP_ENQUEUE;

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
