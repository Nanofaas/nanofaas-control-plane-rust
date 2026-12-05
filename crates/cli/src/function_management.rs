use crate::CliError;
use crate::client::{ClientError, ControlPlaneClient};
use crate::spec::read_patch;
use std::path::PathBuf;

#[derive(Debug)]
pub(crate) enum Command {
    Update { name: String, file: PathBuf },
    Replicas { name: String, desired: Option<i32> },
}

pub(crate) async fn run(client: ControlPlaneClient, command: Command) -> Result<i32, CliError> {
    match command {
        Command::Update { name, file } => {
            client
                .require_function_update()
                .await
                .map_err(ClientError::into_cli)?;
            let patch = read_patch(&file)?;
            client
                .update_function(&name, &patch)
                .await
                .map_err(ClientError::into_cli)?;
        }
        Command::Replicas { name, desired } => {
            if desired.is_some_and(|count| count < 0) {
                return Err(CliError::Runtime(
                    "Replica count must not be negative".to_owned(),
                ));
            }
            client
                .require_replica_management()
                .await
                .map_err(ClientError::into_cli)?;
            let output = if let Some(count) = desired {
                let result = client
                    .set_replicas(&name, count)
                    .await
                    .map_err(ClientError::into_cli)?;
                serde_json::to_string(&result)
            } else {
                let status = client
                    .get_replicas(&name)
                    .await
                    .map_err(ClientError::into_cli)?;
                serde_json::to_string(&status)
            }
            .map_err(|error| {
                CliError::Runtime(format!("Failed to serialize replica status: {error}"))
            })?;
            println!("{output}");
        }
    }
    Ok(0)
}
