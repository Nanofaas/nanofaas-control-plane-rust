use crate::CliError;
use crate::client::{ClientError, ControlPlaneClient};
use crate::spec::{Spec, read_patch};
use nanofaas_protocol::FunctionResponse;
use std::path::PathBuf;

#[derive(Debug)]
pub(crate) enum Command {
    Update {
        name: String,
        file: PathBuf,
    },
    Replicas {
        name: String,
        desired: Option<i32>,
    },
    /// Without limits it reads the status.
    Resources {
        name: String,
        limits: serde_json::Map<String, serde_json::Value>,
    },
}

pub(crate) async fn apply(
    client: &ControlPlaneClient,
    desired: &Spec,
    replace: bool,
) -> Result<(), ClientError> {
    match client.register_function(desired).await {
        Ok(_) => return Ok(()),
        Err(ClientError::Http { status: 409, .. }) => {}
        Err(error) => return Err(error),
    }

    let name = desired
        .name
        .as_deref()
        .ok_or_else(|| ClientError::Runtime("Function name is required".to_owned()))?;
    let Some(previous) = client.get_function_or_null(name).await? else {
        return client.register_function(desired).await.map(|_| ());
    };
    if previous.name != name {
        return Err(ClientError::Runtime(
            "Control plane returned a different function name".to_owned(),
        ));
    }
    if desired.has_immutable_differences(&previous) {
        if !replace {
            return Err(ClientError::Runtime(
                "Immutable function fields differ. Rerun with --replace to allow deletion and re-registration.".to_owned(),
            ));
        }
        return replace_function(client, name, desired, previous).await;
    }
    let patch = desired.mutable_patch(&previous);
    if !patch.is_empty() {
        client.update_function(name, &patch).await?;
    }
    Ok(())
}

async fn replace_function(
    client: &ControlPlaneClient,
    name: &str,
    desired: &Spec,
    previous: FunctionResponse,
) -> Result<(), ClientError> {
    let replicas = if previous
        .deployment_backend
        .as_deref()
        .is_some_and(|backend| !backend.trim().is_empty())
    {
        Some(client.get_replicas(name).await?.desired_replicas)
    } else {
        None
    };
    client.delete_function(name).await?;
    let failure = match client.register_function(desired).await {
        Ok(_) => return Ok(()),
        Err(error @ ClientError::Http { .. }) => error.message(),
        // The new registration may already exist after a transport or response error.
        Err(error) => {
            return Err(ClientError::Runtime(format!(
                "Replacing function '{name}' could not be confirmed: {}",
                error.message(),
            )));
        }
    };
    if let Err(error) = client.register_function(&Spec::from(previous)).await {
        return Err(ClientError::Runtime(format!(
            "Replacing function '{name}' failed and the previous function could not be restored. {failure}\nRestore failed: {}",
            error.message(),
        )));
    }
    if let Some(replicas) = replicas
        && let Err(error) = client.set_replicas(name, replicas).await
    {
        return Err(ClientError::Runtime(format!(
            "Replacing function '{name}' failed. The previous function was re-registered. Restoring its replica count to {replicas} failed. {failure}\nScale failed: {}",
            error.message(),
        )));
    }
    Err(ClientError::Runtime(format!(
        "Replacing function '{name}' failed and the previous function was restored. {failure}"
    )))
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
        Command::Resources { name, limits } => {
            client
                .require_resource_control()
                .await
                .map_err(ClientError::into_cli)?;
            let result = client
                .resources(&name, &limits)
                .await
                .map_err(ClientError::into_cli)?;
            println!("{}", serde_json::Value::Object(result));
        }
    }
    Ok(0)
}
