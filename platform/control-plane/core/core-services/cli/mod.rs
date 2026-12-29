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

pub(crate) async fn list(client: ControlPlaneClient) -> Result<i32, CliError> {
    let functions = client
        .list_functions()
        .await
        .map_err(ClientError::into_cli)?;
    for function in functions {
        let name = function.name.as_deref().unwrap_or("null");
        let image = function.image.as_deref().unwrap_or("null");
        println!("{name}\t{image}");
    }
    Ok(0)
}

pub(crate) async fn get(client: ControlPlaneClient, name: String) -> Result<i32, CliError> {
    match client
        .get_function_or_null(&name)
        .await
        .map_err(ClientError::into_cli)?
    {
        Some(details) => {
            let json = serde_json::to_string(&details)
                .map_err(|error| CliError::Runtime(format!("Failed to serialize JSON: {error}")))?;
            println!("{json}");
            Ok(0)
        }
        None => Err(CliError::Runtime(format!("Function not found: {name}"))),
    }
}

pub(crate) async fn delete(client: ControlPlaneClient, name: String) -> Result<i32, CliError> {
    client
        .delete_function(&name)
        .await
        .map_err(ClientError::into_cli)?;
    Ok(0)
}

pub(crate) const HELP_FN: &str = "\
Usage: nanofaas fn <subcommand> [<args>]

Subcommands:
  apply    Create or update a function from a YAML/JSON spec.
  list     List registered functions.
  get      Get function details by name.
  delete   Delete a function by name.
  update   Update mutable fields from a YAML or JSON patch.
  replicas Get or set the replica count of a managed function.
  resources  Get or set the CPU and memory limits of a running managed function.
  test     Run JSON contract payloads against a function.
";

pub(crate) const HELP_APPLY: &str = "\
Usage: nanofaas fn apply -f <path> [--replace] [--endpoint <url>] [--config <path>]

Options:
  -f, --file <path>   Function YAML/JSON spec (required).
  --replace           Allow deletion and re-registration if immutable fields change.
  -h, --help          Show this help.
";

pub(crate) const HELP_DEPLOY: &str = "\
Usage: nanofaas deploy -f <path> [--runtime docker|podman] [--local-image] [--replace]

Builds the image using x-cli.build in the function spec, then applies the spec.
Docker uses --push by default. Set x-cli.build.push to false for Podman.

--local-image opts in to a shared local Docker or Podman image store for a
container-local server. It requires x-cli.build.push: false and executionMode
DEPLOYMENT (the default). The CLI verifies the full sha256:<digest> from
the build's --iidfile in the shared store and applies that immutable ID.
The default deploy applies the recipe's tag and follows its push policy.
";

pub(crate) const HELP_LIST: &str = "\
Usage: nanofaas fn list [--endpoint <url>] [--config <path>]

Prints NAME<TAB>IMAGE for each registered function.
";

pub(crate) const HELP_GET: &str = "\
Usage: nanofaas fn get <name> [--endpoint <url>] [--config <path>]

Prints the function details as JSON.
";

pub(crate) const HELP_DELETE: &str = "\
Usage: nanofaas fn delete <name> [--endpoint <url>] [--config <path>]

Deleting a missing function is a success.
";

pub(crate) const HELP_UPDATE: &str = "\
Usage: nanofaas fn update <name> -f <path>

Updates concurrency, timeoutMs, maxRetries or concurrencyControl. Managed deployments also accept image and env.
";

pub(crate) const HELP_REPLICAS: &str = "\
Usage: nanofaas fn replicas <get|set> [<args>]
";
pub(crate) const HELP_REPLICAS_GET: &str = "\
Usage: nanofaas fn replicas get <name>
";
pub(crate) const HELP_REPLICAS_SET: &str = "\
Usage: nanofaas fn replicas set <name> <replicas>
";
pub(crate) const HELP_RESOURCES: &str = "\
Usage: nanofaas fn resources <get|set> [<args>]
";
pub(crate) const HELP_RESOURCES_GET: &str = "\
Usage: nanofaas fn resources get <name>

Prints the CPU and memory limits of a function and how many replicas run with them.
";
pub(crate) const HELP_RESOURCES_SET: &str = "\
Usage: nanofaas fn resources set <name> [--cpu <cores>] [--memory <MiB>]

Changes the limits of a function without restarting its replicas.
The one left out stays as it is.

Options:
  --cpu <cores>    CPU limit in cores, for example 1.5.
  --memory <MiB>   Memory limit in MiB, for example 512.
";
pub(crate) const HELP_FN_TEST: &str = "\
Usage: nanofaas fn test <name> --payloads <path> [--timeout-ms <millis>]

Run a JSON case or the JSON cases in a directory.
";
