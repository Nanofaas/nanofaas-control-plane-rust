use crate::client::{ClientError, ControlPlaneClient};
use crate::{
    CliError, GlobalOptions, NAME, Parsed, consume_global, missing, option_value, positional,
    required, unknown_option, unmatched,
};

pub(crate) const HELP: &str = "  replicas   Get or set the replica count of a managed function.
  resources  Get or set the CPU and memory limits of a running managed function.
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

#[derive(Debug)]
pub(crate) enum Command {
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

pub(crate) fn handles(name: &str) -> bool {
    matches!(name, "replicas" | "resources")
}

pub(crate) fn parse(
    group: &str,
    args: &[String],
    mut globals: GlobalOptions,
) -> Result<Parsed, CliError> {
    let resources = group == "resources";
    let mut set = None;
    let mut name = None;
    let mut replicas = None;
    let mut limits = serde_json::Map::new();
    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];
        if matches!(argument.as_str(), "-h" | "--help") {
            let help = match (resources, set) {
                (false, None) => HELP_REPLICAS,
                (false, Some(false)) => HELP_REPLICAS_GET,
                (false, Some(true)) => HELP_REPLICAS_SET,
                (true, None) => HELP_RESOURCES,
                (true, Some(false)) => HELP_RESOURCES_GET,
                (true, Some(true)) => HELP_RESOURCES_SET,
            };
            return Ok(Parsed {
                globals,
                command: crate::Command::Help(help),
            });
        }
        if consume_global(args, &mut index, &mut globals)? {
            continue;
        }
        match set {
            None => {
                set = Some(match argument.as_str() {
                    "get" => false,
                    "set" => true,
                    _ if argument.starts_with('-') => return Err(unknown_option(argument)),
                    _ => return Err(CliError::Usage(format!("Unknown subcommand: '{argument}'"))),
                })
            }
            Some(true) if resources => {
                if let Some(value) = option_value(args, &mut index, &["--cpu"])? {
                    let cpu = value
                        .parse::<serde_json::Number>()
                        .map_err(|_| CliError::Usage(format!("Invalid CPU limit: '{value}'")))?;
                    limits.insert("cpu".into(), cpu.into());
                    continue;
                }
                if let Some(value) = option_value(args, &mut index, &["--memory"])? {
                    let memory =
                        nanofaas_protocol::java_integer::parse_i32(&value).ok_or_else(|| {
                            CliError::Usage(format!("Invalid memory limit: '{value}'"))
                        })?;
                    limits.insert("memoryMiB".into(), memory.into());
                    continue;
                }
                positional(&mut name, argument)?;
            }
            Some(true) if name.is_some() => {
                if replicas.is_some() {
                    return Err(unmatched(argument));
                }
                replicas = Some(argument.parse().map_err(|_| {
                    CliError::Usage(format!("Invalid replica count: '{argument}'"))
                })?);
            }
            _ => positional(&mut name, argument)?,
        }
        index += 1;
    }
    let set = required(set, "subcommand")?;
    let name = required(name, NAME)?;
    let command = if resources {
        if set && limits.is_empty() {
            return Err(missing("option: '--cpu' or '--memory'"));
        }
        Command::Resources { name, limits }
    } else {
        if set && replicas.is_none() {
            return Err(missing("parameter: '<replicas>'"));
        }
        Command::Replicas {
            name,
            desired: replicas,
        }
    };
    Ok(Parsed {
        globals,
        command: crate::Command::Managed(command),
    })
}

pub(crate) async fn run(client: ControlPlaneClient, command: Command) -> Result<i32, CliError> {
    match command {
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
