#[cfg(composed_modules)]
include!(concat!(env!("CARGO_MANIFEST_DIR"), "/.cli-checks.rs"));

mod admin;
#[cfg(all(
    any(not(feature = "recipe"), feature = "async-queue"),
    composed_modules
))]
use nanofaas_async_queue::cli as async_queue;
#[cfg(all(
    any(not(feature = "recipe"), feature = "async-queue"),
    not(composed_modules)
))]
#[path = "../../../platform/modules/async-queue/cli/mod.rs"]
mod async_queue;
mod client;
mod config;
mod deploy;
mod execution;
mod function_management;
mod function_test;
mod input;
#[cfg(all(
    any(not(feature = "recipe"), feature = "runtime-config"),
    composed_modules
))]
use nanofaas_runtime_config::cli as runtime_config;
#[cfg(all(
    any(not(feature = "recipe"), feature = "runtime-config"),
    not(composed_modules)
))]
#[path = "../../../platform/modules/runtime-config/cli/mod.rs"]
mod runtime_config;
#[cfg(all(
    any(not(feature = "recipe"), feature = "build-metadata"),
    composed_modules
))]
use nanofaas_build_metadata::cli as build_metadata;
#[cfg(all(
    any(not(feature = "recipe"), feature = "build-metadata"),
    not(composed_modules)
))]
#[path = "../../../platform/modules/build-metadata/cli/mod.rs"]
#[cfg_attr(not(feature = "build-metadata"), allow(dead_code, unused_imports))]
mod build_metadata;
mod spec;

use client::{ClientError, ControlPlaneClient};
use config::GlobalOptions;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

const HELP_ROOT: &str = "\
Usage: nanofaas [--config <path>] [--endpoint <url>] <command> [<args>]

Commands:
  fn       Manage registered functions.
  invoke   Invoke a function synchronously.
  exec     Inspect executions.
  deploy   Build a function image and apply its spec.
  control-plane  Inspect and administer the control plane.

Options:
  --config <path>    Config file (default: ~/.config/nanofaas/config.yaml).
  --endpoint <url>   Control-plane base URL (overrides config/env).
  -h, --help         Show this help.
  -V, --version      Show the CLI version.
";

const HELP_FN: &str = "\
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

const HELP_APPLY: &str = "\
Usage: nanofaas fn apply -f <path> [--replace] [--endpoint <url>] [--config <path>]

Options:
  -f, --file <path>   Function YAML/JSON spec (required).
  --replace           Allow deletion and re-registration if immutable fields change.
  -h, --help          Show this help.
";

const HELP_DEPLOY: &str = "\
Usage: nanofaas deploy -f <path> [--runtime docker|podman] [--local-image] [--replace]

Builds the image using x-cli.build in the function spec, then applies the spec.
Docker uses --push by default. Set x-cli.build.push to false for Podman.

--local-image opts in to a shared local Docker or Podman image store for a
container-local server. It requires x-cli.build.push: false and executionMode
DEPLOYMENT (the default). The CLI verifies the full sha256:<digest> from
the build's --iidfile in the shared store and applies that immutable ID.
The default deploy applies the recipe's tag and follows its push policy.
";

const HELP_LIST: &str = "\
Usage: nanofaas fn list [--endpoint <url>] [--config <path>]

Prints NAME<TAB>IMAGE for each registered function.
";

const HELP_GET: &str = "\
Usage: nanofaas fn get <name> [--endpoint <url>] [--config <path>]

Prints the function details as JSON.
";

const HELP_DELETE: &str = "\
Usage: nanofaas fn delete <name> [--endpoint <url>] [--config <path>]

Deleting a missing function is a success.
";

const HELP_UPDATE: &str = "\
Usage: nanofaas fn update <name> -f <path>

Updates concurrency, timeoutMs, maxRetries or concurrencyControl. Managed deployments also accept image and env.
";

const HELP_REPLICAS: &str = "\
Usage: nanofaas fn replicas <get|set> [<args>]
";
const HELP_REPLICAS_GET: &str = "\
Usage: nanofaas fn replicas get <name>
";
const HELP_REPLICAS_SET: &str = "\
Usage: nanofaas fn replicas set <name> <replicas>
";
const HELP_RESOURCES: &str = "\
Usage: nanofaas fn resources <get|set> [<args>]
";
const HELP_RESOURCES_GET: &str = "\
Usage: nanofaas fn resources get <name>

Prints the CPU and memory limits of a function and how many replicas run with them.
";
const HELP_RESOURCES_SET: &str = "\
Usage: nanofaas fn resources set <name> [--cpu <cores>] [--memory <MiB>]

Changes the limits of a function without restarting its replicas.
The one left out stays as it is.

Options:
  --cpu <cores>    CPU limit in cores, for example 1.5.
  --memory <MiB>   Memory limit in MiB, for example 512.
";
const HELP_FN_TEST: &str = "\
Usage: nanofaas fn test <name> --payloads <path> [--timeout-ms <millis>]

Run a JSON case or the JSON cases in a directory.
";

const HELP_INVOKE: &str = "\
Usage: nanofaas invoke <name> -d <data> [options]

Options:
  -d, --data <data>          JSON payload, @file, or @- for stdin (required).
  --timeout-ms <millis>      X-Timeout-Ms header.
  --metadata KEY=VALUE       Request metadata (repeatable).
  --trace-id <id>            X-Trace-Id header.
  --idempotency-key <key>    Idempotency-Key header.
  --endpoint <url>           Control-plane base URL.
  --config <path>            Config file.
";

const HELP_EXEC: &str = "\
Usage: nanofaas exec <subcommand> [<args>]

Subcommands:
  get      Get execution status/result by id.
";

const HELP_EXEC_GET: &str = "\
Usage: nanofaas exec get <execution-id> [--watch] [--endpoint <url>] [--config <path>]

Options:
  --watch                 Print statuses until the execution finishes.
  --interval <duration>   Polling interval (default: PT1S).
  --timeout <duration>    Overall polling timeout (default: PT5M).
";

const HELP_CONTROL_PLANE: &str = "\
Usage: nanofaas control-plane <info|contract|metrics|config> [<args>]
";
const HELP_CONTROL_PLANE_INFO: &str = "\
Usage: nanofaas control-plane info

Prints the control-plane build metadata and advertised capabilities.
";
const HELP_CONTROL_PLANE_CONTRACT: &str = "\
Usage: nanofaas control-plane contract

Prints the OpenAPI contract unchanged.
";
const HELP_CONTROL_PLANE_METRICS: &str = "\
Usage: nanofaas control-plane metrics --name <metric> [--label <label>=<value>] [--period 10m] [--step 15s]

Prints the recent past of the metrics listed in nanofaas.metrics.keep.

Options:
  --name <metric>          Metric, as Prometheus names it (required, repeatable).
  --label <label>=<value>  Label the metrics must have, such as function=echo (repeatable).
  --period <duration>      How far back to go, such as 5m (default and maximum: 10m).
  --step <duration>        Length of a row, a multiple of 5s (default: 15s).
";
#[derive(Debug)]
enum CliError {
    Usage(String),
    Runtime(String),
}

#[derive(Debug, Clone, Copy)]
enum State {
    Root,
    Fn,
    FnApply,
    Deploy,
    FnList,
    FnGet,
    FnDelete,
    FnUpdate,
    FnReplicas,
    FnReplicasGet,
    FnReplicasSet,
    FnResources,
    FnResourcesGet,
    FnResourcesSet,
    FnTest,
    Invoke,
    Enqueue,
    Exec,
    ExecGet,
    ControlPlane,
    ControlPlaneInfo,
    ControlPlaneContract,
    ControlPlaneMetrics,
    RuntimeConfig,
    RuntimeConfigGet,
    RuntimeConfigValidate,
    RuntimeConfigPatch,
}

#[derive(Debug)]
struct Parsed {
    globals: GlobalOptions,
    command: Command,
}

#[derive(Debug)]
enum Command {
    Admin(admin::Request),
    AdminHelp(&'static str),
    Help(&'static str),
    Version,
    FnApply {
        file: PathBuf,
        replace: bool,
    },
    Deploy {
        file: PathBuf,
        runtime: String,
        replace: bool,
        local_image: bool,
    },
    FnList,
    FnGet {
        name: String,
    },
    FnDelete {
        name: String,
    },
    FunctionManagement(function_management::Command),
    FnTest {
        name: String,
        payloads: PathBuf,
        timeout_ms: Option<i64>,
    },
    Invoke {
        name: String,
        data: String,
        timeout_ms: Option<i64>,
        trace_id: Option<String>,
        idempotency_key: Option<String>,
        options: client::InvocationOptions,
    },
    #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
    Enqueue {
        name: String,
        data: String,
        trace_id: Option<String>,
        idempotency_key: Option<String>,
        options: client::InvocationOptions,
    },
    ExecGet {
        execution_id: String,
        watch: Option<execution::Watch>,
    },
    ControlPlaneInfo,
    ControlPlaneContract,
    #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
    RuntimeConfig(runtime_config::Command),
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code as u8),
        Err(CliError::Usage(message)) => {
            eprintln!("{message}");
            ExitCode::from(2)
        }
        Err(CliError::Runtime(message)) => {
            eprintln!("Error: {message}");
            ExitCode::from(if cfg!(feature = "recipe") { 1 } else { 70 })
        }
    }
}

fn run() -> Result<i32, CliError> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    #[cfg(composed_modules)]
    if let Some(code) = external_command(&args) {
        return Ok(code);
    }
    let Parsed { globals, command } = parse_args(&args)?;

    match command {
        Command::Admin(request) => run_http(&globals, |client| admin::run(client, request)),
        Command::AdminHelp(usage) => {
            println!("Usage: nanofaas {usage}");
            Ok(0)
        }
        Command::Help(text) => {
            if text == HELP_ROOT {
                let (commands, options) = text.split_once("Options:").expect("root help options");
                print!("{}", commands.trim_end());
                println!();
                if ASYNC_QUEUE {
                    println!("  enqueue  Invoke a function asynchronously.");
                }
                #[cfg(composed_modules)]
                external_help();
                for (name, _, _) in admin::COMMANDS {
                    println!("  {name}");
                }
                println!();
                print!("Options:{options}");
            } else {
                print!("{text}");
                #[cfg(feature = "offload")]
                if text == HELP_INVOKE {
                    println!("  --show-routing             Print offload headers to stderr.");
                }
            }
            Ok(0)
        }
        Command::Version => {
            println!("nanofaas {}", env!("CARGO_PKG_VERSION"));
            Ok(0)
        }
        Command::FnApply { file, replace } => {
            apply_spec(&globals, spec::parse_spec(&file)?, replace)
        }
        Command::Deploy {
            file,
            runtime,
            replace,
            local_image,
        } => apply_spec(
            &globals,
            deploy::build(&file, &runtime, local_image)?,
            replace,
        ),
        Command::FnList => run_http(&globals, |client| async move {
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
        }),
        Command::FnGet { name } => run_http(&globals, |client| async move {
            match client
                .get_function_or_null(&name)
                .await
                .map_err(ClientError::into_cli)?
            {
                Some(details) => {
                    let json = serde_json::to_string(&details).map_err(|error| {
                        CliError::Runtime(format!("Failed to serialize JSON: {error}"))
                    })?;
                    println!("{json}");
                    Ok(0)
                }
                None => Err(CliError::Runtime(format!("Function not found: {name}"))),
            }
        }),
        Command::FnDelete { name } => run_http(&globals, |client| async move {
            client
                .delete_function(&name)
                .await
                .map_err(ClientError::into_cli)?;
            Ok(0)
        }),
        Command::FunctionManagement(command) => {
            run_http(&globals, |client| function_management::run(client, command))
        }
        Command::FnTest {
            name,
            payloads,
            timeout_ms,
        } => run_http(&globals, |client| async move {
            function_test::run(client, &name, &payloads, timeout_ms).await
        }),
        Command::Invoke {
            name,
            data,
            timeout_ms,
            trace_id,
            idempotency_key,
            options,
        } => {
            let input = input::read_json_input(&data)?;
            run_http(&globals, |client| async move {
                let outcome = client
                    .invoke_sync(
                        &name,
                        input,
                        options,
                        idempotency_key.as_deref(),
                        trace_id.as_deref(),
                        timeout_ms,
                    )
                    .await
                    .map_err(ClientError::into_cli)?;
                if outcome.http_status == 204 {
                    println!("{{\"statusCode\":204}}");
                } else {
                    let json = serde_json::to_string(&outcome.response).map_err(|error| {
                        CliError::Runtime(format!("Failed to serialize JSON: {error}"))
                    })?;
                    println!("{json}");
                }
                Ok(if (200..=299).contains(&outcome.http_status) {
                    0
                } else {
                    1
                })
            })
        }
        #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
        Command::Enqueue {
            name,
            data,
            trace_id,
            idempotency_key,
            options,
        } => run_http(&globals, |client| async move {
            let capabilities = client.capabilities().await.map_err(ClientError::into_cli)?;
            let response = async_queue::run(
                capabilities.async_invocation,
                || input::read_json_input(&data),
                async |input| {
                    client
                        .enqueue(
                            &name,
                            input,
                            options,
                            idempotency_key.as_deref(),
                            trace_id.as_deref(),
                        )
                        .await
                        .map_err(ClientError::into_cli)
                },
                |error| CliError::Runtime(error.into()),
            )
            .await?;
            let json = serde_json::to_string(&response)
                .map_err(|error| CliError::Runtime(format!("Failed to serialize JSON: {error}")))?;
            println!("{json}");
            Ok(0)
        }),
        Command::ExecGet {
            execution_id,
            watch,
        } => run_http(&globals, |client| async move {
            execution::get(client, &execution_id, watch).await
        }),
        Command::ControlPlaneInfo => run_http(&globals, |client| async move {
            let capabilities = client.capabilities().await.map_err(ClientError::into_cli)?;
            #[cfg(all(feature = "recipe", not(feature = "build-metadata")))]
            let metadata = serde_json::Value::Null;
            #[cfg(any(not(feature = "recipe"), feature = "build-metadata"))]
            let metadata = if capabilities.build_metadata {
                client
                    .build_metadata()
                    .await
                    .map_err(ClientError::into_cli)?
            } else {
                None
            };
            println!(
                "{}",
                serde_json::json!({"metadata": metadata, "capabilities": capabilities})
            );
            Ok(0)
        }),
        Command::ControlPlaneContract => run_http(&globals, |client| async move {
            let document = client.openapi().await.map_err(ClientError::into_cli)?;
            std::io::stdout()
                .lock()
                .write_all(&document)
                .map_err(|error| {
                    CliError::Runtime(format!("Failed to write OpenAPI document: {error}"))
                })?;
            Ok(0)
        }),
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        Command::RuntimeConfig(command) => run_http(&globals, |client| async move {
            let capabilities = client.capabilities().await.map_err(ClientError::into_cli)?;
            let response = runtime_config::run(
                command,
                capabilities.runtime_config,
                |file| {
                    input::read_file_capped(
                        file,
                        input::MAX_INPUT_BYTES,
                        format!("Failed to read runtime config: {}", file.display()),
                        format!(
                            "Runtime config exceeds {}-byte limit",
                            input::MAX_INPUT_BYTES
                        ),
                    )
                },
                input::encode_path_segment,
                async |request| {
                    client
                        .runtime_config(request)
                        .await
                        .map_err(ClientError::into_cli)
                },
                CliError::Runtime,
            )
            .await?;
            println!("{response}");
            Ok(0)
        }),
    }
}

fn apply_spec(
    globals: &GlobalOptions,
    desired: spec::Spec,
    replace: bool,
) -> Result<i32, CliError> {
    run_http(globals, |client| async move {
        function_management::apply(&client, &desired, replace)
            .await
            .map(|()| 0)
            .map_err(ClientError::into_cli)
    })
}

fn run_http<F, Fut>(globals: &GlobalOptions, operation: F) -> Result<i32, CliError>
where
    F: FnOnce(ControlPlaneClient) -> Fut,
    Fut: std::future::Future<Output = Result<i32, CliError>>,
{
    let endpoint = config::resolve_endpoint(globals)?;
    let client = ControlPlaneClient::new(endpoint)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| CliError::Runtime(format!("Failed to create Tokio runtime: {error}")))?;
    runtime.block_on(operation(client))
}

const ASYNC_QUEUE: bool = cfg!(any(not(feature = "recipe"), feature = "async-queue"));
const RUNTIME_CONFIG: bool = cfg!(any(not(feature = "recipe"), feature = "runtime-config"));

fn parse_args(args: &[String]) -> Result<Parsed, CliError> {
    let mut globals = GlobalOptions::default();
    let mut options = client::InvocationOptions::default();
    let mut state = State::Root;
    let mut file: Option<PathBuf> = None;
    let mut replace = false;
    let mut local_image = false;
    let mut runtime = "docker".to_owned();
    let mut data: Option<String> = None;
    let mut timeout_ms: Option<i64> = None;
    let mut trace_id: Option<String> = None;
    let mut idempotency_key: Option<String> = None;
    let mut name: Option<String> = None;
    let mut replicas: Option<i32> = None;
    let mut limits = serde_json::Map::new();
    let (mut names, mut labels) = (Vec::new(), Vec::new());
    let (mut period, mut step) = (None, None);
    let mut payloads: Option<PathBuf> = None;
    let mut execution_id: Option<String> = None;
    let mut watch = false;
    let mut watch_interval = "PT1S".to_string();
    let mut watch_timeout = "PT5M".to_string();

    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];

        if argument == "--help" || argument == "-h" {
            return Ok(Parsed {
                globals,
                command: Command::Help(help_for(state)),
            });
        }
        if consume_global(args, &mut index, &mut globals)? {
            continue;
        }

        match state {
            State::Root => {
                if matches!(argument.as_str(), "--version" | "-V") {
                    return Ok(Parsed {
                        globals,
                        command: Command::Version,
                    });
                }
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                match argument.as_str() {
                    "fn" => state = State::Fn,
                    "deploy" => state = State::Deploy,
                    "invoke" => state = State::Invoke,
                    "enqueue" if ASYNC_QUEUE => state = State::Enqueue,
                    "exec" => state = State::Exec,
                    "control-plane" => state = State::ControlPlane,
                    _ => {
                        let mut local = Vec::new();
                        index += 1;
                        while index < args.len() {
                            if !consume_global(args, &mut index, &mut globals)? {
                                local.push(args[index].clone());
                                index += 1;
                            }
                        }
                        return Ok(Parsed {
                            globals,
                            command: admin::parse(argument, &local)?,
                        });
                    }
                }
            }
            State::Fn => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                match argument.as_str() {
                    "apply" => state = State::FnApply,
                    "list" => state = State::FnList,
                    "get" => state = State::FnGet,
                    "delete" => state = State::FnDelete,
                    "update" => state = State::FnUpdate,
                    "replicas" => state = State::FnReplicas,
                    "resources" => state = State::FnResources,
                    "test" => state = State::FnTest,
                    _ => {
                        return Err(CliError::Usage(format!("Unknown subcommand: '{argument}'")));
                    }
                }
            }
            State::FnApply
            | State::Deploy
            | State::FnUpdate
            | State::RuntimeConfigValidate
            | State::RuntimeConfigPatch => {
                if argument == "-f" || argument == "--file" {
                    file = Some(PathBuf::from(take_value(args, &mut index, argument)?));
                    continue;
                }
                if let Some(value) = argument
                    .strip_prefix("--file=")
                    .or_else(|| argument.strip_prefix("-f="))
                {
                    file = Some(PathBuf::from(value));
                } else if argument == "--replace" && matches!(state, State::FnApply | State::Deploy)
                {
                    replace = true;
                } else if matches!(state, State::FnApply | State::Deploy)
                    && let Some(value) = argument.strip_prefix("--replace=")
                {
                    replace = value.parse().map_err(|_| {
                        CliError::Usage(format!("Invalid value for '--replace': '{argument}'"))
                    })?;
                } else if matches!(state, State::Deploy) && argument == "--runtime" {
                    runtime = take_value(args, &mut index, argument)?;
                    continue;
                } else if matches!(state, State::Deploy)
                    && let Some(value) = argument.strip_prefix("--runtime=")
                {
                    runtime = value.to_string();
                } else if matches!(state, State::Deploy) && argument == "--local-image" {
                    local_image = true;
                } else if matches!(state, State::Deploy)
                    && let Some(value) = argument.strip_prefix("--local-image=")
                {
                    local_image = value.parse().map_err(|_| {
                        CliError::Usage(format!("Invalid value for '--local-image': '{argument}'"))
                    })?;
                } else if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                } else if !matches!(state, State::FnApply | State::Deploy) && name.is_none() {
                    name = Some(argument.clone());
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::FnGet
            | State::FnDelete
            | State::FnReplicasGet
            | State::FnResourcesGet
            | State::RuntimeConfigGet => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                if name.is_none() {
                    name = Some(argument.clone());
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::FnReplicas | State::FnResources => {
                state = match (argument.as_str(), state) {
                    ("get", State::FnReplicas) => State::FnReplicasGet,
                    ("set", State::FnReplicas) => State::FnReplicasSet,
                    ("get", _) => State::FnResourcesGet,
                    ("set", _) => State::FnResourcesSet,
                    _ if argument.starts_with('-') => return Err(unknown_option(argument)),
                    _ => return Err(CliError::Usage(format!("Unknown subcommand: '{argument}'"))),
                };
            }
            State::FnResourcesSet => {
                let (option, value) = match argument.split_once('=') {
                    Some((option, value)) => (option, Some(value.to_owned())),
                    None => (argument.as_str(), None),
                };
                if matches!(option, "--cpu" | "--memory") {
                    let value = match value {
                        Some(value) => {
                            index += 1;
                            value
                        }
                        None => take_value(args, &mut index, option)?,
                    };
                    let (field, label, limit) = if option == "--cpu" {
                        let cores = value.parse::<serde_json::Number>().ok();
                        ("cpu", "CPU", cores.map(serde_json::Value::Number))
                    } else {
                        let mebibytes = nanofaas_protocol::java_integer::parse_i32(&value);
                        ("memoryMiB", "memory", mebibytes.map(Into::into))
                    };
                    let limit = limit.ok_or_else(|| {
                        CliError::Usage(format!("Invalid {label} limit: '{value}'"))
                    })?;
                    limits.insert(field.to_owned(), limit);
                    continue;
                }
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                if name.is_some() {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
                name = Some(argument.clone());
            }
            State::FnReplicasSet => {
                if name.is_none() {
                    if argument.starts_with('-') {
                        return Err(unknown_option(argument));
                    }
                    name = Some(argument.clone());
                } else if replicas.is_none() {
                    replicas = Some(argument.parse().map_err(|_| {
                        CliError::Usage(format!("Invalid replica count: '{argument}'"))
                    })?);
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::FnTest => {
                if argument == "--payloads" {
                    payloads = Some(PathBuf::from(take_value(args, &mut index, argument)?));
                    continue;
                } else if let Some(value) = argument.strip_prefix("--payloads=") {
                    payloads = Some(PathBuf::from(value));
                } else if argument == "--timeout-ms" {
                    let value = take_value(args, &mut index, argument)?;
                    timeout_ms = Some(parse_timeout(&value)?);
                    continue;
                } else if let Some(value) = argument.strip_prefix("--timeout-ms=") {
                    timeout_ms = Some(parse_timeout(value)?);
                } else if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                } else if name.is_none() {
                    name = Some(argument.clone());
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::Invoke | State::Enqueue => {
                if argument == "-d" || argument == "--data" {
                    data = Some(take_value(args, &mut index, argument)?);
                    continue;
                }
                if let Some(value) = argument
                    .strip_prefix("--data=")
                    .or_else(|| argument.strip_prefix("-d="))
                {
                    data = Some(value.to_string());
                } else if argument == "--timeout-ms" {
                    if matches!(state, State::Enqueue) {
                        return Err(unknown_option(argument));
                    }
                    let value = take_value(args, &mut index, "--timeout-ms")?;
                    timeout_ms = Some(parse_timeout(&value)?);
                    continue;
                } else if let Some(value) = argument.strip_prefix("--timeout-ms=") {
                    if matches!(state, State::Enqueue) {
                        return Err(unknown_option(argument));
                    }
                    timeout_ms = Some(parse_timeout(value)?);
                } else if argument == "--show-routing"
                    && cfg!(feature = "offload")
                    && matches!(state, State::Invoke)
                {
                    options.show_routing = true;
                } else if argument == "--metadata" || argument.starts_with("--metadata=") {
                    let entry = if let Some(value) = argument.strip_prefix("--metadata=") {
                        index += 1;
                        value.to_owned()
                    } else {
                        take_value(args, &mut index, "--metadata")?
                    };
                    let (key, value) = entry
                        .split_once('=')
                        .filter(|(key, _)| !key.trim().is_empty())
                        .ok_or_else(|| {
                            CliError::Usage(
                                "Metadata must use KEY=VALUE with a non-empty key".into(),
                            )
                        })?;
                    if options
                        .metadata
                        .insert(key.to_owned(), value.to_owned())
                        .is_some()
                    {
                        return Err(CliError::Usage(format!("Metadata key is repeated: {key}")));
                    }
                    continue;
                } else if argument == "--trace-id" {
                    trace_id = Some(take_value(args, &mut index, "--trace-id")?);
                    continue;
                } else if let Some(value) = argument.strip_prefix("--trace-id=") {
                    trace_id = Some(value.to_string());
                } else if argument == "--idempotency-key" {
                    idempotency_key = Some(take_value(args, &mut index, "--idempotency-key")?);
                    continue;
                } else if let Some(value) = argument.strip_prefix("--idempotency-key=") {
                    idempotency_key = Some(value.to_string());
                } else if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                } else if name.is_none() {
                    name = Some(argument.clone());
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::Exec => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                match argument.as_str() {
                    "get" => state = State::ExecGet,
                    _ => {
                        return Err(CliError::Usage(format!("Unknown subcommand: '{argument}'")));
                    }
                }
            }
            State::ExecGet => {
                if argument == "--watch" {
                    watch = true;
                } else if let Some(value) = argument.strip_prefix("--watch=") {
                    watch = value.parse().map_err(|_| {
                        CliError::Usage(format!("Invalid value for '--watch': '{value}'"))
                    })?;
                } else if argument == "--interval" {
                    watch_interval = take_value(args, &mut index, argument)?;
                    continue;
                } else if let Some(value) = argument.strip_prefix("--interval=") {
                    watch_interval = value.to_string();
                } else if argument == "--timeout" {
                    watch_timeout = take_value(args, &mut index, argument)?;
                    continue;
                } else if let Some(value) = argument.strip_prefix("--timeout=") {
                    watch_timeout = value.to_string();
                } else if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                } else if execution_id.is_none() {
                    execution_id = Some(argument.clone());
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::ControlPlane | State::RuntimeConfig => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                state = match (state, argument.as_str()) {
                    (State::ControlPlane, "config") if RUNTIME_CONFIG => State::RuntimeConfig,
                    (State::ControlPlane, "info") => State::ControlPlaneInfo,
                    (State::ControlPlane, "contract") => State::ControlPlaneContract,
                    (State::ControlPlane, "metrics") => State::ControlPlaneMetrics,
                    (State::RuntimeConfig, "get") => State::RuntimeConfigGet,
                    (State::RuntimeConfig, "validate") => State::RuntimeConfigValidate,
                    (State::RuntimeConfig, "patch") => State::RuntimeConfigPatch,
                    _ => return Err(CliError::Usage(format!("Unknown subcommand: '{argument}'"))),
                };
            }
            State::ControlPlaneMetrics => {
                let (option, value) = match argument.split_once('=') {
                    Some((option, value)) => (option, Some(value.to_owned())),
                    None => (argument.as_str(), None),
                };
                if !option.starts_with('-') {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
                if !matches!(option, "--name" | "--label" | "--period" | "--step") {
                    return Err(unknown_option(option));
                }
                let value = match value {
                    Some(value) => {
                        index += 1;
                        value
                    }
                    None => take_value(args, &mut index, option)?,
                };
                match option {
                    "--name" => names.push(("name".to_owned(), value)),
                    "--period" => period = Some(("period".to_owned(), value)),
                    "--step" => step = Some(("step".to_owned(), value)),
                    _ => {
                        let (label, value) = value.split_once('=').ok_or_else(|| {
                            CliError::Usage(format!("--label must use LABEL=VALUE: '{value}'"))
                        })?;
                        labels.push((label.to_owned(), value.to_owned()));
                    }
                }
                continue;
            }
            State::FnList | State::ControlPlaneInfo | State::ControlPlaneContract => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
            }
        }

        index += 1;
    }

    match state {
        State::Root => Err(CliError::Usage("Missing required command".to_string())),
        State::ControlPlaneInfo => Ok(Parsed {
            globals,
            command: Command::ControlPlaneInfo,
        }),
        State::ControlPlaneContract => Ok(Parsed {
            globals,
            command: Command::ControlPlaneContract,
        }),
        State::ControlPlaneMetrics => {
            if names.is_empty() {
                return Err(CliError::Usage(
                    "Missing required option: '--name'".to_owned(),
                ));
            }
            let query = names.iter().chain(&labels).chain(&period).chain(&step);
            let encode = input::encode_path_segment;
            let query: Vec<_> = query
                .map(|(key, value)| format!("{}={}", encode(key), encode(value)))
                .collect();
            let path = format!("v1/metrics?{}", query.join("&"));
            Ok(Parsed {
                globals,
                command: Command::Admin(admin::Request::new(reqwest::Method::GET, path)),
            })
        }
        State::Fn
        | State::FnReplicas
        | State::FnResources
        | State::Exec
        | State::ControlPlane
        | State::RuntimeConfig => Err(CliError::Usage("Missing required subcommand".to_string())),
        State::FnApply | State::FnUpdate | State::Deploy => {
            let Some(file) = file else {
                return Err(CliError::Usage(
                    "Missing required option: '--file'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: match state {
                    State::FnApply => Command::FnApply { file, replace },
                    State::Deploy => Command::Deploy {
                        file,
                        runtime,
                        replace,
                        local_image,
                    },
                    _ => {
                        let name = name.ok_or_else(|| {
                            CliError::Usage("Missing required parameter: '<name>'".to_owned())
                        })?;
                        Command::FunctionManagement(function_management::Command::Update {
                            name,
                            file,
                        })
                    }
                },
            })
        }
        State::FnList => Ok(Parsed {
            globals,
            command: Command::FnList,
        }),
        State::FnGet => {
            let Some(name) = name else {
                return Err(CliError::Usage(
                    "Missing required parameter: '<name>'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: Command::FnGet { name },
            })
        }
        State::FnDelete => {
            let Some(name) = name else {
                return Err(CliError::Usage(
                    "Missing required parameter: '<name>'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: Command::FnDelete { name },
            })
        }
        State::FnReplicasGet | State::FnReplicasSet => {
            let name = name.ok_or_else(|| {
                CliError::Usage("Missing required parameter: '<name>'".to_owned())
            })?;
            if matches!(state, State::FnReplicasSet) && replicas.is_none() {
                return Err(CliError::Usage(
                    "Missing required parameter: '<replicas>'".to_owned(),
                ));
            }
            Ok(Parsed {
                globals,
                command: Command::FunctionManagement(function_management::Command::Replicas {
                    name,
                    desired: replicas,
                }),
            })
        }
        State::FnResourcesGet | State::FnResourcesSet => {
            let name = name.ok_or_else(|| {
                CliError::Usage("Missing required parameter: '<name>'".to_owned())
            })?;
            if matches!(state, State::FnResourcesSet) && limits.is_empty() {
                return Err(CliError::Usage(
                    "Missing required option: '--cpu' or '--memory'".to_owned(),
                ));
            }
            Ok(Parsed {
                globals,
                command: Command::FunctionManagement(function_management::Command::Resources {
                    name,
                    limits,
                }),
            })
        }
        State::FnTest => Ok(Parsed {
            globals,
            command: Command::FnTest {
                name: name.ok_or_else(|| {
                    CliError::Usage("Missing required parameter: '<name>'".to_owned())
                })?,
                payloads: payloads.ok_or_else(|| {
                    CliError::Usage("Missing required option: '--payloads'".to_owned())
                })?,
                timeout_ms,
            },
        }),
        State::Invoke | State::Enqueue => {
            let Some(name) = name else {
                return Err(CliError::Usage(
                    "Missing required parameter: '<name>'".to_string(),
                ));
            };
            let Some(data) = data else {
                return Err(CliError::Usage(
                    "Missing required option: '--data'".to_string(),
                ));
            };
            #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
            if matches!(state, State::Enqueue) {
                return Ok(Parsed {
                    globals,
                    command: Command::Enqueue {
                        name,
                        data,
                        trace_id,
                        idempotency_key,
                        options,
                    },
                });
            }
            Ok(Parsed {
                globals,
                command: Command::Invoke {
                    name,
                    data,
                    timeout_ms,
                    trace_id,
                    idempotency_key,
                    options,
                },
            })
        }
        State::ExecGet => {
            let Some(execution_id) = execution_id else {
                return Err(CliError::Usage(
                    "Missing required parameter: '<execution-id>'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: Command::ExecGet {
                    execution_id,
                    watch: watch
                        .then(|| execution::Watch::parse(&watch_interval, &watch_timeout))
                        .transpose()?,
                },
            })
        }
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        State::RuntimeConfigGet => Ok(Parsed {
            globals,
            command: Command::RuntimeConfig(runtime_config::Command::Get(name)),
        }),
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        State::RuntimeConfigValidate | State::RuntimeConfigPatch => {
            let namespace = name.ok_or_else(|| {
                CliError::Usage("Missing required parameter: '<namespace>'".to_string())
            })?;
            let file = file
                .ok_or_else(|| CliError::Usage("Missing required option: '--file'".to_string()))?;
            let command = if matches!(state, State::RuntimeConfigValidate) {
                runtime_config::Command::Validate { namespace, file }
            } else {
                runtime_config::Command::Patch { namespace, file }
            };
            Ok(Parsed {
                globals,
                command: Command::RuntimeConfig(command),
            })
        }
        #[cfg(all(feature = "recipe", not(feature = "runtime-config")))]
        State::RuntimeConfigGet | State::RuntimeConfigValidate | State::RuntimeConfigPatch => Err(
            CliError::Usage("Runtime configuration is unavailable".into()),
        ),
    }
}

fn consume_global(
    args: &[String],
    index: &mut usize,
    globals: &mut GlobalOptions,
) -> Result<bool, CliError> {
    let argument = &args[*index];
    if argument == "--config" {
        globals.config = Some(take_value(args, index, "--config")?);
        return Ok(true);
    }
    if let Some(value) = argument.strip_prefix("--config=") {
        globals.config = Some(value.to_string());
        *index += 1;
        return Ok(true);
    }
    if argument == "--endpoint" {
        globals.endpoint = Some(take_value(args, index, "--endpoint")?);
        return Ok(true);
    }
    if let Some(value) = argument.strip_prefix("--endpoint=") {
        globals.endpoint = Some(value.to_string());
        *index += 1;
        return Ok(true);
    }
    Ok(false)
}

fn take_value(args: &[String], index: &mut usize, option: &str) -> Result<String, CliError> {
    let value = args
        .get(*index + 1)
        .ok_or_else(|| CliError::Usage(format!("Missing value for option '{option}'")))?;
    *index += 2;
    Ok(value.clone())
}

fn parse_timeout(value: &str) -> Result<i64, CliError> {
    nanofaas_protocol::java_integer::parse_i32(value)
        .map(i64::from)
        .ok_or_else(|| {
            CliError::Usage(format!(
                "Invalid value for option '--timeout-ms': '{value}'"
            ))
        })
}

fn unknown_option(argument: &str) -> CliError {
    CliError::Usage(format!("Unknown option: '{argument}'"))
}

fn help_for(state: State) -> &'static str {
    match state {
        State::Root => HELP_ROOT,
        State::Fn => HELP_FN,
        State::FnApply => HELP_APPLY,
        State::Deploy => HELP_DEPLOY,
        State::FnList => HELP_LIST,
        State::FnGet => HELP_GET,
        State::FnDelete => HELP_DELETE,
        State::FnUpdate => HELP_UPDATE,
        State::FnReplicas => HELP_REPLICAS,
        State::FnReplicasGet => HELP_REPLICAS_GET,
        State::FnReplicasSet => HELP_REPLICAS_SET,
        State::FnResources => HELP_RESOURCES,
        State::FnResourcesGet => HELP_RESOURCES_GET,
        State::FnResourcesSet => HELP_RESOURCES_SET,
        State::FnTest => HELP_FN_TEST,
        State::Invoke => HELP_INVOKE,
        #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
        State::Enqueue => async_queue::HELP_ENQUEUE,
        #[cfg(all(feature = "recipe", not(feature = "async-queue")))]
        State::Enqueue => HELP_ROOT,
        State::Exec => HELP_EXEC,
        State::ExecGet => HELP_EXEC_GET,
        State::ControlPlane if !RUNTIME_CONFIG => {
            "Usage: nanofaas control-plane <info|contract|metrics>\n"
        }
        State::ControlPlane => HELP_CONTROL_PLANE,
        State::ControlPlaneInfo => HELP_CONTROL_PLANE_INFO,
        State::ControlPlaneContract => HELP_CONTROL_PLANE_CONTRACT,
        State::ControlPlaneMetrics => HELP_CONTROL_PLANE_METRICS,
        #[cfg(all(feature = "recipe", not(feature = "runtime-config")))]
        State::RuntimeConfig
        | State::RuntimeConfigGet
        | State::RuntimeConfigValidate
        | State::RuntimeConfigPatch => HELP_ROOT,
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        State::RuntimeConfig => runtime_config::HELP_CONFIG,
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        State::RuntimeConfigGet => runtime_config::HELP_CONFIG_GET,
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        State::RuntimeConfigValidate => runtime_config::HELP_CONFIG_VALIDATE,
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        State::RuntimeConfigPatch => runtime_config::HELP_CONFIG_PATCH,
    }
}
