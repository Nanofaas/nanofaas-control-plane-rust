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
#[path = "../../../platform/control-plane/core/http/cli/mod.rs"]
mod client;
mod config;
#[path = "../../../platform/control-plane/core/core-services/cli/deploy.rs"]
mod deploy;
#[path = "../../../platform/control-plane/core/execution-runtime/cli/mod.rs"]
mod execution;
#[path = "../../../platform/control-plane/core/core-services/cli/mod.rs"]
mod function_management;
#[path = "../../../platform/control-plane/core/core-services/cli/function_test.rs"]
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
#[path = "../../../platform/control-plane/core/core-services/cli/spec.rs"]
mod spec;

use client::{ClientError, ControlPlaneClient};
use config::GlobalOptions;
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

use client::{HELP_CONTROL_PLANE, HELP_CONTROL_PLANE_CONTRACT, HELP_CONTROL_PLANE_INFO};
use execution::{HELP_EXEC, HELP_EXEC_GET, HELP_INVOKE};
use function_management::{
    HELP_APPLY, HELP_DELETE, HELP_DEPLOY, HELP_FN, HELP_FN_TEST, HELP_GET, HELP_LIST,
    HELP_REPLICAS, HELP_REPLICAS_GET, HELP_REPLICAS_SET, HELP_RESOURCES, HELP_RESOURCES_GET,
    HELP_RESOURCES_SET, HELP_UPDATE,
};
#[path = "../../../platform/control-plane/core/metrics/cli/mod.rs"]
mod metrics;
use metrics::HELP_CONTROL_PLANE_METRICS;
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
        Command::FnList => run_http(&globals, function_management::list),
        Command::FnGet { name } => {
            run_http(&globals, |client| function_management::get(client, name))
        }
        Command::FnDelete { name } => {
            run_http(&globals, |client| function_management::delete(client, name))
        }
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
        } => execution::invoke(
            &globals,
            name,
            data,
            timeout_ms,
            trace_id,
            idempotency_key,
            options,
        ),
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
        Command::ControlPlaneInfo => run_http(&globals, client::info),
        Command::ControlPlaneContract => run_http(&globals, client::contract),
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
    let mut metrics = metrics::Query::default();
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
                let creates = matches!(state, State::FnApply | State::Deploy);
                if let Some(value) = option_value(args, &mut index, &["--file", "-f"])? {
                    file = Some(PathBuf::from(value));
                    continue;
                }
                if matches!(state, State::Deploy)
                    && let Some(value) = option_value(args, &mut index, &["--runtime"])?
                {
                    runtime = value;
                    continue;
                }
                if creates && let Some(value) = switch(argument, "--replace")? {
                    replace = value;
                } else if matches!(state, State::Deploy)
                    && let Some(value) = switch(argument, "--local-image")?
                {
                    local_image = value;
                } else if creates && !argument.starts_with('-') {
                    return Err(unmatched(argument));
                } else {
                    positional(&mut name, argument)?;
                }
            }
            State::FnGet
            | State::FnDelete
            | State::FnReplicasGet
            | State::FnResourcesGet
            | State::RuntimeConfigGet => positional(&mut name, argument)?,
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
                let (field, label, value) =
                    if let Some(value) = option_value(args, &mut index, &["--cpu"])? {
                        ("cpu", "CPU", value)
                    } else if let Some(value) = option_value(args, &mut index, &["--memory"])? {
                        ("memoryMiB", "memory", value)
                    } else {
                        positional(&mut name, argument)?;
                        index += 1;
                        continue;
                    };
                let limit = if field == "cpu" {
                    let cores = value.parse::<serde_json::Number>().ok();
                    cores.map(serde_json::Value::Number)
                } else {
                    nanofaas_protocol::java_integer::parse_i32(&value).map(Into::into)
                };
                let limit = limit
                    .ok_or_else(|| CliError::Usage(format!("Invalid {label} limit: '{value}'")))?;
                limits.insert(field.to_owned(), limit);
                continue;
            }
            State::FnReplicasSet => {
                if name.is_none() {
                    positional(&mut name, argument)?;
                } else if replicas.is_none() {
                    replicas = Some(argument.parse().map_err(|_| {
                        CliError::Usage(format!("Invalid replica count: '{argument}'"))
                    })?);
                } else {
                    return Err(unmatched(argument));
                }
            }
            State::FnTest => {
                if let Some(value) = option_value(args, &mut index, &["--payloads"])? {
                    payloads = Some(PathBuf::from(value));
                    continue;
                }
                if let Some(value) = option_value(args, &mut index, &["--timeout-ms"])? {
                    timeout_ms = Some(parse_timeout(&value)?);
                    continue;
                }
                positional(&mut name, argument)?;
            }
            State::Invoke | State::Enqueue => {
                if let Some(value) = option_value(args, &mut index, &["--data", "-d"])? {
                    data = Some(value);
                    continue;
                }
                if matches!(state, State::Invoke)
                    && let Some(value) = option_value(args, &mut index, &["--timeout-ms"])?
                {
                    timeout_ms = Some(parse_timeout(&value)?);
                    continue;
                }
                if let Some(entry) = option_value(args, &mut index, &["--metadata"])? {
                    insert_metadata(&mut options.metadata, &entry)?;
                    continue;
                }
                if let Some(value) = option_value(args, &mut index, &["--trace-id"])? {
                    trace_id = Some(value);
                    continue;
                }
                if let Some(value) = option_value(args, &mut index, &["--idempotency-key"])? {
                    idempotency_key = Some(value);
                    continue;
                }
                if argument == "--show-routing"
                    && cfg!(feature = "offload")
                    && matches!(state, State::Invoke)
                {
                    options.show_routing = true;
                } else {
                    positional(&mut name, argument)?;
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
                if let Some(value) = option_value(args, &mut index, &["--interval"])? {
                    watch_interval = value;
                    continue;
                }
                if let Some(value) = option_value(args, &mut index, &["--timeout"])? {
                    watch_timeout = value;
                    continue;
                }
                if argument == "--watch" {
                    watch = true;
                } else if let Some(value) = argument.strip_prefix("--watch=") {
                    watch = value.parse().map_err(|_| {
                        CliError::Usage(format!("Invalid value for '--watch': '{value}'"))
                    })?;
                } else {
                    positional(&mut execution_id, argument)?;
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
                metrics.consume(args, &mut index)?;
                continue;
            }
            State::FnList | State::ControlPlaneInfo | State::ControlPlaneContract => {
                return Err(if argument.starts_with('-') {
                    unknown_option(argument)
                } else {
                    unmatched(argument)
                });
            }
        }

        index += 1;
    }

    let command = match state {
        State::Root => return Err(missing("command")),
        State::Fn
        | State::FnReplicas
        | State::FnResources
        | State::Exec
        | State::ControlPlane
        | State::RuntimeConfig => return Err(missing("subcommand")),
        State::ControlPlaneInfo => Command::ControlPlaneInfo,
        State::ControlPlaneContract => Command::ControlPlaneContract,
        State::ControlPlaneMetrics => Command::Admin(metrics.request()?),
        State::FnApply => Command::FnApply {
            file: required(file, FILE)?,
            replace,
        },
        State::Deploy => Command::Deploy {
            file: required(file, FILE)?,
            runtime,
            replace,
            local_image,
        },
        State::FnUpdate => {
            let file = required(file, FILE)?;
            let name = required(name, NAME)?;
            Command::FunctionManagement(function_management::Command::Update { name, file })
        }
        State::FnList => Command::FnList,
        State::FnGet => Command::FnGet {
            name: required(name, NAME)?,
        },
        State::FnDelete => Command::FnDelete {
            name: required(name, NAME)?,
        },
        State::FnReplicasGet | State::FnReplicasSet => {
            let name = required(name, NAME)?;
            if matches!(state, State::FnReplicasSet) && replicas.is_none() {
                return Err(missing("parameter: '<replicas>'"));
            }
            Command::FunctionManagement(function_management::Command::Replicas {
                name,
                desired: replicas,
            })
        }
        State::FnResourcesGet | State::FnResourcesSet => {
            let name = required(name, NAME)?;
            if matches!(state, State::FnResourcesSet) && limits.is_empty() {
                return Err(missing("option: '--cpu' or '--memory'"));
            }
            Command::FunctionManagement(function_management::Command::Resources { name, limits })
        }
        State::FnTest => Command::FnTest {
            name: required(name, NAME)?,
            payloads: required(payloads, "option: '--payloads'")?,
            timeout_ms,
        },
        State::Invoke => Command::Invoke {
            name: required(name, NAME)?,
            data: required(data, DATA)?,
            timeout_ms,
            trace_id,
            idempotency_key,
            options,
        },
        #[cfg(any(not(feature = "recipe"), feature = "async-queue"))]
        State::Enqueue => Command::Enqueue {
            name: required(name, NAME)?,
            data: required(data, DATA)?,
            trace_id,
            idempotency_key,
            options,
        },
        #[cfg(all(feature = "recipe", not(feature = "async-queue")))]
        State::Enqueue => unreachable!("this build has no enqueue command"),
        State::ExecGet => Command::ExecGet {
            execution_id: required(execution_id, "parameter: '<execution-id>'")?,
            watch: watch
                .then(|| execution::Watch::parse(&watch_interval, &watch_timeout))
                .transpose()?,
        },
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        State::RuntimeConfigGet => Command::RuntimeConfig(runtime_config::Command::Get(name)),
        #[cfg(any(not(feature = "recipe"), feature = "runtime-config"))]
        State::RuntimeConfigValidate | State::RuntimeConfigPatch => {
            let namespace = required(name, "parameter: '<namespace>'")?;
            let file = required(file, FILE)?;
            Command::RuntimeConfig(if matches!(state, State::RuntimeConfigValidate) {
                runtime_config::Command::Validate { namespace, file }
            } else {
                runtime_config::Command::Patch { namespace, file }
            })
        }
        #[cfg(all(feature = "recipe", not(feature = "runtime-config")))]
        State::RuntimeConfigGet | State::RuntimeConfigValidate | State::RuntimeConfigPatch => {
            return Err(CliError::Usage(
                "Runtime configuration is unavailable".into(),
            ));
        }
    };
    Ok(Parsed { globals, command })
}

const NAME: &str = "parameter: '<name>'";
const FILE: &str = "option: '--file'";
const DATA: &str = "option: '--data'";

fn missing(what: &str) -> CliError {
    CliError::Usage(format!("Missing required {what}"))
}

fn required<T>(value: Option<T>, what: &str) -> Result<T, CliError> {
    value.ok_or_else(|| missing(what))
}

fn unmatched(argument: &str) -> CliError {
    CliError::Usage(format!("Unmatched argument: '{argument}'"))
}

/// Takes the argument as the only positional parameter of the command.
fn positional(parameter: &mut Option<String>, argument: &str) -> Result<(), CliError> {
    if argument.starts_with('-') {
        return Err(unknown_option(argument));
    }
    if parameter.is_some() {
        return Err(unmatched(argument));
    }
    *parameter = Some(argument.to_owned());
    Ok(())
}

/// The value of an option written `--name VALUE` or `--name=VALUE`, moving past
/// it. None, without moving, when the argument is another one.
fn option_value(
    args: &[String],
    index: &mut usize,
    names: &[&str],
) -> Result<Option<String>, CliError> {
    let argument = args[*index].as_str();
    for name in names {
        if argument == *name {
            return take_value(args, index, name).map(Some);
        }
        if let Some(value) = argument
            .strip_prefix(name)
            .and_then(|rest| rest.strip_prefix('='))
        {
            *index += 1;
            return Ok(Some(value.to_owned()));
        }
    }
    Ok(None)
}

/// The value of a `--name` or `--name=BOOL` switch, if the argument is that one.
fn switch(argument: &str, name: &str) -> Result<Option<bool>, CliError> {
    match argument.strip_prefix(name) {
        Some("") => Ok(Some(true)),
        Some(rest) if rest.starts_with('=') => rest[1..]
            .parse()
            .map(Some)
            .map_err(|_| CliError::Usage(format!("Invalid value for '{name}': '{argument}'"))),
        _ => Ok(None),
    }
}

fn insert_metadata(
    metadata: &mut std::collections::BTreeMap<String, String>,
    entry: &str,
) -> Result<(), CliError> {
    let (key, value) = entry
        .split_once('=')
        .filter(|(key, _)| !key.trim().is_empty())
        .ok_or_else(|| {
            CliError::Usage("Metadata must use KEY=VALUE with a non-empty key".into())
        })?;
    if metadata.insert(key.to_owned(), value.to_owned()).is_some() {
        return Err(CliError::Usage(format!("Metadata key is repeated: {key}")));
    }
    Ok(())
}

fn consume_global(
    args: &[String],
    index: &mut usize,
    globals: &mut GlobalOptions,
) -> Result<bool, CliError> {
    if let Some(value) = option_value(args, index, &["--config"])? {
        globals.config = Some(value);
    } else if let Some(value) = option_value(args, index, &["--endpoint"])? {
        globals.endpoint = Some(value);
    } else {
        return Ok(false);
    }
    Ok(true)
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
