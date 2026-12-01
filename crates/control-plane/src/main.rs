use nanofaas_control_plane::{AppState, Config, bind_listeners, serve_with_shutdown};
use std::net::SocketAddr;

struct ParsedArgs {
    config: Config,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print_usage();
        return;
    }
    if let Err(message) = run(&args) {
        eprintln!("error: {message}");
        std::process::exit(1);
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let parsed = parse_args(args)?;
    reject_unsupported_environment()?;

    let config = parsed.config;
    let state = AppState::new(config.clone()).map_err(|error| error.to_string())?;
    eprintln!(
        "warning: experimental in-memory registry: functions are volatile and lost on restart"
    );

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("failed to create Tokio runtime: {error}"))?;
    runtime.block_on(async move {
        let (api_listener, management_listener) = bind_listeners(&config)
            .await
            .map_err(|error| format!("failed to bind listeners: {error}"))?;
        serve_with_shutdown(state, api_listener, management_listener, shutdown_signal())
            .await
            .map_err(|error| format!("server error: {error}"))
    })
}

fn parse_args(args: &[String]) -> Result<ParsedArgs, String> {
    let mut config = Config::default();
    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];
        match argument.as_str() {
            "--experimental-in-memory" => config.experimental_in_memory = true,
            "--listen" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--listen requires a socket address".to_string())?;
                config.api_listen = parse_socket_address("--listen", value)?;
            }
            "--management-listen" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--management-listen requires a socket address".to_string())?;
                config.management_listen = parse_socket_address("--management-listen", value)?;
            }
            "--catalog-path" => {
                return Err(
                    "unsupported option --catalog-path: persistent catalog is not available in experimental M1"
                        .to_string(),
                );
            }
            value if value.starts_with("--listen=") => {
                config.api_listen =
                    parse_socket_address("--listen", value.trim_start_matches("--listen="))?;
            }
            value if value.starts_with("--management-listen=") => {
                config.management_listen = parse_socket_address(
                    "--management-listen",
                    value.trim_start_matches("--management-listen="),
                )?;
            }
            value if value.starts_with("--catalog-path=") => {
                return Err(
                    "unsupported option --catalog-path: persistent catalog is not available in experimental M1"
                        .to_string(),
                );
            }
            value if value.starts_with('-') => {
                return Err(format!("unsupported option {value}"));
            }
            value => {
                return Err(format!("unexpected argument {value}"));
            }
        }
        index += 1;
    }
    if !config.experimental_in_memory {
        return Err("missing required flag --experimental-in-memory".to_string());
    }
    Ok(ParsedArgs { config })
}

fn parse_socket_address(option: &str, value: &str) -> Result<SocketAddr, String> {
    value
        .parse::<SocketAddr>()
        .map_err(|_| format!("{option} requires a socket address, got {value}"))
}

fn reject_unsupported_environment() -> Result<(), String> {
    for (key, _) in std::env::vars_os() {
        let key = key.to_string_lossy();
        // This is a development-only reference path, never runtime configuration.
        if key.starts_with("NANOFAAS_") && key != "NANOFAAS_JAVA_ROOT" {
            return Err(format!(
                "unsupported environment input {key}: experimental M1 does not read Spring configuration"
            ));
        }
    }
    Ok(())
}

fn print_usage() {
    println!(
        "Usage: nanofaas-control-plane --experimental-in-memory [--listen ADDR] [--management-listen ADDR]"
    );
    println!();
    println!("  --experimental-in-memory   Required. Uses a volatile in-memory function registry.");
    println!("  --listen ADDR              API listen address (default 127.0.0.1:8080).");
    println!("  --management-listen ADDR   Management listen address (default 127.0.0.1:8081).");
    println!("  --help                     Show this help.");
    println!();
    println!("--catalog-path and NANOFAAS_* runtime configuration inputs are rejected in M1.");
}

async fn shutdown_signal() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = interrupt => {}
        _ = terminate => {}
    }
}
