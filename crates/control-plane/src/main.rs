use nanofaas_control_plane::config::MetricsProfile;
use nanofaas_control_plane::{AppState, Config, bind_listeners, serve_with_shutdown};
use std::net::SocketAddr;

struct ParsedArgs {
    config: Config,
    dump_config: bool,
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

    let config = parsed.config.normalized();
    if parsed.dump_config {
        config.validate().map_err(|error| error.to_string())?;
        println!(
            "{}",
            serde_json::to_string_pretty(&config).map_err(|error| error.to_string())?
        );
        return Ok(());
    }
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
    let mut dump_config = false;
    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];
        match argument.as_str() {
            "--experimental-in-memory" => config.experimental_in_memory = true,
            "--dump-config" => dump_config = true,
            "--metrics-profile" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or("--metrics-profile requires basic or soak")?;
                config.metrics_profile = parse_metrics_profile(value)?;
            }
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
            "--retry-initial-backoff-ms" => {
                index += 1;
                let value = args.get(index).ok_or_else(|| {
                    "--retry-initial-backoff-ms requires milliseconds".to_string()
                })?;
                config.retry_initial_backoff_ms =
                    parse_positive_u64("--retry-initial-backoff-ms", value)?;
            }
            "--retry-max-backoff-ms" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--retry-max-backoff-ms requires milliseconds".to_string())?;
                config.retry_max_backoff_ms = parse_positive_u64("--retry-max-backoff-ms", value)?;
            }
            "--retry-max-outstanding" => {
                index += 1;
                let value = args.get(index).ok_or_else(|| {
                    "--retry-max-outstanding requires a positive count".to_string()
                })?;
                config.retry_max_outstanding =
                    parse_positive_usize("--retry-max-outstanding", value)?;
            }
            "--ttl-ms" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--ttl-ms requires milliseconds".to_string())?;
                config.ttl_ms = parse_positive_u64("--ttl-ms", value)?;
            }
            "--max-keys" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--max-keys requires a positive count".to_string())?;
                config.max_keys = parse_positive_usize("--max-keys", value)?;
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
            value if value.starts_with("--metrics-profile=") => {
                config.metrics_profile =
                    parse_metrics_profile(value.trim_start_matches("--metrics-profile="))?;
            }
            value if value.starts_with("--management-listen=") => {
                config.management_listen = parse_socket_address(
                    "--management-listen",
                    value.trim_start_matches("--management-listen="),
                )?;
            }
            value if value.starts_with("--retry-initial-backoff-ms=") => {
                config.retry_initial_backoff_ms = parse_positive_u64(
                    "--retry-initial-backoff-ms",
                    value.trim_start_matches("--retry-initial-backoff-ms="),
                )?;
            }
            value if value.starts_with("--retry-max-backoff-ms=") => {
                config.retry_max_backoff_ms = parse_positive_u64(
                    "--retry-max-backoff-ms",
                    value.trim_start_matches("--retry-max-backoff-ms="),
                )?;
            }
            value if value.starts_with("--retry-max-outstanding=") => {
                config.retry_max_outstanding = parse_positive_usize(
                    "--retry-max-outstanding",
                    value.trim_start_matches("--retry-max-outstanding="),
                )?;
            }
            value if value.starts_with("--ttl-ms=") => {
                config.ttl_ms =
                    parse_positive_u64("--ttl-ms", value.trim_start_matches("--ttl-ms="))?;
            }
            value if value.starts_with("--max-keys=") => {
                config.max_keys =
                    parse_positive_usize("--max-keys", value.trim_start_matches("--max-keys="))?;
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
    Ok(ParsedArgs {
        config,
        dump_config,
    })
}

fn parse_metrics_profile(value: &str) -> Result<MetricsProfile, String> {
    match value {
        "basic" => Ok(MetricsProfile::Basic),
        "soak" => Ok(MetricsProfile::Soak),
        _ => Err("--metrics-profile requires basic or soak".to_string()),
    }
}

fn parse_socket_address(option: &str, value: &str) -> Result<SocketAddr, String> {
    value
        .parse::<SocketAddr>()
        .map_err(|_| format!("{option} requires a socket address, got {value}"))
}

fn parse_positive_u64(option: &str, value: &str) -> Result<u64, String> {
    match value.parse::<u64>() {
        Ok(parsed) if parsed > 0 => Ok(parsed),
        _ => Err(format!("{option} requires a positive integer, got {value}")),
    }
}

fn parse_positive_usize(option: &str, value: &str) -> Result<usize, String> {
    match value.parse::<usize>() {
        Ok(parsed) if parsed > 0 => Ok(parsed),
        _ => Err(format!("{option} requires a positive integer, got {value}")),
    }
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
    println!("  --metrics-profile PROFILE basic (default) or soak; adds ownership gauges.");
    println!("  --retry-initial-backoff-ms MS  Initial retry delay (default 100).");
    println!("  --retry-max-backoff-ms MS      Maximum retry delay (default 2000).");
    println!(
        "  --retry-max-outstanding N      Bound on retries waiting/dispatching (default 264)."
    );
    println!(
        "  --ttl-ms MS                    Keyed outcome/key terminal retention (default 300000)."
    );
    println!(
        "  --max-keys N                   Bound on idempotency-key bindings (default 100000)."
    );
    println!(
        "  --dump-config              Print validated effective configuration without binding ports."
    );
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
