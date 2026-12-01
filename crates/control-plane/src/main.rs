use nanofaas_control_plane::config::MetricsProfile;
use nanofaas_control_plane::{AppState, Config, bind_listeners, serve_with_shutdown};
use std::net::SocketAddr;
use std::path::PathBuf;

struct ParsedArgs {
    config: Config,
    dump_config: bool,
    explicit_catalog_path: bool,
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
    let mut parsed = parse_args(args)?;
    reject_unsupported_environment()?;
    apply_catalog_environment(&mut parsed)?;

    let config = parsed.config.normalized();
    config.validate().map_err(|error| error.to_string())?;
    if parsed.dump_config {
        println!(
            "{}",
            serde_json::to_string_pretty(&config).map_err(|error| error.to_string())?
        );
        return Ok(());
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("failed to create Tokio runtime: {error}"))?;
    runtime.block_on(async move {
        // Restore the catalog before binding either listener. A malformed,
        // unknown-schema or over-limit catalog fails startup here.
        let state = AppState::new(config.clone())
            .await
            .map_err(|error| error.to_string())?;
        if config.experimental_in_memory {
            eprintln!(
                "warning: experimental in-memory registry: functions are volatile and lost on restart"
            );
        } else {
            eprintln!(
                "persistent function catalog: {}",
                config.catalog_path.display()
            );
        }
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
    let mut explicit_catalog_path = false;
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
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--catalog-path requires a file path".to_string())?;
                config.catalog_path = PathBuf::from(value);
                explicit_catalog_path = true;
            }
            "--catalog-max-bytes" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--catalog-max-bytes requires a positive count".to_string())?;
                config.catalog_max_bytes = parse_positive_usize("--catalog-max-bytes", value)?;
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
                config.catalog_path = PathBuf::from(value.trim_start_matches("--catalog-path="));
                explicit_catalog_path = true;
            }
            value if value.starts_with("--catalog-max-bytes=") => {
                config.catalog_max_bytes = parse_positive_usize(
                    "--catalog-max-bytes",
                    value.trim_start_matches("--catalog-max-bytes="),
                )?;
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
    Ok(ParsedArgs {
        config,
        dump_config,
        explicit_catalog_path,
    })
}

/// Java `application.yml` maps `NANOFAAS_REGISTRY_PATH` to
/// `nanofaas.registry.path` with a `build/nanofaas/functions.json` default.
/// A command-line `--catalog-path` wins over the environment. Volatile mode
/// rejects either explicit source because it must never touch a catalog file.
fn apply_catalog_environment(parsed: &mut ParsedArgs) -> Result<(), String> {
    let environment_path = std::env::var_os("NANOFAAS_REGISTRY_PATH").map(PathBuf::from);
    let explicit = parsed.explicit_catalog_path || environment_path.is_some();
    if parsed.config.experimental_in_memory && explicit {
        return Err(
            "--experimental-in-memory is volatile and cannot be combined with an explicit catalog path (--catalog-path or NANOFAAS_REGISTRY_PATH)"
                .to_string(),
        );
    }
    if !parsed.explicit_catalog_path
        && let Some(path) = environment_path
    {
        parsed.config.catalog_path = path;
    }
    Ok(())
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
        // The catalog path is the one relevant Spring input implemented here.
        // `NANOFAAS_JAVA_ROOT` is a development-only reference path, never
        // runtime configuration.
        if key.starts_with("NANOFAAS_")
            && key != "NANOFAAS_JAVA_ROOT"
            && key != "NANOFAAS_REGISTRY_PATH"
        {
            return Err(format!(
                "unsupported environment input {key}: this build reads only NANOFAAS_REGISTRY_PATH"
            ));
        }
    }
    Ok(())
}

fn print_usage() {
    println!(
        "Usage: nanofaas-control-plane [--listen ADDR] [--management-listen ADDR] [--catalog-path PATH]"
    );
    println!();
    println!(
        "  --experimental-in-memory   Optional volatile test mode; never loads or writes a catalog."
    );
    println!(
        "  --catalog-path PATH        Catalog file (default build/nanofaas/functions.json, or NANOFAAS_REGISTRY_PATH)."
    );
    println!("  --catalog-max-bytes N      Serialized catalog document bound (default 8388608).");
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
        "  --dump-config              Print validated effective configuration without binding ports or reading the catalog."
    );
    println!("  --help                     Show this help.");
    println!();
    println!("Only NANOFAAS_REGISTRY_PATH is read; other NANOFAAS_* runtime inputs are rejected.");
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
