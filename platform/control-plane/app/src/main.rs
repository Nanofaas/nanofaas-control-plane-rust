use nanofaas_control_plane::log_events::{self, Level};
use nanofaas_control_plane::{AppState, bind_listeners, serve_with_shutdown, startup_input};
use std::path::Path;

const IMAGE_ARGS_MARKER: &str = "@/app/launch-args.json";

#[cfg(composed_modules)]
include!(concat!(env!("CARGO_MANIFEST_DIR"), "/.startup.rs"));
fn main() {
    nanofaas_control_plane::mark_process_start();
    if let Err(message) = run() {
        eprintln!("error: {message}");
        std::process::exit(1);
    }
}

fn image_args(args: Vec<String>, path: &Path) -> Result<Vec<String>, String> {
    if args != [IMAGE_ARGS_MARKER] {
        return Ok(args);
    }
    let file = std::fs::File::open(path)
        .map_err(|error| format!("failed to open {}: {error}", path.display()))?;
    let args: Vec<String> = serde_json::from_reader(std::io::BufReader::new(file))
        .map_err(|error| format!("invalid {}: {error}", path.display()))?;
    if args.iter().any(|arg| arg.contains(['\0', '\r', '\n'])) {
        return Err(format!(
            "{} contains NUL, CR or LF in an argument",
            path.display()
        ));
    }
    Ok(args)
}

fn run() -> Result<(), String> {
    let args = image_args(
        std::env::args().skip(1).collect(),
        Path::new(&IMAGE_ARGS_MARKER[1..]),
    )?;
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print_usage();
        return Ok(());
    }
    let environment = startup_input::Environment::current();
    let parsed = startup_input::parse(&args, &environment)?;

    for property in parsed.removed_callback_properties {
        log_events::stderr(
            Level::Warn,
            format_args!(
                "warning: {property} is set but no longer has an effect. Warm functions answer over HTTP. Remove this setting."
            ),
        );
    }
    let config = parsed.config.normalized();
    config.validate().map_err(|error| error.to_string())?;
    if parsed.dump_config {
        println!(
            "{}",
            serde_json::to_string_pretty(&config).map_err(|error| error.to_string())?
        );
        return Ok(());
    }

    #[cfg(composed_modules)]
    register_extensions()?;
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
            log_events::stderr(Level::Warn, format_args!(
                "warning: experimental in-memory registry: functions are volatile and lost on restart"
            ));
        } else {
            log_events::stderr(Level::Info, format_args!(
                "persistent function catalog: {}",
                config.catalog_path.display()
            ));
        }
        let (api_listener, management_listener) = bind_listeners(&config)
            .await
            .map_err(|error| format!("failed to bind listeners: {error}"))?;
        serve_with_shutdown(state, api_listener, management_listener, shutdown_signal())
            .await
            .map_err(|error| format!("server error: {error}"))
    })
}

fn print_usage() {
    println!("Usage: nanofaas-control-plane [OPTIONS]");
    println!();
    println!("Rust flags:");
    println!(
        "  --experimental-in-memory   Optional volatile test mode; never loads or writes a catalog."
    );
    println!(
        "  --catalog-path PATH        Catalog file (default build/nanofaas/functions.json, or NANOFAAS_REGISTRY_PATH)."
    );
    println!("  --catalog-max-bytes N      Serialized catalog document bound (default 8388608).");
    println!("  --listen ADDR              API listen address (default 127.0.0.1:8080).");
    println!("  --management-listen ADDR   Management listen address (default 127.0.0.1:8081).");
    println!(
        "  --max-api-connections N    Inbound API sockets (default 1024); management has 8 separate slots."
    );
    println!("  --metrics-profile PROFILE  basic (default), advanced or soak.");
    println!(
        "  --nanofaas.queue-observation BOOL    Emit queue events at INFO (NANOFAAS_QUEUE_OBSERVATION, default false)."
    );
    println!("  --nanofaas.log.format FORMAT  text (default) or json (NANOFAAS_LOG_FORMAT).");
    println!(
        "  --nanofaas.log.level LEVEL    minimum dispatch log level (NANOFAAS_LOG_LEVEL, default INFO)."
    );
    println!(
        "  --nanofaas.log.service NAME   log service name (NANOFAAS_LOG_SERVICE, default control-plane)."
    );
    println!(
        "  --retry-max-outstanding N      Bound on retries waiting/dispatching (default 264)."
    );
    println!();
    println!("Canonical Java property flags (the environment spelling is shown):");
    #[cfg(feature = "p2p-membership-preview")]
    {
        println!(
            "  --nanofaas.p2p.enabled BOOL          Enable P2P discovery (NANOFAAS_P2P_ENABLED)."
        );
        println!(
            "  --nanofaas.p2p.port PORT            P2P port, 0 for ephemeral (NANOFAAS_P2P_PORT)."
        );
        println!(
            "  --nanofaas.p2p.external-host HOST   Required advertised host when enabled (NANOFAAS_P2P_EXTERNALHOST)."
        );
        println!(
            "  --nanofaas.p2p.node-id ID           Optional member identifier (NANOFAAS_P2P_NODEID)."
        );
        println!(
            "  --nanofaas.p2p.seeds ADDRESSES      Comma-separated host:port seed list (NANOFAAS_P2P_SEEDS)."
        );
        println!(
            "  --nanofaas.p2p.ping-interval DURATION  Interval between latency probes (NANOFAAS_P2P_PINGINTERVAL, default 1s)."
        );
        println!(
            "  --nanofaas.p2p.ping-timeout DURATION   Deadline for a latency probe (NANOFAAS_P2P_PINGTIMEOUT, default 2s)."
        );
        println!(
            "  --nanofaas.p2p.state-file PATH      Persist membership identity and peer hints (NANOFAAS_P2P_STATEFILE)."
        );
        println!(
            "  --nanofaas.p2p.state-record KEY     Store node state in the catalog's record store instead of state-file (NANOFAAS_P2P_STATERECORD)."
        );
    }
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    {
        println!(
            "  --nanofaas.deployment.default-backend containerd   Select the private containerd provider (NANOFAAS_DEPLOYMENT_DEFAULTBACKEND)."
        );
        println!(
            "  --nanofaas.containerd.socket-path PATH             Unix socket (NANOFAAS_CONTAINERD_SOCKETPATH; default $XDG_RUNTIME_DIR/containerd/containerd.sock)."
        );
    }
    println!(
        "  --server.port PORT                 API port on the loopback default address (SERVER_PORT; 0 = ephemeral)."
    );
    println!(
        "  --management.server.port PORT      Management port on the loopback default address (MANAGEMENT_SERVER_PORT; 0 = ephemeral)."
    );
    println!("  --nanofaas.registry.path PATH      Catalog file (NANOFAAS_REGISTRY_PATH).");
    println!(
        "  --nanofaas.metrics.profile P       basic, advanced or soak (NANOFAAS_METRICS_PROFILE)."
    );
    println!(
        "  --nanofaas.metrics.keep NAMES      Metrics whose last ten minutes GET /v1/metrics gives, separated by commas (NANOFAAS_METRICS_KEEP; default none)."
    );
    println!(
        "  --management.endpoint.prometheus.enabled BOOL   Serve /actuator/prometheus (MANAGEMENT_ENDPOINT_PROMETHEUS_ENABLED; default true)."
    );
    println!(
        "  --management.prometheus.metrics.export.enabled BOOL   Same effect (MANAGEMENT_PROMETHEUS_METRICS_EXPORT_ENABLED)."
    );
    println!(
        "  --management.endpoints.web.exposure.include IDS   Endpoints to serve: health, prometheus or * (MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE)."
    );
    println!(
        "  --management.endpoints.web.exposure.exclude IDS   Endpoints to hide (MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_EXCLUDE)."
    );
    println!(
        "  --management.metrics.enable.METER BOOL   Show or hide a meter or dotted group such as http or process.cpu whatever the profile; all=false hides the rest (MANAGEMENT_METRICS_ENABLE_*)."
    );
    println!(
        "  --nanofaas.rate.max-per-second N   GLOBAL per-epoch-second invocation limit (NANOFAAS_RATE_MAXPERSECOND; signed int; zero/negative refuses invocations)."
    );
    #[cfg(feature = "runtime-config")]
    println!(
        "  --nanofaas.admin.runtime-config.enabled BOOL   Enable the runtime configuration API (NANOFAAS_ADMIN_RUNTIMECONFIG_ENABLED; default false)."
    );
    println!(
        "  --nanofaas.defaults.timeout-ms N       Default function timeout (NANOFAAS_DEFAULTS_TIMEOUTMS; Java int; must be >= 1)."
    );
    println!(
        "  --nanofaas.defaults.concurrency N      Default function concurrency (NANOFAAS_DEFAULTS_CONCURRENCY; Java int; must be >= 1)."
    );
    println!(
        "  --nanofaas.defaults.queue-size N       Default function queue size (NANOFAAS_DEFAULTS_QUEUESIZE; Java int; must be >= 1)."
    );
    println!(
        "  --nanofaas.defaults.max-retries N      Default additional retries (NANOFAAS_DEFAULTS_MAXRETRIES; Java int; must be >= 0)."
    );
    println!(
        "  --nanofaas.execution-store.max-keys N             Keyed binding slots (NANOFAAS_EXECUTIONSTORE_MAXKEYS; nonpositive = 100000)."
    );
    println!(
        "  --nanofaas.execution-store.max-outcomes N         Derives the outcome byte budget when max-outcome-bytes is nonpositive (NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES; nonpositive = 100000; no count cap)."
    );
    println!(
        "  --nanofaas.execution-store.max-outcome-bytes N    Outcome byte budget (NANOFAAS_EXECUTIONSTORE_MAXOUTCOMEBYTES; nonpositive = max-outcomes x 116)."
    );
    println!(
        "  --nanofaas.invocation-capacity.ingress-body-bytes N            Largest accepted invocation body (NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES; must fit the 16 MiB drain ceiling)."
    );
    println!(
        "  --nanofaas.invocation-capacity.executions-global N             Global live execution ceiling (NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSGLOBAL)."
    );
    println!(
        "  --nanofaas.invocation-capacity.executions-per-function N       Per-function live execution ceiling (NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSPERFUNCTION)."
    );
    println!(
        "  --nanofaas.invocation-capacity.canonical-input-bytes-global N          Global retained-input byte budget (NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESGLOBAL)."
    );
    println!(
        "  --nanofaas.invocation-capacity.canonical-input-bytes-per-function N    Per-function retained-input byte budget (NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESPERFUNCTION)."
    );
    println!(
        "  --nanofaas.invocation-capacity.waiters-global N                Global waiter ceiling (NANOFAAS_INVOCATIONCAPACITY_WAITERSGLOBAL)."
    );
    println!(
        "  --nanofaas.invocation-capacity.waiters-per-function N          Per-function waiter ceiling (NANOFAAS_INVOCATIONCAPACITY_WAITERSPERFUNCTION)."
    );
    println!(
        "  --nanofaas.invocation-capacity.max-input-references N          Physical readers per execution, including the canonical base owner (NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES; positive Java int; default 64)."
    );
    println!(
        "  --nanofaas.invocation-capacity.retained-input-max-depth N              Input JSON depth limit (NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXDEPTH)."
    );
    println!(
        "  --nanofaas.invocation-capacity.retained-input-max-container-entries N  Widest container token count (NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXCONTAINERENTRIES)."
    );
    println!(
        "  --nanofaas.invocation-capacity.retained-input-max-visited-nodes N      Visited token limit (NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXVISITEDNODES)."
    );
    println!(
        "  --nanofaas.invocation-capacity.retained-input-max-bytes-per-execution N Retained input bytes per execution (NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXBYTESPEREXECUTION; must fit the per-function input budget)."
    );
    println!(
        "  --nanofaas.http-client.max-in-memory-size-mb N  Upstream response body cap in MiB (NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB; nonpositive = 16)."
    );
    println!(
        "  --nanofaas.http-client.max-idle-time-ms MS      Upstream idle-pool timeout (NANOFAAS_HTTPCLIENT_MAXIDLETIMEMS; nonpositive = 30000)."
    );
    println!(
        "  --nanofaas.http-client.connect-timeout-ms MS    Per-address TCP connect timeout, DNS excluded (NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS; nonpositive = 5000)."
    );
    println!(
        "  --nanofaas.http-client.max-connections N        Outbound physical cap per destination (NANOFAAS_HTTPCLIENT_MAXCONNECTIONS; nonpositive = 500)."
    );
    println!(
        "  --nanofaas.http-client.pending-acquire-max-count N  Pending queue bound (NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT; nonpositive derives 2 x normalized max-connections; signed overflow fails startup)."
    );
    println!(
        "  --nanofaas.http-client.pending-acquire-timeout-ms MS  Pending acquisition timeout (NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS; nonpositive = 45000)."
    );
    println!(
        "  --nanofaas.http-client.max-life-time-ms MS      Maximum connection lifetime (NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS; negative/zero = disabled)."
    );
    println!(
        "  --nanofaas.http-client.eviction-interval-ms MS  Background idle-eviction cadence (NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS; nonpositive = 5000)."
    );
    println!(
        "  --nanofaas.http-client.inactive-pool-dispose-interval-ms MS  Empty-destination scan cadence (NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS; nonpositive = 5000)."
    );
    println!(
        "  --nanofaas.http-client.pool-inactivity-ms MS    Empty-destination inactivity before disposal (NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS; nonpositive = 30000)."
    );
    println!(
        "  --nanofaas.execution-store.ttl DURATION              Readable outcome retention (NANOFAAS_EXECUTIONSTORE_TTL; absent/nonpositive = 5m)."
    );
    println!(
        "  --nanofaas.execution-store.sync-ttl DURATION         Keyless synchronous retention, clamped to ttl (NANOFAAS_EXECUTIONSTORE_SYNCTTL; absent/nonpositive = 30s)."
    );
    println!(
        "  --nanofaas.execution-store.max-lifetime DURATION     Administrative execution lifetime (NANOFAAS_EXECUTIONSTORE_MAXLIFETIME; absent/nonpositive = 30m)."
    );
    println!(
        "  --nanofaas.retry.initial-backoff DURATION            Initial retry delay (NANOFAAS_RETRY_INITIALBACKOFF; absent = 100ms; nonpositive rejected)."
    );
    println!(
        "  --nanofaas.retry.max-backoff DURATION                Maximum retry delay (NANOFAAS_RETRY_MAXBACKOFF; absent = 2s; nonpositive or below initial rejected)."
    );
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    println!(
        "  --nanofaas.registry.restore-retry-interval DURATION  Failed startup-reconcile retry cadence (NANOFAAS_REGISTRY_RESTORERETRYINTERVAL; absent = 30s; nonpositive rejected)."
    );
    #[cfg(feature = "k8s-deployment-provider")]
    {
        println!(
            "  --nanofaas.k8s.namespace NAME                        Provider resource namespace (NANOFAAS_K8S_NAMESPACE; blank falls through to POD_NAMESPACE then default)."
        );
        println!(
            "  --nanofaas.k8s.image-pull-policy POLICY              Image pull policy (NANOFAAS_K8S_IMAGEPULLPOLICY; default Always)."
        );
        println!(
            "  --nanofaas.k8s.app-armor BOOL                       Require RuntimeDefault AppArmor (NANOFAAS_K8S_APPARMOR; default false)."
        );
        println!(
            "  Provider source inputs: KUBECONFIG path list (else $HOME/.kube/config) or the in-cluster ServiceAccount token/CA/namespace; KUBERNETES_SERVICE_HOST/PORT override the in-cluster endpoint."
        );
    }
    #[cfg(feature = "container-deployment-provider")]
    {
        println!(
            "  --nanofaas.container-local.runtime-adapter NAME    Docker CLI executable or docker-java for the Engine API (NANOFAAS_CONTAINERLOCAL_RUNTIMEADAPTER)."
        );
        println!(
            "  --nanofaas.container-local.network-name NAME       Docker network (NANOFAAS_CONTAINERLOCAL_NETWORKNAME)."
        );
        println!(
            "  --nanofaas.container-local.bind-host HOST          Host port binding without a named network (NANOFAAS_CONTAINERLOCAL_BINDHOST; default 127.0.0.1)."
        );
        println!(
            "  --nanofaas.container-local.namespace NAME          Ownership namespace (NANOFAAS_CONTAINERLOCAL_NAMESPACE)."
        );
        println!(
            "  --nanofaas.container-local.cpuset CPUS             CPU affinity (NANOFAAS_CONTAINERLOCAL_CPUSET)."
        );
        println!(
            "  --nanofaas.container-local.strict-memory BOOL      Disable swap for function containers (NANOFAAS_CONTAINERLOCAL_STRICTMEMORY)."
        );
        println!(
            "  --nanofaas.container-local.readiness-timeout DURATION        Readiness budget (NANOFAAS_CONTAINERLOCAL_READINESSTIMEOUT; default 20s)."
        );
        println!(
            "  --nanofaas.container-local.readiness-poll-interval DURATION  Readiness polling (NANOFAAS_CONTAINERLOCAL_READINESSPOLLINTERVAL; default 250ms)."
        );
        println!(
            "  DOCKER_HOST                                         Unix socket URL (default unix:///var/run/docker.sock)."
        );
    }
    println!();
    println!(
        "Precedence: command line (last occurrence wins, including the Rust aliases above) > environment > defaults."
    );
    println!(
        "  --dump-config              Print validated effective configuration without binding ports or reading the catalog."
    );
    println!("  --help                     Show this help.");
    println!();
    #[cfg(not(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    )))]
    println!("Unsupported in this build and diagnosed explicitly: provider/queue/module settings,");
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    println!(
        "Unsupported in this build and diagnosed explicitly: queue/module settings and provider inputs outside the documented sources,"
    );
    println!("  Spring/JVM inputs.");
    println!(
        "Unknown NANOFAAS_* environment inputs are rejected; NANOFAAS_JAVA_ROOT is a development-only reference path."
    );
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

#[cfg(test)]
mod tests {
    use super::image_args;
    use std::{fs, io::Write};

    const MARKER: &str = "@/app/launch-args.json";

    fn with_file(args: Vec<String>, json: &str) -> Result<Vec<String>, String> {
        let path =
            std::env::temp_dir().join(format!("nanofaas-args-{}.json", rand::random::<u64>()));
        fs::File::create_new(&path)
            .unwrap()
            .write_all(json.as_bytes())
            .unwrap();
        let result = image_args(args, &path);
        fs::remove_file(path).unwrap();
        result
    }

    #[test]
    fn image_args_preserve_argv() {
        let marker = vec![MARKER.to_owned()];
        assert_eq!(
            with_file(marker.clone(), r#"["a b","à","","a\"b"]"#).unwrap(),
            ["a b", "à", "", "a\"b"]
        );
        assert!(with_file(marker.clone(), "[]").unwrap().is_empty());
        assert_eq!(
            with_file(marker, r#"["@/app/launch-args.json"]"#).unwrap(),
            [MARKER]
        );
    }

    #[test]
    fn image_args_only_on_marker() {
        assert!(with_file(vec![], r#"["--help"]"#).unwrap().is_empty());
        let missing = std::env::temp_dir().join(format!("missing-{}", rand::random::<u64>()));
        for args in [
            vec!["--help"],
            vec!["@/altro"],
            vec![MARKER, "--help"],
            vec![""],
        ] {
            let argv = args.iter().map(|arg| arg.to_string()).collect();
            assert_eq!(image_args(argv, &missing).unwrap(), args);
        }
    }

    #[test]
    fn image_args_reject_invalid_file() {
        let marker = vec![MARKER.to_owned()];
        let missing = std::env::temp_dir().join(format!("missing-{}", rand::random::<u64>()));
        assert!(image_args(marker.clone(), &missing).is_err());
        for json in [
            "[",
            "{}",
            "[1]",
            r#"["a\u0000b"]"#,
            r#"["a\rb"]"#,
            r#"["a\nb"]"#,
        ] {
            assert!(with_file(marker.clone(), json).is_err(), "{json}");
        }
    }
}
