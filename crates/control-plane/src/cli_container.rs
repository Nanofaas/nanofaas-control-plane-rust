//! Private Docker-compatible CLI container adapter foundation.
//!
//! This module is compiled for tests only and sits on the frozen bounded
//! subprocess runner. It covers the product operations exercised by the pinned
//! Java CLI fixture: version availability, pull or immutable inspect, run,
//! list, port and remove. argv is passed directly to the configured executable;
//! no shell is inserted and no argv, environment or output bytes are logged.
//!
//! Java's CLI properties forbid a named network; this adapter is host
//! addressing only. The caller supplies the complete container name, saved
//! prefix and ownership labels. Docker-compatible CLIs expect those labels as
//! ordinary `--label` flags and filter inventory with `--filter label=...`.
//! If a lifecycle needs stricter identity, it must pass the additional label
//! through this same caller-supplied map; the adapter adds no hidden identity
//! flag.
//!
//! Host publication uses the CLI's `-p hostPort:8080` form, which publishes on
//! all interfaces by default. The explicit bind-address decision remains open,
//! so no HostIp-equivalent flag is added and publication behavior is exercised
//! only by private fixtures.
//!
//! The pinned Java baseline lists names and states and removes by name. Rust
//! uses one authoritative corrected path: `ps --no-trunc` with
//! `{{.ID}}`, `{{.Names}}`, `{{.State}}`, and immutable-ID cleanup. This
//! matches the tested Engine cleanup contract and avoids Java issue #311,
//! where name-only teardown can affect a same-named current deployment. The
//! historical Java argv is preserved only as fixture evidence and is not a
//! live adapter mode. With `--no-trunc`, Docker/Podman may include legacy link
//! aliases as comma-separated names; the adapter selects the token that matches
//! the caller's saved prefix and canonical replica index, which cannot be
//! satisfied by an unrelated alias.
//!
//! Untrusted function-spec tokens used as CLI operands are rejected when they
//! start with `-`, so they cannot be interpreted as options.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::time::Duration;

use nanofaas_protocol::ResourceSpec;

use crate::cli_command::{CommandError, CommandSpec, run};
use crate::container_names::replica_index;
use crate::cpu_quantity::millicores as shared_millicores;

const FUNCTION_PORT: u16 = 8080;
const MANAGED_LABEL: &str = "io.nanofaas.managed";
const FUNCTION_LABEL: &str = "io.nanofaas.function";
const PORT_PROBE_ATTEMPTS: usize = 3;

pub(crate) struct CliContainerRuntime {
    executable: OsString,
    pub(crate) stream_limit: usize,
    pub(crate) timeout: Duration,
}

impl CliContainerRuntime {
    pub(crate) fn new(executable: impl Into<OsString>) -> Self {
        Self {
            executable: executable.into(),
            stream_limit: crate::cli_command::DEFAULT_STREAM_LIMIT,
            timeout: crate::cli_command::DEFAULT_TIMEOUT,
        }
    }

    fn command(&self, args: Vec<OsString>) -> CommandSpec {
        let mut spec = CommandSpec::new(self.executable.clone(), args);
        spec.stream_limit = self.stream_limit;
        spec.timeout = self.timeout;
        spec
    }

    /// Java `isAvailable` invokes bare `[executable, version]` and only checks
    /// the exit status. No Docker-only format template is used, so Podman and
    /// nerdctl-compatible executables remain usable.
    pub(crate) async fn version(&self) -> Result<(), CliError> {
        self.run_success("version", vec![OsString::from("version")])
            .await?;
        Ok(())
    }

    /// A bare lowercase `sha256:` digest is inspected exactly and never pulled.
    /// Every other reference, including `repository@sha256:...`, is pulled.
    pub(crate) async fn ensure_image(&self, image: &str) -> Result<(), CliError> {
        validate_operand("image", image)?;
        if is_immutable(image) {
            let args = vec![
                OsString::from("image"),
                OsString::from("inspect"),
                OsString::from("--format"),
                OsString::from("{{.Id}}"),
                OsString::from(image),
            ];
            let output = self.run_success("image inspect", args).await?;
            let id = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if id.is_empty() {
                return Err(CliError::MissingOutput("image inspect"));
            }
            if id != image {
                return Err(CliError::ImageMismatch {
                    requested: image.to_string(),
                    actual: id,
                });
            }
            Ok(())
        } else {
            self.run_success("pull", vec![OsString::from("pull"), OsString::from(image)])
                .await?;
            Ok(())
        }
    }

    /// Starts one detached container on a host port. A failed run (including a
    /// name conflict) returns the CLI error without issuing any remove command.
    pub(crate) async fn run_container(
        &self,
        spec: &CliRunSpec,
    ) -> Result<ContainerHandle, CliError> {
        validate_operand("name", &spec.name)?;
        validate_operand("image", &spec.image)?;
        let replica_index = replica_index(&spec.saved_prefix, &spec.name)
            .ok_or_else(|| CliError::InvalidContainerName(spec.name.clone()))?;
        let base_url = base_url(spec)?;
        let args = run_argv(spec)?;
        let output = run(&self.command(args)).await.map_err(CliError::Command)?;
        if !output.status.success() {
            // Java distinguishes a preexisting name from a failed start by the
            // bounded diagnostic phrase. The text is inspected only for this
            // classification and is never retained or exposed.
            if contains_ascii_case_insensitive(&output.stderr, b"already in use")
                || contains_ascii_case_insensitive(&output.stderr, b"already exists")
                || contains_ascii_case_insensitive(&output.stdout, b"already in use")
                || contains_ascii_case_insensitive(&output.stdout, b"already exists")
            {
                return Err(CliError::Conflict);
            }
            return Err(CliError::Status {
                operation: "run",
                status: output.status.code(),
            });
        }
        let id = std::str::from_utf8(&output.stdout)
            .map_err(|_| CliError::InvalidSpec("run output is not UTF-8".into()))?
            .trim();
        if id.is_empty() {
            return Err(CliError::MissingOutput("run"));
        }
        validate_container_id(id)?;
        Ok(ContainerHandle {
            id: id.to_owned(),
            name: spec.name.clone(),
            replica_index,
            base_url,
        })
    }

    /// Authoritative inventory: full Engine IDs plus names and states. The
    /// inventory must be complete and untruncated; a malformed labelled entry
    /// is an error rather than a silently dropped cleanup target. With
    /// `--no-trunc`, `.Names` may include comma-separated legacy aliases; the
    /// owned name is selected by saved prefix and canonical replica index.
    pub(crate) async fn list_owned(
        &self,
        function_label: &str,
        saved_prefix: &str,
        bind_host: Option<&str>,
    ) -> Result<Vec<OwnedReplica>, CliError> {
        let output = self
            .run_success(
                "ps",
                vec![
                    OsString::from("ps"),
                    OsString::from("-a"),
                    OsString::from("--no-trunc"),
                    OsString::from("--filter"),
                    OsString::from(format!("label={MANAGED_LABEL}=true")),
                    OsString::from("--filter"),
                    OsString::from(format!("label={FUNCTION_LABEL}={function_label}")),
                    OsString::from("--format"),
                    OsString::from("{{.ID}}\t{{.Names}}\t{{.State}}"),
                ],
            )
            .await?;
        let text = std::str::from_utf8(&output.stdout)
            .map_err(|_| CliError::InvalidSpec("ps output is not UTF-8".into()))?;
        let mut replicas = Vec::new();
        for line in text.lines() {
            if line.is_empty() {
                continue;
            }
            let mut fields = line.split('\t');
            let id = fields
                .next()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .ok_or_else(|| CliError::InvalidSpec("ps output has no Engine ID".into()))?;
            validate_container_id(id)?;
            let names = fields
                .next()
                .map(str::trim)
                .ok_or_else(|| CliError::InvalidSpec("ps output has no name".into()))?;
            let state = fields
                .next()
                .map(str::trim)
                .filter(|state| !state.is_empty())
                .ok_or_else(|| CliError::InvalidSpec("ps output has no state".into()))?;
            if fields.next().is_some() {
                return Err(CliError::InvalidSpec("ps output has extra fields".into()));
            }
            let name = names
                .split(',')
                .map(str::trim)
                .find(|name| replica_index(saved_prefix, name).is_some())
                .ok_or_else(|| CliError::InvalidContainerName(names.to_string()))?;
            validate_operand("name", name)?;
            let replica_index = replica_index(saved_prefix, name)
                .ok_or_else(|| CliError::InvalidContainerName(name.to_string()))?;
            let running = state == "running";
            let base_url = if running {
                // Correlate the immutable Engine ID before using the observed
                // address; the mutable name is not the port lookup identity.
                self.published_port(id).await?.map(|port| {
                    let host = bind_host
                        .filter(|host| !host.is_empty())
                        .unwrap_or("127.0.0.1");
                    format!("http://{host}:{port}")
                })
            } else {
                None
            };
            replicas.push(OwnedReplica {
                id: id.to_string(),
                name: name.to_string(),
                replica_index,
                base_url,
                running,
            });
        }
        Ok(replicas)
    }

    /// Returns the published host port for the immutable Engine ID. Java
    /// retries a non-success or empty probe up to three times. A final
    /// unsuccessful probe is a typed error, not `None`, so recovery cannot
    /// treat an unknown address as a reason to delete a live replica. Three
    /// successful empty results mean no binding. Malformed nonempty output and
    /// truncated inventory remain distinct errors.
    pub(crate) async fn published_port(&self, engine_id: &str) -> Result<Option<u16>, CliError> {
        validate_container_id(engine_id)?;
        for attempt in 0..PORT_PROBE_ATTEMPTS {
            let output = run(&self.command(vec![
                OsString::from("port"),
                OsString::from(engine_id),
                OsString::from(format!("{FUNCTION_PORT}/tcp")),
            ]))
            .await
            .map_err(CliError::Command)?;
            if !output.status.success() {
                if attempt + 1 < PORT_PROBE_ATTEMPTS {
                    continue;
                }
                return Err(CliError::Status {
                    operation: "port",
                    status: output.status.code(),
                });
            }
            let text = std::str::from_utf8(&output.stdout)
                .map_err(|_| CliError::InvalidSpec("port output is not UTF-8".into()))?;
            if text.trim().is_empty() {
                if attempt + 1 < PORT_PROBE_ATTEMPTS {
                    continue;
                }
                return Ok(None);
            }
            for line in text.lines().map(str::trim) {
                let port = line.rsplit_once(':').map_or(line, |(_, port)| port);
                if let Ok(port) = port.parse::<u16>()
                    && port != 0
                {
                    return Ok(Some(port));
                }
            }
            return Err(CliError::InvalidSpec("port output is malformed".into()));
        }
        Ok(None)
    }

    /// Immutable-ID cleanup matching the tested Engine contract and avoiding
    /// name-only teardown. Absence is proven only by a successful, untruncated
    /// ID inventory.
    pub(crate) async fn remove_container(&self, engine_id: &str) -> Result<(), CliError> {
        validate_container_id(engine_id)?;
        let output = run(&self.command(vec![
            OsString::from("rm"),
            OsString::from("-f"),
            OsString::from(engine_id),
        ]))
        .await
        .map_err(CliError::Command)?;
        if output.status.success() {
            return Ok(());
        }
        let inventory = run(&self.command(vec![
            OsString::from("ps"),
            OsString::from("-a"),
            OsString::from("--no-trunc"),
            OsString::from("--format"),
            OsString::from("{{.ID}}"),
        ]))
        .await
        .map_err(CliError::Command)?;
        if !inventory.status.success() {
            return Err(CliError::Status {
                operation: "ps",
                status: inventory.status.code(),
            });
        }
        if inventory_contains_id(&inventory.stdout, engine_id)? {
            return Err(CliError::RemovalIncomplete(engine_id.to_string()));
        }
        Ok(())
    }

    async fn run_success(
        &self,
        operation: &'static str,
        args: Vec<OsString>,
    ) -> Result<crate::cli_command::CommandOutput, CliError> {
        let output = run(&self.command(args)).await.map_err(CliError::Command)?;
        if !output.status.success() {
            return Err(CliError::Status {
                operation,
                status: output.status.code(),
            });
        }
        Ok(output)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CliRunSpec {
    pub(crate) saved_prefix: String,
    pub(crate) name: String,
    pub(crate) image: String,
    pub(crate) command: Vec<String>,
    pub(crate) env: BTreeMap<String, String>,
    pub(crate) labels: BTreeMap<String, String>,
    pub(crate) resources: Option<ResourceSpec>,
    pub(crate) bind_host: Option<String>,
    pub(crate) host_port: u16,
    /// Java CLI strict memory: requires a positive limit and pins swap to it.
    pub(crate) strict_memory: bool,
    pub(crate) cpuset: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContainerHandle {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) replica_index: i32,
    pub(crate) base_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnedReplica {
    /// Immutable Engine ID from the untruncated inventory.
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) replica_index: i32,
    pub(crate) base_url: Option<String>,
    pub(crate) running: bool,
}

#[derive(Debug)]
pub(crate) enum CliError {
    Command(CommandError),
    /// CLI diagnostics are intentionally not carried here: they can contain
    /// environment values. Only the operation and exit status are exposed.
    Status {
        operation: &'static str,
        status: Option<i32>,
    },
    /// A run failed with a diagnostic phrase identifying a preexisting name.
    /// This is a private checkpoint heuristic; localized or changed CLI text
    /// falls back to the conservative status error.
    Conflict,
    InvalidContainerName(String),
    InvalidSpec(String),
    MissingOutput(&'static str),
    ImageMismatch {
        requested: String,
        actual: String,
    },
    RemovalIncomplete(String),
}

impl fmt::Display for CliError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Command(error) => write!(formatter, "container CLI: {error}"),
            Self::Status { operation, status } => {
                write!(
                    formatter,
                    "container CLI {operation} failed with status {status:?}"
                )
            }
            Self::Conflict => formatter.write_str("container name conflict"),
            Self::InvalidContainerName(name) => {
                write!(formatter, "container name {name} has no replica index")
            }
            Self::InvalidSpec(reason) => {
                write!(formatter, "invalid container specification: {reason}")
            }
            Self::MissingOutput(operation) => {
                write!(formatter, "container CLI {operation} returned no result")
            }
            Self::ImageMismatch { requested, actual } => {
                write!(formatter, "image {requested} resolved to {actual}")
            }
            Self::RemovalIncomplete(target) => {
                write!(
                    formatter,
                    "container {target} is still present after failed remove"
                )
            }
        }
    }
}

impl std::error::Error for CliError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Command(error) => Some(error),
            _ => None,
        }
    }
}

/// A failed remove may conclude absence only from a well-formed UTF-8 ID
/// inventory. Non-UTF8 or malformed rows are errors, never an empty success.
fn inventory_contains_id(stdout: &[u8], target: &str) -> Result<bool, CliError> {
    let text = std::str::from_utf8(stdout)
        .map_err(|_| CliError::InvalidSpec("inventory is not UTF-8".into()))?;
    let mut present = false;
    for id in text.lines().map(str::trim).filter(|id| !id.is_empty()) {
        validate_container_id(id)?;
        present |= id == target;
    }
    Ok(present)
}

fn validate_container_id(id: &str) -> Result<(), CliError> {
    let valid = !id.is_empty()
        && !id.starts_with('-')
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'));
    if valid {
        Ok(())
    } else {
        Err(CliError::InvalidSpec("malformed Engine ID".into()))
    }
}

fn contains_ascii_case_insensitive(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

fn validate_operand(kind: &str, value: &str) -> Result<(), CliError> {
    if value.is_empty() || value.starts_with('-') {
        return Err(CliError::InvalidSpec(format!(
            "{kind} must not be empty or start with '-'"
        )));
    }
    Ok(())
}

fn run_argv(spec: &CliRunSpec) -> Result<Vec<OsString>, CliError> {
    let mut args = vec![
        OsString::from("run"),
        OsString::from("-d"),
        OsString::from("--name"),
        OsString::from(spec.name.as_str()),
    ];
    for (key, value) in &spec.labels {
        args.push(OsString::from("--label"));
        args.push(OsString::from(format!("{key}={value}")));
    }
    args.push(OsString::from("-p"));
    args.push(OsString::from(format!(
        "{}:{FUNCTION_PORT}",
        spec.host_port
    )));

    let requests = spec
        .resources
        .as_ref()
        .and_then(|spec| spec.requests.as_ref());
    let limits = spec
        .resources
        .as_ref()
        .and_then(|spec| spec.limits.as_ref());
    if let Some(cpu) = requests.and_then(|quantity| quantity.cpu.as_ref()) {
        let milli = cpu_millicores(cpu)?;
        args.push(OsString::from("--cpu-shares"));
        args.push(OsString::from(cpu_shares(milli)?.to_string()));
    }
    if let Some(cpu) = limits.and_then(|quantity| quantity.cpu.as_ref()) {
        let milli = cpu_millicores(cpu)?;
        args.push(OsString::from("--cpus"));
        args.push(OsString::from(format_cpus(milli)?));
    }
    let memory_limit = limits.and_then(|quantity| quantity.memory_mib);
    let memory_reservation = match (
        requests.and_then(|quantity| quantity.memory_mib),
        memory_limit,
    ) {
        (Some(request), Some(limit)) if request == limit => None,
        (Some(request), _) => Some(request),
        (None, _) => None,
    };
    if let Some(memory) = memory_reservation {
        args.push(OsString::from("--memory-reservation"));
        args.push(OsString::from(format!("{memory}m")));
    }
    if spec.strict_memory {
        let memory = memory_limit.filter(|memory| *memory > 0).ok_or_else(|| {
            CliError::InvalidSpec("strict memory requires a positive memory limit".into())
        })?;
        args.push(OsString::from("--memory"));
        args.push(OsString::from(format!("{memory}m")));
        args.push(OsString::from("--memory-swap"));
        args.push(OsString::from(format!("{memory}m")));
    } else if let Some(memory) = memory_limit {
        args.push(OsString::from("--memory"));
        args.push(OsString::from(format!("{memory}m")));
    }
    if let Some(cpuset) = spec.cpuset.as_deref().filter(|cpuset| !cpuset.is_empty()) {
        args.push(OsString::from("--cpuset-cpus"));
        args.push(OsString::from(cpuset));
    }

    for (key, value) in &spec.env {
        args.push(OsString::from("-e"));
        args.push(OsString::from(format!("{key}={value}")));
    }
    args.push(OsString::from(spec.image.as_str()));
    for argument in &spec.command {
        args.push(OsString::from(argument.as_str()));
    }
    Ok(args)
}

fn cpu_millicores(cpu: &serde_json::Number) -> Result<i64, CliError> {
    let milli = shared_millicores(cpu)
        .map_err(|error| CliError::InvalidSpec(format!("CPU {cpu} is invalid: {error:?}")))?;
    if milli < 0 {
        return Err(CliError::InvalidSpec(format!(
            "CPU {cpu} must be nonnegative"
        )));
    }
    Ok(milli)
}

fn cpu_shares(milli: i64) -> Result<i32, CliError> {
    let shares = milli
        .checked_mul(1024)
        .and_then(|value| value.checked_add(500))
        .ok_or_else(|| CliError::InvalidSpec("CPU shares overflow".into()))?
        / 1000;
    i32::try_from(shares.max(2))
        .map_err(|_| CliError::InvalidSpec("CPU shares exceed a Java int".into()))
}

/// Exact CPU cores for `--cpus`, trimming trailing decimal zeroes.
fn format_cpus(milli: i64) -> Result<String, CliError> {
    if milli < 0 {
        return Err(CliError::InvalidSpec("CPU must be nonnegative".into()));
    }
    if milli % 1000 == 0 {
        return Ok((milli / 1000).to_string());
    }
    let mut value = format!("{}.{:03}", milli / 1000, milli % 1000);
    while value.ends_with('0') {
        value.pop();
    }
    Ok(value)
}

fn base_url(spec: &CliRunSpec) -> Result<String, CliError> {
    let host = spec
        .bind_host
        .as_deref()
        .filter(|host| !host.is_empty())
        .unwrap_or("127.0.0.1");
    Ok(format!("http://{host}:{}", spec.host_port))
}

fn is_immutable(image: &str) -> bool {
    let Some(hex) = image.strip_prefix("sha256:") else {
        return false;
    };
    hex.len() == 64
        && hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
