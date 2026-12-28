//! Docker-compatible CLI container adapter.
//!
//! The bounded subprocess runner calls the configured executable directly for
//! image, lifecycle and inventory operations. It keeps arguments and output
//! out of logs.
//!
//! Java's CLI properties forbid a named network; this adapter is host
//! addressing only. The caller supplies the complete container name, saved
//! prefix and ownership labels. Docker-compatible CLIs expect those labels as
//! ordinary `--label` flags and filter inventory with `--filter label=...`.
//! If a lifecycle needs stricter identity, it must pass the additional label
//! through this same caller-supplied map; the adapter adds no hidden identity
//! flag.
//!
//! Host publication uses the CLI's `-p host:hostPort:8080` form. The caller's
//! resolved bind address is written explicitly and defaults to IPv4 loopback;
//! IPv6 literals are bracketed. Java issue #309: wildcard binds stay wildcard
//! in publication and become the matching loopback only in the dispatch URL.
//! Rediscovery authorizes a URL only when every reported 8080/tcp binding uses
//! that configured address and one distinct nonzero host port. A conflicting
//! or unreported host retains the owned Engine ID without a dispatch URL.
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

use std::collections::{BTreeMap, HashMap};
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{MutexGuard, PoisonError};
use std::time::Duration;

use nanofaas_protocol::ResourceSpec;

use super::cgroup_usage;
use super::container_names::InspectedConfig;
use super::container_names::{
    ContainerHandle, FUNCTION_LABEL, MANAGED_LABEL, OwnedReplica, replica_index,
};
use super::docker_engine::DockerEngineClient;
use nanofaas_execution_runtime::cli_command::{CommandError, CommandSpec, run};
use nanofaas_execution_runtime::container_ports::{FUNCTION_PORT, host_url, parse_bind_ip};
use nanofaas_execution_runtime::cpu_quantity::{cpu_limit, millicores as shared_millicores};
use nanofaas_execution_runtime::usage::ReplicaUsage;
use tokio::sync::Mutex;
use tokio::time::Instant;

const PORT_PROBE_ATTEMPTS: usize = 3;
/// Shorter than a whole reading, which would end without noticing that Docker hangs.
const USAGE_TIMEOUT: Duration = Duration::from_secs(3);

pub struct CliContainerRuntime {
    executable: OsString,
    engine: Mutex<Option<Engine>>,
    /// The cgroup of each container of Podman, by its ID.
    podman_cgroups: std::sync::Mutex<HashMap<String, PathBuf>>,
    pub cgroups: PathBuf,
    pub stream_limit: usize,
    pub timeout: Duration,
    /// Shorter than the time between two readings of the usage: the containers of one
    /// reading share the question.
    pub ask_again_after: Duration,
}

/// The API of the Docker the command acts on, or why there is none.
struct Engine {
    found: Result<DockerEngineClient, NoDocker>,
    asked: Instant,
    failed: bool,
}

#[derive(Clone)]
enum NoDocker {
    /// The command acts on one that cannot be asked from here.
    Elsewhere(String),
    /// The command names none, as Podman.
    Unnamed(String),
}

fn lock<T>(mutex: &std::sync::Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl CliContainerRuntime {
    pub fn new(executable: impl Into<OsString>) -> Self {
        Self {
            executable: executable.into(),
            engine: Mutex::default(),
            podman_cgroups: Default::default(),
            cgroups: PathBuf::from("/sys/fs/cgroup"),
            stream_limit: nanofaas_execution_runtime::cli_command::DEFAULT_STREAM_LIMIT,
            timeout: nanofaas_execution_runtime::cli_command::DEFAULT_TIMEOUT,
            ask_again_after: Duration::from_secs(10),
        }
    }

    pub fn executable(&self) -> &OsStr {
        &self.executable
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
    pub async fn version(&self) -> Result<(), CliError> {
        self.run_success("version", vec![OsString::from("version")])
            .await?;
        Ok(())
    }

    pub async fn image_inventory(
        &self,
        timeout: Duration,
        max_entries: usize,
    ) -> Result<
        Vec<nanofaas_execution_runtime::deployment::NodeImage>,
        nanofaas_execution_runtime::deployment::ImageInventoryError,
    > {
        use nanofaas_execution_runtime::deployment::{ImageInventoryError, NodeImage};

        #[derive(serde::Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct ImageRow {
            repository: Option<String>,
            tag: Option<String>,
            digest: Option<String>,
            #[serde(rename = "ID")]
            id: Option<String>,
        }

        fn available(value: Option<String>) -> Option<String> {
            value.filter(|value| {
                value != "<none>" && !nanofaas_core_api::java_text::java_is_blank(value)
            })
        }

        if timeout.is_zero() {
            return Err(ImageInventoryError::Timeout);
        }
        let mut command = self.command(
            [
                "image",
                "ls",
                "--all",
                "--no-trunc",
                "--digests",
                "--format",
                "{{json .}}",
            ]
            .into_iter()
            .map(OsString::from)
            .collect(),
        );
        command.timeout = command.timeout.min(timeout);
        command.stream_limit = command
            .stream_limit
            .min(super::docker_runtime::DOCKER_IMAGE_INVENTORY_BYTES);
        let output = run(&command).await.map_err(|error| match error {
            CommandError::Timeout => ImageInventoryError::Timeout,
            CommandError::StreamLimit => ImageInventoryError::LimitExceeded,
            _ => ImageInventoryError::Backend,
        })?;
        if !output.status.success() {
            return Err(ImageInventoryError::Backend);
        }
        let stdout =
            std::str::from_utf8(&output.stdout).map_err(|_| ImageInventoryError::Backend)?;
        let mut entries = Vec::new();
        for line in stdout
            .lines()
            .filter(|line| !nanofaas_core_api::java_text::java_is_blank(line))
        {
            if entries.len() == max_entries {
                return Err(ImageInventoryError::LimitExceeded);
            }
            let row: ImageRow =
                serde_json::from_str(line).map_err(|_| ImageInventoryError::Backend)?;
            let references = available(row.repository)
                .map(|repository| match available(row.tag) {
                    Some(tag) => format!("{repository}:{tag}"),
                    None => repository,
                })
                .into_iter()
                .collect();
            entries.push(NodeImage::local(
                references,
                available(row.digest),
                available(row.id),
            )?);
        }
        Ok(entries)
    }

    /// A bare lowercase `sha256:` digest is inspected exactly and never pulled.
    /// Every other reference, including `repository@sha256:...`, is pulled.
    pub async fn ensure_image(&self, image: &str) -> Result<(), CliError> {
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
            // Podman prints the complete image ID without Docker's sha256 prefix.
            if id != image && image.strip_prefix("sha256:") != Some(id.as_str()) {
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

    /// Return the immutable ID before starting the container so a later start
    /// failure can be reconciled or rolled back by that ID.
    pub async fn create_container(&self, spec: &CliRunSpec) -> Result<ContainerHandle, CliError> {
        validate_operand("name", &spec.name)?;
        validate_operand("image", &spec.image)?;
        let replica_index = replica_index(&spec.saved_prefix, &spec.name)
            .ok_or_else(|| CliError::InvalidContainerName(spec.name.clone()))?;
        let ip = bind_ip(spec.bind_host.as_deref())?;
        let port = spec.host_port;
        if port == 0 {
            return Err(CliError::InvalidSpec(
                "host binding requires a nonzero host port".into(),
            ));
        }
        let base_url = host_url(ip, port);
        let args = create_argv(spec, SocketAddr::new(ip, port))?;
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
                operation: "create",
                status: output.status.code(),
            });
        }
        let id = std::str::from_utf8(&output.stdout)
            .map_err(|_| CliError::InvalidSpec("create output is not UTF-8".into()))?
            .trim();
        if id.is_empty() {
            return Err(CliError::MissingOutput("create"));
        }
        validate_container_id(id)?;
        Ok(ContainerHandle {
            id: id.to_owned(),
            name: spec.name.clone(),
            replica_index,
            base_url,
        })
    }

    pub async fn start_container(&self, id: &str) -> Result<(), CliError> {
        validate_container_id(id)?;
        self.run_success("start", vec![OsString::from("start"), OsString::from(id)])
            .await?;
        Ok(())
    }

    pub async fn container_timeout_ms(&self, id: &str) -> Result<Option<i32>, CliError> {
        Ok(self.inspect_config(id).await?.timeout_ms)
    }

    pub(crate) async fn inspect_config(&self, id: &str) -> Result<InspectedConfig, CliError> {
        validate_container_id(id)?;
        let output = self
            .run_success(
                "container inspect",
                ["container", "inspect", "--format", "{{json .Config}}", id]
                    .into_iter()
                    .map(OsString::from)
                    .collect(),
            )
            .await?;
        let invalid = || CliError::InvalidSpec("invalid inspected container timeout".into());
        serde_json::from_slice(&output.stdout).map_err(|_| invalid())
    }

    /// Authoritative inventory: full Engine IDs plus names and states. The
    /// inventory must be complete and untruncated; a malformed labelled entry
    /// is an error rather than a silently dropped cleanup target. With
    /// `--no-trunc`, `.Names` may include comma-separated legacy aliases; the
    /// owned name is selected by saved prefix and canonical replica index.
    pub async fn list_owned(
        &self,
        function_label: &str,
        saved_prefix: &str,
        bind_host: Option<&str>,
    ) -> Result<Vec<OwnedReplica>, CliError> {
        // Resolve once for the whole inventory. A malformed caller address is
        // rejected before any replica is reported, never silently widened.
        let bind_ip = bind_ip(bind_host)?;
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
            let (name, replica_index) = names
                .split(',')
                .map(str::trim)
                .find_map(|name| replica_index(saved_prefix, name).map(|index| (name, index)))
                .ok_or_else(|| CliError::InvalidContainerName(names.to_string()))?;
            validate_operand("name", name)?;
            // Podman 4.3's ps State formatter uses an uptime only for running containers.
            let running =
                state == "running" || (state.starts_with("Up ") && state.ends_with(" ago"));
            let base_url = if running {
                // Correlate the immutable Engine ID before using the observed
                // address; the mutable name is not the port lookup identity.
                self.published_port(id, bind_ip)
                    .await?
                    .map(|port| host_url(bind_ip, port))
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

    /// Returns the published host port authorized for the immutable Engine ID.
    /// Java retries a non-success or empty probe up to three times. A final
    /// unsuccessful probe is a typed error, not `None`, so recovery cannot
    /// treat an unknown address as a reason to delete a live replica. Three
    /// successful empty results mean no binding. A successful nonempty probe
    /// is authorized only when every reported 8080/tcp binding uses `bind_ip`
    /// and one distinct nonzero host port; duplicates of that binding are
    /// allowed. A wrong, broad or missing host yields `None`, retaining the
    /// replica by its Engine ID. Malformed nonempty output is an error, never a
    /// successful discovery.
    pub async fn published_port(
        &self,
        engine_id: &str,
        bind_ip: IpAddr,
    ) -> Result<Option<u16>, CliError> {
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
            if !text.trim().is_empty() {
                return parse_published_port(text, bind_ip);
            }
        }
        Ok(None)
    }

    /// The memory limit a running container has now, in bytes.
    pub async fn memory_limit(&self, id: &str) -> Result<i64, CliError> {
        validate_container_id(id)?;
        let format = "{{.HostConfig.Memory}} {{.HostConfig.Runtime}}";
        let args = ["container", "inspect", "--format", format, id].map(OsString::from);
        let mut output = self.run_success("inspect", args.into()).await?;
        // "oci" is Podman: up to version 4 it goes on showing the limit the
        // container was created with. Docker has no such field in its
        // statistics, which take it a second.
        if output.stdout.trim_ascii_end().ends_with(b" oci") {
            let args =
                ["stats", "--no-stream", "--format", "{{.MemLimit}}", id].map(OsString::from);
            output = self.run_success("stats", args.into()).await?;
        }
        let text = String::from_utf8_lossy(&output.stdout);
        text.split_whitespace()
            .next()
            .and_then(|limit| limit.parse().ok())
            .filter(|limit| *limit > 0)
            .ok_or_else(|| {
                CliError::InvalidSpec(format!(
                    "cannot read the memory limit of the container: {}",
                    text.trim()
                ))
            })
    }

    /// The bytes a running container holds, as `stats` prints them.
    pub async fn memory_usage(&self, id: &str) -> Result<i64, CliError> {
        validate_container_id(id)?;
        let args = ["stats", "--no-stream", "--format", "{{.MemUsage}}", id].map(OsString::from);
        let output = self.run_success("stats", args.into()).await?;
        let text = String::from_utf8_lossy(&output.stdout);
        // A container that runs holds some memory: zero is what a stopped one prints.
        printed_bytes(&text)
            .filter(|bytes| *bytes > 0)
            .ok_or_else(|| {
                CliError::InvalidSpec(format!(
                    "cannot read the memory of the container: {}",
                    text.trim()
                ))
            })
    }

    /// What a running container has used so far. `docker stats` rounds and has
    /// no total of the CPU time: the API of the same Docker does.
    pub async fn usage(&self, id: &str) -> Result<ReplicaUsage, String> {
        if let Some(usage) = self.known_podman_usage(id) {
            return Ok(usage);
        }
        let engine = match self.engine().await {
            Ok(engine) => engine,
            Err(NoDocker::Elsewhere(reason)) => return Err(reason),
            Err(NoDocker::Unnamed(reason)) => return self.podman_usage(id, &reason).await,
        };
        let limit = self.timeout.min(USAGE_TIMEOUT);
        let usage = tokio::time::timeout(limit, engine.usage(id)).await;
        let usage = usage.unwrap_or_else(|_| Err(format!("no answer in {} ms", limit.as_millis())));
        if usage.is_err()
            && let Some(engine) = &mut *self.engine.lock().await
        {
            engine.failed = true;
        }
        usage
    }

    fn known_podman_usage(&self, id: &str) -> Option<ReplicaUsage> {
        let mut known = lock(&self.podman_cgroups);
        let usage = cgroup_usage::read(known.get(id)?, id);
        if usage.is_err() {
            known.remove(id);
        }
        usage.ok()
    }

    /// The memory `podman stats` prints is only a part of what other runtimes count: the
    /// kernel has it all.
    async fn podman_usage(&self, id: &str, no_docker: &str) -> Result<ReplicaUsage, String> {
        validate_container_id(id).map_err(|error| error.to_string())?;
        let format = "{{.State.CgroupPath}}";
        let args = ["container", "inspect", "--format", format, id].map(OsString::from);
        let answer = self.run_success("container inspect", args.into()).await;
        let answer = answer
            .map_err(|error| format!("{no_docker}; 'container inspect' answered: {error}"))?;
        let path = String::from_utf8_lossy(&answer.stdout);
        let own = path.trim().strip_prefix('/').filter(|it| it.contains(id));
        let Some(path) = own else {
            return Err(format!(
                "it has no cgroup of its own, but '{}': it is not running, or Podman runs \
                 without root and without systemd",
                path.trim()
            ));
        };
        let cgroup = self.cgroups.join(path);
        let usage = cgroup_usage::read(&cgroup, id).map_err(|error| {
            format!("Podman runs on another machine or uses version 1 of cgroups ({error})")
        })?;
        lock(&self.podman_cgroups).insert(id.to_owned(), cgroup);
        Ok(usage)
    }

    /// Asks again after a failure: the context of the command may have changed.
    async fn engine(&self) -> Result<DockerEngineClient, NoDocker> {
        let mut known = self.engine.lock().await;
        if let Some(engine) = &*known
            && !(engine.failed && engine.asked.elapsed() >= self.ask_again_after)
        {
            return engine.found.clone();
        }
        let asked = Instant::now();
        let found = self.find_engine().await;
        let failed = found.is_err();
        let engine = known.insert(Engine {
            found,
            asked,
            failed,
        });
        engine.found.clone()
    }

    async fn find_engine(&self) -> Result<DockerEngineClient, NoDocker> {
        let format = "{{.Endpoints.docker.Host}}";
        let args = ["context", "inspect", "--format", format].map(OsString::from);
        let answer = match self.run_success("context inspect", args.into()).await {
            Ok(output) => String::from_utf8_lossy(&output.stdout).trim().to_owned(),
            Err(error) => error.to_string(),
        };
        // Warnings come before the address.
        let address = answer.lines().last().unwrap_or_default().trim();
        let socket = address.strip_prefix("unix://");
        let socket = socket.filter(|path| !path.is_empty()).ok_or_else(|| {
            let reason = format!(
                "the usage of containers needs a Unix socket of Docker, and '{} context inspect' answered: {answer}",
                self.executable.to_string_lossy()
            );
            match address.contains("://") {
                true => NoDocker::Elsewhere(reason),
                false => NoDocker::Unnamed(reason),
            }
        })?;
        DockerEngineClient::connect(socket)
            .await
            .map_err(|error| NoDocker::Elsewhere(error.to_string()))
    }

    /// Moves a running container to the limits of `resources` without restarting it.
    pub async fn update_resources(
        &self,
        id: &str,
        resources: &ResourceSpec,
        strict_memory: bool,
    ) -> Result<(), CliError> {
        validate_container_id(id)?;
        let mut args = vec![OsString::from("update")];
        args.extend(cpu_args(Some(resources))?);
        args.extend(memory_args(Some(resources)));
        if let Some(memory) = memory_limit(Some(resources)) {
            // Docker refuses a memory limit above the swap limit, so both move.
            // Twice the memory is what the runtime gives a container created
            // without one.
            let swap = i64::from(memory) * if strict_memory { 1 } else { 2 };
            args.push(OsString::from("--memory-swap"));
            args.push(OsString::from(format!("{swap}m")));
        }
        args.push(OsString::from(id));
        self.run_success("update", args).await?;
        Ok(())
    }

    /// The CPUs of the engine's host, or `None` when it does not say, as Podman.
    pub async fn host_cpus(&self) -> Option<u32> {
        let args = ["info", "--format", "{{.NCPU}}"].map(OsString::from);
        let output = self.run_success("info", args.into()).await.ok()?;
        let cpus = std::str::from_utf8(&output.stdout).ok()?.trim();
        cpus.parse().ok().filter(|cpus| *cpus > 0)
    }

    /// Immutable-ID cleanup matching the tested Engine contract and avoiding
    /// name-only teardown. Absence is proven only by a successful, untruncated
    /// ID inventory.
    pub async fn remove_container(&self, engine_id: &str) -> Result<(), CliError> {
        validate_container_id(engine_id)?;
        lock(&self.podman_cgroups).remove(engine_id);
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
    ) -> Result<nanofaas_execution_runtime::cli_command::CommandOutput, CliError> {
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
pub struct CliRunSpec {
    pub saved_prefix: String,
    pub name: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub labels: BTreeMap<String, String>,
    pub resources: Option<ResourceSpec>,
    pub bind_host: Option<String>,
    pub host_port: u16,
    /// Java CLI strict memory: requires a positive limit and pins swap to it.
    pub strict_memory: bool,
    pub cpuset: Option<String>,
}

#[derive(Debug)]
pub enum CliError {
    Command(CommandError),
    /// CLI diagnostics are intentionally not carried here: they can contain
    /// environment values. Only the operation and exit status are exposed.
    Status {
        operation: &'static str,
        status: Option<i32>,
    },
    /// A create failed with a diagnostic phrase identifying a preexisting name.
    /// Localized or changed CLI text falls back to the status error.
    Conflict,
    StartFailed {
        id: String,
        source: Box<CliError>,
    },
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
            Self::StartFailed { id, source } => {
                write!(
                    formatter,
                    "container CLI could not start container {id}: {source}"
                )
            }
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
            Self::StartFailed { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// Parses successful `port` output. Every binding must name the configured
/// address and the same nonzero host port; duplicates are accepted. A binding
/// with no host cannot authorize dispatch, but retains the owned Engine ID. A
/// structurally invalid line is an error, never a successful discovery.
fn parse_published_port(text: &str, expected: IpAddr) -> Result<Option<u16>, CliError> {
    let malformed = || CliError::InvalidSpec("port output is malformed".into());
    let mut port_found = None;
    let mut matches = true;
    for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
        let (host, port) = line.rsplit_once(':').unwrap_or(("", line));
        let port: u16 = port.parse().map_err(|_| malformed())?;
        let host = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host);
        let host = (!host.is_empty())
            .then(|| host.parse::<IpAddr>())
            .transpose()
            .map_err(|_| malformed())?;
        if port == 0 {
            continue;
        }
        matches &= host == Some(expected) && port_found.is_none_or(|first| first == port);
        port_found = Some(port);
    }
    if matches { Ok(port_found) } else { Ok(None) }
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

fn create_argv(spec: &CliRunSpec, binding: SocketAddr) -> Result<Vec<OsString>, CliError> {
    let mut args = vec![
        OsString::from("create"),
        OsString::from("--name"),
        OsString::from(spec.name.as_str()),
    ];
    for (key, value) in &spec.labels {
        args.push(OsString::from("--label"));
        args.push(OsString::from(format!("{key}={value}")));
    }
    args.push(OsString::from("-p"));
    args.push(OsString::from(format!("{binding}:{FUNCTION_PORT}")));

    let resources = spec.resources.as_ref();
    args.extend(cpu_args(resources)?);
    args.extend(memory_args(resources));
    if spec.strict_memory {
        let memory = memory_limit(resources)
            .filter(|memory| *memory > 0)
            .ok_or_else(|| {
                CliError::InvalidSpec("strict memory requires a positive memory limit".into())
            })?;
        args.push(OsString::from("--memory-swap"));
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

/// The CPU flags `create` and `update` share.
fn cpu_args(resources: Option<&ResourceSpec>) -> Result<Vec<OsString>, CliError> {
    let mut args = Vec::new();
    let request = resources
        .and_then(|resources| resources.requests.as_ref())
        .and_then(|quantity| quantity.cpu.as_ref());
    if let Some(cpu) = request {
        args.push(OsString::from("--cpu-shares"));
        args.push(OsString::from(
            cpu_shares(cpu_millicores(cpu)?)?.to_string(),
        ));
    }
    if let Some(cpu) = cpu_limit(resources) {
        args.push(OsString::from("--cpus"));
        args.push(OsString::from(format_cpus(cpu_millicores(cpu)?)?));
    }
    Ok(args)
}

fn memory_limit(resources: Option<&ResourceSpec>) -> Option<i32> {
    resources?.limits.as_ref()?.memory_mib
}

/// The memory flags `create` and `update` share. A request equal to the limit
/// needs no reservation.
fn memory_args(resources: Option<&ResourceSpec>) -> Vec<OsString> {
    let limit = memory_limit(resources);
    let request = resources
        .and_then(|resources| resources.requests.as_ref())
        .and_then(|quantity| quantity.memory_mib)
        .filter(|request| Some(*request) != limit);
    [("--memory-reservation", request), ("--memory", limit)]
        .into_iter()
        .filter_map(|(flag, memory)| Some([flag.into(), format!("{}m", memory?).into()]))
        .flatten()
        .collect()
}

/// The leading quantity of a line such as `1.5MiB / 64MiB`, rounded up: Docker
/// prints binary units, Podman decimal ones.
fn printed_bytes(text: &str) -> Option<i64> {
    let text = text.trim_start();
    let number = text.find(|c: char| !c.is_ascii_digit() && c != '.')?;
    let (value, unit) = text.split_at(number);
    let unit = unit
        .trim_start()
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()?;
    let power = "BKMGT".find(unit.chars().next()?.to_ascii_uppercase())?;
    let base = if unit.contains('i') {
        1024_f64
    } else {
        1000_f64
    };
    let bytes = value.parse::<f64>().ok()? * base.powi(i32::try_from(power).ok()?);
    // Exact far beyond the memory of a container.
    Some(bytes.ceil() as i64)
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

/// Resolves the lifecycle-supplied bind address. `None` and the empty string
/// mean IPv4 loopback; any other nonempty value must already be an IP literal.
fn bind_ip(bind_host: Option<&str>) -> Result<IpAddr, CliError> {
    parse_bind_ip(bind_host)
        .map_err(|_| CliError::InvalidSpec("configured bind host is not an IP address".into()))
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
