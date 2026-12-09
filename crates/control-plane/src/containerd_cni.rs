//! Private CNI chain runner for the NanoFaaS containerd provider.
//!
//! A `CniNetwork` is parsed from the caller-supplied, size-checked conflist.
//! `add` invokes the plugin executables in list order and feeds each successful
//! result to the next plugin as `prevResult`; `del` invokes them in reverse
//! order with the caller's saved result and attempts every plugin even when one
//! fails.
//!
//! The runner owns no identity, cache or retry state. The serialized caller
//! persists the returned result, schedules retries and issues a compensating
//! `DEL` after an ambiguous error. Diagnostics are never part of `Display`, and
//! no shell is involved: argv, environment and bounded stdin go directly to
//! `crate::cli_command`.

use std::ffi::OsString;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Map, Value};

use crate::cli_command::{CommandError, CommandSpec, run};

/// A parsed CNI network list. Plugin-specific configuration is retained
/// verbatim apart from the list-level `name`, `cniVersion` and `prevResult`.
pub(crate) struct CniNetwork {
    name: String,
    cni_version: String,
    plugins: Vec<Plugin>,
}

struct Plugin {
    kind: String,
    config: Map<String, Value>,
}

/// Caller-owned inputs for one attachment or release.
pub(crate) struct CniTarget {
    plugin_dir: PathBuf,
    netns: Option<PathBuf>,
    container_id: String,
    ifname: String,
    timeout: Duration,
}

#[derive(Debug)]
pub(crate) enum CniError {
    InvalidNetwork(&'static str),
    ReadConfiguration(io::Error),
    NamespaceIo(io::Error),
    NamespaceBind(PluginFailure),
    NamespaceUnmount(PluginFailure),
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    NamespaceMountCheck(PluginFailure),
    InvalidTarget(&'static str),
    MissingNamespace,
    AddFailed {
        failure: PluginFailure,
        last_result: Option<Value>,
    },
    AddInvalidOutput {
        plugin: String,
        last_result: Option<Value>,
    },
    DelFailed {
        failures: Vec<PluginFailure>,
    },
}

#[derive(Debug)]
pub(crate) struct PluginFailure {
    pub(crate) plugin: String,
    pub(crate) command: Option<CommandError>,
    pub(crate) exit_code: Option<i32>,
}

impl CniNetwork {
    /// Parses a conflist. The caller bounds the input size and plugin count.
    pub(crate) fn from_json(input: &[u8]) -> Result<Self, CniError> {
        Self::from_document(&parse_config(input)?, false)
    }

    /// Selects the configured network by its declared name. Sorted conflists
    /// take precedence over sorted single-plugin configurations.
    pub(crate) fn from_directory(
        directory: &Path,
        name: &str,
        max_file_bytes: usize,
    ) -> Result<Self, CniError> {
        let mut files = Vec::new();
        for entry in fs::read_dir(directory).map_err(CniError::ReadConfiguration)? {
            let path = entry.map_err(CniError::ReadConfiguration)?.path();
            let single = match path.extension().and_then(|suffix| suffix.to_str()) {
                Some("conflist") => false,
                Some("conf" | "json") => true,
                _ => continue,
            };
            if fs::metadata(&path)
                .map_err(CniError::ReadConfiguration)?
                .is_file()
            {
                files.push((single, path));
            }
        }
        files.sort_unstable();
        for (single, path) in files {
            let file = File::open(path).map_err(CniError::ReadConfiguration)?;
            let mut input = Vec::new();
            file.take(max_file_bytes.saturating_add(1) as u64)
                .read_to_end(&mut input)
                .map_err(CniError::ReadConfiguration)?;
            if input.len() > max_file_bytes {
                return Err(CniError::InvalidNetwork(
                    "configuration exceeded the byte limit",
                ));
            }
            let network = Self::from_document(&parse_config(&input)?, single)?;
            if network.name == name {
                return Ok(network);
            }
        }
        Err(CniError::InvalidNetwork("configured network was not found"))
    }

    fn from_document(document: &Value, single: bool) -> Result<Self, CniError> {
        let object = document
            .as_object()
            .ok_or(CniError::InvalidNetwork("network must be an object"))?;
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or(CniError::InvalidNetwork("network name is required"))?
            .to_owned();
        let cni_version = object
            .get("cniVersion")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or(CniError::InvalidNetwork("network version is required"))?
            .to_owned();
        let plugins = if single {
            std::slice::from_ref(document)
        } else {
            object
                .get("plugins")
                .and_then(Value::as_array)
                .ok_or(CniError::InvalidNetwork("plugins must be an array"))?
                .as_slice()
        };
        if plugins.is_empty() {
            return Err(CniError::InvalidNetwork("at least one plugin is required"));
        }

        let mut parsed = Vec::with_capacity(plugins.len());
        for plugin in plugins {
            let config = plugin
                .as_object()
                .ok_or(CniError::InvalidNetwork("plugin must be an object"))?;
            let kind = config
                .get("type")
                .and_then(Value::as_str)
                .ok_or(CniError::InvalidNetwork("plugin type is required"))?;
            if !is_safe_executable_name(kind) {
                return Err(CniError::InvalidNetwork(
                    "plugin type must be a safe executable name",
                ));
            }
            parsed.push(Plugin {
                kind: kind.to_owned(),
                config: config.clone(),
            });
        }

        Ok(Self {
            name,
            cni_version,
            plugins: parsed,
        })
    }

    /// Captures the plugin configuration required by a later DEL, independent
    /// of the operator's configuration directory.
    pub(crate) fn effective_conflist(&self) -> Value {
        let plugins: Vec<_> = self
            .plugins
            .iter()
            .map(|plugin| {
                let mut config = plugin.config.clone();
                config.remove("name");
                config.remove("cniVersion");
                config.remove("prevResult");
                Value::Object(config)
            })
            .collect();
        serde_json::json!({
            "name": self.name,
            "cniVersion": self.cni_version,
            "plugins": plugins,
        })
    }

    /// Runs the chain in list order and returns the final plugin result.
    ///
    /// On failure the error retains the last successful result when one exists,
    /// so the caller can persist it before issuing a compensating `DEL`. No
    /// rollback happens here.
    pub(crate) async fn add(&self, target: &CniTarget) -> Result<Value, CniError> {
        if target.netns.is_none() {
            return Err(CniError::MissingNamespace);
        }

        let mut previous: Option<Value> = None;
        for plugin in &self.plugins {
            let input = self.plugin_input(plugin, previous.as_ref());
            let output = match run_plugin(target, plugin, "ADD", input).await {
                Ok(stdout) => stdout,
                Err(failure) => {
                    return Err(CniError::AddFailed {
                        failure,
                        last_result: previous,
                    });
                }
            };
            let result = match serde_json::from_slice::<Value>(&output) {
                Ok(result) if result.is_object() => result,
                _ => {
                    return Err(CniError::AddInvalidOutput {
                        plugin: plugin.kind.clone(),
                        last_result: previous,
                    });
                }
            };
            previous = Some(result);
        }

        Ok(previous.expect("the conflist has at least one plugin"))
    }

    /// Runs the chain in reverse order with the caller's saved result.
    ///
    /// Every plugin is attempted. The call fails if any plugin fails, so the
    /// caller never infers a global release from a partial chain.
    pub(crate) async fn del(
        &self,
        target: &CniTarget,
        previous: Option<&Value>,
    ) -> Result<(), CniError> {
        let mut failures = Vec::new();
        for plugin in self.plugins.iter().rev() {
            let input = self.plugin_input(plugin, previous);
            if let Err(failure) = run_plugin(target, plugin, "DEL", input).await {
                failures.push(failure);
            }
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(CniError::DelFailed { failures })
        }
    }

    fn plugin_input(&self, plugin: &Plugin, previous: Option<&Value>) -> Vec<u8> {
        let mut config = plugin.config.clone();
        config.insert("name".to_owned(), Value::String(self.name.clone()));
        config.insert(
            "cniVersion".to_owned(),
            Value::String(self.cni_version.clone()),
        );
        config.remove("prevResult");
        if let Some(previous) = previous {
            config.insert("prevResult".to_owned(), previous.clone());
        }
        serde_json::to_vec(&Value::Object(config)).expect("JSON configuration serializes")
    }
}

impl CniTarget {
    pub(crate) fn new(
        plugin_dir: PathBuf,
        netns: Option<PathBuf>,
        container_id: String,
        ifname: String,
        timeout: Duration,
    ) -> Result<Self, CniError> {
        if !plugin_dir.is_absolute() {
            return Err(CniError::InvalidTarget(
                "plugin directory must be an absolute path",
            ));
        }
        if netns.as_ref().is_some_and(|path| !path.is_absolute()) {
            return Err(CniError::InvalidTarget(
                "namespace path must be an absolute path",
            ));
        }
        if container_id.trim().is_empty() {
            return Err(CniError::InvalidTarget("container ID is required"));
        }
        if ifname.trim().is_empty() {
            return Err(CniError::InvalidTarget("interface name is required"));
        }
        if timeout.is_zero() {
            return Err(CniError::InvalidTarget("timeout must be positive"));
        }

        Ok(Self {
            plugin_dir,
            netns,
            container_id,
            ifname,
            timeout,
        })
    }

    /// Reserves a fresh path in the attempt's private directory, then binds a
    /// new Linux network namespace there. If binding fails or times out, the
    /// caller still owns the reserved path and must reconcile it before reuse.
    pub(crate) async fn create_namespace(&self) -> Result<(), CniError> {
        let path = self.netns.clone().ok_or(CniError::MissingNamespace)?;
        let mut option = OsString::from("--net=");
        option.push(&path);
        tokio::task::spawn_blocking(move || {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .map(drop)
        })
        .await
        .map_err(|error| CniError::NamespaceIo(io::Error::other(error)))?
        .map_err(CniError::NamespaceIo)?;

        let mut spec = CommandSpec::new("unshare", vec![option, "--".into(), "true".into()]);
        spec.timeout = self.timeout;
        run_command(&spec, "unshare")
            .await
            .map(drop)
            .map_err(CniError::NamespaceBind)
    }

    /// Checks the owned path without treating a reserved file as a namespace.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub(crate) async fn namespace_mounted(&self) -> Result<bool, CniError> {
        let path = self.netns.clone().ok_or(CniError::MissingNamespace)?;
        let metadata = tokio::task::spawn_blocking({
            let path = path.clone();
            move || fs::symlink_metadata(path)
        })
        .await
        .map_err(|error| CniError::NamespaceIo(io::Error::other(error)))?;
        match metadata {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(CniError::NamespaceIo(error)),
            Ok(metadata) if !metadata.is_file() => {
                return Err(CniError::InvalidTarget(
                    "namespace path is not a regular file",
                ));
            }
            Ok(_) => {}
        }
        let mut spec = CommandSpec::new(
            "mountpoint",
            vec!["--quiet".into(), "--".into(), path.into()],
        );
        spec.timeout = self.timeout;
        match run_command(&spec, "mountpoint").await {
            Ok(_) => Ok(true),
            Err(error) if error.exit_code == Some(32) => Ok(false),
            Err(error) => Err(CniError::NamespaceMountCheck(error)),
        }
    }

    /// Releases an owned namespace after the task has stopped and CNI DEL
    /// succeeded. A failed bind can leave a plain file; an interrupted release
    /// can leave no file at all.
    pub(crate) async fn remove_namespace(&self) -> Result<(), CniError> {
        let path = self.netns.clone().ok_or(CniError::MissingNamespace)?;
        match unlink_namespace(path.clone()).await {
            Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {}
            result => return result.map_err(CniError::NamespaceIo),
        }
        let mut spec = CommandSpec::new(
            "umount",
            vec!["--no-canonicalize".into(), "--".into(), path.clone().into()],
        );
        spec.timeout = self.timeout;
        run_command(&spec, "umount")
            .await
            .map_err(CniError::NamespaceUnmount)?;
        unlink_namespace(path).await.map_err(CniError::NamespaceIo)
    }
}

async fn unlink_namespace(path: PathBuf) -> io::Result<()> {
    match tokio::task::spawn_blocking(move || fs::remove_file(path))
        .await
        .map_err(io::Error::other)?
    {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

impl CniError {
    /// The last successful ADD result, when the chain reached one.
    pub(crate) fn last_result(&self) -> Option<&Value> {
        match self {
            Self::AddFailed { last_result, .. } | Self::AddInvalidOutput { last_result, .. } => {
                last_result.as_ref()
            }
            _ => None,
        }
    }
}

impl fmt::Display for PluginFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.command {
            Some(error) => write!(formatter, "{error}"),
            None => match self.exit_code {
                Some(code) => write!(formatter, "exited with status {code}"),
                None => formatter.write_str("terminated by a signal"),
            },
        }
    }
}

impl fmt::Display for CniError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNetwork(reason) => write!(formatter, "invalid CNI network: {reason}"),
            Self::ReadConfiguration(error) => {
                write!(formatter, "cannot read CNI configuration: {error}")
            }
            Self::NamespaceIo(error) => write!(formatter, "cannot access namespace path: {error}"),
            Self::NamespaceBind(failure) => {
                write!(formatter, "cannot bind network namespace: {failure}")
            }
            Self::NamespaceUnmount(failure) => {
                write!(formatter, "cannot unmount network namespace: {failure}")
            }
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            Self::NamespaceMountCheck(failure) => {
                write!(
                    formatter,
                    "cannot inspect the network namespace mount: {failure}"
                )
            }
            Self::InvalidTarget(reason) => write!(formatter, "invalid CNI target: {reason}"),
            Self::MissingNamespace => {
                formatter.write_str("CNI operation requires an attachment namespace")
            }
            Self::AddFailed { failure, .. } => {
                write!(formatter, "plugin {} ADD failed: {failure}", failure.plugin)
            }
            Self::AddInvalidOutput { plugin, .. } => {
                write!(formatter, "plugin {plugin} ADD returned invalid JSON")
            }
            Self::DelFailed { failures } => {
                write!(formatter, "DEL failed for {} plugin(s): ", failures.len())?;
                for (index, failure) in failures.iter().enumerate() {
                    if index > 0 {
                        formatter.write_str("; ")?;
                    }
                    write!(formatter, "{}: {failure}", failure.plugin)?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for CniError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        let command = match self {
            Self::ReadConfiguration(error) | Self::NamespaceIo(error) => return Some(error),
            Self::AddFailed { failure, .. }
            | Self::NamespaceBind(failure)
            | Self::NamespaceUnmount(failure) => failure.command.as_ref(),
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            Self::NamespaceMountCheck(failure) => failure.command.as_ref(),
            Self::DelFailed { failures } => {
                failures.iter().find_map(|failure| failure.command.as_ref())
            }
            _ => None,
        };
        command.map(|error| error as &(dyn std::error::Error + 'static))
    }
}

fn parse_config(input: &[u8]) -> Result<Value, CniError> {
    serde_json::from_slice(input).map_err(|_| CniError::InvalidNetwork("invalid JSON"))
}

fn is_safe_executable_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn environment(target: &CniTarget, command: &str) -> Vec<(OsString, OsString)> {
    let netns = target
        .netns
        .as_ref()
        .map(|path| path.as_os_str().to_owned())
        .unwrap_or_default();
    vec![
        (OsString::from("CNI_COMMAND"), OsString::from(command)),
        (OsString::from("CNI_ARGS"), OsString::new()),
        (
            OsString::from("CNI_CONTAINERID"),
            OsString::from(target.container_id.as_str()),
        ),
        (OsString::from("CNI_NETNS"), netns),
        (
            OsString::from("CNI_IFNAME"),
            OsString::from(target.ifname.as_str()),
        ),
        (
            OsString::from("CNI_PATH"),
            target.plugin_dir.as_os_str().to_owned(),
        ),
    ]
}

async fn run_plugin(
    target: &CniTarget,
    plugin: &Plugin,
    command: &str,
    input: Vec<u8>,
) -> Result<Vec<u8>, PluginFailure> {
    let mut spec = CommandSpec::new(target.plugin_dir.join(&plugin.kind), Vec::new());
    spec.env = environment(target, command);
    spec.stdin = Some(input);
    spec.timeout = target.timeout;
    run_command(&spec, &plugin.kind).await
}

async fn run_command(spec: &CommandSpec, name: &str) -> Result<Vec<u8>, PluginFailure> {
    match run(spec).await {
        Ok(output) if output.status.success() => Ok(output.stdout),
        Ok(output) => Err(PluginFailure {
            plugin: name.to_owned(),
            command: None,
            exit_code: output.status.code(),
        }),
        Err(error) => Err(PluginFailure {
            plugin: name.to_owned(),
            command: Some(error),
            exit_code: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use serde_json::{Value, json};

    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            let base = std::env::temp_dir();
            let stamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock after the epoch")
                .as_nanos();
            let pid = std::process::id();
            for attempt in 0..1024 {
                let path = base.join(format!("nanofaas-cni-{label}-{pid}-{stamp}-{attempt}"));
                match fs::create_dir(&path) {
                    Ok(()) => return Self(path),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => panic!("create fixture directory: {error}"),
                }
            }
            panic!("could not create a unique fixture directory");
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_plugin(dir: &Path, name: &str, script: &str) {
        let path = dir.join(name);
        fs::write(&path, script).expect("write fake plugin");
        let mut permissions = fs::metadata(&path).expect("stat fake plugin").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("make fake plugin executable");
    }

    fn fake_plugin(dir: &Path, name: &str, stdout: &str, stderr: &str, exit: u8) -> String {
        format!(
            "#!/bin/sh\n\
printf '%s\\n' '{name}' >> '{dir}/sequence'\n\
cat > '{dir}/{name}.stdin'\n\
printf 'CNI_COMMAND=%s\\n' \"$CNI_COMMAND\" > '{dir}/{name}.env'\n\
printf 'CNI_CONTAINERID=%s\\n' \"$CNI_CONTAINERID\" >> '{dir}/{name}.env'\n\
printf 'CNI_NETNS=%s\\n' \"$CNI_NETNS\" >> '{dir}/{name}.env'\n\
printf 'CNI_IFNAME=%s\\n' \"$CNI_IFNAME\" >> '{dir}/{name}.env'\n\
printf 'CNI_PATH=%s\\n' \"$CNI_PATH\" >> '{dir}/{name}.env'\n\
printf '%s' '{stdout}'\n\
printf '%s' '{stderr}' >&2\n\
exit {exit}\n",
            name = name,
            dir = dir.display(),
            stdout = stdout,
            stderr = stderr,
            exit = exit,
        )
    }

    fn env_map(path: &Path) -> BTreeMap<String, String> {
        fs::read_to_string(path)
            .expect("read fake plugin environment")
            .lines()
            .filter_map(|line| line.split_once('='))
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect()
    }

    fn read_json(path: &Path) -> Value {
        serde_json::from_slice(&fs::read(path).expect("read fake plugin input"))
            .expect("fake plugin input is JSON")
    }

    fn network(plugins: Value) -> CniNetwork {
        let document = json!({
            "cniVersion": "1.0.0",
            "name": "nanofaas-test",
            "plugins": plugins,
        });
        CniNetwork::from_json(&serde_json::to_vec(&document).expect("encode fixture network"))
            .expect("fixture network is valid")
    }

    fn target(plugin_dir: PathBuf, netns: Option<PathBuf>) -> CniTarget {
        CniTarget::new(
            plugin_dir,
            netns,
            "container-1".to_owned(),
            "eth0".to_owned(),
            Duration::from_secs(5),
        )
        .expect("fixture target is valid")
    }

    #[test]
    fn saved_conflist_reconstructs_plugin_inputs_without_the_operator_file() {
        let directory = TempDir::new("recover-configuration");
        let file = directory.path().join("network.conf");
        fs::write(
            &file,
            br#"{"name":"edge","cniVersion":"1.0.0","type":"bridge",
                 "bridge":"original","prevResult":{"stale":true},
                 "ipam":{"type":"host-local","subnet":"10.90.10.0/24"}}"#,
        )
        .unwrap();
        let original = CniNetwork::from_directory(directory.path(), "edge", 4096).unwrap();
        let saved = original.effective_conflist();
        assert_eq!(saved["plugins"][0]["bridge"], "original");
        assert!(saved["plugins"][0].get("prevResult").is_none());
        fs::remove_file(file).unwrap();

        let recovered = CniNetwork::from_json(&serde_json::to_vec(&saved).unwrap()).unwrap();
        let result = json!({"cniVersion":"1.0.0","ips":[{"address":"10.90.10.2/24"}]});
        let recovered_input = recovered.plugin_input(&recovered.plugins[0], Some(&result));
        let original_input = original.plugin_input(&original.plugins[0], Some(&result));
        assert_eq!(
            serde_json::from_slice::<Value>(&recovered_input).unwrap(),
            serde_json::from_slice::<Value>(&original_input).unwrap(),
        );
    }

    #[tokio::test]
    async fn add_runs_in_order_with_name_version_and_previous_result() {
        let fixture = TempDir::new("add-chain");
        let plugins = fixture.path().join("plugins");
        fs::create_dir(&plugins).expect("plugin directory");
        let first = r#"{"cniVersion":"1.0.0","ips":[{"address":"10.90.10.2/24"}]}"#;
        let second = r#"{"cniVersion":"1.0.0","ips":[{"address":"10.90.10.2/24"}],"dns":{}}"#;
        let third = r#"{"cniVersion":"1.0.0","ips":[{"address":"10.90.10.2/24"}],"routes":[]}"#;
        write_plugin(
            &plugins,
            "bridge",
            &fake_plugin(fixture.path(), "bridge", first, "", 0),
        );
        write_plugin(
            &plugins,
            "firewall",
            &fake_plugin(fixture.path(), "firewall", second, "", 0),
        );
        write_plugin(
            &plugins,
            "loopback",
            &fake_plugin(fixture.path(), "loopback", third, "", 0),
        );

        let network = network(json!([
            {"type": "bridge", "bridge": "nanofaas0", "prevResult": {"stale": true}},
            {"type": "firewall", "backend": "nftables"},
            {"type": "loopback"}
        ]));
        let netns = fixture.path().join("netns");
        let target = target(plugins.clone(), Some(netns.clone()));

        let result = network.add(&target).await.expect("ADD chain succeeds");
        assert_eq!(result, serde_json::from_str::<Value>(third).unwrap());
        assert_eq!(
            fs::read_to_string(fixture.path().join("sequence")).unwrap(),
            "bridge\nfirewall\nloopback\n"
        );

        let bridge_input = read_json(&fixture.path().join("bridge.stdin"));
        assert_eq!(bridge_input["name"], "nanofaas-test");
        assert_eq!(bridge_input["cniVersion"], "1.0.0");
        assert_eq!(bridge_input["bridge"], "nanofaas0");
        assert!(
            bridge_input.get("prevResult").is_none(),
            "stale prevResult was replaced"
        );

        let firewall_input = read_json(&fixture.path().join("firewall.stdin"));
        assert_eq!(
            firewall_input["prevResult"],
            serde_json::from_str::<Value>(first).unwrap()
        );
        assert_eq!(firewall_input["backend"], "nftables");

        let loopback_input = read_json(&fixture.path().join("loopback.stdin"));
        assert_eq!(
            loopback_input["prevResult"],
            serde_json::from_str::<Value>(second).unwrap()
        );

        for name in ["bridge", "firewall", "loopback"] {
            let env = env_map(&fixture.path().join(format!("{name}.env")));
            assert_eq!(env["CNI_COMMAND"], "ADD");
            assert_eq!(env["CNI_CONTAINERID"], "container-1");
            assert_eq!(env["CNI_NETNS"], netns.display().to_string());
            assert_eq!(env["CNI_IFNAME"], "eth0");
            assert_eq!(env["CNI_PATH"], plugins.display().to_string());
        }
    }

    #[tokio::test]
    async fn add_failure_keeps_the_last_successful_result_without_leaking_diagnostics() {
        let fixture = TempDir::new("add-failure");
        let plugins = fixture.path().join("plugins");
        fs::create_dir(&plugins).expect("plugin directory");
        let first = r#"{"cniVersion":"1.0.0","ips":[{"address":"10.90.10.2/24"}]}"#;
        write_plugin(
            &plugins,
            "bridge",
            &fake_plugin(fixture.path(), "bridge", first, "", 0),
        );
        write_plugin(
            &plugins,
            "firewall",
            &fake_plugin(fixture.path(), "firewall", "", "diagnostic-bytes", 9),
        );
        write_plugin(
            &plugins,
            "loopback",
            &fake_plugin(fixture.path(), "loopback", "", "", 0),
        );

        let network = network(json!([
            {"type": "bridge"},
            {"type": "firewall"},
            {"type": "loopback"}
        ]));
        let target = target(plugins, Some(fixture.path().join("netns")));

        let error = network
            .add(&target)
            .await
            .expect_err("ADD fails at firewall");
        let first_value: Value = serde_json::from_str(first).unwrap();
        assert_eq!(error.last_result(), Some(&first_value));
        match &error {
            CniError::AddFailed { failure, .. } => {
                assert_eq!(failure.plugin, "firewall");
                assert_eq!(failure.exit_code, Some(9));
            }
            other => panic!("unexpected error: {other}"),
        }
        let message = error.to_string();
        assert!(!message.contains("diagnostic-bytes"));
        assert!(!message.contains("10.90.10.2"));
        assert_eq!(
            fs::read_to_string(fixture.path().join("sequence")).unwrap(),
            "bridge\nfirewall\n"
        );
        assert!(!fixture.path().join("loopback.stdin").exists());
        write_plugin(
            &target.plugin_dir,
            "firewall",
            &fake_plugin(fixture.path(), "firewall", "null", "", 0),
        );
        let malformed = network
            .add(&target)
            .await
            .expect_err("ADD requires a result object");
        assert!(matches!(malformed, CniError::AddInvalidOutput { .. }));
        assert_eq!(malformed.last_result(), Some(&first_value));
    }

    #[tokio::test]
    async fn del_runs_in_reverse_and_attempts_every_plugin_despite_a_failure() {
        let fixture = TempDir::new("del-reverse");
        let plugins = fixture.path().join("plugins");
        fs::create_dir(&plugins).expect("plugin directory");
        write_plugin(
            &plugins,
            "alpha",
            &fake_plugin(fixture.path(), "alpha", "", "", 0),
        );
        write_plugin(
            &plugins,
            "beta",
            &fake_plugin(fixture.path(), "beta", "", "diagnostic-bytes", 7),
        );
        write_plugin(
            &plugins,
            "gamma",
            &fake_plugin(fixture.path(), "gamma", "", "", 0),
        );

        let network = network(json!([
            {"type": "alpha", "value": 1},
            {"type": "beta", "value": 2},
            {"type": "gamma", "value": 3}
        ]));
        let saved = json!({"cniVersion": "1.0.0", "ips": [{"address": "10.90.10.2/24"}]});
        let target = target(plugins.clone(), None);

        let error = network
            .del(&target, Some(&saved))
            .await
            .expect_err("DEL reports the beta failure");
        assert_eq!(
            fs::read_to_string(fixture.path().join("sequence")).unwrap(),
            "gamma\nbeta\nalpha\n"
        );
        for name in ["gamma", "beta", "alpha"] {
            let input = read_json(&fixture.path().join(format!("{name}.stdin")));
            assert_eq!(input["prevResult"], saved);
            assert_eq!(input["name"], "nanofaas-test");
            assert_eq!(input["cniVersion"], "1.0.0");
            let env = env_map(&fixture.path().join(format!("{name}.env")));
            assert_eq!(env["CNI_COMMAND"], "DEL");
            assert_eq!(env["CNI_NETNS"], "");
            assert_eq!(env["CNI_PATH"], plugins.display().to_string());
        }
        match &error {
            CniError::DelFailed { failures } => {
                assert_eq!(failures.len(), 1);
                assert_eq!(failures[0].plugin, "beta");
                assert_eq!(failures[0].exit_code, Some(7));
            }
            other => panic!("unexpected error: {other}"),
        }
        assert!(!error.to_string().contains("diagnostic-bytes"));
    }

    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    #[tokio::test]
    async fn containerd_del_retries_the_saved_attempt_without_touching_a_foreign_receipt() {
        use crate::containerd_cni_attachment::{CniAttachmentError, CniAttachmentStore};
        use crate::containerd_cni_lifecycle::{NetworkError, NetworkRequest, release};

        let fixture = TempDir::new("owned-del-retry");
        let path = fixture.path();
        let plugin = "fixture-cleanup";
        let request = || NetworkRequest {
            namespace: "owned",
            container_id: "replica-one",
            token: [1; 16],
            state_directory: path,
            receipt_directory: path,
            plugin_directory: path,
            config_directory: path,
            network_name: "unused-current-network",
            interface: "eth0",
            timeout: Duration::from_secs(2),
            max_conflist_bytes: 4096,
            max_receipt_bytes: 4096,
        };
        let store = CniAttachmentStore::new(path, 4096);
        let owned_key = request().attempt_key();
        let foreign_key = "02020202020202020202020202020202";
        let conflist = network(json!([{"type": plugin}])).effective_conflist();
        store
            .create(&owned_key, "owned", "replica-one", conflist.clone())
            .unwrap();
        store
            .create(foreign_key, "foreign", "replica-one", conflist)
            .unwrap();
        let saved = json!({"cniVersion": "1.0.0", "ips": [{"address": "10.90.10.2/24"}]});
        store
            .update_result(&owned_key, "owned", "replica-one", saved.clone())
            .unwrap();

        write_plugin(path, plugin, &fake_plugin(path, plugin, "", "", 7));
        assert!(matches!(
            release(&request()).await,
            Err(NetworkError::Del(_))
        ));
        assert_eq!(
            store
                .read_owned(&owned_key, "owned", "replica-one")
                .unwrap()
                .add_result,
            Some(saved.clone())
        );

        write_plugin(path, plugin, &fake_plugin(path, plugin, "", "", 0));
        release(&request()).await.unwrap();
        let env = env_map(&path.join(format!("{plugin}.env")));
        assert_eq!(env["CNI_COMMAND"], "DEL");
        assert_eq!(env["CNI_CONTAINERID"], owned_key);
        assert_eq!(
            read_json(&path.join(format!("{plugin}.stdin")))["prevResult"],
            saved
        );
        assert!(matches!(
            store.read_owned(&owned_key, "owned", "replica-one"),
            Err(CniAttachmentError::Missing)
        ));
        assert!(
            store
                .read_owned(foreign_key, "foreign", "replica-one")
                .is_ok()
        );

        release(&request()).await.unwrap();
        assert_eq!(
            fs::read_to_string(path.join("sequence")).unwrap(),
            "fixture-cleanup\nfixture-cleanup\n"
        );
    }

    #[test]
    fn selects_cni_files_by_name_with_sorted_list_precedence_and_single_fallback() {
        let config = TempDir::new("network-config");
        let files = [
            (
                "01-other.conflist",
                r#"{"cniVersion":"1.0.0","name":"wrong","plugins":[{"type":"wrong"}]}"#,
            ),
            (
                "02-edge.conf",
                r#"{"cniVersion":"1.0.0","name":"edge","type":"fallback","bridge":"br0"}"#,
            ),
            (
                "03-edge.conflist",
                r#"{"cniVersion":"1.0.0","name":"edge","plugins":[{"type":"first"}]}"#,
            ),
            (
                "04-edge.conflist",
                r#"{"cniVersion":"1.0.0","name":"edge","plugins":[{"type":"later"}]}"#,
            ),
        ];
        for (file, content) in files {
            fs::write(config.path().join(file), content).unwrap();
        }

        let list = CniNetwork::from_directory(config.path(), "edge", 1024).unwrap();
        assert_eq!(list.plugins[0].kind, "first");
        for file in ["03-edge.conflist", "04-edge.conflist"] {
            fs::remove_file(config.path().join(file)).unwrap();
        }
        let single = CniNetwork::from_directory(config.path(), "edge", 1024).unwrap();
        assert_eq!(single.plugins[0].kind, "fallback");
        assert_eq!(single.plugins[0].config["bridge"], "br0");
        assert!(CniNetwork::from_directory(config.path(), "absent", 1024).is_err());
        assert!(CniNetwork::from_directory(config.path(), "edge", 12).is_err());
    }

    #[test]
    fn network_documents_are_validated_before_any_spawn() {
        for kind in ["", ".", "..", "a/b", "/bin/sh", "\u{0}evil"] {
            let conflist = json!({
                "cniVersion": "1.0.0",
                "name": "nanofaas-test",
                "plugins": [{"type": kind}]
            });
            assert!(
                matches!(
                    CniNetwork::from_json(&serde_json::to_vec(&conflist).unwrap()),
                    Err(CniError::InvalidNetwork(_))
                ),
                "unsafe plugin type {kind:?} was accepted"
            );
        }

        for conflist in [
            json!({"cniVersion": "1.0.0", "name": "", "plugins": [{"type": "bridge"}]}),
            json!({"cniVersion": " ", "name": "nanofaas-test", "plugins": [{"type": "bridge"}]}),
            json!({"cniVersion": "1.0.0", "name": "nanofaas-test", "plugins": []}),
            json!({"cniVersion": "1.0.0", "name": "nanofaas-test"}),
            json!({"cniVersion": "1.0.0", "name": "nanofaas-test", "plugins": [{"type": "bridge"}, 7]}),
            json!({"cniVersion": "1.0.0", "name": "nanofaas-test", "plugins": [{"type": 7}]}),
        ] {
            assert!(CniNetwork::from_json(&serde_json::to_vec(&conflist).unwrap()).is_err());
        }
        assert!(CniNetwork::from_json(b"not json").is_err());

        let valid = json!({
            "cniVersion": "1.0.0",
            "name": "nanofaas-test",
            "plugins": [{"type": "bridge"}]
        });
        assert!(CniNetwork::from_json(&serde_json::to_vec(&valid).unwrap()).is_ok());
    }

    #[tokio::test]
    async fn removes_a_reserved_namespace_path_and_accepts_repeated_cleanup() {
        let directory = TempDir::new("remove-namespace");
        let path = directory.path().join("netns");
        let target = target(directory.path().join("plugins"), Some(path.clone()));
        fs::write(&path, []).unwrap();
        target.remove_namespace().await.unwrap();
        assert!(!path.exists());
        target.remove_namespace().await.unwrap();
    }

    #[tokio::test]
    async fn refuses_to_replace_an_existing_namespace_path() {
        let fixture = TempDir::new("existing-netns");
        let netns = fixture.path().join("namespace");
        fs::write(&netns, b"existing owner").unwrap();
        let target = target(fixture.path().to_owned(), Some(netns.clone()));

        assert!(matches!(
            target.create_namespace().await,
            Err(CniError::NamespaceIo(error)) if error.kind() == io::ErrorKind::AlreadyExists
        ));
        assert_eq!(fs::read(netns).unwrap(), b"existing owner");
    }

    #[tokio::test]
    async fn add_requires_a_namespace_but_del_accepts_a_removed_one() {
        let fixture = TempDir::new("target");
        let plugins = fixture.path().join("plugins");
        fs::create_dir(&plugins).expect("plugin directory");

        assert!(
            CniTarget::new(
                PathBuf::from("relative"),
                None,
                "container-1".to_owned(),
                "eth0".to_owned(),
                Duration::from_secs(1),
            )
            .is_err()
        );
        assert!(
            CniTarget::new(
                plugins.clone(),
                Some(PathBuf::from("relative")),
                "container-1".to_owned(),
                "eth0".to_owned(),
                Duration::from_secs(1),
            )
            .is_err()
        );
        assert!(
            CniTarget::new(
                plugins.clone(),
                None,
                " ".to_owned(),
                "eth0".to_owned(),
                Duration::from_secs(1),
            )
            .is_err()
        );
        assert!(
            CniTarget::new(
                plugins.clone(),
                None,
                "container-1".to_owned(),
                " ".to_owned(),
                Duration::from_secs(1),
            )
            .is_err()
        );
        assert!(
            CniTarget::new(
                plugins.clone(),
                None,
                "container-1".to_owned(),
                "eth0".to_owned(),
                Duration::ZERO,
            )
            .is_err()
        );

        let network = network(json!([{"type": "bridge"}]));
        let target = target(plugins, None);
        let error = network
            .add(&target)
            .await
            .expect_err("ADD requires an attachment namespace");
        assert!(matches!(error, CniError::MissingNamespace));
    }

    /// Runs the same bridge/firewall/loopback chain as the isolated Python
    /// fixture through the production attach and release steps. The caller
    /// supplies an absolute plugin directory and a fresh private state
    /// directory; the production step derives the namespace path from the
    /// attempt token instead of the fixture path.
    #[cfg(feature = "containerd-backend")]
    #[tokio::test]
    #[ignore = "requires the isolated Linux CNI fixture (NANOFAAS_NATIVE_CNI and NANOFAAS_NATIVE_CNI_STATE)"]
    async fn native_cni_chain() {
        use crate::containerd_cni_attachment::{CniAttachmentError, CniAttachmentStore};
        use crate::containerd_cni_lifecycle::{NetworkError, NetworkRequest, attach, release};

        const TOKEN: [u8; 16] = [0x11; 16];
        const INTERRUPTED_TOKEN: [u8; 16] = [0x22; 16];
        const NAMESPACE: &str = "native-fixture";
        const CONTAINER: &str = "native-task-example-r1";

        let plugin_dir = PathBuf::from(
            std::env::var_os("NANOFAAS_NATIVE_CNI")
                .expect("NANOFAAS_NATIVE_CNI must name the CNI plugin directory"),
        );
        let state_directory = PathBuf::from(
            std::env::var_os("NANOFAAS_NATIVE_CNI_STATE")
                .expect("NANOFAAS_NATIVE_CNI_STATE must name a private state directory"),
        );
        let fixture = TempDir::new("native");
        let data_dir = fixture.path().join("ipam");
        let conflist = json!({
            "cniVersion": "1.0.0",
            "name": "nanofaas-test",
            "plugins": [
                {
                    "type": "bridge",
                    "bridge": "nanofaas0",
                    "isGateway": true,
                    "ipMasq": true,
                    "ipam": {
                        "type": "host-local",
                        "dataDir": data_dir.display().to_string(),
                        "ranges": [[{"subnet": "10.90.10.0/24"}]]
                    }
                },
                {"type": "firewall"},
                {"type": "loopback"}
            ]
        });
        let config_path = fixture.path().join("10-fixture.conflist");
        fs::write(
            &config_path,
            serde_json::to_vec(&conflist).expect("encode fixture conflist"),
        )
        .expect("write fixture conflist");
        let network = CniNetwork::from_directory(fixture.path(), "nanofaas-test", 4096)
            .expect("select fixture configuration by its CNI network name");

        let receipt_directory = fixture.path().join("receipts");
        let request = NetworkRequest {
            namespace: NAMESPACE,
            container_id: CONTAINER,
            token: TOKEN,
            state_directory: &state_directory,
            receipt_directory: &receipt_directory,
            plugin_directory: &plugin_dir,
            config_directory: fixture.path(),
            network_name: "nanofaas-test",
            interface: "eth0",
            timeout: Duration::from_secs(5),
            max_conflist_bytes: 4096,
            max_receipt_bytes: 4096,
        };

        let attached = attach(&request)
            .await
            .expect("production attach creates the namespace and runs ADD");
        assert_eq!(attached.address.to_string(), "10.90.10.2");
        assert_eq!(attached.namespace_path, request.namespace_path());
        assert!(attached.namespace_path.is_file());

        let store = CniAttachmentStore::new(&receipt_directory, 4096);
        let receipt_path = format!("{}.json", request.attempt_key());
        assert!(receipt_directory.join(&receipt_path).is_file());
        assert!(!state_directory.join(receipt_path).exists());
        let receipt = store
            .read_owned(&request.attempt_key(), NAMESPACE, CONTAINER)
            .expect("the final result is durable before attach returns");
        assert_eq!(
            receipt
                .add_result
                .as_ref()
                .expect("ADD result was recorded")["ips"][0]["address"],
            "10.90.10.2/24"
        );
        assert_eq!(receipt.conflist["plugins"][0]["bridge"], "nanofaas0");

        let foreign = NetworkRequest {
            namespace: "another-daemon",
            ..request
        };
        assert!(matches!(
            release(&foreign).await,
            Err(NetworkError::Receipt(CniAttachmentError::IdentityMismatch))
        ));
        assert!(attached.namespace_path.exists());

        let peer = NetworkRequest {
            namespace: "peer-daemon",
            token: [0x33; 16],
            ..request
        };
        let attached_peer = attach(&peer)
            .await
            .expect("another namespace may reuse the containerd container ID");
        assert_ne!(attached_peer.address, attached.address);
        let peer_allocation = data_dir
            .join("nanofaas-test")
            .join(attached_peer.address.to_string());
        assert!(peer_allocation.exists());

        // The operator's file may change or disappear after attach; release must
        // use the saved receipt instead.
        fs::remove_file(&config_path).expect("simulate removal of the operator's CNI file");
        release(&request)
            .await
            .expect("production release uses the saved conflist for DEL");
        assert!(
            !data_dir.join("nanofaas-test").join("10.90.10.2").exists(),
            "host-local lease was not released"
        );
        assert!(!attached.namespace_path.exists());
        assert!(matches!(
            store.read_owned(&request.attempt_key(), NAMESPACE, CONTAINER),
            Err(CniAttachmentError::Missing)
        ));

        assert!(
            peer_allocation.exists(),
            "cleanup must leave the other attempt intact"
        );
        release(&peer).await.unwrap();
        assert!(!peer_allocation.exists());

        release(&request).await.expect("cleanup is idempotent");
        fs::write(&attached.namespace_path, []).unwrap();
        assert!(matches!(
            release(&request).await,
            Err(NetworkError::NamespaceWithoutReceipt)
        ));
        assert!(attached.namespace_path.exists());
        store
            .create(
                &request.attempt_key(),
                NAMESPACE,
                CONTAINER,
                network.effective_conflist(),
            )
            .unwrap();
        release(&request)
            .await
            .expect("cleanup after an interrupted namespace bind");
        assert!(!attached.namespace_path.exists());

        // Simulate losing the ADD response before the receipt can be updated.
        let interrupted = NetworkRequest {
            token: INTERRUPTED_TOKEN,
            ..request
        };
        store
            .create(
                &interrupted.attempt_key(),
                NAMESPACE,
                CONTAINER,
                network.effective_conflist(),
            )
            .unwrap();
        let target = CniTarget::new(
            plugin_dir.clone(),
            Some(interrupted.namespace_path()),
            interrupted.attempt_key(),
            "eth0".to_owned(),
            Duration::from_secs(5),
        )
        .unwrap();
        target.create_namespace().await.unwrap();
        let reply = network.add(&target).await.unwrap();
        let ip = reply["ips"][0]["address"]
            .as_str()
            .unwrap()
            .split_once('/')
            .unwrap()
            .0;
        let allocation = data_dir.join("nanofaas-test").join(ip);
        assert!(allocation.exists());
        let interrupted_receipt = store
            .read_owned(&interrupted.attempt_key(), NAMESPACE, CONTAINER)
            .unwrap();
        assert!(interrupted_receipt.add_result.is_none());
        target.remove_namespace().await.unwrap();
        release(&interrupted)
            .await
            .expect("release accepts a receipt without an ADD result");
        assert!(!allocation.exists());
        assert!(!interrupted.namespace_path().exists());
        assert!(matches!(
            store.read_owned(&interrupted.attempt_key(), NAMESPACE, CONTAINER),
            Err(CniAttachmentError::Missing)
        ));
    }
}
