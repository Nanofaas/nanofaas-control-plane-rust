//! Build-composition driver.
//!
//! The module validator in [`modules`] is independent of Cargo features. This
//! crate turns a validated selection into separate server and CLI builds,
//! records the compiler-artifact facts and writes an artifact manifest. It
//! never links into the control plane.

pub mod bundle;
mod composition;
mod external;
pub mod modules;
pub mod origins;
pub mod selection;
use selection::Selection;
pub mod verify;

use ring::digest::{SHA256, digest};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Platform restrictions for the host artifact built by xtask.
fn implemented_modules() -> Vec<&'static str> {
    modules::IMPLEMENTED_MODULES
        .iter()
        .copied()
        .filter(|id| match *id {
            "container-deployment-provider" => cfg!(unix),
            "containerd-deployment-provider" => cfg!(target_os = "linux"),
            _ => true,
        })
        .collect()
}

/// Crates that must never enter any server-only build, including the enabled
/// Kubernetes provider artifact.
const FORBIDDEN_CORE_PACKAGES: &[&str] = &[
    "nanofaas-cli",
    "serde_yaml",
    "serde_yml",
    "bollard",
    "docker-api",
];

/// Kubernetes client/runtime packages that are legal only in a build that
/// selects the reviewed `k8s-deployment-provider` module. The default and every
/// other module profile must remain free of them.
const PROVIDER_PACKAGES: &[&str] = &[
    "kube",
    "kube-client",
    "kube-core",
    "kube-runtime",
    "k8s-openapi",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    Release,
    Dev,
}

impl Profile {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "release" => Ok(Self::Release),
            "dev" => Ok(Self::Dev),
            other => Err(format!("unknown profile {other}; expected release or dev")),
        }
    }

    pub fn cargo_name(self) -> &'static str {
        match self {
            Self::Release => "release",
            Self::Dev => "dev",
        }
    }

    pub fn as_str(self) -> &'static str {
        self.cargo_name()
    }
}

/// Resolve a CLI selector into the exact, sorted module selection.
///
/// `--preset` and `--modules` are mutually exclusive. A preset is not an
/// implicit feature list: the result is validated with the same descriptor
/// rules as an explicit list.
pub fn resolve_selection(
    preset: Option<&str>,
    modules: Option<&str>,
) -> Result<Vec<String>, String> {
    match (preset, modules) {
        (Some(_), Some(_)) => Err("--preset and --modules are mutually exclusive".into()),
        (None, None) => Err("one of --preset or --modules is required".into()),
        (Some("core"), None) => modules::validate(&[]),
        (Some("java-default"), None) => modules::java_default(),
        (Some(other), None) => Err(format!(
            "unknown preset {other}; expected core or java-default"
        )),
        (None, Some(list)) => {
            let requested: Vec<&str> = list
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .collect();
            if requested.is_empty() {
                return Err(
                    "module list is empty; use --preset core for a module-free build".into(),
                );
            }
            modules::validate(&requested)
        }
    }
}

/// Architecture validity and current buildability are separate facts.
pub fn buildability(requested: &[String]) -> (bool, Vec<String>) {
    let implemented = implemented_modules();
    let missing: Vec<String> = requested
        .iter()
        .filter(|name| !name.contains('@') && !implemented.contains(&name.as_str()))
        .cloned()
        .collect();
    (missing.is_empty(), missing)
}

pub fn describe_selection(requested: &[String]) -> String {
    let rendered = if requested.is_empty() {
        "(none)".to_string()
    } else {
        requested.join(",")
    };
    let (buildable, missing) = buildability(requested);
    let buildable_text = if buildable {
        "yes".to_string()
    } else {
        format!("no (unimplemented: {})", missing.join(","))
    };
    format!("architecturally valid: {rendered}\nbuildable now: {buildable_text}")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactUnit {
    pub package: String,
    pub target_name: String,
    pub kinds: Vec<String>,
    pub features: Vec<String>,
    pub executable: Option<PathBuf>,
}

/// The facts actually reported by Cargo's compiler-artifact messages for the
/// server-only build. No workspace-wide metadata feature union is consulted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildArtifacts {
    pub server_binary: PathBuf,
    pub effective_modules: Vec<String>,
    pub dependency_features: Vec<String>,
    pub tls: String,
}

/// Parse `cargo build --message-format=json-render-diagnostics` stdout. Only
/// `compiler-artifact` records are retained; diagnostics are rendered to
/// stderr by Cargo and are not treated as build facts.
pub fn parse_artifact_json(stdout: &str) -> Result<Vec<ArtifactUnit>, String> {
    let mut units = Vec::new();
    for line in stdout.lines() {
        let line = line.trim();
        if line.is_empty() || !line.starts_with('{') {
            continue;
        }
        let message: Value = serde_json::from_str(line)
            .map_err(|error| format!("invalid Cargo JSON message: {error}"))?;
        if message.get("reason").and_then(Value::as_str) != Some("compiler-artifact") {
            continue;
        }
        let package_id = message
            .get("package_id")
            .and_then(Value::as_str)
            .ok_or_else(|| "compiler-artifact without package_id".to_string())?;
        let package = package_name(package_id)?;
        let target = message
            .get("target")
            .ok_or_else(|| "compiler-artifact without target".to_string())?;
        let target_name = target
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let kinds = string_array(target.get("kind"));
        let features = string_array(message.get("features"));
        let executable = message
            .get("executable")
            .and_then(Value::as_str)
            .map(PathBuf::from);
        units.push(ArtifactUnit {
            package,
            target_name,
            kinds,
            features,
            executable,
        });
    }
    Ok(units)
}

fn string_array(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Cargo package ids end in `#<name>@<version>` for registry and path packages.
fn package_name(package_id: &str) -> Result<String, String> {
    let fragment = package_id
        .rsplit_once('#')
        .map_or(package_id, |(_, value)| value);
    let name = fragment
        .split_once('@')
        .map_or(fragment, |(value, _)| value);
    if name.is_empty() {
        Err(format!("cannot derive package name from {package_id}"))
    } else {
        Ok(name.to_string())
    }
}

pub fn analyze_artifacts(
    units: &[ArtifactUnit],
    requested: &[String],
) -> Result<BuildArtifacts, String> {
    let known = modules::known_ids()?;
    let packages: BTreeSet<String> = units.iter().map(|unit| unit.package.clone()).collect();
    core_dependency_check(&packages, requested)?;

    let mut server: Option<&ArtifactUnit> = None;
    for unit in units {
        if unit.package == "nanofaas-control-plane"
            && unit.target_name == "nanofaas-control-plane"
            && unit.kinds.iter().any(|kind| kind == "bin")
            && server.replace(unit).is_some()
        {
            return Err("Cargo reported more than one server binary artifact".into());
        }
    }
    let server = server.ok_or_else(|| {
        "Cargo did not report a nanofaas-control-plane binary artifact".to_string()
    })?;
    let server_binary = server
        .executable
        .clone()
        .ok_or_else(|| "server binary artifact has no executable path".to_string())?;

    let effective_modules: Vec<String> = server
        .features
        .iter()
        .filter(|feature| known.iter().any(|known| known == *feature))
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    modules::verify_effective(requested, &effective_modules)?;

    let mut dependency_features = BTreeSet::new();
    for unit in units {
        if unit.package == "nanofaas-control-plane" {
            continue;
        }
        for feature in &unit.features {
            dependency_features.insert(format!("{}/{}", unit.package, feature));
        }
    }
    let dependency_features: Vec<String> = dependency_features.into_iter().collect();
    let tls = if packages.contains("rustls")
        || dependency_features
            .iter()
            .any(|value| value == "reqwest/rustls")
    {
        "rustls".to_string()
    } else {
        "none".to_string()
    };

    Ok(BuildArtifacts {
        server_binary,
        effective_modules,
        dependency_features,
        tls,
    })
}

pub fn core_dependency_check(
    packages: &BTreeSet<String>,
    requested: &[String],
) -> Result<(), String> {
    let kubernetes_enabled = requested
        .iter()
        .any(|module| module == "k8s-deployment-provider");
    let containerd_enabled = requested
        .iter()
        .any(|module| module == "containerd-deployment-provider");
    let found: Vec<&str> = packages
        .iter()
        .filter(|package| {
            let name = package.as_str();
            let reviewed_containerd = matches!(
                name,
                "containerd-client" | "nanofaas-containerd-transport-probe"
            );
            FORBIDDEN_CORE_PACKAGES.contains(&name)
                || (reviewed_containerd && !containerd_enabled)
                || (name.starts_with("containerd-") && !reviewed_containerd)
                || (!kubernetes_enabled
                    && (PROVIDER_PACKAGES.contains(&name) || name.starts_with("kube-")))
        })
        .map(String::as_str)
        .collect();
    if found.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "server build must not include CLI/YAML/unselected-provider runtime crates: {}",
            found.join(", ")
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceState {
    pub commit: String,
    pub lockfile_sha256: String,
    pub dirty: bool,
}

/// Read distribution provenance. Nonignored untracked files can be build inputs
/// absent from HEAD and therefore make this tree dirty too. Ignored build output
/// does not invalidate source identity.
pub fn read_source_state(repo: &Path) -> Result<SourceState, String> {
    let commit = git_output(repo, &["rev-parse", "HEAD"])?;
    if commit.len() != 40 || !commit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!("git HEAD is not a full 40-character SHA: {commit}"));
    }
    let status = git_output(repo, &["status", "--porcelain", "--untracked-files=all"])?;
    let lockfile_sha256 = hash_file(&repo.join("Cargo.lock"))?;
    Ok(SourceState {
        commit,
        lockfile_sha256,
        dirty: !status.trim().is_empty(),
    })
}

pub fn verify_source_unchanged(before: &SourceState, after: &SourceState) -> Result<(), String> {
    if after.dirty {
        return Err("source tree became dirty during the build".into());
    }
    if before.commit != after.commit {
        return Err("git HEAD changed during the build".into());
    }
    if before.lockfile_sha256 != after.lockfile_sha256 {
        return Err("Cargo.lock changed during the build".into());
    }
    Ok(())
}

fn git_output(repo: &Path, args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .map_err(|error| format!("failed to run git: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// SHA-256 via `ring`, the existing cryptographic crate already in the
/// workspace lock. No handwritten digest is used.
pub fn hash_file(path: &Path) -> Result<String, String> {
    let bytes =
        fs::read(path).map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    Ok(hex(digest(&SHA256, &bytes).as_ref()))
}

fn hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push_str(&format!("{byte:02x}"));
    }
    output
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustcInfo {
    pub version: String,
    pub host: String,
}

pub fn rustc_info() -> Result<RustcInfo, String> {
    let output = Command::new("rustc")
        .arg("-vV")
        .output()
        .map_err(|error| format!("failed to run rustc: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "rustc -vV failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let version = text
        .lines()
        .find_map(|line| line.strip_prefix("release: "))
        .map(str::trim)
        .or_else(|| {
            text.lines()
                .next()
                .and_then(|line| line.strip_prefix("rustc "))
                .and_then(|line| line.split_whitespace().next())
        })
        .ok_or_else(|| "rustc -vV did not report a version".to_string())?
        .to_string();
    let host = text
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .map(str::trim)
        .ok_or_else(|| "rustc -vV did not report a host triple".to_string())?
        .to_string();
    Ok(RustcInfo { version, host })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildManifest {
    pub module_sources: Vec<Value>,
    /// Hash of the resolved lockfile used by Cargo in the isolated workspace.
    pub composition_lockfile_sha256: String,
    pub requested_modules: Vec<String>,
    pub effective_modules: Vec<String>,
    pub dependency_features: Vec<String>,
    pub source_commit: String,
    pub lockfile_sha256: String,
    pub target: String,
    pub rustc_version: String,
    pub profile: String,
    pub tls: String,
    pub binary_sha256: String,
}

impl BuildManifest {
    pub fn to_json(&self) -> Value {
        json!({
            "schemaVersion": 1,
            "requestedModules": self.requested_modules,
            "moduleSources": self.module_sources,
            "compositionLockfileSha256": self.composition_lockfile_sha256,
            "effectiveModules": self.effective_modules,
            "dependencyFeatures": self.dependency_features,
            "dependencyFeaturesScope": "compiler artifacts, including host/build dependencies; not a linked-runtime inventory",
            "sourceCommit": self.source_commit,
            "lockfileSha256": self.lockfile_sha256,
            "target": self.target,
            "rustcVersion": self.rustc_version,
            "profile": self.profile,
            "tls": self.tls,
            "binarySha256": self.binary_sha256,
        })
    }

    /// Compile-time identity passed to the server build. These values must
    /// agree with the manifest written for the same build.
    pub fn identity_environment(&self) -> Vec<(String, String)> {
        vec![
            (
                "NANOFAAS_BUILD_REVISION".to_string(),
                self.source_commit.clone(),
            ),
            ("NANOFAAS_BUILD_DIRTY".to_string(), "false".to_string()),
            (
                "NANOFAAS_BUILD_MODULES".to_string(),
                self.effective_modules.join(","),
            ),
        ]
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildOutcome {
    pub manifest_path: PathBuf,
    pub manifest: BuildManifest,
}

/// Require a new or empty output directory. Filenames alone do not prove
/// ownership, and replacing an existing binary before its manifest would leave
/// a mismatched pair if publishing the manifest fails.
pub fn preflight_output(output: &Path) -> Result<(), String> {
    if !output.exists() {
        return Ok(());
    }
    if !output.is_dir() {
        return Err(format!(
            "output path {} is not a directory",
            output.display()
        ));
    }
    ensure_empty_output(output, None)
}

fn ensure_empty_output(output: &Path, reserved: Option<&OsStr>) -> Result<(), String> {
    let entries =
        fs::read_dir(output).map_err(|error| format!("cannot read output directory: {error}"))?;
    for entry in entries {
        let entry = entry.map_err(|error| format!("cannot read output entry: {error}"))?;
        if Some(entry.file_name().as_os_str()) != reserved {
            return Err(
                "output directory must be new or empty; refusing to overwrite existing files"
                    .into(),
            );
        }
    }
    Ok(())
}

/// Publish a binary and then its manifest in a new or empty directory. Each
/// file uses an atomic rename; a failed write leaves no new manifest. An
/// exclusive staging directory protects concurrent writers of the same output.
pub fn write_artifact(
    output: &Path,
    mut manifest: BuildManifest,
    binary_source: &Path,
) -> Result<BuildOutcome, String> {
    let manifest_path = publish(output, "nanofaas-control-plane", binary_source, |path| {
        manifest.binary_sha256 = hash_file(path)?;
        Ok(manifest.to_json())
    })?;
    Ok(BuildOutcome {
        manifest_path,
        manifest,
    })
}

fn publish(
    output: &Path,
    name: &str,
    binary_source: &Path,
    describe: impl FnOnce(&Path) -> Result<Value, String>,
) -> Result<PathBuf, String> {
    fs::create_dir_all(output)
        .map_err(|error| format!("cannot create output directory: {error}"))?;
    let staging_name = OsStr::new(".nanofaas-artifact-staging");
    let staging = output.join(staging_name);
    fs::create_dir(&staging).map_err(|error| {
        format!(
            "cannot reserve artifact staging directory {}: {error}",
            staging.display()
        )
    })?;
    let binary_destination = output.join(name);
    let binary_temp = staging.join(name);
    let manifest_path = output.join("artifact-manifest.json");
    let manifest_temp = staging.join("artifact-manifest.json");

    let result = (|| -> Result<(), String> {
        // Preflight before Cargo is advisory. Only the reservation owner may
        // check the output, publish and clean up after a failed rename.
        ensure_empty_output(output, Some(staging_name))?;
        fs::copy(binary_source, &binary_temp).map_err(|error| {
            format!(
                "cannot copy binary from {}: {error}",
                binary_source.display()
            )
        })?;
        let bytes = serde_json::to_vec_pretty(&describe(&binary_temp)?)
            .map_err(|error| format!("cannot serialize manifest: {error}"))?;
        fs::write(&manifest_temp, bytes)
            .map_err(|error| format!("cannot write manifest: {error}"))?;
        fs::rename(&binary_temp, &binary_destination)
            .map_err(|error| format!("cannot publish binary: {error}"))?;
        if let Err(error) = fs::rename(&manifest_temp, &manifest_path) {
            let _ = fs::remove_file(&binary_destination);
            return Err(format!("cannot publish manifest: {error}"));
        }
        Ok(())
    })();

    if result.is_err() {
        let _ = fs::remove_file(&binary_temp);
        let _ = fs::remove_file(&manifest_temp);
    }
    let _ = fs::remove_dir(&staging);
    result?;
    Ok(manifest_path)
}

/// Keep Cargo's chosen storage root but give distribution builds a private
/// namespace per checkout and module set. Path-package fingerprints can
/// otherwise reuse a binary from another checkout with the same package name.
fn distribution_target_dir(repo: &Path, requested: &[String]) -> Result<PathBuf, String> {
    let output = Command::new("cargo")
        .current_dir(repo)
        .args(["metadata", "--locked", "--no-deps", "--format-version", "1"])
        .output()
        .map_err(|error| format!("failed to run cargo metadata: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "cargo metadata failed: {}",
            String::from_utf8_lossy(&output.stderr).trim(),
        ));
    }
    let metadata: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("invalid cargo metadata: {error}"))?;
    let target_root = metadata["target_directory"]
        .as_str()
        .ok_or("cargo metadata did not report a target directory")?;
    let checkout = repo
        .canonicalize()
        .map_err(|error| format!("cannot resolve checkout {}: {error}", repo.display()))?;
    let mut features: Vec<_> = requested.iter().map(String::as_str).collect();
    features.sort_unstable();
    let mut id = ring::digest::Context::new(&SHA256);
    id.update(checkout.as_os_str().as_encoded_bytes());
    id.update(b"\0");
    id.update(features.join(",").as_bytes());
    Ok(Path::new(target_root)
        .join("nanofaas-distribution")
        .join(hex(id.finish().as_ref())))
}

/// Run the server-only Cargo build with the exact module feature set and write
/// the artifact manifest. Validation and buildability are checked before any
/// Cargo invocation; provenance is checked before and after it.
pub fn run_build(
    requested: &[String],
    profile: Profile,
    output: &Path,
    repo: &Path,
) -> Result<BuildOutcome, String> {
    run_selected_build(
        &Selection::official(requested.to_vec()),
        profile,
        output,
        repo,
        None,
    )
}

pub fn run_selected_build(
    selection: &Selection,
    profile: Profile,
    output: &Path,
    repo: &Path,
    verified: Option<&SourceState>,
) -> Result<BuildOutcome, String> {
    let requested = &selection.ids;
    let official = selection.official_ids();
    modules::ensure_buildable(&official, &implemented_modules())?;
    let Compiled {
        units,
        rustc,
        before,
        composition_lockfile_sha256,
        _lock,
    } = compile(
        repo,
        output,
        selection,
        profile,
        "nanofaas-control-plane",
        selection.server_features(),
    )?;
    if let Some(expected) = verified {
        verify_source_unchanged(expected, &before)?;
    }
    let mut artifacts = analyze_artifacts(&units, &official)?;
    artifacts
        .effective_modules
        .extend(selection.external.keys().cloned());
    artifacts.effective_modules.sort();
    modules::verify_effective(requested, &artifacts.effective_modules)?;

    if !artifacts.server_binary.is_file() {
        return Err(format!(
            "Cargo reported a server binary that does not exist: {}",
            artifacts.server_binary.display()
        ));
    }

    let manifest = BuildManifest {
        module_sources: selection.sources(&before.commit),
        composition_lockfile_sha256,
        requested_modules: requested.to_vec(),
        effective_modules: artifacts.effective_modules,
        dependency_features: artifacts.dependency_features,
        source_commit: before.commit,
        lockfile_sha256: before.lockfile_sha256,
        target: rustc.host,
        rustc_version: rustc.version,
        profile: profile.as_str().to_string(),
        tls: artifacts.tls,
        binary_sha256: String::new(),
    };
    write_artifact(output, manifest, &artifacts.server_binary)
}

// Keep the build lock through publication, after Cargo releases its own lock.
struct Compiled {
    composition_lockfile_sha256: String,
    units: Vec<ArtifactUnit>,
    rustc: RustcInfo,
    before: SourceState,
    _lock: fs::File,
}

fn compile(
    repo: &Path,
    output: &Path,
    selection: &Selection,
    profile: Profile,
    package: &str,
    features: String,
) -> Result<Compiled, String> {
    let requested = &selection.ids;
    preflight_output(output)?;

    let before = read_source_state(repo)?;
    if before.dirty {
        return Err(
            "source tree is dirty; a distribution build requires a clean tree without nonignored untracked files".into(),
        );
    }
    let rustc = rustc_info()?;
    let target_dir = distribution_target_dir(repo, requested)?;
    fs::create_dir_all(&target_dir)
        .map_err(|error| format!("cannot create distribution target directory: {error}"))?;
    let build_lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(target_dir.join(".nanofaas-build-lock"))
        .map_err(|error| format!("cannot open distribution build lock: {error}"))?;
    // Cargo releases its lock before returning. Hold ours until the binary
    // and manifest have been published, including the provenance recheck.
    build_lock
        .lock()
        .map_err(|error| format!("cannot lock distribution build: {error}"))?;
    let build_dir_config = format!(
        "build.build-dir={}",
        serde_json::to_string(&target_dir)
            .map_err(|error| format!("cannot represent distribution target directory: {error}"))?,
    );

    let workspace = composition::Composition::selected(repo, selection)?;
    let mut command = Command::new("cargo");
    command
        .current_dir(workspace.path())
        .arg("build")
        .arg("-p")
        .arg(package)
        .arg("--locked")
        .arg("--no-default-features")
        .arg("--target-dir")
        .arg(&target_dir)
        .arg("--config")
        .arg(build_dir_config);
    if !features.is_empty() {
        command.arg("--features").arg(features);
    }
    command
        .arg("--target")
        .arg(&rustc.host)
        .arg("--profile")
        .arg(profile.cargo_name())
        .arg("--message-format=json-render-diagnostics")
        .env("NANOFAAS_BUILD_REVISION", &before.commit)
        .env("NANOFAAS_BUILD_DIRTY", "false")
        .env("NANOFAAS_BUILD_MODULES", requested.join(","));

    let cargo_output = command
        .output()
        .map_err(|error| format!("failed to run cargo: {error}"))?;
    if !cargo_output.status.success() {
        return Err(format!(
            "cargo build failed: {}",
            String::from_utf8_lossy(&cargo_output.stderr).trim()
        ));
    }

    let units = parse_artifact_json(&String::from_utf8_lossy(&cargo_output.stdout))?;
    workspace.verify_units(
        &units,
        if package == "nanofaas-cli" {
            "cli"
        } else {
            "server"
        },
    )?;
    verify_source_unchanged(&before, &read_source_state(repo)?)?;
    selection.check_sources()?;
    Ok(Compiled {
        composition_lockfile_sha256: hash_file(&workspace.path().join("Cargo.lock"))?,
        units,
        rustc,
        before,
        _lock: build_lock,
    })
}

/// Build the public CLI with exactly the selected public module features. The
/// CLI has its own artifact and package graph; it never links the server.
pub fn run_cli_build(
    requested: &[String],
    profile: Profile,
    output: &Path,
    repo: &Path,
) -> Result<PathBuf, String> {
    let selected = modules::validate(&requested.iter().map(String::as_str).collect::<Vec<_>>())?;
    run_selected_cli(&Selection::official(selected), profile, output, repo, None)
}

pub fn run_selected_cli(
    selection: &Selection,
    profile: Profile,
    output: &Path,
    repo: &Path,
    verified: Option<&SourceState>,
) -> Result<PathBuf, String> {
    let selected = &selection.ids;
    let features = modules::cli_features(&selection.official_ids())?;
    let build = compile(
        repo,
        output,
        selection,
        profile,
        "nanofaas-cli",
        features.join(","),
    )?;
    if let Some(expected) = verified {
        verify_source_unchanged(expected, &build.before)?;
    }
    let units = &build.units;
    let cli = units
        .iter()
        .find(|unit| {
            unit.package == "nanofaas-cli"
                && unit.target_name == "nanofaas"
                && unit.kinds.iter().any(|kind| kind == "bin")
        })
        .ok_or("Cargo did not report the nanofaas CLI executable")?;
    if let Some(unit) = units.iter().find(|unit| {
        matches!(
            unit.package.as_str(),
            "nanofaas-control-plane" | "nanofaas-execution-runtime" | "nanofaas-scheduler"
        )
    }) {
        return Err(format!("CLI build unexpectedly compiled {}", unit.package));
    }
    if cli.features.iter().collect::<BTreeSet<_>>() != features.iter().collect::<BTreeSet<_>>() {
        return Err(format!(
            "CLI feature mismatch: expected {features:?}, got {:?}",
            cli.features
        ));
    }
    let source = cli
        .executable
        .as_ref()
        .ok_or("CLI artifact has no executable path")?;
    publish(output, "nanofaas", source, |path| {
        Ok(json!({
            "schemaVersion":1, "artifact":"cli", "modules": selected, "features":features,
            "moduleSources":selection.sources(&build.before.commit),
            "compositionLockfileSha256":build.composition_lockfile_sha256,
            "sourceCommit":build.before.commit, "lockfileSha256": build.before.lockfile_sha256,
            "profile":profile.as_str(), "target":build.rustc.host, "rustcVersion":build.rustc.version,
            "binarySha256": hash_file(path)?,
            "binarySizeBytes": fs::metadata(path).map_err(|e|e.to_string())?.len()
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "nanofaas-xtask-{label}-{}-{}",
                std::process::id(),
                TEMP_COUNTER.fetch_add(1, Ordering::SeqCst)
            ));
            fs::create_dir_all(&path).expect("create temp directory");
            Self(path)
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

    fn artifact(
        package: &str,
        target_name: &str,
        kinds: &[&str],
        features: &[&str],
        executable: Option<&str>,
    ) -> String {
        json!({
            "reason": "compiler-artifact",
            "package_id": format!("registry+https://example.invalid#{package}@0.1.0"),
            "target": {"kind": kinds, "name": target_name},
            "features": features,
            "executable": executable,
        })
        .to_string()
    }

    fn server_artifact(features: &[&str]) -> String {
        artifact(
            "nanofaas-control-plane",
            "nanofaas-control-plane",
            &["bin"],
            features,
            Some("/tmp/nanofaas-control-plane"),
        )
    }

    #[test]
    fn selectors_are_exact_and_mutually_exclusive() {
        assert_eq!(
            resolve_selection(Some("core"), None).unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            resolve_selection(None, Some("build-metadata")).unwrap(),
            ["build-metadata"]
        );
        assert!(resolve_selection(Some("core"), Some("build-metadata")).is_err());
        assert!(resolve_selection(None, None).is_err());
        assert!(resolve_selection(None, Some("")).is_err());
        assert!(resolve_selection(Some("invented"), None).is_err());
    }

    #[test]
    fn java_default_and_independent_modules_are_buildable() {
        let modules = resolve_selection(Some("java-default"), None).unwrap();
        let (buildable, missing) = buildability(&modules);
        assert!(buildable);
        assert!(missing.is_empty());
        assert!(describe_selection(&modules).contains("buildable now: yes"));
        let async_queue = resolve_selection(None, Some("async-queue")).unwrap();
        assert_eq!(async_queue, ["async-queue"]);
        assert!(buildability(&async_queue).0);
        let sync_queue = resolve_selection(None, Some("sync-queue")).unwrap();
        assert_eq!(sync_queue, ["sync-queue"]);
        assert!(buildability(&sync_queue).0);
        let both = resolve_selection(None, Some("async-queue,sync-queue")).unwrap();
        assert_eq!(both, ["async-queue", "sync-queue"]);
        assert!(buildability(&both).0);
        let controller_async =
            resolve_selection(None, Some("async-queue,concurrency-control,forecasting")).unwrap();
        assert!(buildability(&controller_async).0);
        let controller_sync =
            resolve_selection(None, Some("sync-queue,concurrency-control,forecasting")).unwrap();
        assert!(buildability(&controller_sync).0);
        assert!(resolve_selection(None, Some("concurrency-control")).is_err());
        assert!(resolve_selection(None, Some("autoscaler")).is_err());
        let forecast = resolve_selection(None, Some("forecasting")).unwrap();
        assert_eq!(forecast, ["forecasting"]);
        assert!(buildability(&forecast).0);
        let p2p = resolve_selection(None, Some("p2p-discovery")).unwrap();
        assert_eq!(p2p, ["p2p-discovery"]);
        assert!(buildability(&p2p).0);
        assert!(resolve_selection(None, Some("forecasting-wasm")).is_err());
        assert!(
            resolve_selection(
                None,
                Some("k8s-deployment-provider,container-deployment-provider")
            )
            .is_err()
        );
    }

    #[test]
    fn known_descriptor_set_has_thirteen_modules() {
        let ids = modules::known_ids().unwrap();
        assert_eq!(ids.len(), 13);
        assert!(ids.contains(&"build-metadata".to_string()));
    }

    #[test]
    fn unimplemented_build_is_refused_before_cargo() {
        let modules = vec!["fixture-unimplemented-module".to_owned()];
        let output = TempDir::new("refusal");
        let missing_output = output.path().join("artifact");
        let error = run_build(
            &modules,
            Profile::Release,
            &missing_output,
            Path::new("/definitely/not/a/repository"),
        )
        .unwrap_err();
        assert!(error.contains("not implemented"), "{error}");
        assert!(
            !missing_output.exists(),
            "the refusal must happen before Cargo or output creation"
        );
    }

    #[test]
    fn effective_modules_come_from_the_server_artifact_only() {
        let stdout = [
            artifact("tokio", "tokio", &["lib"], &["rt", "net"], None),
            server_artifact(&["build-metadata"]),
        ]
        .join("\n");
        let units = parse_artifact_json(&stdout).unwrap();
        let artifacts = analyze_artifacts(&units, &["build-metadata".to_string()]).unwrap();
        assert_eq!(artifacts.effective_modules, ["build-metadata"]);
        assert_eq!(
            artifacts.server_binary,
            PathBuf::from("/tmp/nanofaas-control-plane")
        );
        assert_eq!(
            artifacts.dependency_features,
            ["tokio/net".to_string(), "tokio/rt".to_string()]
        );
    }

    #[test]
    fn effective_mismatch_is_an_error() {
        let stdout = server_artifact(&[]);
        let units = parse_artifact_json(&stdout).unwrap();
        assert!(analyze_artifacts(&units, &["build-metadata".to_string()]).is_err());
        let stdout = server_artifact(&["build-metadata"]);
        let units = parse_artifact_json(&stdout).unwrap();
        assert!(analyze_artifacts(&units, &[]).is_err());
    }

    #[test]
    fn accidental_default_module_is_rejected() {
        let stdout = server_artifact(&["default", "async-queue"]);
        let units = parse_artifact_json(&stdout).unwrap();
        assert!(analyze_artifacts(&units, &[]).is_err());
        let stdout = server_artifact(&["default"]);
        let units = parse_artifact_json(&stdout).unwrap();
        assert_eq!(
            analyze_artifacts(&units, &[]).unwrap().effective_modules,
            Vec::<String>::new()
        );
    }

    #[test]
    fn dependency_features_include_build_time_units_and_are_not_modules() {
        let stdout = [
            artifact(
                "proc-macro2",
                "build-script-build",
                &["custom-build"],
                &["default"],
                None,
            ),
            artifact("serde", "serde", &["lib"], &["derive", "std"], None),
            server_artifact(&["build-metadata"]),
        ]
        .join("\n");
        let units = parse_artifact_json(&stdout).unwrap();
        let artifacts = analyze_artifacts(&units, &["build-metadata".to_string()]).unwrap();
        assert!(
            artifacts
                .dependency_features
                .contains(&"proc-macro2/default".to_string())
        );
        assert!(
            artifacts
                .dependency_features
                .contains(&"serde/derive".to_string())
        );
        assert!(
            !artifacts
                .dependency_features
                .iter()
                .any(|value| value.starts_with("nanofaas-control-plane/"))
        );
        assert_eq!(artifacts.effective_modules, ["build-metadata"]);
    }

    #[test]
    fn cli_and_yaml_packages_are_refused_in_the_core_build() {
        for package in ["nanofaas-cli", "serde_yaml", "kube-client"] {
            let stdout = [
                artifact(package, package, &["lib"], &["default"], None),
                server_artifact(&[]),
            ]
            .join("\n");
            let units = parse_artifact_json(&stdout).unwrap();
            let error = analyze_artifacts(&units, &[]).unwrap_err();
            assert!(error.contains("must not include"), "{error}");
        }
    }

    #[test]
    fn only_the_selected_containerd_provider_allows_its_reviewed_packages() {
        let module = "containerd-deployment-provider";
        let requested = [module.to_string()];
        let transport = ["containerd-client", "nanofaas-containerd-transport-probe"];
        let mut packages: BTreeSet<_> = transport.into_iter().map(str::to_owned).collect();
        assert!(core_dependency_check(&packages, &requested).is_ok());
        for selection in [
            Vec::new(),
            vec!["container-deployment-provider".to_string()],
            vec!["k8s-deployment-provider".to_string()],
        ] {
            let error = core_dependency_check(&packages, &selection).unwrap_err();
            assert!(transport.into_iter().all(|package| error.contains(package)));
        }

        packages.insert("containerd-unreviewed".to_string());
        packages.insert("kube-client".to_string());
        let error = core_dependency_check(&packages, &requested).unwrap_err();
        assert!(error.contains("containerd-unreviewed") && error.contains("kube-client"));

        let compiler_output = [
            artifact(transport[0], transport[0], &["lib"], &[], None),
            artifact(transport[1], transport[1], &["lib"], &[], None),
            server_artifact(&[module, "containerd-backend"]),
        ]
        .join("\n");
        let units = parse_artifact_json(&compiler_output).unwrap();
        assert_eq!(
            analyze_artifacts(&units, &requested)
                .unwrap()
                .effective_modules,
            requested
        );
    }

    #[test]
    fn provider_build_allows_locked_kubernetes_packages_only() {
        let stdout = [
            artifact("kube", "kube", &["lib"], &["client"], None),
            artifact("kube-client", "kube-client", &["lib"], &["client"], None),
            artifact("k8s-openapi", "k8s-openapi", &["lib"], &["v1_33"], None),
            server_artifact(&["k8s-deployment-provider"]),
        ]
        .join("\n");
        let units = parse_artifact_json(&stdout).unwrap();
        let artifacts =
            analyze_artifacts(&units, &["k8s-deployment-provider".to_string()]).unwrap();
        assert_eq!(
            artifacts.effective_modules,
            ["k8s-deployment-provider".to_string()]
        );

        // A provider build still refuses unrelated runtime packages.
        let stdout = [
            artifact("kube", "kube", &["lib"], &["client"], None),
            artifact(
                "containerd-client",
                "containerd-client",
                &["lib"],
                &[],
                None,
            ),
            server_artifact(&["k8s-deployment-provider"]),
        ]
        .join("\n");
        let units = parse_artifact_json(&stdout).unwrap();
        let error =
            analyze_artifacts(&units, &["k8s-deployment-provider".to_string()]).unwrap_err();
        assert!(error.contains("containerd-client"), "{error}");
    }

    #[test]
    fn provider_packages_remain_forbidden_without_the_provider_module() {
        for package in ["kube", "kube-runtime", "k8s-openapi"] {
            for module in ["build-metadata", "container-deployment-provider"] {
                let stdout = [
                    artifact(package, package, &["lib"], &[], None),
                    server_artifact(&[module]),
                ]
                .join("\n");
                let units = parse_artifact_json(&stdout).unwrap();
                let error = analyze_artifacts(&units, &[module.to_string()]).unwrap_err();
                assert!(error.contains(package), "{error}");
            }
        }
    }

    #[test]
    fn tls_is_derived_from_actual_units() {
        let stdout = [
            artifact("rustls", "rustls", &["lib"], &["default"], None),
            server_artifact(&[]),
        ]
        .join("\n");
        let units = parse_artifact_json(&stdout).unwrap();
        assert_eq!(analyze_artifacts(&units, &[]).unwrap().tls, "rustls");

        let units = parse_artifact_json(&server_artifact(&[])).unwrap();
        assert_eq!(analyze_artifacts(&units, &[]).unwrap().tls, "none");
    }

    #[test]
    fn missing_server_binary_artifact_is_an_error() {
        let stdout = artifact("serde", "serde", &["lib"], &["std"], None);
        let units = parse_artifact_json(&stdout).unwrap();
        assert!(analyze_artifacts(&units, &[]).is_err());
    }

    #[test]
    fn sha256_uses_the_existing_crate_and_known_vectors() {
        let dir = TempDir::new("hash");
        let file = dir.path().join("hello");
        fs::write(&file, b"hello").unwrap();
        assert_eq!(
            hash_file(&file).unwrap(),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn manifest_identity_environment_agrees_with_manifest_fields() {
        let manifest = BuildManifest {
            module_sources: Selection::official(vec!["build-metadata".into()])
                .sources(&"a".repeat(40)),
            requested_modules: vec!["build-metadata".into()],
            effective_modules: vec!["build-metadata".into()],
            dependency_features: vec!["serde/std".into()],
            source_commit: "a".repeat(40),
            lockfile_sha256: "b".repeat(64),
            composition_lockfile_sha256: "d".repeat(64),
            target: "x86_64-unknown-linux-gnu".into(),
            rustc_version: "1.100.1".into(),
            profile: "release".into(),
            tls: "rustls".into(),
            binary_sha256: "c".repeat(64),
        };
        let env = manifest.identity_environment();
        assert_eq!(
            env,
            [
                ("NANOFAAS_BUILD_REVISION".to_string(), "a".repeat(40)),
                ("NANOFAAS_BUILD_DIRTY".to_string(), "false".to_string()),
                (
                    "NANOFAAS_BUILD_MODULES".to_string(),
                    "build-metadata".to_string()
                ),
            ]
        );
        let json = manifest.to_json();
        assert_eq!(json["schemaVersion"], 1);
        assert_eq!(json["compositionLockfileSha256"], "d".repeat(64));
        assert_eq!(
            json["moduleSources"][0]["version"],
            env!("CARGO_PKG_VERSION")
        );
        assert_eq!(json["moduleSources"][0]["revision"], "a".repeat(40));
        assert_eq!(json["sourceCommit"], "a".repeat(40));
        assert_eq!(json["effectiveModules"], json!(["build-metadata"]));
    }

    fn artifact_manifest() -> BuildManifest {
        BuildManifest {
            module_sources: vec![],
            requested_modules: vec![],
            effective_modules: vec![],
            dependency_features: vec![],
            source_commit: "a".repeat(40),
            lockfile_sha256: "b".repeat(64),
            composition_lockfile_sha256: "d".repeat(64),
            target: "x86_64-unknown-linux-gnu".into(),
            rustc_version: "1.100.1".into(),
            profile: "release".into(),
            tls: "rustls".into(),
            binary_sha256: String::new(),
        }
    }

    #[test]
    fn artifact_manifest_hashes_the_published_binary() {
        let source_dir = TempDir::new("source");
        let output = TempDir::new("output");
        let binary = source_dir.path().join("nanofaas-control-plane");
        fs::write(&binary, b"built-binary").unwrap();
        let manifest = artifact_manifest();
        let outcome = write_artifact(output.path(), manifest, &binary).unwrap();
        let published = output.path().join("nanofaas-control-plane");
        let expected = hash_file(&published).unwrap();
        assert_eq!(outcome.manifest.binary_sha256, expected);
        let written: Value =
            serde_json::from_slice(&fs::read(&outcome.manifest_path).unwrap()).unwrap();
        assert_eq!(written["binarySha256"], expected);
        assert_eq!(written["requestedModules"], json!([]));
        assert_eq!(written["effectiveModules"], json!([]));
    }

    #[test]
    fn concurrent_publication_keeps_one_consistent_artifact() {
        let source = TempDir::new("concurrent-source");
        let output = TempDir::new("concurrent-output");
        let ready = std::sync::Barrier::new(4);
        let attempts = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for id in 0..4 {
                let binary = source.path().join(format!("source-{id}"));
                fs::write(&binary, format!("binary {id}")).unwrap();
                let manifest = BuildManifest {
                    source_commit: format!("{id:040x}"),
                    ..artifact_manifest()
                };
                let (ready, output) = (&ready, output.path());
                workers.push(scope.spawn(move || {
                    ready.wait();
                    (id, write_artifact(output, manifest, &binary))
                }));
            }
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });
        let successful: Vec<_> = attempts
            .iter()
            .filter_map(|(id, result)| result.as_ref().ok().map(|outcome| (id, outcome)))
            .collect();
        assert_eq!(successful.len(), 1, "{attempts:?}");
        let (id, outcome) = successful[0];
        let published = output.path().join("nanofaas-control-plane");
        assert_eq!(
            fs::read_to_string(&published).unwrap(),
            format!("binary {id}")
        );
        assert_eq!(
            outcome.manifest.binary_sha256,
            hash_file(&published).unwrap()
        );
        let written: Value =
            serde_json::from_slice(&fs::read(&outcome.manifest_path).unwrap()).unwrap();
        assert_eq!(written, outcome.manifest.to_json());
        assert_eq!(fs::read_dir(output.path()).unwrap().count(), 2);
    }

    #[test]
    fn unowned_output_entries_are_not_deleted() {
        let source_dir = TempDir::new("source-unowned");
        let output = TempDir::new("output-unowned");
        let binary = source_dir.path().join("nanofaas-control-plane");
        fs::write(&binary, b"built").unwrap();
        let keep = output.path().join("keep.txt");
        fs::write(&keep, b"unowned").unwrap();
        let manifest = artifact_manifest();
        assert!(write_artifact(output.path(), manifest, &binary).is_err());
        assert_eq!(fs::read(&keep).unwrap(), b"unowned");
        assert!(!output.path().join("artifact-manifest.json").exists());
    }

    #[test]
    fn cli_features_exclude_server_only_modules() {
        assert_eq!(modules::cli_features(&[]).unwrap(), ["recipe"]);
        let selection =
            ["build-metadata", "container-deployment-provider", "offload"].map(String::from);
        assert_eq!(
            modules::cli_features(&selection).unwrap(),
            ["recipe", "build-metadata", "offload"]
        );
    }

    #[test]
    fn failed_staging_releases_the_output_for_a_retry() {
        let source = TempDir::new("retry-source");
        let output = TempDir::new("retry-output");
        let binary = source.path().join("binary");
        let error = write_artifact(output.path(), artifact_manifest(), &binary).unwrap_err();
        assert!(error.contains("cannot copy binary"), "{error}");
        assert_eq!(fs::read_dir(output.path()).unwrap().count(), 0);
        fs::write(&binary, b"retry succeeded").unwrap();
        assert!(write_artifact(output.path(), artifact_manifest(), &binary).is_ok());
    }

    #[test]
    fn profile_names_are_explicit() {
        assert_eq!(Profile::parse("release").unwrap(), Profile::Release);
        assert_eq!(Profile::parse("dev").unwrap(), Profile::Dev);
        assert!(Profile::parse("debug").is_err());
        assert!(Profile::parse("bogus").is_err());
    }

    fn git_fixture(label: &str) -> TempDir {
        let dir = TempDir::new(label);
        run_git(dir.path(), &["init", "-q"]);
        run_git(
            dir.path(),
            &["config", "user.email", "test@example.invalid"],
        );
        run_git(dir.path(), &["config", "user.name", "Test"]);
        fs::write(dir.path().join("Cargo.lock"), b"version = 3\n").unwrap();
        fs::write(dir.path().join("tracked.txt"), b"clean\n").unwrap();
        run_git(dir.path(), &["add", "."]);
        run_git(dir.path(), &["commit", "-q", "-m", "initial"]);
        dir
    }

    fn run_git(repo: &Path, args: &[&str]) {
        let output = Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(args)
            .output()
            .expect("run git");
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn clean_repository_provenance_is_recorded() {
        let repo = git_fixture("clean-repo");
        let state = read_source_state(repo.path()).unwrap();
        assert!(!state.dirty);
        assert_eq!(state.commit.len(), 40);
        assert_eq!(state.lockfile_sha256.len(), 64);
    }

    #[test]
    fn tracked_modification_is_dirty_and_refused() {
        let repo = git_fixture("dirty-repo");
        fs::write(repo.path().join("tracked.txt"), b"modified\n").unwrap();
        let state = read_source_state(repo.path()).unwrap();
        assert!(state.dirty);
        let output = TempDir::new("dirty-output").path().join("artifact");
        let error = run_build(&[], Profile::Release, &output, repo.path()).unwrap_err();
        assert!(error.contains("dirty"), "{error}");
        assert!(!output.exists());
    }

    #[test]
    fn source_changes_during_build_are_detected() {
        let repo = git_fixture("changed-repo");
        let before = read_source_state(repo.path()).unwrap();
        fs::write(repo.path().join("tracked.txt"), b"changed\n").unwrap();
        let after = read_source_state(repo.path()).unwrap();
        assert!(verify_source_unchanged(&before, &after).is_err());

        fs::write(repo.path().join("Cargo.lock"), b"version = 4\n").unwrap();
        let after_lock = read_source_state(repo.path()).unwrap();
        assert!(verify_source_unchanged(&before, &after_lock).is_err());
    }

    #[test]
    fn untracked_files_mark_a_build_dirty() {
        let repo = git_fixture("untracked-repo");
        fs::write(repo.path().join("scratch.txt"), b"scratch\n").unwrap();
        assert!(read_source_state(repo.path()).unwrap().dirty);
    }
}
