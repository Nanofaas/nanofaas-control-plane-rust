//! Assemble only the selected path dependencies, without touching either
//! checked-in Cargo manifest or lockfile. Optional path dependencies in the
//! original workspace would still require Cargo to open every module manifest.
use crate::selection::Selection;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use toml::Value;

pub(crate) struct Composition {
    root: PathBuf,
    temporary: bool,
    packages: Vec<String>,
    extra: Vec<(String, String)>,
}

#[cfg(unix)]
pub(crate) fn link(source: &Path, destination: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(source, destination)
}
#[cfg(windows)]
pub(crate) fn link(source: &Path, destination: &Path) -> io::Result<()> {
    if source.is_dir() {
        std::os::windows::fs::symlink_dir(source, destination)
    } else {
        fs::copy(source, destination).map(|_| ())
    }
}

impl Drop for Composition {
    fn drop(&mut self) {
        if self.temporary {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

impl Composition {
    pub fn path(&self) -> &Path {
        &self.root
    }

    #[cfg(test)]
    pub fn prepare(repo: &Path, ids: &[String]) -> Result<Self, String> {
        Self::selected(repo, &Selection::official(ids.to_vec()))
    }

    pub fn selected(repo: &Path, selection: &Selection) -> Result<Self, String> {
        selection.check_sources()?;
        let ids = selection.official_ids();
        let extra: Vec<_> = selection
            .external
            .iter()
            .map(|(id, m)| (id.clone(), m.package.clone()))
            .collect();
        let repo = repo.canonicalize().map_err(|e| e.to_string())?;
        let packages = ids;
        for id in &packages {
            if !repo
                .join("platform/modules")
                .join(id)
                .join("Cargo.toml")
                .is_file()
            {
                return Err(format!(
                    "Missing selected module platform/modules/{id}/Cargo.toml"
                ));
            }
        }
        if packages.is_empty() && extra.is_empty() {
            return Ok(Self {
                root: repo,
                temporary: false,
                extra,
                packages,
            });
        }
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let target = std::env::temp_dir();
        fs::create_dir_all(&target).map_err(|e| e.to_string())?;
        // Cargo resolves the workspace through its physical path. Use that same
        // path for external dependencies even when TMPDIR is a symlink.
        let target = target
            .canonicalize()
            .map_err(|e| format!("resolving temporary directory {}: {e}", target.display()))?;
        let root = loop {
            let path = target.join(format!(
                "nanofaas-recipe-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => break path,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.to_string()),
            }
        };
        let workspace = Self {
            root,
            temporary: true,
            extra,
            packages,
        };
        workspace
            .populate(&repo, selection)
            .map_err(|e| format!("creating Cargo composition: {e}"))?;
        // Seed the resolution from the pinned workspace. Only local modules
        // are added. All subsequent invocations enforce the resulting lock.
        let result = Command::new("cargo")
            .current_dir(&workspace.root)
            .args([
                "tree",
                "--offline",
                "--depth",
                "0",
                "-p",
                "nanofaas-control-plane",
            ])
            .output()
            .map_err(|e| e.to_string())?;
        if !result.status.success() {
            return Err(format!(
                "cannot resolve selected packages: {}",
                String::from_utf8_lossy(&result.stderr)
            ));
        }
        Ok(workspace)
    }

    fn populate(&self, repo: &Path, selection: &Selection) -> io::Result<()> {
        let root = &self.root;
        fs::create_dir_all(root.join("platform/modules"))?;
        fs::create_dir_all(root.join("platform/control-plane"))?;
        fs::create_dir_all(root.join("crates"))?;
        for file in ["Cargo.toml", "Cargo.lock"] {
            fs::copy(repo.join(file), root.join(file))?;
        }
        for item in [
            "xtask",
            "platform/control-plane/core",
            "platform/libs",
            "crates/protocol",
            "crates/scalecube-wire",
            "tools",
            "tests",
            "scripts",
            "recipes",
            "docs",
            "rust-toolchain.toml",
        ] {
            if repo.join(item).exists() {
                link(&repo.join(item), &root.join(item))?;
            }
        }
        for id in &self.packages {
            let relative = Path::new("platform/modules").join(id);
            link(&repo.join(&relative), &root.join(&relative))?;
        }
        crate::external::project(selection, repo, root)?;
        // The application directory belongs to this composition. Linking its
        // parent would route manifest and generated source writes into the checkout.
        for (host, side, modules_path) in [
            ("platform/control-plane/app", "server", "../../modules"),
            ("crates/cli", "cli", "../../platform/modules"),
        ] {
            let source = repo.join(host);
            let dir = root.join(host);
            fs::create_dir(&dir)?;
            for item in ["src", "build.rs", "build_support", "assets", "tests"] {
                if source.join(item).exists() {
                    link(&source.join(item), &dir.join(item))?;
                }
            }
            let manifest_path = source.join("Cargo.toml");
            let mut manifest: Value = fs::read_to_string(&manifest_path)
                .and_then(|contents| toml::from_str(&contents).map_err(io::Error::other))
                .map_err(|error| {
                    io::Error::other(format!("{}: {error}", manifest_path.display()))
                })?;
            let mut cli_checks = String::new();
            for id in &self.packages {
                let name = format!("nanofaas-{id}");
                if side == "cli" {
                    let source = root
                        .join("platform/modules")
                        .join(id)
                        .join("module.properties");
                    let descriptor =
                        crate::modules::parse_descriptor(id, &fs::read_to_string(source)?)
                            .map_err(io::Error::other)?;
                    if !descriptor.cli {
                        let library = name.replace('-', "_");
                        cli_checks.push_str(&format!("const _: () = assert!({library}::cli::COMMANDS.is_empty(), \"{id} registers commands despite cli=false\");\n"));
                    }
                }
                let mut dep = toml::Table::new();
                dep.insert("path".into(), Value::String(format!("{modules_path}/{id}")));
                dep.insert(
                    "version".into(),
                    Value::String(format!("={}", env!("CARGO_PKG_VERSION"))),
                );
                dep.insert("default-features".into(), Value::Boolean(false));
                dep.insert(
                    "features".into(),
                    Value::Array(vec![Value::String(side.into())]),
                );
                if id == "runtime-config" && side == "server" {
                    for feature in ["sync-queue", "forecasting"] {
                        manifest["features"][feature]
                            .as_array_mut()
                            .unwrap()
                            .push(Value::String(format!("nanofaas-runtime-config/{feature}")));
                    }
                }
                if id == "sync-queue" && side == "server" {
                    manifest["features"]["runtime-config"]
                        .as_array_mut()
                        .unwrap()
                        .push(Value::String("nanofaas-sync-queue/runtime-config".into()));
                }
                if id == "forecasting" && side == "server" {
                    for feature in ["runtime-config", "forecasting-wasm"] {
                        manifest["features"][feature]
                            .as_array_mut()
                            .unwrap()
                            .push(Value::String(format!("nanofaas-forecasting/{feature}")));
                    }
                }
                if side == "server" {
                    let source = root.join("platform/modules").join(id).join("Cargo.toml");
                    let package: Value =
                        toml::from_str(&fs::read_to_string(source)?).map_err(io::Error::other)?;
                    if package
                        .get("features")
                        .and_then(|f| f.get("test-support"))
                        .is_some()
                    {
                        let mut test_dep = dep.clone();
                        test_dep.insert(
                            "features".into(),
                            Value::Array(vec![Value::String("test-support".into())]),
                        );
                        manifest["dev-dependencies"]
                            .as_table_mut()
                            .unwrap()
                            .insert(name.clone(), Value::Table(test_dep));
                    }
                }
                manifest["dependencies"]
                    .as_table_mut()
                    .unwrap()
                    .insert(name, Value::Table(dep));
            }
            crate::external::bind(
                selection,
                &dir,
                side,
                modules_path,
                &mut manifest,
                &mut cli_checks,
            )?;
            fs::write(
                dir.join("Cargo.toml"),
                toml::to_string(&manifest).map_err(io::Error::other)?,
            )?;
            if side == "cli" {
                fs::write(dir.join(".cli-checks.rs"), cli_checks)?;
            }
            fs::write(dir.join(".selected-modules"), self.packages.join("\n"))?;
        }
        Ok(())
    }

    pub fn verify_units(&self, units: &[crate::ArtifactUnit], side: &str) -> Result<(), String> {
        let packages = self
            .packages
            .iter()
            .map(|id| (id.clone(), format!("nanofaas-{id}")));
        for (id, name) in packages.chain(self.extra.iter().cloned()) {
            if !units.iter().any(|u| {
                u.package == name
                    && u.kinds.iter().any(|k| k == "lib")
                    && u.features.iter().any(|f| f == side)
                    && !u.features.iter().any(|f| f == "test-support")
                    && !u
                        .features
                        .iter()
                        .any(|f| f == if side == "server" { "cli" } else { "server" })
            }) {
                return Err(format!("{id}: missing or mixed {side} Cargo artifact"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core_build() -> &'static (Vec<crate::ArtifactUnit>, String) {
        use std::sync::OnceLock;

        static BUILD: OnceLock<(Vec<crate::ArtifactUnit>, String)> = OnceLock::new();
        BUILD.get_or_init(|| {
            let repo = crate::modules::repository_root().unwrap();
            let output = Command::new("cargo")
                .current_dir(repo)
                .args([
                    "check",
                    "--offline",
                    "--locked",
                    "-p",
                    "nanofaas-control-plane",
                    "--bin",
                    "nanofaas-control-plane",
                    "--no-default-features",
                    "--message-format=json",
                ])
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stderr),
                String::from_utf8_lossy(&output.stdout)
            );
            let stdout = String::from_utf8(output.stdout).unwrap();
            let units = crate::parse_artifact_json(&stdout).unwrap();
            let artifacts: Vec<serde_json::Value> = stdout
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .filter(|message: &serde_json::Value| message["reason"] == "compiler-artifact")
                .collect();
            // Locate this invocation's dependency files via its own .rmeta outputs.
            // Globbing the target directory would include other feature selections.
            let mut sources = String::new();
            for name in [
                "nanofaas_core_api",
                "nanofaas_execution_runtime",
                "nanofaas_control_plane",
            ] {
                let metadata = artifacts
                    .iter()
                    .filter(|message| message["target"]["name"] == name)
                    .flat_map(|message| message["filenames"].as_array().unwrap())
                    .filter_map(serde_json::Value::as_str)
                    .map(Path::new)
                    .find(|path| path.extension().is_some_and(|ext| ext == "rmeta"))
                    .unwrap_or_else(|| panic!("missing metadata for {name}"));
                let stem = metadata.file_stem().unwrap().to_str().unwrap();
                let stem = stem.strip_prefix("lib").unwrap();
                let dep_info = metadata.with_file_name(format!("{stem}.d"));
                sources.push_str(&fs::read_to_string(dep_info).unwrap());
            }
            (units, sources)
        })
    }

    #[test]
    fn core_excludes_forecasting_math() {
        let (units, sources) = core_build();
        assert!(
            !units
                .iter()
                .any(|unit| unit.package == "nanofaas-forecasting-math")
        );
        assert!(!sources.contains("/holt.rs"), "core compiles Holt source");
    }

    #[test]
    fn core_excludes_provider_helpers() {
        let (_, sources) = core_build();
        let included: Vec<_> = ["/container_env.rs", "/cpu_quantity.rs"]
            .into_iter()
            .filter(|file| sources.contains(file))
            .collect();
        assert!(included.is_empty(), "core compiles {included:?}");
    }

    #[test]
    fn composed_forecasting_uses_shared_math() {
        let repo = crate::modules::repository_root().unwrap();
        let modules = [
            "async-queue",
            "concurrency-control",
            "forecasting",
            "forecasting-wasm",
        ]
        .map(String::from);
        let workspace = Composition::prepare(&repo, &modules).unwrap();
        let mut command = Command::new("cargo");
        if std::env::var_os("CARGO_TARGET_DIR").is_none() {
            command.env("CARGO_TARGET_DIR", repo.join("target/isolation"));
        }
        let output = command
            .current_dir(workspace.path())
            .args([
                "check",
                "--offline",
                "--locked",
                "-p",
                "nanofaas-control-plane",
                "--no-default-features",
                "--features",
                &modules.join(","),
                "--message-format=json-render-diagnostics",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let units = crate::parse_artifact_json(&String::from_utf8(output.stdout).unwrap()).unwrap();
        workspace.verify_units(&units, "server").unwrap();
        assert_eq!(
            units
                .iter()
                .filter(|unit| unit.package == "nanofaas-forecasting-math")
                .count(),
            1
        );
    }

    #[test]
    fn external_queue_uses_one_shared_engine() {
        let repo = crate::modules::repository_root().unwrap();
        let file = repo.join("recipes/external-queue.yaml");
        let recipe: serde_yaml::Value = serde_yaml::from_slice(&fs::read(&file).unwrap()).unwrap();
        let entries: Vec<crate::selection::Entry> =
            serde_yaml::from_value(recipe["controlPlane"]["modules"].clone()).unwrap();
        let selection = Selection::resolve(&entries, &file).unwrap();
        let workspace = Composition::selected(&repo, &selection).unwrap();
        let output = Command::new("cargo")
            .current_dir(workspace.path())
            .args([
                "tree",
                "--offline",
                "--locked",
                "--edges",
                "normal",
                "--prefix",
                "none",
                "--format",
                "{p}",
                "-p",
                "nanofaas-control-plane",
                "--no-default-features",
                "--features",
                &selection.server_features(),
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let graph = String::from_utf8(output.stdout).unwrap();
        assert_eq!(
            graph
                .lines()
                .filter(|l| l.starts_with("nanofaas-scheduler "))
                .count(),
            1
        );
        assert!(graph.contains("nanofaas-redis-queue "));
        assert!(!graph.contains("nanofaas-async-queue "));
        assert!(!graph.contains("nanofaas-sync-queue "));
    }

    #[test]
    fn cli_admin_excludes_execution_runtime() {
        let repo = crate::modules::repository_root().unwrap();
        let recipe: serde_yaml::Value =
            serde_yaml::from_str(include_str!("../../recipes/cli-admin.yaml")).unwrap();
        let modules: Vec<String> =
            serde_yaml::from_value(recipe["controlPlane"]["modules"].clone()).unwrap();
        let workspace = Composition::prepare(&repo, &modules).unwrap();
        let features = crate::modules::cli_features(&modules).unwrap().join(",");
        let result = Command::new("cargo")
            .current_dir(workspace.path())
            .args([
                "tree",
                "--locked",
                "--offline",
                "--edges",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}",
                "-p",
                "nanofaas-cli",
                "--no-default-features",
                "--features",
                &features,
            ])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let tree = String::from_utf8(result.stdout).unwrap();
        let packages: std::collections::BTreeSet<_> = tree
            .lines()
            .filter_map(|line| line.split_whitespace().next())
            .filter(|name| name.starts_with("nanofaas-"))
            .collect();
        for required in [
            "nanofaas-async-queue",
            "nanofaas-sync-queue",
            "nanofaas-runtime-config",
        ] {
            assert!(packages.contains(required), "missing {required} in {tree}");
        }
        for forbidden in [
            "nanofaas-execution-runtime",
            "nanofaas-control-plane",
            "nanofaas-scheduler",
        ] {
            assert!(
                !packages.contains(forbidden),
                "unexpected {forbidden} in {tree}"
            );
        }
    }

    #[test]
    fn composed_queues_compile_in_both_hosts() {
        let repo = crate::modules::repository_root().unwrap();
        let ids = ["async-queue", "sync-queue", "runtime-config"].map(String::from);
        let workspace = Composition::prepare(&repo, &ids).unwrap();
        for (host, features) in [
            (
                "nanofaas-cli",
                "recipe,async-queue,sync-queue,runtime-config",
            ),
            (
                "nanofaas-control-plane",
                "async-queue,sync-queue,runtime-config",
            ),
        ] {
            let mut command = Command::new("cargo");
            if std::env::var_os("CARGO_TARGET_DIR").is_none() {
                command.env("CARGO_TARGET_DIR", repo.join("target/isolation"));
            }
            let result = command
                .current_dir(workspace.path())
                .args([
                    "check",
                    "--offline",
                    "--locked",
                    "-p",
                    host,
                    "--no-default-features",
                    "--features",
                    features,
                ])
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
        }
    }

    #[test]
    fn composed_workspace_uses_relocated_hosts() {
        let repo = crate::modules::repository_root().unwrap();
        let selection = Selection::official(vec!["async-queue".into()]);
        let workspace = Composition::selected(&repo, &selection).unwrap();
        assert_relocated_hosts(&workspace);

        #[cfg(unix)]
        {
            // Resolve the repository through a temporary symbolic alias.
            let alias = workspace.path().join("source-alias");
            std::os::unix::fs::symlink(repo, &alias).unwrap();
            let workspace = Composition::selected(&alias, &selection).unwrap();
            assert_relocated_hosts(&workspace);
        }
    }

    fn assert_relocated_hosts(workspace: &Composition) {
        let metadata = Command::new("cargo")
            .current_dir(workspace.path())
            .args(["metadata", "--locked", "--offline", "--format-version", "1"])
            .output()
            .unwrap();
        assert!(
            metadata.status.success(),
            "{}",
            String::from_utf8_lossy(&metadata.stderr)
        );
        let metadata: serde_json::Value = serde_json::from_slice(&metadata.stdout).unwrap();
        let packages = metadata["packages"].as_array().unwrap();
        for (name, relative) in [
            ("nanofaas-control-plane", "platform/control-plane/app"),
            ("nanofaas-cli", "crates/cli"),
            ("nanofaas-core-api", "platform/control-plane/core/core-api"),
            (
                "nanofaas-core-services",
                "platform/control-plane/core/core-services",
            ),
            (
                "nanofaas-execution-runtime",
                "platform/control-plane/core/execution-runtime",
            ),
        ] {
            let manifest = packages
                .iter()
                .find(|package| package["name"] == name)
                .unwrap()["manifest_path"]
                .as_str()
                .unwrap();
            assert_eq!(
                Path::new(manifest),
                workspace.path().join(relative).join("Cargo.toml")
            );
        }
        assert!(
            packages
                .iter()
                .any(|package| package["name"] == "nanofaas-async-queue")
        );
        assert!(
            !packages
                .iter()
                .any(|package| package["name"] == "nanofaas-sync-queue")
        );
        assert!(
            !workspace
                .path()
                .join("platform/modules/sync-queue")
                .exists()
        );
    }

    #[test]
    fn composition_does_not_modify_source_manifest() {
        let repo = crate::modules::repository_root().unwrap();
        let server = "platform/control-plane/app/Cargo.toml";
        let cli = "crates/cli/Cargo.toml";
        let checkout = Composition::prepare(&repo, &["async-queue".into()]).unwrap();
        let source = [
            repo.join(server),
            repo.join(cli),
            repo.join("Cargo.toml"),
            repo.join("Cargo.lock"),
        ];
        let before = source
            .each_ref()
            .map(|path| crate::hash_file(path).unwrap());
        let selection = Selection::official(vec!["async-queue".into()]);
        let workspace = Composition::selected(&repo, &selection).unwrap();
        assert_ne!(
            before[0],
            crate::hash_file(&workspace.path().join(server)).unwrap()
        );
        assert_eq!(
            before,
            source
                .each_ref()
                .map(|path| crate::hash_file(path).unwrap())
        );

        // Fail while reading the CLI manifest, after rendering the server manifest.
        // The temporary checkout has real host manifests that the failure could overwrite.
        let invalid = checkout.path().join(cli);
        fs::write(invalid, "malformed cargo manifest").unwrap();
        let fixture_manifest = checkout.path().join(server);
        fs::copy(&source[0], &fixture_manifest).unwrap();
        let fixture_before = crate::hash_file(&fixture_manifest).unwrap();
        let error = Composition::selected(checkout.path(), &selection)
            .err()
            .unwrap();
        assert!(error.contains("crates/cli/Cargo.toml"), "{error}");
        assert_eq!(fixture_before, crate::hash_file(&fixture_manifest).unwrap());
        assert_eq!(
            before,
            source
                .each_ref()
                .map(|path| crate::hash_file(path).unwrap())
        );
    }

    #[test]
    fn selected_packages_are_real_separate_dependencies() {
        let repo = crate::modules::repository_root().unwrap();
        let original = crate::hash_file(&repo.join("Cargo.lock")).unwrap();
        let workspace = Composition::prepare(&repo, &["async-queue".to_owned()]).unwrap();
        assert_eq!(workspace.path(), workspace.path().canonicalize().unwrap());
        assert!(
            !workspace
                .path()
                .join("platform/modules/sync-queue")
                .exists()
        );
        for (package, side, other) in [
            ("nanofaas-cli", "cli", "server"),
            ("nanofaas-control-plane", "server", "cli"),
        ] {
            let result = Command::new("cargo")
                .current_dir(workspace.path())
                .args([
                    "tree",
                    "--locked",
                    "--offline",
                    "--edges",
                    "normal,build",
                    "--format",
                    "{p}:{f}",
                    "-p",
                    package,
                    "--features",
                    "async-queue",
                ])
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            let text = String::from_utf8_lossy(&result.stdout);
            let unit = text
                .lines()
                .find(|line| line.contains("nanofaas-async-queue v"))
                .unwrap();
            assert!(
                unit.contains(&format!(":{side}")) && !unit.contains(&format!(":{other}")),
                "{unit}"
            );
            assert!(!text.contains("nanofaas-sync-queue v"));
        }
        assert_eq!(
            original,
            crate::hash_file(&repo.join("Cargo.lock")).unwrap()
        );
    }
}
