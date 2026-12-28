use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalModule {
    pub id: String,
    pub version: String,
    pub path: Option<PathBuf>,
    pub git: Option<String>,
    pub rev: Option<String>,
    pub registry: Option<String>,
    pub package: Option<String>,
    pub subdir: Option<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSource {
    pub root: PathBuf,
    pub origin: String,
    pub fingerprint: String,
}

/// A module comes from exactly one place, with the fields of that place only.
fn check_source(spec: &ExternalModule) -> Result<(), String> {
    validate_version(&spec.version)?;
    let selectors = usize::from(spec.path.is_some())
        + usize::from(spec.git.is_some())
        + usize::from(spec.registry.is_some());
    if selectors != 1 {
        return Err("specify exactly one of path, git, or registry".into());
    }
    if spec.git.is_some() != spec.rev.is_some() {
        return Err("git and rev must be specified together".into());
    }
    if let Some(rev) = &spec.rev
        && (rev.len() != 40 || !rev.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return Err("Git rev must be a full 40-character commit hash".into());
    }
    if spec.registry.is_some() && spec.package.is_none() {
        return Err("registry sources must specify a package".into());
    }
    if spec.path.is_some() && spec.rev.is_some() {
        return Err("path sources cannot specify rev".into());
    }
    if spec.path.is_some() && spec.subdir.is_some() {
        return Err("path sources cannot specify subdir".into());
    }
    if spec.registry.is_some() && spec.subdir.is_some() {
        return Err("registry sources cannot specify subdir".into());
    }
    Ok(())
}

fn resolve_local(
    spec: &ExternalModule,
    path: &Path,
    recipe_dir: &Path,
) -> Result<ResolvedSource, String> {
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        recipe_dir.join(path)
    };
    let root = fs::canonicalize(&candidate).map_err(|error| {
        format!(
            "cannot resolve local source {}: {error}",
            candidate.display()
        )
    })?;
    if !root.is_dir() {
        return Err(format!(
            "local source is not a directory: {}",
            root.display()
        ));
    }
    reject_symlinks_outside(&root)?;
    verify_package(&root, spec.package.as_deref(), &spec.version)?;
    let fingerprint = content_fingerprint(&root)?;
    Ok(ResolvedSource {
        origin: root.display().to_string(),
        root,
        fingerprint,
    })
}

/// Resolve one selected external module. Cargo does the actual Git and registry
/// resolution, so configured private registries and Cargo credentials keep
/// using Cargo's normal credential providers.
pub fn resolve(
    spec: &ExternalModule,
    recipe_dir: &Path,
    cache: &Path,
) -> Result<ResolvedSource, String> {
    check_source(spec)?;
    if let Some(path) = &spec.path {
        return resolve_local(spec, path, recipe_dir);
    }

    let (manifest, temp) = cargo_manifest(spec, cache)?;
    let mut cargo = Command::new("cargo");
    cargo
        .args(["metadata", "--format-version", "1", "--manifest-path"])
        .arg(&manifest)
        .current_dir(recipe_dir);
    #[cfg(test)]
    if spec
        .git
        .as_deref()
        .is_some_and(|url| url.starts_with("file://"))
    {
        // The resolver is local, so allow Cargo to fetch this fixture even when
        // the outer `cargo test --offline` process set the offline environment.
        cargo.env("CARGO_NET_OFFLINE", "false");
    }
    let metadata = cargo.output();
    let _ = fs::remove_dir_all(&temp);
    let metadata = metadata.map_err(|_| "failed to run cargo metadata".to_owned())?;
    if !metadata.status.success() {
        return Err(format!(
            "Cargo could not resolve external package {} at exact version {} ({})",
            spec.id,
            spec.version,
            cargo_failure_category(&String::from_utf8_lossy(&metadata.stderr))
        ));
    }
    let document: serde_json::Value = serde_json::from_slice(&metadata.stdout)
        .map_err(|error| format!("invalid cargo metadata response: {error}"))?;
    let expected_package = spec.package.as_deref().unwrap_or(&spec.id);
    let package = direct_dependency_package(&document, &spec.id, expected_package, &spec.version)?;
    let manifest_path = package["manifest_path"]
        .as_str()
        .ok_or_else(|| "Cargo metadata package has no manifest_path".to_owned())?;
    let source_root = Path::new(manifest_path)
        .parent()
        .ok_or_else(|| "Cargo metadata returned an invalid package manifest path".to_owned())?;
    let source_root = fs::canonicalize(source_root)
        .map_err(|error| format!("cannot canonicalize resolved Cargo source: {error}"))?;
    let (selected_root, revision) = if spec.git.is_some() {
        let git_root = git_output(&source_root, &["rev-parse", "--show-toplevel"])?;
        let git_root = fs::canonicalize(git_root.trim())
            .map_err(|_| "Cargo's Git checkout has no valid repository root".to_owned())?;
        let revision = git_output(&source_root, &["rev-parse", "HEAD"])?;
        let revision = revision.trim().to_owned();
        let expected = spec.rev.as_deref().unwrap_or_default();
        if !revision.starts_with(expected) {
            return Err(format!(
                "Cargo resolved a different Git revision for package {}",
                spec.id
            ));
        }
        let selected = if let Some(subdir) = &spec.subdir {
            validate_relative_subdir(subdir)?;
            git_root.join(subdir)
        } else {
            git_root.clone()
        };
        let selected = fs::canonicalize(&selected).map_err(|_| {
            format!(
                "Git source for {} has no declared module directory",
                spec.id
            )
        })?;
        if !selected.starts_with(&git_root) {
            return Err("Git subdir resolves outside the repository".into());
        }
        let cargo_package_root = fs::canonicalize(Path::new(manifest_path).parent().unwrap())
            .map_err(|_| "Cargo returned an invalid Git package directory".to_owned())?;
        if cargo_package_root != selected {
            return Err(format!(
                "Cargo's Git package directory does not match the declared source for {}",
                spec.id
            ));
        }
        (selected, Some(revision))
    } else {
        (source_root, None)
    };
    if !selected_root.is_dir() {
        return Err(format!(
            "resolved module root is not a directory: {}",
            selected_root.display()
        ));
    }
    reject_symlinks_outside(&selected_root)?;
    verify_package(&selected_root, spec.package.as_deref(), &spec.version)?;
    let mut fingerprint = content_fingerprint(&selected_root)?;
    let origin = if let Some(git) = &spec.git {
        let revision = revision.as_deref().unwrap_or_default();
        let mut commit_context = Context::new(&SHA256);
        commit_context.update(fingerprint.as_bytes());
        commit_context.update(revision.as_bytes());
        fingerprint = hex(commit_context.finish().as_ref());
        let mut origin = redact_git_url(git);
        if let Some(subdir) = &spec.subdir {
            origin.push('#');
            origin.push_str(&subdir.to_string_lossy());
        }
        origin
    } else {
        format!(
            "{}/{}",
            spec.registry.as_deref().unwrap_or(""),
            expected_package
        )
    };

    Ok(ResolvedSource {
        root: selected_root,
        origin,
        fingerprint,
    })
}

/// Select the package Cargo bound to the resolver's one direct dependency.
/// Package name/version alone are not unique when two registries provide the
/// same release under distinct Cargo source IDs.
fn direct_dependency_package<'a>(
    document: &'a serde_json::Value,
    dependency_alias: &str,
    expected_name: &str,
    expected_version: &str,
) -> Result<&'a serde_json::Value, String> {
    let resolved = &document["resolve"];
    let root_id = resolved["root"]
        .as_str()
        .ok_or_else(|| "Cargo metadata has no resolver root".to_owned())?;
    // The disposable resolver has exactly one direct dependency. Its opaque
    // package ID preserves Cargo's registry or Git source, including the rev.
    let dependencies = resolved["nodes"]
        .as_array()
        .and_then(|nodes| {
            nodes
                .iter()
                .find(|node| node["id"].as_str() == Some(root_id))
        })
        .and_then(|root| root["dependencies"].as_array())
        .ok_or_else(|| "Cargo metadata has no resolved root dependencies".to_owned())?;
    let [dependency] = dependencies.as_slice() else {
        return Err(format!(
            "Expected exactly one direct Cargo dependency for {dependency_alias}"
        ));
    };
    let package = document["packages"]
        .as_array()
        .and_then(|packages| packages.iter().find(|package| package["id"] == *dependency))
        .ok_or_else(|| format!("Cargo did not resolve direct dependency {dependency_alias}"))?;
    if package["name"].as_str() != Some(expected_name)
        || package["version"].as_str() != Some(expected_version)
    {
        return Err(format!(
            "Cargo resolved direct dependency {dependency_alias} to an unexpected package"
        ));
    }
    Ok(package)
}

fn cargo_failure_category(stderr: &str) -> &'static str {
    if stderr.contains("offline mode") {
        "offline mode is active"
    } else if stderr.contains("no matching package")
        || stderr.contains("failed to select a version")
    {
        "package was not found"
    } else if stderr.contains("failed to parse manifest")
        || stderr.contains("invalid type")
        || stderr.contains("no targets specified")
    {
        "temporary manifest is invalid"
    } else if stderr.contains("failed to clone")
        || stderr.contains("unable to update")
        || stderr.contains("failed to fetch")
        || stderr.contains("failed to get")
    {
        "source could not be fetched"
    } else if stderr.contains("workspace") {
        "workspace is invalid"
    } else if stderr.contains("version") {
        "version requirement was not satisfied"
    } else {
        "Cargo reported a resolution error"
    }
}

fn validate_version(version: &str) -> Result<(), String> {
    semver::Version::parse(version)
        .map(|_| ())
        .map_err(|error| format!("version must be an exact semantic version: {error}"))
}

fn cargo_manifest(spec: &ExternalModule, cache: &Path) -> Result<(PathBuf, PathBuf), String> {
    let number = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
    let temp = cache
        .join("external-resolution")
        .join(format!("{}-{number}", std::process::id()));
    fs::create_dir_all(&temp)
        .map_err(|error| format!("cannot create Cargo resolution directory: {error}"))?;
    let package_name = spec.package.as_deref().unwrap_or(&spec.id);
    let mut dependency = toml::map::Map::new();
    dependency.insert(
        "version".into(),
        toml::Value::String(format!("={}", spec.version)),
    );
    if let Some(git) = &spec.git {
        dependency.insert("git".into(), toml::Value::String(git.clone()));
        dependency.insert(
            "rev".into(),
            toml::Value::String(spec.rev.clone().unwrap_or_default()),
        );
        dependency.insert("package".into(), toml::Value::String(package_name.into()));
    }
    if let Some(registry) = &spec.registry {
        if registry != "crates-io" {
            dependency.insert("registry".into(), toml::Value::String(registry.clone()));
        }
        dependency.insert("package".into(), toml::Value::String(package_name.into()));
    }
    let mut dependencies = toml::map::Map::new();
    dependencies.insert(spec.id.clone(), toml::Value::Table(dependency));
    let mut root = toml::map::Map::new();
    root.insert(
        "package".into(),
        toml::toml! {
            name = "nano-external-resolution"
            version = "0.0.0"
            edition = "2024"
        }
        .into(),
    );
    root.insert("dependencies".into(), toml::Value::Table(dependencies));
    root.insert(
        "workspace".into(),
        toml::Value::Table(toml::map::Map::new()),
    );
    let manifest = temp.join("Cargo.toml");
    fs::write(
        &manifest,
        toml::to_string(&root)
            .map_err(|error| format!("cannot serialize temporary Cargo manifest: {error}"))?,
    )
    .map_err(|error| format!("cannot write temporary Cargo manifest: {error}"))?;
    fs::create_dir_all(temp.join("src"))
        .and_then(|_| fs::write(temp.join("src/lib.rs"), ""))
        .map_err(|error| format!("cannot create temporary Cargo target: {error}"))?;
    Ok((manifest, temp))
}

fn verify_package(root: &Path, expected_name: Option<&str>, version: &str) -> Result<(), String> {
    let manifest = root.join("Cargo.toml");
    let input = fs::read_to_string(&manifest)
        .map_err(|error| format!("missing or unreadable {}: {error}", manifest.display()))?;
    let document: toml::Value = toml::from_str(&input)
        .map_err(|error| format!("invalid {}: {error}", manifest.display()))?;
    let declared_name = document
        .get("package")
        .and_then(|table| table.get("name"))
        .and_then(toml::Value::as_str);
    let declared_version = document
        .get("package")
        .and_then(|table| table.get("version"))
        .and_then(toml::Value::as_str);
    if expected_name.is_some_and(|name| declared_name != Some(name)) {
        return Err(format!(
            "module package name mismatch: expected {}, found {}",
            expected_name.unwrap_or(""),
            declared_name.unwrap_or("<missing>")
        ));
    }
    if declared_version != Some(version) {
        return Err(format!(
            "module package version mismatch: expected {version}, found {}",
            declared_version.unwrap_or("<missing>")
        ));
    }
    Ok(())
}

fn validate_relative_subdir(path: &Path) -> Result<(), String> {
    if path.as_os_str().is_empty()
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        Err("subdir must be a non-empty relative path without . or .. components".into())
    } else {
        Ok(())
    }
}

fn redact_git_url(url: &str) -> String {
    let without_query = url.split(['?', '#']).next().unwrap_or(url);
    if let Some((scheme, rest)) = without_query.split_once("://") {
        let authority_end = rest.find('/').unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        let host = authority.rsplit('@').next().unwrap_or(authority);
        format!("{scheme}://{host}{}", &rest[authority_end..])
    } else {
        // Drop the user part of scp-style URLs too; it can contain a token.
        without_query
            .rsplit_once('@')
            .map(|(_, host_path)| host_path)
            .unwrap_or(without_query)
            .to_owned()
    }
}

fn reject_symlinks_outside(root: &Path) -> Result<(), String> {
    fn walk(root: &Path, directory: &Path) -> Result<(), String> {
        for item in fs::read_dir(directory)
            .map_err(|error| format!("cannot read {}: {error}", directory.display()))?
        {
            let item = item.map_err(|error| error.to_string())?;
            let path = item.path();
            let metadata = fs::symlink_metadata(&path).map_err(|error| error.to_string())?;
            if metadata.file_type().is_symlink() {
                let target = fs::canonicalize(&path).map_err(|error| {
                    format!("broken source symlink {}: {error}", path.display())
                })?;
                if !target.starts_with(root) {
                    return Err(format!(
                        "source symlink escapes module root: {}",
                        path.display()
                    ));
                }
            } else if metadata.is_dir()
                && !matches!(item.file_name().to_str(), Some(".git" | "target"))
            {
                walk(root, &path)?;
            }
        }
        Ok(())
    }
    walk(root, root)
}

pub(crate) fn content_fingerprint(root: &Path) -> Result<String, String> {
    fn walk(root: &Path, directory: &Path, context: &mut Context) -> Result<(), String> {
        let mut entries = fs::read_dir(directory)
            .map_err(|error| format!("cannot read {}: {error}", directory.display()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| error.to_string())?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path).map_err(|error| error.to_string())?;
            let relative = path.strip_prefix(root).map_err(|error| error.to_string())?;
            if metadata.is_dir() {
                let name = entry.file_name();
                if name == ".git" || name == "target" {
                    continue;
                }
                hash_field(context, b'D', relative.as_os_str().as_encoded_bytes());
                walk(root, &path, context)?;
            } else if metadata.is_file() {
                let bytes = fs::read(&path)
                    .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
                hash_field(context, b'F', relative.as_os_str().as_encoded_bytes());
                hash_length(context, bytes.len());
                context.update(&bytes);
            } else if metadata.file_type().is_symlink() {
                let target = fs::read_link(&path).map_err(|error| error.to_string())?;
                hash_field(context, b'L', relative.as_os_str().as_encoded_bytes());
                hash_length(context, target.as_os_str().as_encoded_bytes().len());
                context.update(target.as_os_str().as_encoded_bytes());
            }
        }
        Ok(())
    }
    let mut context = Context::new(&SHA256);
    walk(root, root, &mut context)?;
    Ok(hex(context.finish().as_ref()))
}

fn hash_field(context: &mut Context, kind: u8, path: &[u8]) {
    context.update(&[kind]);
    hash_length(context, path.len());
    context.update(path);
}

fn hash_length(context: &mut Context, length: usize) {
    context.update(&(length as u64).to_be_bytes());
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[(byte >> 4) as usize] as char);
        output.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    output
}

fn git_output(path: &Path, arguments: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(["-C"])
        .arg(path)
        .args(arguments)
        .output()
        .map_err(|_| "failed to inspect Cargo's Git checkout".to_owned())?;
    if !output.status.success() {
        return Err("Cargo's resolved Git checkout is unavailable".into());
    }
    String::from_utf8(output.stdout)
        .map_err(|_| "Cargo's Git checkout returned invalid metadata".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_resolution_uses_cargo_bound_source_for_duplicate_package_version() {
        let document = serde_json::json!({
            "packages": [
                {
                    "id": "registry+https://registry.example/public#actual-package@1.2.3",
                    "name": "actual-package",
                    "source": "registry+https://registry.example/public",
                    "version": "1.2.3",
                    "dependencies": []
                },
                {
                    "id": "registry+https://registry.example/private#actual-package@1.2.3",
                    "name": "actual-package",
                    "version": "1.2.3",
                    "source": "registry+https://registry.example/private"
                },
                {
                    "id": "path+file:///tmp/resolver#nano-external-resolution@0.0.0",
                    "name": "nano-external-resolution",
                    "version": "0.0.0",
                    "dependencies": [{
                        "name": "actual-package",
                        "source": "registry+https://registry.example/private",
                        "rename": "module-alias"
                    }]
                }
            ],
            "resolve": {
                "root": "path+file:///tmp/resolver#nano-external-resolution@0.0.0",
                "nodes": [{
                    "id": "path+file:///tmp/resolver#nano-external-resolution@0.0.0",
                    "dependencies": ["registry+https://registry.example/private#actual-package@1.2.3"]
                }]
            }
        });

        let package =
            direct_dependency_package(&document, "module-alias", "actual-package", "1.2.3")
                .unwrap();
        assert_eq!(
            package["id"],
            "registry+https://registry.example/private#actual-package@1.2.3"
        );
    }

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let unique = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("nanofaas-origins-{}-{unique}", std::process::id()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn module(root: &Path, version: &str) {
        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(
            root.join("Cargo.toml"),
            format!(
                "[package]\nname = \"demo-module\"\nversion = \"{version}\"\nedition = \"2024\"\n"
            ),
        )
        .unwrap();
        fs::write(root.join("src/lib.rs"), "pub fn module() {}\n").unwrap();
    }

    fn spec(path: PathBuf) -> ExternalModule {
        ExternalModule {
            id: "demo-module".into(),
            version: "1.2.3".into(),
            path: Some(path),
            git: None,
            rev: None,
            registry: None,
            package: None,
            subdir: None,
        }
    }

    fn git_module(repo: &Path, module_subdir: Option<&Path>) -> String {
        if let Some(subdir) = module_subdir {
            let package_dir = repo.join(subdir);
            module(&package_dir, "1.2.3");
            fs::create_dir_all(repo).unwrap();
            fs::write(
                repo.join("Cargo.toml"),
                format!(
                    "[workspace]\nresolver = \"2\"\nmembers = [\"{}\"]\n",
                    subdir.display()
                ),
            )
            .unwrap();
        } else {
            module(repo, "1.2.3");
            let manifest = fs::read_to_string(repo.join("Cargo.toml")).unwrap();
            fs::write(
                repo.join("Cargo.toml"),
                format!("{manifest}\n[workspace]\nresolver = \"2\"\n"),
            )
            .unwrap();
        }
        git(repo, &["init", "--quiet"]);
        git(repo, &["config", "user.email", "test@example.invalid"]);
        git(repo, &["config", "user.name", "NanoFaaS tests"]);
        git(repo, &["add", "."]);
        git(repo, &["commit", "--quiet", "-m", "test module"]);
        git(repo, &["rev-parse", "HEAD"])
    }

    fn git(path: &Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .arg("-C")
            .arg(path)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "git command failed: {args:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn git_spec(url: String, revision: String, subdir: Option<PathBuf>) -> ExternalModule {
        ExternalModule {
            id: "demo-module".into(),
            version: "1.2.3".into(),
            path: None,
            git: Some(url),
            rev: Some(revision),
            registry: None,
            package: None,
            subdir,
        }
    }

    #[test]
    fn resolves_local_path_and_hashes_source_content() {
        let temp = TempDir::new();
        // A repository or temp path containing an ancestor named `target` must
        // not cause the module's source tree to be excluded from its hash.
        let root = temp.0.join("target/module");
        module(&root, "1.2.3");
        let resolved = resolve(&spec(root), &temp.0, &temp.0.join("cache")).unwrap();
        assert_eq!(
            resolved.origin,
            fs::canonicalize(temp.0.join("target/module"))
                .unwrap()
                .display()
                .to_string()
        );
        assert_eq!(
            resolved.root,
            fs::canonicalize(temp.0.join("target/module")).unwrap()
        );
        assert_eq!(resolved.fingerprint.len(), 64);
        fs::write(
            temp.0.join("target/module/src/lib.rs"),
            "pub fn changed() {}\n",
        )
        .unwrap();
        let changed = resolve(
            &spec(temp.0.join("target/module")),
            &temp.0,
            &temp.0.join("cache"),
        )
        .unwrap();
        assert_ne!(resolved.fingerprint, changed.fingerprint);
    }

    #[test]
    fn allows_explicit_package_name_to_differ_from_module_id() {
        let temp = TempDir::new();
        let root = temp.0.join("source");
        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(
            root.join("Cargo.toml"),
            "[package]\nname = \"actual-package\"\nversion = \"1.2.3\"\nedition = \"2024\"\n",
        )
        .unwrap();
        fs::write(root.join("src/lib.rs"), "pub fn module() {}\n").unwrap();
        let spec = ExternalModule {
            id: "module-alias".into(),
            version: "1.2.3".into(),
            path: Some(root.clone()),
            git: None,
            rev: None,
            registry: None,
            package: Some("actual-package".into()),
            subdir: None,
        };
        assert_eq!(
            resolve(&spec, &temp.0, &temp.0.join("cache")).unwrap().root,
            fs::canonicalize(root).unwrap()
        );
    }

    #[test]
    fn rejects_missing_or_ambiguous_origins_and_wrong_version() {
        let temp = TempDir::new();
        let missing = spec(PathBuf::from("absent"));
        assert!(
            resolve(&missing, &temp.0, &temp.0.join("cache"))
                .unwrap_err()
                .contains("cannot resolve local source")
        );
        let root = temp.0.join("module");
        module(&root, "1.2.4");
        assert!(
            resolve(&spec(root.clone()), &temp.0, &temp.0.join("cache"))
                .unwrap_err()
                .contains("version mismatch")
        );
        let mut ambiguous = spec(root);
        ambiguous.git = Some("https://example.test/module.git".into());
        ambiguous.rev = Some("0123456789012345678901234567890123456789".into());
        assert!(
            resolve(&ambiguous, &temp.0, &temp.0.join("cache"))
                .unwrap_err()
                .contains("exactly one")
        );
        let mut path_subdir = spec(PathBuf::from("unused"));
        path_subdir.subdir = Some(PathBuf::from("module"));
        assert!(
            resolve(&path_subdir, &temp.0, &temp.0.join("cache"))
                .unwrap_err()
                .contains("path sources cannot specify subdir")
        );
    }

    #[test]
    fn rejects_subdir_traversal_and_redacts_credentials() {
        assert!(validate_relative_subdir(Path::new("../escape")).is_err());
        assert_eq!(
            redact_git_url("https://alice:secret@example.test/a.git?token=hidden"),
            "https://example.test/a.git"
        );
        assert_eq!(
            redact_git_url("deploy-token@host.example:team/repo.git"),
            "host.example:team/repo.git"
        );
    }

    #[test]
    fn resolves_git_package_at_repository_root() {
        let temp = TempDir::new();
        let repository = temp.0.join("root-repo");
        let revision = git_module(&repository, None);
        let source = resolve(
            &git_spec(
                format!("file://{}", repository.display()),
                revision.clone(),
                None,
            ),
            &temp.0,
            &temp.0.join("cache"),
        )
        .unwrap();
        assert!(source.root.join("Cargo.toml").is_file());
        assert_eq!(source.origin, format!("file://{}", repository.display()));
        assert_eq!(source.fingerprint.len(), 64);
    }

    #[test]
    fn resolves_git_workspace_package_in_declared_subdirectory() {
        let temp = TempDir::new();
        let repository = temp.0.join("workspace-repo");
        let subdir = PathBuf::from("modules/demo-module");
        let revision = git_module(&repository, Some(&subdir));
        let source = resolve(
            &git_spec(
                format!("file://{}", repository.display()),
                revision.clone(),
                Some(subdir.clone()),
            ),
            &temp.0,
            &temp.0.join("cache"),
        )
        .unwrap();
        assert!(source.root.join("Cargo.toml").is_file());
        assert_eq!(source.root.file_name().unwrap(), "demo-module");
        assert_eq!(
            source.origin,
            format!("file://{}#{}", repository.display(), subdir.display())
        );
    }

    #[test]
    fn rejects_well_formed_but_unavailable_git_revision_without_leaking_url() {
        let temp = TempDir::new();
        let repository = temp.0.join("root-repo");
        let _ = git_module(&repository, None);
        let source_url = format!(
            "https://username:secret@127.0.0.1:1/nonexistent-{}.git",
            std::process::id()
        );
        let error = resolve(
            &git_spec(
                source_url,
                "0000000000000000000000000000000000000000".into(),
                None,
            ),
            &temp.0,
            &temp.0.join("cache"),
        )
        .unwrap_err();
        assert!(!error.contains("username"));
        assert!(!error.contains("secret"));
        assert!(!error.contains("127.0.0.1"));
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinks_escaping_the_module_root() {
        use std::os::unix::fs::symlink;

        let temp = TempDir::new();
        let root = temp.0.join("module");
        module(&root, "1.2.3");
        let outside = temp.0.join("private.txt");
        fs::write(&outside, "secret").unwrap();
        symlink(&outside, root.join("src/private.txt")).unwrap();
        let error = resolve(&spec(root), &temp.0, &temp.0.join("cache")).unwrap_err();
        assert!(error.contains("symlink escapes"));
        assert!(!error.contains("secret"));
    }
}
