//! Recipe-scoped pre-publication checks. Never run cargo test --workspace:
//! that would also enable modules and test dependencies outside this recipe.
use crate::{modules, selection::Selection};
use std::path::Path;
use std::process::Command;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Distribution,
    Cli,
}

impl Scope {
    fn targets(self, cli: bool) -> &'static [&'static str] {
        match (self, cli) {
            (Self::Distribution, false) => &["api", "server"],
            (Self::Cli, false) => &["api"],
            (Self::Distribution, true) => &["api", "server", "cli"],
            (Self::Cli, true) => &["api", "cli"],
        }
    }
}

fn has_passed_cases(log: &str) -> bool {
    log.lines().any(|line| {
        line.strip_prefix("test result: ok. ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|count| count.parse::<usize>().ok())
            .is_some_and(|count| count > 0)
    })
}

fn scheduler_suites(root: &Path, target: &Path) -> Result<(), String> {
    for suite in ["pending_work", "pending_work_root_review"] {
        let result = Command::new("cargo")
            .current_dir(root)
            .env("CARGO_TARGET_DIR", target)
            .args([
                "test",
                "--locked",
                "-p",
                "nanofaas-scheduler",
                "--test",
                suite,
            ])
            .output()
            .map_err(|e| e.to_string())?;
        let log = String::from_utf8_lossy(&result.stdout);
        if !result.status.success() {
            return Err(format!(
                "Scheduler {suite} failed: {}\n{log}",
                String::from_utf8_lossy(&result.stderr)
            ));
        }
        if !has_passed_cases(&log) {
            return Err(format!("Scheduler {suite}: no tests executed"));
        }
        report(suite, &log);
    }
    Ok(())
}

pub fn run_for(root: &Path, selection: &Selection, scope: Scope) -> Result<(), String> {
    // Integration tests launch CARGO_BIN_EXE from the shared target directory.
    // Cargo releases its lock before those tests finish. Two concurrent
    // selections must not replace one another's server or CLI mid-test.
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map(|path| root.join(path))
        .unwrap_or_else(|| root.join("target/recipe-tests"));
    std::fs::create_dir_all(&target).map_err(|e| e.to_string())?;
    let verification_lock = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(target.join(".nanofaas-verify.lock"))
        .map_err(|e| e.to_string())?;
    verification_lock
        .lock()
        .map_err(|e| format!("Cannot lock recipe test binaries: {e}"))?;
    let ids = &selection.ids;
    let official = selection.official_ids();
    modules::ensure_buildable(&official, &super::implemented_modules())?;
    let cli = modules::cli_features(&official)?;
    let mut boundaries = Command::new("python3");
    boundaries
        .current_dir(root)
        .args(["scripts/check_selected_crates.py", "--selected"])
        .args(ids);
    for (identity, module) in &selection.external {
        boundaries
            .arg("--external")
            .arg(format!("{identity}={}", module.source.root.display()));
    }
    let status = boundaries
        .status()
        .map_err(|e| format!("Cannot check selected crates: {e}"))?;
    if !status.success() {
        return Err(format!("Invalid module boundaries for {ids:?}: {status}"));
    }
    for id in ids {
        if let Some(module) = selection.external.get(id) {
            verify_package(&module.source.root, id, &module.version, scope, module.cli)?;
        } else {
            let path = modules::module_root(id)?;
            verify_package(
                &path,
                id,
                env!("CARGO_PKG_VERSION"),
                scope,
                cli.contains(id),
            )?;
        }
    }
    if scope == Scope::Distribution {
        let status = Command::new("python3")
            .current_dir(root)
            .args(["scripts/check_architecture_dependencies.py", "--selected"])
            .args(&official)
            .status()
            .map_err(|e| format!("Cannot verify architecture: {e}"))?;
        if !status.success() {
            return Err(format!("Architecture check failed for {ids:?}: {status}"));
        }
        if selection.has_external_queue()
            || ids
                .iter()
                .any(|id| matches!(id.as_str(), "async-queue" | "sync-queue"))
        {
            scheduler_suites(root, &target)?;
        }
    }
    let workspace = crate::composition::Composition::selected(root, selection)?;
    let mut suites = vec![
        ("nanofaas-core-api", String::new(), false),
        ("nanofaas-core-services", String::new(), false),
        ("nanofaas-execution-runtime", String::new(), false),
        ("nanofaas-protocol", String::new(), false),
        ("nanofaas-cli", cli.join(","), false),
    ];
    let server = selection.server_features();
    let has_provider = official
        .iter()
        .any(|id| id.ends_with("-deployment-provider"));
    if has_provider {
        // The core corpus explicitly asserts refusal of DEPLOYMENT, including
        // when executionMode is omitted. Exercise it with all other selected
        // capabilities, then exercise the selected provider with fake backends.
        let baseline = server
            .split(',')
            .filter(|id| !id.ends_with("-deployment-provider"))
            .collect::<Vec<_>>()
            .join(",");
        suites.push(("nanofaas-control-plane", baseline, false));
    }
    suites.push(("nanofaas-control-plane", server, has_provider));
    for (package, features, provider_suite) in suites {
        if scope == Scope::Cli && package != "nanofaas-cli" {
            continue;
        }
        println!("Verification: {package} [{features}]");
        let test_command = || {
            let mut command = Command::new("cargo");
            let host = matches!(package, "nanofaas-control-plane" | "nanofaas-cli");
            command.current_dir(if host { workspace.path() } else { root });
            // Several process fixtures must bind two addresses after their test
            // listeners have closed. Avoid concurrent ephemeral port reuse.
            if package == "nanofaas-control-plane"
                && std::env::var_os("RUST_TEST_THREADS").is_none()
            {
                command.env("RUST_TEST_THREADS", "1");
            }
            command.env("CARGO_TARGET_DIR", &target);
            command.args([
                "test",
                "--no-fail-fast",
                "--locked",
                "-p",
                package,
                "--no-default-features",
            ]);
            if !features.is_empty() {
                command.args(["--features", &features]);
            }
            command
        };
        let mut command = test_command();
        if provider_suite {
            if official
                .iter()
                .any(|id| id == "container-deployment-provider")
            {
                // Generic catalog tests run in the full baseline above. With the
                // Docker adapter enabled, only the Docker fixtures install an
                // engine socket or a CLI stub before starting the subprocess.
                let status = test_command()
                    .args(["--test", "catalog_restart", "binary_docker_"])
                    .status()
                    .map_err(|e| format!("Cannot run Docker restart tests: {e}"))?;
                if !status.success() {
                    return Err(format!("Docker restart tests failed: {status}"));
                }
                command.args([
                    "--test",
                    "m3_async_queue",
                    "--test",
                    "m3_sync_queue",
                    "--test",
                    "p2p_membership_process",
                ]);
            } else {
                command.args(["--test", "catalog_restart"]);
            }
            command.args([
                "--lib",
                "--test",
                "m3_openapi_composition",
                "--test",
                "offload_runtime_process",
            ]);
        }
        let status = command
            .status()
            .map_err(|e| format!("Cannot run tests for {package}: {e}"))?;
        if !status.success() {
            return Err(format!("Tests failed for {package} [{features}]: {status}"));
        }
    }
    Ok(())
}

/// Keep client-only and server-only builds separate, including their tests.
/// A combined build would allow Cargo feature unification to mask a bad import.
fn verify_package(
    path: &Path,
    id: &str,
    version: &str,
    scope: Scope,
    cli: bool,
) -> Result<(), String> {
    for relative in [
        "Cargo.toml",
        "api/mod.rs",
        "src/lib.rs",
        "module.properties",
    ] {
        if !path.join(relative).is_file() {
            return Err(format!("{id}: missing {relative}"));
        }
    }
    if path.join("cli/mod.rs").is_file() != cli {
        return Err(format!("{id}: inconsistent CLI declaration"));
    }
    for &target in scope.targets(cli) {
        let file = format!("tests/{target}.rs");
        if !path.join(&file).is_file() {
            return Err(format!("{id}: missing {file}"));
        }
    }
    let manifest =
        std::fs::read_to_string(path.join("Cargo.toml")).map_err(|e| format!("{id}: {e}"))?;
    let manifest: toml::Value = toml::from_str(&manifest).map_err(|e| format!("{id}: {e}"))?;
    let declared = manifest
        .get("package")
        .and_then(|p| p.get("version"))
        .and_then(toml::Value::as_str);
    if declared != Some(version) {
        return Err(format!(
            "{id}: expected version {version}, found {declared:?}"
        ));
    }
    for &target in scope.targets(cli) {
        let mut cargo = Command::new("cargo");
        if std::env::var_os("CARGO_TARGET_DIR").is_none() {
            cargo.env(
                "CARGO_TARGET_DIR",
                modules::repository_root()?.join("target/recipe-tests"),
            );
        }
        cargo.current_dir(path).args([
            "test",
            "--locked",
            "--no-default-features",
            "--message-format=json-render-diagnostics",
        ]);
        if target != "api" {
            cargo.args(["--features", target]);
        }
        // Run all unit, integration and doc tests in this profile. A separate
        // run of the named target prevents API tests (always enabled) from
        // masking a disabled or empty server / CLI suite.
        for focused in [false, true] {
            if focused {
                cargo.args(["--test", target]);
            }
            let output = cargo.output().map_err(|e| format!("{id} {target}: {e}"))?;
            let log = String::from_utf8_lossy(&output.stdout);
            if !output.status.success() {
                let failures = log
                    .lines()
                    .filter(|line| !line.starts_with("{\"reason\":"))
                    .collect::<Vec<_>>()
                    .join("\n");
                return Err(format!(
                    "{id} {target} tests failed: {}\n{failures}",
                    String::from_utf8_lossy(&output.stderr)
                ));
            }
            if focused {
                report(&format!("{id}/{target}"), &log);
            }
            if focused && !has_passed_cases(&log) {
                return Err(format!("{id}: no tests executed for {target}"));
            }
        }
    }
    Ok(())
}

fn report(suite: &str, log: &str) {
    for result in log.lines().filter(|l| l.starts_with("test result:")) {
        println!("Verification: {suite} {result}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn features_have_independent_test_runs() {
        for id in ["async-queue", "sync-queue"] {
            let path = modules::module_root(id).unwrap();
            verify_package(
                &path,
                id,
                env!("CARGO_PKG_VERSION"),
                Scope::Distribution,
                true,
            )
            .unwrap();
            assert!(
                verify_package(&path, id, "0.0.0", Scope::Distribution, true)
                    .unwrap_err()
                    .contains("expected version")
            );
        }
    }

    #[test]
    fn empty_scheduler_suite_is_rejected() {
        assert!(!has_passed_cases("test result: ok. 0 passed; 1 ignored"));
        assert!(!has_passed_cases("test result: FAILED. 1 passed; 1 failed"));
        assert!(has_passed_cases(
            "running tests\ntest result: ok. 13 passed; 1 ignored"
        ));
    }
}
