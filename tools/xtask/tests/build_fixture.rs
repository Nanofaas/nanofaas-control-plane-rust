//! End-to-end composition test in a throwaway Git repository.
//!
//! The real workspace must not be committed just to satisfy the distribution
//! provenance gate. These fixtures exercise the same `run_build` path with a
//! minimal server package whose source state is clean.

use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use xtask::{BuildManifest, Profile, hash_file, read_source_state, run_build, rustc_info};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new(label: &str, main_source: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "nanofaas-build-fixture-{label}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        fs::create_dir_all(root.join("src")).expect("create fixture tree");
        fs::write(
            root.join("Cargo.toml"),
            "[package]\nname = \"nanofaas-control-plane\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[features]\ndefault = []\nbuild-metadata = []\n\n[[bin]]\nname = \"nanofaas-control-plane\"\npath = \"src/main.rs\"\n",
        )
        .unwrap();
        fs::write(root.join("src/main.rs"), main_source).unwrap();
        fs::write(root.join(".gitignore"), "target/\n").unwrap();
        run_git(&root, &["init", "--quiet"]);
        run_git(&root, &["config", "user.name", "Fixture"]);
        run_git(&root, &["config", "user.email", "fixture@example.invalid"]);
        let generated = Command::new("cargo")
            .arg("generate-lockfile")
            .current_dir(&root)
            .output()
            .expect("generate fixture lockfile");
        assert!(
            generated.status.success(),
            "{}",
            String::from_utf8_lossy(&generated.stderr)
        );
        run_git(&root, &["add", "."]);
        run_git(&root, &["commit", "--quiet", "-m", "fixture"]);
        Self { root }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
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

fn manifest(output: &Path) -> Value {
    serde_json::from_slice(
        &fs::read(output.join("artifact-manifest.json")).expect("artifact manifest"),
    )
    .expect("manifest JSON")
}

fn assert_manifest_matches(
    value: &Value,
    expected: &BuildManifest,
    binary: &Path,
) -> BuildManifest {
    assert_eq!(value["schemaVersion"], 1);
    assert_eq!(
        value["requestedModules"],
        serde_json::json!(expected.requested_modules)
    );
    assert_eq!(
        value["effectiveModules"],
        serde_json::json!(expected.effective_modules)
    );
    assert_eq!(
        value["dependencyFeatures"],
        serde_json::json!(expected.dependency_features)
    );
    assert_eq!(value["sourceCommit"], expected.source_commit);
    assert_eq!(value["lockfileSha256"], expected.lockfile_sha256);
    assert_eq!(value["target"], expected.target);
    assert_eq!(value["rustcVersion"], expected.rustc_version);
    assert_eq!(value["profile"], expected.profile);
    assert_eq!(value["tls"], expected.tls);
    assert_eq!(value["binarySha256"], hash_file(binary).unwrap());
    assert_eq!(
        value["binarySha256"].as_str().unwrap(),
        hash_file(binary).unwrap()
    );
    expected.clone()
}

#[test]
fn core_build_writes_a_manifest_for_the_actual_binary() {
    let fixture = Fixture::new("core", "fn main() {}\n");
    let state = read_source_state(&fixture.root).unwrap();
    let rustc = rustc_info().unwrap();
    let output = fixture.root.join("artifact-core");
    let outcome = run_build(&[], Profile::Dev, &output, &fixture.root).unwrap();

    assert_eq!(outcome.manifest.requested_modules, Vec::<String>::new());
    assert_eq!(outcome.manifest.effective_modules, Vec::<String>::new());
    assert_eq!(outcome.manifest.source_commit, state.commit);
    assert_eq!(outcome.manifest.lockfile_sha256, state.lockfile_sha256);
    assert_eq!(outcome.manifest.target, rustc.host);
    assert_eq!(outcome.manifest.rustc_version, rustc.version);
    assert_eq!(outcome.manifest.profile, "dev");
    assert_eq!(outcome.manifest.tls, "none");
    assert!(outcome.manifest.dependency_features.iter().all(|feature| {
        !feature.starts_with("nanofaas-cli/") && !feature.starts_with("serde_yaml/")
    }));

    let binary = output.join("nanofaas-control-plane");
    assert!(binary.is_file());
    let value = manifest(&output);
    assert_manifest_matches(&value, &outcome.manifest, &binary);
    assert_eq!(value["requestedModules"], serde_json::json!([]));
    assert_eq!(value["effectiveModules"], serde_json::json!([]));
}

#[test]
fn exact_feature_build_records_the_compiled_module() {
    let fixture = Fixture::new("metadata", "fn main() {}\n");
    let output = fixture.root.join("artifact-metadata");
    let selection = ["build-metadata".to_string()];
    let err = run_build(&selection, Profile::Dev, &output, &fixture.root).unwrap_err();
    assert!(err.contains("Missing selected module"), "{err}");
    assert!(!output.join("artifact-manifest.json").exists());

    // A feature alone cannot attest that a module was linked. Compose a real package.
    let server = fixture.root.join("platform/control-plane/app");
    let cli = fixture.root.join("clients/cli");
    let module = fixture.root.join("platform/modules/build-metadata");
    for dir in [&server, &cli, &module] {
        fs::create_dir_all(dir.join("src")).unwrap();
    }
    let package = fs::read_to_string(fixture.root.join("Cargo.toml")).unwrap();
    fs::write(
        server.join("Cargo.toml"),
        format!("{package}\n[dependencies]\n"),
    )
    .unwrap();
    fs::write(
        server.join("src/main.rs"),
        "fn main() { nanofaas_build_metadata::run() }",
    )
    .unwrap();
    fs::write(
        cli.join("Cargo.toml"),
        "[package]\nname='nanofaas-cli'\nversion='0.1.0'\nedition='2024'\n[dependencies]\n",
    )
    .unwrap();
    fs::write(cli.join("src/main.rs"), "fn main() {}").unwrap();
    fs::write(module.join("Cargo.toml"), "[package]\nname='nanofaas-build-metadata'\nversion='0.1.0'\nedition='2024'\n[features]\nserver=[]\ncli=[]\n").unwrap();
    fs::write(module.join("src/lib.rs"), "pub fn run() {}").unwrap();
    fs::write(module.join("module.properties"), "schemaVersion=1\nid=build-metadata\ndefaultEnabled=true\nrequires.strong=\nrequires.oneOf=\nrequires.weak=\nconflicts=\ncli=true\n").unwrap();
    fs::write(fixture.root.join("Cargo.toml"), "[workspace]\nresolver='3'\nmembers=['clients/*','platform/control-plane/app']\nexclude=['platform/modules/build-metadata']\n").unwrap();
    run_git(&fixture.root, &["add", "."]);
    run_git(
        &fixture.root,
        &["commit", "--quiet", "-m", "compose metadata"],
    );
    let outcome = run_build(
        &["build-metadata".to_string()],
        Profile::Dev,
        &output,
        &fixture.root,
    )
    .unwrap();

    assert_eq!(outcome.manifest.requested_modules, ["build-metadata"]);
    assert_eq!(outcome.manifest.effective_modules, ["build-metadata"]);
    let binary = output.join("nanofaas-control-plane");
    let value = manifest(&output);
    assert_manifest_matches(&value, &outcome.manifest, &binary);
    assert_eq!(
        value["effectiveModules"],
        serde_json::json!(["build-metadata"])
    );
}

#[test]
fn shared_cargo_cache_does_not_certify_another_checkouts_binary() {
    // Cargo can mark same-name packages from different checkouts fresh when
    // both sources predate the first build and their target directory is shared.
    let good = Fixture::new("cached-good", "fn main() {}\n");
    let broken = Fixture::new("broken", "fn main() { this does not compile }\n");
    let shared = good.root.join("target/shared");
    let config = format!(
        "[build]\ntarget-dir = {}\n",
        serde_json::to_string(&shared).unwrap(),
    );
    for fixture in [&good, &broken] {
        let config_dir = fixture.root.join(".cargo");
        fs::create_dir(&config_dir).unwrap();
        fs::write(config_dir.join("config.toml"), &config).unwrap();
        run_git(&fixture.root, &["add", ".cargo/config.toml"]);
        run_git(
            &fixture.root,
            &["commit", "--quiet", "-m", "shared build cache"],
        );
    }
    run_build(
        &[],
        Profile::Dev,
        &good.root.join("artifact-good"),
        &good.root,
    )
    .unwrap();

    let output = broken.root.join("artifact-broken");
    let error = run_build(&[], Profile::Dev, &output, &broken.root).unwrap_err();
    assert!(error.contains("cargo build failed"), "{error}");
    assert!(!output.join("artifact-manifest.json").exists());
    assert!(!output.join("nanofaas-control-plane").exists());
}
