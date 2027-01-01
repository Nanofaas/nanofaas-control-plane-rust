//! Real Cargo and Git, with tiny stand-ins for the two products.
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

struct Fixture(PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn git(root: &Path, args: &[&str]) {
    assert!(
        Command::new("git")
            .current_dir(root)
            .args(args)
            .status()
            .unwrap()
            .success()
    );
}

fn fixture(label: &str, cli: &str) -> Fixture {
    let dir = std::env::temp_dir().join(format!("bundle-{label}-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let fixture = Fixture(dir.clone());
    fs::write(dir.join(".gitignore"), "/target/\n").unwrap();
    fs::write(
        dir.join("Cargo.toml"),
        r#"[workspace]
resolver = "3"
members = ["platform/control-plane/app","clients/cli"]
"#,
    )
    .unwrap();
    for (name, package, binary, source) in [
        (
            "platform/control-plane/app",
            "nanofaas-control-plane",
            "nanofaas-control-plane",
            "fn main() {}",
        ),
        ("clients/cli", "nanofaas-cli", "nanofaas", cli),
    ] {
        let path = dir.join(name);
        fs::create_dir_all(path.join("src")).unwrap();
        fs::write(
            path.join("Cargo.toml"),
            format!(
                r#"[package]
name = "{package}"
version = "0.1.0"
edition = "2024"
[features]
build-metadata = []
recipe = []
[[bin]]
name = "{binary}"
path = "src/main.rs"
"#
            ),
        )
        .unwrap();
        fs::write(path.join("src/main.rs"), source).unwrap();
    }
    assert!(
        Command::new("cargo")
            .current_dir(&dir)
            .arg("generate-lockfile")
            .status()
            .unwrap()
            .success()
    );
    git(&dir, &["init", "-q"]);
    git(&dir, &["add", "."]);
    git(
        &dir,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "fixture",
        ],
    );
    fixture
}

fn build(fixture: &Fixture, output: &Path) -> Result<(PathBuf, PathBuf), String> {
    xtask::bundle::assemble(
        &xtask::selection::Selection::official(vec![]),
        xtask::Profile::Dev,
        output,
        &fixture.0,
    )
}

#[test]
fn combined_output_in_checkout() {
    let fixture = fixture("success", "fn main() {}");
    for output in [fixture.0.join("target/out"), fixture.0.join("dist/core")] {
        let (server, cli) = build(&fixture, &output).unwrap();
        let read =
            |path: PathBuf| serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap();
        let (server, cli) = (read(server), read(cli));
        assert_eq!(server["sourceCommit"], cli["sourceCommit"]);
        assert_eq!(server["moduleSources"], cli["moduleSources"]);
        assert_eq!(server["effectiveModules"], cli["modules"]);
        for (manifest, binary) in [
            (server, "control-plane/nanofaas-control-plane"),
            (cli, "cli/nanofaas"),
        ] {
            assert_eq!(
                manifest["binarySha256"],
                xtask::hash_file(&output.join(binary)).unwrap()
            );
        }
    }
}

#[test]
fn cli_failure_leaves_no_server() {
    let fixture = fixture("broken", r#"compile_error!("broken CLI"); fn main() {}"#);
    let output = fixture.0.join("dist/core");
    let error = build(&fixture, &output).unwrap_err();
    assert!(error.contains("broken CLI"), "{error}");
    assert!(!output.exists());
}
