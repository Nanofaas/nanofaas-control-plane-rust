//! The selection seen by a native recipe and the Gradle transport must agree.
use serde_json::json;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

struct Fixture(PathBuf);
impl Fixture {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("nf-selection-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn module(&self, folder: &str, id: &str, requires: &str, conflicts: &str) -> serde_json::Value {
        let root = self.0.join(folder);
        for section in ["api", "cli", "src", "tests"] {
            fs::create_dir_all(root.join(section)).unwrap();
        }
        fs::write(root.join("Cargo.toml"),format!("[package]\nname='{id}'\nversion='2.3.1'\nedition='2024'\n[features]\nserver=[]\ncli=[]\n")).unwrap();
        fs::write(root.join("src/lib.rs"), "pub fn run() -> usize { 3 }").unwrap();
        fs::write(root.join("module.properties"),format!(
            "schemaVersion=2\nid={id}\ndefaultEnabled=false\ncli=false\nrequires.core=>=0.1.0, <0.2.0\nrequires.strong={requires}\nrequires.oneOf=\nrequires.weak=absent\nconflicts={conflicts}\n"
        )).unwrap();
        json!({"id":id,"version":"2.3.1","path":folder})
    }

    fn check(&self, entries: serde_json::Value, expected: Result<&str, &str>) {
        let list = self.0.join("modules.json");
        let recipe = self.0.join("recipe.yaml");
        fs::write(&list, entries.to_string()).unwrap();
        fs::write(&recipe,format!("kind: nanofaas-rust\nschemaVersion: 1\nname: test\ncontrolPlane:\n  modules: {entries}\n  profile: dev\n")).unwrap();
        for args in [
            [
                "modules",
                "validate",
                "--module-sources-file",
                list.to_str().unwrap(),
            ],
            ["recipe", "validate", "--recipe", recipe.to_str().unwrap()],
        ] {
            let result = Command::new(env!("CARGO_BIN_EXE_xtask"))
                .args(args)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&result.stdout);
            let stderr = String::from_utf8_lossy(&result.stderr);
            assert_eq!(
                result.status.success(),
                expected.is_ok(),
                "{args:?} {stdout} {stderr}"
            );
            match expected {
                Ok(value) => assert!(stdout.contains(value), "{stdout}"),
                Err(error) => assert!(stderr.contains(error), "{stderr}"),
            }
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn fork_requires_its_own_queue_without_implicit_substitution() {
    let f = Fixture::new("fork");
    let fork = f.module("fork", "autoscaler", "redis-queue", "");
    let queue = f.module("queue", "redis-queue", "", "");
    f.check(json!(["autoscaler", queue]), Err("requires at least one"));
    f.check(json!([fork]), Err("requires redis-queue"));
    f.check(json!([fork, queue]), Ok("autoscaler@"));
    f.check(json!([queue, fork]), Ok("redis-queue@"));
}

#[test]
fn distinguish_names_and_require_unambiguous_references() {
    let f = Fixture::new("homonym");
    let other = f.module("other", "async-queue", "", "");
    let consumer = f.module("consumer", "consumer", "async-queue", "");
    f.check(
        json!(["async-queue", other]),
        Ok("async-queue,async-queue@"),
    );
    f.check(json!([other, "autoscaler"]), Err("requires at least one"));
    f.check(json!([other, other]), Err("Duplicate"));
    f.check(json!(["async-queue", other, consumer]), Err("ambiguous"));
    let key = format!(
        "async-queue@{}",
        f.0.join("other").canonicalize().unwrap().display()
    );
    let bound = f.module("consumer", "consumer", &key, "");
    f.check(json!([other, "async-queue", bound]), Ok("consumer@"));
    let blocked = f.module("consumer", "consumer", "", &key);
    f.check(json!([blocked, other]), Err("conflicts with"));
}

#[test]
fn external_path_to_unexported_library_is_rejected() {
    let f = Fixture::new("private-library");
    let external = f.module("external", "custom", "", "");
    let repo = xtask::modules::repository_root().unwrap();
    let server = repo.join("platform/control-plane/app");
    let host: toml::Value =
        toml::from_str(&fs::read_to_string(server.join("Cargo.toml")).unwrap()).unwrap();
    let engine = server
        .join(
            host["dependencies"]["nanofaas-scheduler"]["path"]
                .as_str()
                .unwrap(),
        )
        .canonicalize()
        .unwrap();
    let manifest = f.0.join("external/Cargo.toml");
    let contents = fs::read_to_string(&manifest).unwrap();
    let core_api = repo.join("platform/control-plane/core/core-api");
    for (path, expected) in [
        (core_api.clone(), Ok("custom@")),
        (core_api.join("src"), Err("unbound path")),
        (server, Err("unbound path")),
        (engine, Err("unbound path")),
    ] {
        fs::write(
            &manifest,
            format!(
                "{contents}\n[dependencies]\nmodule_dependency={{path='{}', package='nanofaas-core-api'}}\n",
                path.display()
            ),
        )
        .unwrap();
        f.check(json!([external]), expected);
    }
}

#[test]
fn reject_untracked_or_inherited_dependencies_during_selection() {
    let f = Fixture::new("paths");
    let external = f.module("external", "custom", "", "");
    let manifest = f.0.join("external/Cargo.toml");
    let original = fs::read_to_string(&manifest).unwrap();
    for (table, dependency, expected) in [
        ("dependencies", "workspace=true", "workspace inheritance"),
        ("dev-dependencies", "path='..'", "unbound path"),
        (
            "target.'cfg(unix)'.build-dependencies",
            "path='..'",
            "unbound path",
        ),
    ] {
        fs::write(
            &manifest,
            format!("{original}\n[{table}]\nother={{{dependency}}}\n"),
        )
        .unwrap();
        f.check(json!([external]), Err(expected));
    }
}

#[test]
fn external_autoscaler_requires_a_bindable_queue_at_validation() {
    let f = Fixture::new("binding");
    let fork = f.module("fork", "autoscaler", "async-queue", "");
    let manifest = f.0.join("fork/Cargo.toml");
    let contents = fs::read_to_string(&manifest).unwrap();
    fs::write(
        manifest,
        format!("{contents}\n[package.metadata.nanofaas]\nrole='autoscaler'\n"),
    )
    .unwrap();
    f.check(json!(["async-queue", fork]), Err("selected external queue"));
}
