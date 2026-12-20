use std::path::PathBuf;
use std::process::Command;

fn xtask(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args(args)
        .output()
        .expect("run xtask")
}

fn stdout(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string()
}

fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

fn temp_output(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!("nanofaas-xtask-cli-{label}-{}", std::process::id()))
}

#[test]
fn modules_list_prints_pinned_inventory_and_rejects_arguments() {
    let output = xtask(&["modules", "list"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        concat!(
            "async-queue\nautoscaler\nbuild-metadata\nconcurrency-control\n",
            "container-deployment-provider\ncontainerd-deployment-provider\nforecasting\n",
            "forecasting-wasm\nk8s-deployment-provider\noffload\np2p-discovery\n",
            "runtime-config\nsync-queue\n"
        )
    );
    let extra = xtask(&["modules", "list", "core"]);
    assert!(!extra.status.success());
    assert!(extra.stdout.is_empty());
    assert!(stderr(&extra).contains("modules list does not take arguments"));
}

#[test]
fn core_validation_is_architecturally_valid_and_buildable() {
    let output = xtask(&["modules", "validate", "--preset", "core"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("architecturally valid: (none)"), "{text}");
    assert!(text.contains("buildable now: yes"), "{text}");
}

#[test]
fn java_default_selects_the_buildable_offload_module() {
    let output = xtask(&["modules", "validate", "--preset", "java-default"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("async-queue"), "{text}");
    assert!(text.contains("offload"), "{text}");
    assert!(text.contains("buildable now: yes"), "{text}");
}

#[test]
fn explicit_module_selection_is_validated() {
    let output = xtask(&["modules", "validate", "--modules", "build-metadata"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(
        text.contains("architecturally valid: build-metadata"),
        "{text}"
    );
    assert!(text.contains("buildable now: yes"), "{text}");
}

#[cfg(unix)]
#[test]
fn docker_preview_is_selectable_for_a_unix_build() {
    let output = xtask(&[
        "modules",
        "validate",
        "--modules",
        "container-deployment-provider",
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "architecturally valid: container-deployment-provider\nbuildable now: yes\n"
    );
}

#[test]
fn rust_recipe_previews_the_same_feature_selection_as_a_build() {
    let output = xtask(&[
        "recipe",
        "validate",
        "--recipe",
        concat!(env!("CARGO_MANIFEST_DIR"), "/../recipes/core.yaml"),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "recipe: core-edge\nprofile: release\narchitecturally valid: (none)\nbuildable now: yes\n"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn containerd_recipe_selects_only_the_containerd_provider() {
    let output = xtask(&[
        "recipe",
        "validate",
        "--recipe",
        concat!(env!("CARGO_MANIFEST_DIR"), "/../recipes/containerd.yaml"),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "recipe: containerd\nprofile: release\narchitecturally valid: containerd-deployment-provider\nbuildable now: yes\n"
    );
}

#[test]
fn kubernetes_autoscaler_recipe_is_buildable() {
    let output = xtask(&[
        "recipe",
        "validate",
        "--recipe",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../recipes/kubernetes-autoscaler.yaml"
        ),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    let text = stdout(&output);
    assert!(
        text.contains("autoscaler,k8s-deployment-provider,sync-queue"),
        "{text}"
    );
    assert!(text.contains("buildable now: yes"), "{text}");
}

#[test]
fn forecasting_wasm_recipe_selects_the_guest_and_runtime_config() {
    let output = xtask(&[
        "recipe",
        "validate",
        "--recipe",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../recipes/forecasting-wasm.yaml"
        ),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "recipe: forecasting-wasm\nprofile: release\narchitecturally valid: forecasting,forecasting-wasm,runtime-config\nbuildable now: yes\n"
    );
}

#[test]
fn p2p_discovery_recipe_selects_only_the_public_module() {
    let output = xtask(&[
        "recipe",
        "validate",
        "--recipe",
        concat!(env!("CARGO_MANIFEST_DIR"), "/../recipes/p2p-discovery.yaml"),
    ]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "recipe: p2p-discovery\nprofile: release\narchitecturally valid: p2p-discovery\nbuildable now: yes\n"
    );
}

#[test]
fn invalid_recipe_never_creates_artifact_output() {
    let dir = temp_output("invalid-recipes");
    std::fs::create_dir(&dir).unwrap();
    let recipe = dir.join("recipe.yaml");
    let artifact = dir.join("artifact");
    let base = include_str!("../../recipes/core.yaml");
    for (contents, expected) in [
        (
            base.replace("kind: nanofaas-rust\n", ""),
            "missing field `kind`",
        ),
        (
            base.replace("schemaVersion: 1", "schemaVersion: 2"),
            "schemaversion 2",
        ),
        (base.replace("core-edge", "../outside"), "name must contain"),
        (
            base.replace("modules: []", "modules: [async-queue, async-queue]"),
            "duplicate",
        ),
        (
            base.replace("modules: []", "modules: [offline-queue]"),
            "unknown",
        ),
        (
            base.replace("modules: []", "modules: [forecasting-wasm]"),
            "requires",
        ),
        (
            format!("{base}functions: []\n"),
            "unknown field `functions`",
        ),
        (format!("{base}name: duplicate\n"), "duplicate field `name`"),
        (format!("{base}---\n{base}"), "more than one document"),
    ] {
        std::fs::write(&recipe, contents).unwrap();
        let output = xtask(&[
            "recipe",
            "assemble",
            "--recipe",
            recipe.to_str().unwrap(),
            "--output",
            artifact.to_str().unwrap(),
        ]);
        assert!(!output.status.success(), "{}", stdout(&output));
        assert!(
            stderr(&output).to_lowercase().contains(expected),
            "{}",
            stderr(&output)
        );
        assert!(!artifact.exists());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn selector_errors_exit_nonzero() {
    let cases: &[&[&str]] = &[
        &["modules", "validate"],
        &[
            "modules",
            "validate",
            "--preset",
            "core",
            "--modules",
            "build-metadata",
        ],
        &[
            "modules",
            "validate",
            "--modules",
            "k8s-deployment-provider,container-deployment-provider",
        ],
        &["modules", "validate", "--modules", "autoscaler"],
        &["modules", "validate", "--modules", "forecasting-wasm"],
        &["modules", "validate", "--modules", "invented"],
        &["modules", "validate", "--modules", "offload,offload"],
        &["modules", "validate", "--modules", ""],
        &["modules", "validate", "--preset", "invented"],
        &["modules", "validate", "--unknown"],
        &["modules", "validate", "--preset", "core", "extra"],
        &["modules", "bogus"],
        &["bogus"],
    ];
    for args in cases {
        let output = xtask(args);
        assert!(
            !output.status.success(),
            "expected failure for {args:?}: {}",
            stdout(&output)
        );
    }
}

#[test]
fn incompatible_provider_build_is_refused_before_creating_output() {
    let output_dir = temp_output("conflicting-provider-refusal");
    let _ = std::fs::remove_dir_all(&output_dir);
    let output = xtask(&[
        "build",
        "--modules",
        "container-deployment-provider,k8s-deployment-provider",
        "--profile",
        "release",
        "--output",
        output_dir.to_str().expect("UTF-8 path"),
    ]);
    assert!(!output.status.success(), "{}", stdout(&output));
    assert!(stderr(&output).contains("conflict"), "{}", stderr(&output));
    assert!(
        !output_dir.exists(),
        "refusal must happen before Cargo or output creation"
    );
}

#[test]
fn build_option_errors_exit_nonzero() {
    let output_dir = temp_output("option-errors");
    let cases: Vec<Vec<&str>> = vec![
        vec!["build", "--preset", "core"],
        vec![
            "build",
            "--preset",
            "core",
            "--modules",
            "build-metadata",
            "--output",
            "x",
        ],
        vec![
            "build",
            "--preset",
            "core",
            "--profile",
            "bogus",
            "--output",
            "x",
        ],
        vec!["build", "--modules", "invented", "--output", "x"],
        vec!["build", "--preset", "core", "--unknown", "--output", "x"],
        vec!["build", "--preset", "core", "--output"],
    ];
    for args in cases {
        let output = xtask(&args);
        assert!(
            !output.status.success(),
            "expected failure for {args:?}: {}",
            stdout(&output)
        );
    }
    let _ = output_dir;
}

#[test]
fn help_exits_zero() {
    let output = xtask(&["--help"]);
    assert!(output.status.success());
    assert!(stdout(&output).contains("xtask build"));
}

#[test]
fn convert_projects_java_recipes_and_refuses_existing_output() {
    let dir = temp_output("convert-recipes");
    std::fs::create_dir(&dir).unwrap();
    let source = dir.join("java.yaml");
    let rust = dir.join("rust.yaml");
    let java = "schemaVersion: 3\nname: migration-test\nregistry: {repository: example.test}\ncontrolPlane:\n  modules: [build-metadata]\n  build: {mode: native}\n  config: {spring: {}}\nfunctions: [{name: echo, sdk: java}]\n";
    std::fs::write(&source, java).unwrap();
    let mut args = [
        "recipe",
        "convert",
        "--recipe",
        source.to_str().unwrap(),
        "--profile",
        "dev",
        "--output",
        rust.to_str().unwrap(),
    ];
    let converted = xtask(&args);
    assert!(converted.status.success(), "{}", stderr(&converted));
    let warnings: Vec<_> = stderr(&converted)
        .lines()
        .map(|line| line.split(": ").nth(1).unwrap().to_owned())
        .collect();
    assert_eq!(
        warnings,
        [
            "controlPlane.build",
            "controlPlane.config",
            "functions",
            "registry"
        ]
    );
    let validated = xtask(&["recipe", "validate", "--recipe", rust.to_str().unwrap()]);
    assert!(validated.status.success(), "{}", stderr(&validated));
    assert!(
        stdout(&validated).contains(
            "recipe: migration-test\nprofile: dev\narchitecturally valid: build-metadata\n"
        )
    );
    let original_output = std::fs::read(&rust).unwrap();
    assert!(!xtask(&args).status.success());
    assert_eq!(std::fs::read(&rust).unwrap(), original_output);
    args[7] = source.to_str().unwrap();
    assert!(!xtask(&args).status.success());
    assert_eq!(std::fs::read_to_string(&source).unwrap(), java);

    #[cfg(unix)]
    {
        let dangling = dir.join("link.yaml");
        let missing = dir.join("missing.yaml");
        std::os::unix::fs::symlink(&missing, &dangling).unwrap();
        args[7] = dangling.to_str().unwrap();
        assert!(!xtask(&args).status.success());
        assert_eq!(std::fs::read_link(dangling).unwrap(), missing);
        assert!(!missing.exists());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn convert_rejects_bad_projection_before_creating_output() {
    let dir = temp_output("convert-invalid");
    std::fs::create_dir(&dir).unwrap();
    let source = dir.join("java.yaml");
    let rust = dir.join("rust.yaml");
    let base =
        "schemaVersion: 3\nname: imported\ncontrolPlane: {modules: [], build: {mode: jvm}}\n";
    for (yaml, profile, expected) in [
        (base.to_owned(), "wrong", "--profile"),
        (
            base.replace("Version: 3", "Version: 1"),
            "dev",
            "schemaVersion 1",
        ),
        (
            base.replace("Version: 3", "Version: 2"),
            "dev",
            "schemaVersion 2",
        ),
        (
            "schemaVersion: 3\nname: functions-only\nfunctions: [{name: echo, sdk: java}]"
                .to_owned(),
            "dev",
            "controlPlane",
        ),
        (
            base.replace("modules: []", "modules: [autoscaler]"),
            "dev",
            "requires",
        ),
        (
            base.replace("modules: []", "modules: [], modules: []"),
            "dev",
            "duplicate",
        ),
        (
            format!("{base}---\n{base}"),
            "dev",
            "more than one document",
        ),
    ] {
        std::fs::write(&source, yaml).unwrap();
        let output = xtask(&[
            "recipe",
            "convert",
            "--recipe",
            source.to_str().unwrap(),
            "--profile",
            profile,
            "--output",
            rust.to_str().unwrap(),
        ]);
        assert!(!output.status.success());
        assert!(stderr(&output).contains(expected), "{}", stderr(&output));
        assert!(!rust.exists());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn verify_flag_is_unique_and_only_for_products() {
    for command in ["assemble", "cli"] {
        let missing = xtask(&["recipe", command, "--verify"]);
        assert!(
            stderr(&missing).contains("--recipe <file> is required"),
            "{}",
            stderr(&missing)
        );
        let duplicate = xtask(&["recipe", command, "--verify", "--verify"]);
        assert!(stderr(&duplicate).contains("unexpected recipe argument --verify"));
        let occupied = xtask(&[
            "recipe",
            command,
            "--verify",
            "--recipe",
            concat!(env!("CARGO_MANIFEST_DIR"), "/../recipes/cli-core.yaml"),
            "--output",
            ".",
        ]);
        assert!(
            stderr(&occupied).contains("new or empty"),
            "{}",
            stderr(&occupied)
        );
    }
    for command in ["convert", "validate"] {
        let invalid = xtask(&["recipe", command, "--verify"]);
        assert!(stderr(&invalid).contains("unexpected recipe argument --verify"));
    }
}

#[test]
fn cli_build_rejects_incompatible_selectors() {
    for (selectors, expected) in [
        (
            ["--preset=core", "--modules=build-metadata"],
            "mutually exclusive",
        ),
        (
            ["--preset=core", "--module-sources-file=unused.json"],
            "cannot be combined",
        ),
        (
            [
                "--modules=build-metadata",
                "--module-sources-file=unused.json",
            ],
            "cannot be combined",
        ),
    ] {
        let output = xtask(&["build", "--cli", selectors[0], selectors[1]]);
        assert!(!output.status.success());
        assert!(stderr(&output).contains(expected), "{}", stderr(&output));
    }
}

#[test]
fn cli_build_requires_clean_sources_without_verify_flag() {
    let source = temp_output("dirty-source");
    std::fs::create_dir_all(source.join("xtask")).unwrap();
    std::fs::write(source.join("xtask/Cargo.toml"), "").unwrap();
    std::fs::write(source.join("Cargo.lock"), "").unwrap();
    for args in [
        &["init", "--quiet"][..],
        &[
            "-c",
            "user.name=xtask",
            "-c",
            "user.email=xtask@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--allow-empty",
            "--quiet",
            "-m",
            "fixture",
        ],
    ] {
        assert!(
            Command::new("git")
                .current_dir(&source)
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    }
    let output_dir = source.join("output");
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .current_dir(&source)
        .args(["build", "--cli", "--preset=core", "--output"])
        .arg(&output_dir)
        .output()
        .unwrap();
    let published = output_dir.exists();
    std::fs::remove_dir_all(&source).unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("source tree is dirty"),
        "{}",
        stderr(&output)
    );
    assert!(!published);
}
