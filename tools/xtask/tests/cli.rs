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
fn retired_recipe_commands_are_rejected() {
    for command in ["validate", "assemble", "cli", "convert"] {
        let output = xtask(&["recipe", command]);
        assert!(!output.status.success());
        assert!(stderr(&output).contains("unknown command recipe"));
    }
}

#[test]
fn invalid_selection_never_creates_artifact_output() {
    let output_dir = temp_output("invalid-selection");
    for (modules, error) in [
        ("async-queue,async-queue", "duplicate"),
        ("offline-queue", "unknown"),
        ("forecasting-wasm", "requires"),
    ] {
        let output = xtask(&[
            "build",
            "--modules",
            modules,
            "--output",
            output_dir.to_str().unwrap(),
        ]);
        assert!(!output.status.success());
        assert!(
            stderr(&output).to_lowercase().contains(error),
            "{}",
            stderr(&output)
        );
        assert!(!output_dir.exists());
    }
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
fn verify_flag_is_unique_and_requires_empty_output() {
    for command in [&["build"][..], &["build", "--cli"]] {
        let mut args = command.to_vec();
        args.extend(["--preset=core", "--verify", "--output", "."]);
        let occupied = xtask(&args);
        assert!(
            stderr(&occupied).contains("new or empty"),
            "{}",
            stderr(&occupied)
        );
        args.push("--verify");
        assert!(stderr(&xtask(&args)).contains("unknown option --verify"));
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
fn cli_rejects_an_unverified_or_implicit_selection() {
    for selector in ["--preset=core", "--modules=async-queue", "--verify"] {
        let run = xtask(&["build", "--cli", selector, "--output", "."]);
        assert!(!run.status.success());
        assert!(stderr(&run).contains("recipe"), "{}", stderr(&run));
    }
}

#[test]
fn cli_build_requires_clean_sources() {
    let source = temp_output("dirty-source");
    std::fs::create_dir_all(source.join("tools/xtask")).unwrap();
    std::fs::write(source.join("tools/xtask/Cargo.toml"), "").unwrap();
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
        .args(["build", "--cli", "--verify", "--preset=core", "--output"])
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
