use std::path::{Path, PathBuf};
use std::process::ExitCode;
use xtask::verify::Scope;
use xtask::{Profile, describe_selection, resolve_selection, run_selected_build, run_selected_cli};
use xtask::{modules::repository_root, selection::Selection};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(command) = args.first() else {
        print_usage();
        return Err("missing command".into());
    };
    match command.as_str() {
        "--help" | "-h" => {
            print_usage();
            Ok(())
        }
        "modules" => modules_command(&args[1..]),
        "build" => build_command(&args[1..]),
        other => Err(format!("unknown command {other}")),
    }
}

fn modules_command(args: &[String]) -> Result<(), String> {
    let Some(subcommand) = args.first() else {
        return Err("missing modules subcommand".into());
    };
    if subcommand == "list" {
        if args.len() != 1 {
            return Err("modules list does not take arguments".into());
        }
        for id in xtask::modules::known_ids()? {
            println!("{id}");
        }
        return Ok(());
    }
    if subcommand != "validate" {
        return Err(format!("unknown modules subcommand {subcommand}"));
    }
    let options = parse_selector_options(&args[1..])?;
    let requested = options.resolve()?;
    println!("{}", describe_selection(&requested.ids));
    Ok(())
}

fn verify_inputs(
    root: &Path,
    output: &Path,
    selection: &Selection,
    scope: Scope,
) -> Result<xtask::SourceState, String> {
    if output.is_symlink() {
        return Err("output must not be a symbolic link".into());
    }
    xtask::preflight_output(output)?;
    let before = xtask::read_source_state(root)?;
    if before.dirty {
        return Err("source tree is dirty; verification requires a clean checkout".into());
    }
    selection.check_sources()?;
    xtask::verify::run_for(root, selection, scope)?;
    selection.check_sources()?;
    xtask::verify_source_unchanged(&before, &xtask::read_source_state(root)?)?;
    Ok(before)
}

fn report(path: &Path) -> Result<(), String> {
    let data = std::fs::read(path).map_err(|e| e.to_string())?;
    let manifest: serde_json::Value = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
    println!(
        "Verified {}: revision={} sources={} profile={} target={} sha256={}",
        path.display(),
        manifest["sourceCommit"],
        manifest["moduleSources"],
        manifest["profile"],
        manifest["target"],
        manifest["binarySha256"]
    );
    Ok(())
}

fn build_command(args: &[String]) -> Result<(), String> {
    let mut selector = SelectorOptions::default();
    let mut profile = Profile::Release;
    let mut cli = false;
    let mut verify = false;
    let mut output: Option<PathBuf> = None;
    let mut index = 0;
    while index < args.len() {
        let argument = args[index].clone();
        if let Some(value) = take_option_value(args, &mut index, "--preset")? {
            set_selector(&mut selector, SelectorKind::Preset, value)?;
        } else if let Some(value) = take_option_value(args, &mut index, "--module-sources-file")? {
            if selector.sources.replace(value.into()).is_some() {
                return Err("--module-sources-file specified more than once".into());
            }
        } else if let Some(value) = take_option_value(args, &mut index, "--modules")? {
            set_selector(&mut selector, SelectorKind::Modules, value)?;
        } else if argument == "--cli" && !cli {
            cli = true;
        } else if argument == "--verify" && !verify {
            verify = true;
        } else if let Some(value) = take_option_value(args, &mut index, "--profile")? {
            profile = Profile::parse(&value)?;
        } else if let Some(value) = take_option_value(args, &mut index, "--output")? {
            if output.replace(PathBuf::from(value)).is_some() {
                return Err("--output specified more than once".into());
            }
        } else if argument.starts_with('-') {
            return Err(format!("unknown option {argument}"));
        } else {
            return Err(format!("unexpected argument {argument}"));
        }
        index += 1;
    }
    let explicit =
        selector.preset.is_some() || selector.modules.is_some() || selector.sources.is_some();
    if cli && !explicit {
        return Err("The CLI requires a recipe selection".into());
    }
    let requested = selector.resolve()?;
    if cli && !verify {
        return Err("The CLI requires a verified recipe. Use ./gradlew assembleRecipeCli -Precipe=recipes/cli-core.yaml".into());
    }
    let output = output.ok_or_else(|| "--output <directory> is required".to_string())?;
    let repo = repository_root()?;
    if cli {
        let state = verify_inputs(&repo, &output, &requested, Scope::Cli)?;
        let manifest = run_selected_cli(&requested, profile, &output, &repo, &state)?;
        report(&manifest)?;
        println!("CLI artifact manifest: {}", manifest.display());
        return Ok(());
    }
    let state = verify
        .then(|| verify_inputs(&repo, &output, &requested, Scope::Distribution))
        .transpose()?;
    let outcome = run_selected_build(&requested, profile, &output, &repo, state.as_ref())?;
    if verify {
        report(&outcome.manifest_path)?;
    } else {
        println!("Fast build without recipe verification");
    }
    println!(
        "artifact manifest: {}\nmodules: {}\nbinary sha256: {}",
        outcome.manifest_path.display(),
        if outcome.manifest.effective_modules.is_empty() {
            "(none)".to_string()
        } else {
            outcome.manifest.effective_modules.join(",")
        },
        outcome.manifest.binary_sha256
    );
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SelectorKind {
    Preset,
    Modules,
}

#[derive(Debug, Default)]
struct SelectorOptions {
    preset: Option<String>,
    modules: Option<String>,
    sources: Option<PathBuf>,
}

impl SelectorOptions {
    fn resolve(self) -> Result<Selection, String> {
        if let Some(file) = self.sources {
            if self.preset.is_some() || self.modules.is_some() {
                return Err(
                    "--module-sources-file cannot be combined with --preset or --modules".into(),
                );
            }
            Selection::from_file(&file)
        } else {
            resolve_selection(self.preset.as_deref(), self.modules.as_deref())
                .map(Selection::official)
        }
    }
}

fn parse_selector_options(args: &[String]) -> Result<SelectorOptions, String> {
    let mut selector = SelectorOptions::default();
    let mut index = 0;
    while index < args.len() {
        let argument = args[index].clone();
        if let Some(value) = take_option_value(args, &mut index, "--preset")? {
            set_selector(&mut selector, SelectorKind::Preset, value)?;
        } else if let Some(value) = take_option_value(args, &mut index, "--module-sources-file")? {
            if selector.sources.replace(value.into()).is_some() {
                return Err("--module-sources-file specified more than once".into());
            }
        } else if let Some(value) = take_option_value(args, &mut index, "--modules")? {
            set_selector(&mut selector, SelectorKind::Modules, value)?;
        } else if argument.starts_with('-') {
            return Err(format!("unknown option {argument}"));
        } else {
            return Err(format!("unexpected argument {argument}"));
        }
        index += 1;
    }
    Ok(selector)
}

fn set_selector(
    selector: &mut SelectorOptions,
    kind: SelectorKind,
    value: String,
) -> Result<(), String> {
    match kind {
        SelectorKind::Preset => {
            if selector.preset.replace(value).is_some() {
                return Err("--preset specified more than once".into());
            }
        }
        SelectorKind::Modules => {
            if selector.modules.replace(value).is_some() {
                return Err("--modules specified more than once".into());
            }
        }
    }
    Ok(())
}

/// Accept both `--option value` and `--option=value`. Returns `Ok(None)` when
/// the current argument is not this option.
fn take_option_value(
    args: &[String],
    index: &mut usize,
    option: &str,
) -> Result<Option<String>, String> {
    let argument = &args[*index];
    if argument == option {
        *index += 1;
        let value = args
            .get(*index)
            .ok_or_else(|| format!("{option} requires a value"))?;
        if value.starts_with('-') {
            return Err(format!("{option} requires a value"));
        }
        return Ok(Some(value.clone()));
    }
    if let Some(value) = argument.strip_prefix(&format!("{option}=")) {
        return Ok(Some(value.to_string()));
    }
    Ok(None)
}

fn print_usage() {
    println!("Usage:");
    println!("  xtask modules list");
    println!("  xtask modules validate --module-sources-file <json>");
    println!("  xtask build --module-sources-file <json> [--verify] --output <directory>");
    println!("  xtask modules validate --preset core|java-default");
    println!("  xtask modules validate --modules <comma,list>");
    println!("  xtask build --preset core|java-default --profile release|dev --output <directory>");
    println!("  xtask build --modules <comma,list> --profile release|dev --output <directory>");
    println!("  ./gradlew assembleRecipeCli -Precipe=recipes/cli-core.yaml");
    println!("--preset and --modules are mutually exclusive. --profile defaults to release.");
    println!("Builds are locked, with no default features and the exact module set.");
    println!("The Gradle recipe selects and verifies the CLI modules.");
}
