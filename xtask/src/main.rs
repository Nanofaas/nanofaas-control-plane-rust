use std::path::{Path, PathBuf};
use std::process::ExitCode;
use xtask::verify::Scope;
use xtask::{Profile, describe_selection, resolve_selection, run_selected_build, run_selected_cli};
use xtask::{modules::repository_root, selection::Selection};

mod recipe;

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
        "recipe" => recipe_command(&args[1..]),
        other => Err(format!("unknown command {other}")),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecipeCommand {
    Validate,
    Assemble,
    Convert,
    Cli,
}

fn recipe_command(args: &[String]) -> Result<(), String> {
    let (command, options) = match args.split_first() {
        Some((command, options)) if command == "validate" => (RecipeCommand::Validate, options),
        Some((command, options)) if command == "assemble" => (RecipeCommand::Assemble, options),
        Some((command, options)) if command == "convert" => (RecipeCommand::Convert, options),
        Some((command, options)) if command == "cli" => (RecipeCommand::Cli, options),
        _ => {
            return Err(
                "expected recipe validate, recipe assemble, recipe cli or recipe convert".into(),
            );
        }
    };
    let mut explicit_verify = false;
    let mut recipe_path = None;
    let mut output = None;
    let mut profile = None;
    let mut index = 0;
    while let Some(argument) = options.get(index) {
        if let Some(value) = take_option_value(options, &mut index, "--recipe")? {
            if recipe_path.replace(PathBuf::from(value)).is_some() {
                return Err("--recipe specified more than once".into());
            }
        } else if command != RecipeCommand::Validate
            && let Some(value) = take_option_value(options, &mut index, "--output")?
        {
            if output.replace(PathBuf::from(value)).is_some() {
                return Err("--output specified more than once".into());
            }
        } else if argument == "--verify"
            && !explicit_verify
            && matches!(command, RecipeCommand::Assemble | RecipeCommand::Cli)
        {
            explicit_verify = true;
        } else if command == RecipeCommand::Convert
            && let Some(value) = take_option_value(options, &mut index, "--profile")?
        {
            if profile.replace(value).is_some() {
                return Err("--profile specified more than once".into());
            }
        } else {
            return Err(format!("unexpected recipe argument {argument}"));
        }
        index += 1;
    }

    match command {
        RecipeCommand::Validate => {
            let path = recipe_path.ok_or("--recipe <file> is required")?;
            let recipe = recipe::Recipe::load(&path)?;
            println!(
                "recipe: {}\nprofile: {}\n{}",
                recipe.name,
                recipe.profile.as_str(),
                describe_selection(&recipe.modules.ids)
            );
        }
        RecipeCommand::Assemble => {
            let path = recipe_path.ok_or("--recipe <file> is required")?;
            let recipe = recipe::Recipe::load(&path)?;
            let output = output.ok_or("--output <directory> is required")?;
            let repo = repository_root()?;
            let state = verify_inputs(&repo, &output, &recipe.modules, Scope::Distribution)?;
            if recipe.cli {
                let (server, cli) = xtask::bundle::assemble_at(
                    &recipe.modules,
                    recipe.profile,
                    &output,
                    &repo,
                    &state,
                )?;
                report(&server)?;
                report(&cli)?;
                println!("artifact manifest: {}", server.display());
                println!("CLI artifact manifest: {}", cli.display());
            } else {
                let server = run_selected_build(
                    &recipe.modules,
                    recipe.profile,
                    &output,
                    &repo,
                    Some(&state),
                )?;
                report(&server.manifest_path)?;
                println!("artifact manifest: {}", server.manifest_path.display());
            }
        }
        RecipeCommand::Cli => {
            let recipe = recipe::Recipe::load(&recipe_path.ok_or("--recipe <file> is required")?)?;
            let output = output.ok_or("--output <directory> is required")?;
            let repo = repository_root()?;
            let state = verify_inputs(&repo, &output, &recipe.modules, Scope::Cli)?;
            let manifest = run_selected_cli(
                &recipe.modules,
                recipe.profile,
                &output,
                &repo,
                Some(&state),
            )?;
            report(&manifest)?;
            println!("CLI artifact manifest: {}", manifest.display());
        }
        RecipeCommand::Convert => {
            let path = recipe_path.ok_or("--recipe <file> is required")?;
            let profile = profile.ok_or("--profile <release|dev> is required")?;
            let output = output.ok_or("--output <file> is required")?;
            recipe::convert(&path, &profile, &output)?;
        }
    }
    Ok(())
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
    let requested = selector.resolve()?;
    let output = output.ok_or_else(|| "--output <directory> is required".to_string())?;
    let repo = repository_root()?;
    if cli {
        let state = verify_inputs(&repo, &output, &requested, Scope::Cli)?;
        let manifest = run_selected_cli(&requested, profile, &output, &repo, Some(&state))?;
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
    println!(
        "  xtask build --cli (--preset core|--modules <comma,list>|--module-sources-file <json>)"
    );
    println!("    [--profile release|dev] --output <directory>");
    println!("  xtask recipe validate --recipe <file>");
    println!("  xtask recipe assemble [--verify] --recipe <file> --output <directory>");
    println!("  xtask recipe cli [--verify] --recipe <file> --output <directory>");
    println!(
        "  xtask recipe convert --recipe <java-file> --profile release|dev --output <new-file>"
    );
    println!();
    println!("--preset and --modules are mutually exclusive. --profile defaults to release.");
    println!("Builds are locked, with no default features and the exact module set.");
    println!("The --cli option builds and verifies only the CLI.");
}
