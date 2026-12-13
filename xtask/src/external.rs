//! Recipe-specific bindings for external packages. Only the generated alias
//! (never a URL, user-provided identifier or package name) enters Rust code.
use crate::selection::Selection;
use std::{fs, io, path::Path};
use toml::Value;

/// Cargo keys path packages by their lexical paths. Resolve an external
/// module's references to the *same* support crates used by both hosts.
pub(crate) fn project(selection: &Selection, repo: &Path, workspace: &Path) -> io::Result<()> {
    for (index, module) in selection.external.values().enumerate() {
        let root = &module.source.root;
        let dir = workspace.join(format!("platform/modules/.selected_{index}"));
        fs::create_dir(&dir)?;
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if !matches!(
                entry.file_name().to_str(),
                Some("Cargo.toml" | "Cargo.lock" | "target" | ".git")
            ) {
                crate::composition::link(&entry.path(), &dir.join(entry.file_name()))?;
            }
        }
        let manifest = projected_manifest(root, repo, workspace)?;
        fs::write(
            dir.join("Cargo.toml"),
            toml::to_string(&manifest).map_err(io::Error::other)?,
        )?;
    }
    Ok(())
}

pub(crate) fn projected_manifest(root: &Path, repo: &Path, workspace: &Path) -> io::Result<Value> {
    let mut manifest: Value =
        toml::from_str(&fs::read_to_string(root.join("Cargo.toml"))?).map_err(io::Error::other)?;
    if manifest
        .get("package")
        .and_then(|p| p.get("workspace"))
        .is_some()
        || manifest
            .get("package")
            .and_then(Value::as_table)
            .is_some_and(|fields| {
                fields
                    .values()
                    .any(|v| v.get("workspace").and_then(Value::as_bool) == Some(true))
            })
        || manifest
            .get("lints")
            .and_then(|l| l.get("workspace"))
            .and_then(Value::as_bool)
            == Some(true)
    {
        return Err(io::Error::other(
            "external package must be self-contained: workspace inheritance is unsupported",
        ));
    }
    map_dependencies(&mut manifest, root, repo, workspace)?;
    Ok(manifest)
}

fn map_dependencies(
    manifest: &mut Value,
    root: &Path,
    repo: &Path,
    workspace: &Path,
) -> io::Result<()> {
    for key in ["dependencies", "dev-dependencies", "build-dependencies"] {
        let Some(deps) = manifest.get_mut(key).and_then(Value::as_table_mut) else {
            continue;
        };
        for (name, dep) in deps.iter_mut() {
            if dep.get("workspace").and_then(Value::as_bool) == Some(true) {
                return Err(io::Error::other(format!(
                    "dependency {name}: workspace inheritance is unsupported for external packages"
                )));
            }
            if let Some(path) = dep.get("path").and_then(Value::as_str) {
                let original = root.join(path).canonicalize()?;
                let resolved = match original.strip_prefix(repo) {
                    Ok(rel)
                        if [
                            "platform/control-plane/core/core-api",
                            "platform/control-plane/core/core-services",
                            "platform/control-plane/core/execution-runtime",
                            "crates/protocol",
                        ]
                        .iter()
                        .any(|public| rel == Path::new(public)) =>
                    {
                        workspace.join(rel)
                    }
                    _ => {
                        return Err(io::Error::other(format!(
                            "unbound path dependency {name}: external packages may reference only core or protocol by path"
                        )));
                    }
                };
                dep["path"] = Value::String(
                    resolved
                        .to_str()
                        .ok_or_else(|| io::Error::other("non-UTF8 dependency path"))?
                        .into(),
                );
            }
        }
    }
    if let Some(targets) = manifest.get_mut("target").and_then(Value::as_table_mut) {
        for (_, target) in targets.iter_mut() {
            map_dependencies(target, root, repo, workspace)?;
        }
    }
    Ok(())
}

pub(crate) fn bind(
    selection: &Selection,
    dir: &Path,
    side: &str,
    modules_path: &str,
    manifest: &mut Value,
    cli: &mut String,
) -> io::Result<()> {
    let mut queues = String::new();
    let mut metrics = String::new();
    let mut startup = String::new();
    let mut commands = String::new();
    let mut dispatch = String::new();
    for (index, (identity, module)) in selection.external.iter().enumerate() {
        let alias = format!("selected_{index}");
        let mut dep = toml::Table::new();
        dep.insert("package".into(), Value::String(module.package.clone()));
        dep.insert(
            "version".into(),
            Value::String(format!("={}", module.version)),
        );
        dep.insert(
            "path".into(),
            Value::String(format!("{modules_path}/.{alias}")),
        );
        dep.insert("default-features".into(), Value::Boolean(false));
        dep.insert(
            "features".into(),
            Value::Array(vec![Value::String(side.into())]),
        );
        manifest["dependencies"]
            .as_table_mut()
            .unwrap()
            .insert(alias.clone(), Value::Table(dep));
        if side == "cli" {
            if module.cli {
                cli.push_str(&format!(
                    "const _: () = assert!(!{alias}::cli::COMMANDS.is_empty());\n"
                ));
                commands.push_str(&format!(
                    "for command in {alias}::cli::COMMANDS {{ println!(\"  {{command}}\"); }}\n"
                ));
                dispatch.push_str(&format!("if {alias}::cli::COMMANDS.contains(&name) {{ return Some({alias}::cli::run(args)); }}\n"));
            } else {
                cli.push_str(&format!(
                    "const _: () = assert!({alias}::cli::COMMANDS.is_empty());\n"
                ));
            }
            continue;
        }
        match module.role.as_str() {
            "queue" => queues.push_str(&format!("Queue{index} => {alias},\n")),
            "autoscaler" => {
                let mut bound = false;
                for (idx, (key, other)) in selection.external.iter().enumerate() {
                    if other.role != "queue"
                        || !module
                            .strong
                            .iter()
                            .any(|dep| dep == key || Some(dep.as_str()) == key.split('@').next())
                    {
                        continue;
                    }
                    bound = true;
                    metrics.push_str(&format!("if strategy == selected_{idx}::strategy::STRATEGY.id() {{ {alias}::apply(function, {alias}::scale(function,pending)); }}\n"));
                }
                if !bound {
                    return Err(io::Error::other(format!(
                        "{identity} must declare the selected external queue as a strong dependency"
                    )));
                }
            }
            _ => startup.push_str(&format!("{alias}::register()?;\n")),
        }
    }
    if side == "cli" {
        cli.push_str(&format!("fn external_help() {{ {commands} }}\nfn external_command(args:&[String])->Option<i32> {{ let name=args.first()?.as_str(); let _=name; {dispatch} None }}\n"));
    } else {
        if !queues.is_empty() {
            manifest["features"].as_table_mut().unwrap().insert(
                "external-queue-runtime".into(),
                Value::Array(vec![Value::String("dep:nanofaas-scheduler".into())]),
            );
            fs::write(
                dir.join(".queues.rs"),
                format!(
                    "external_queues! {{ {queues} }}\n#[allow(unused_variables)] pub(crate) fn observe(strategy:&str,function:&str,pending:usize) {{ {metrics} }}\n"
                ),
            )?;
        }
        fs::write(
            dir.join(".startup.rs"),
            format!("fn register_extensions()->Result<(),String> {{ {startup} Ok(()) }}\n"),
        )?;
    }
    Ok(())
}
