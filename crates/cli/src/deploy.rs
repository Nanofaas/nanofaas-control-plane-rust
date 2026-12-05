use crate::CliError;
use crate::spec::{Spec, decode_spec, read_spec_document};
use serde_json::Value;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

pub(crate) fn build(file: &Path, runtime: &str) -> Result<Spec, CliError> {
    let mut document = read_spec_document(file)?;
    let recipe = document
        .as_object_mut()
        .and_then(|object| object.remove("x-cli"));
    let desired = decode_spec(file, document)?;
    let image = desired
        .image
        .as_deref()
        .filter(|image| !image.trim().is_empty())
        .ok_or_else(|| {
            CliError::Runtime(format!(
                "Missing image in function spec: {}",
                file.display()
            ))
        })?;
    let build = recipe
        .as_ref()
        .and_then(|recipe| recipe.get("build"))
        .filter(|value| !value.is_null())
        .ok_or_else(|| CliError::Runtime(format!("Missing x-cli.build in {}", file.display())))?;
    let context = text(build, "context").ok_or_else(|| {
        CliError::Runtime(format!("Missing x-cli.build.context in {}", file.display()))
    })?;

    let manifest =
        normalize(std::path::absolute(file).map_err(|error| {
            CliError::Runtime(format!("Failed to resolve recipe path: {error}"))
        })?);
    let directory = manifest.parent().ok_or_else(|| {
        CliError::Runtime(format!("Missing recipe directory: {}", file.display()))
    })?;
    let context = normalize(directory.join(context));
    let dockerfile =
        normalize(context.join(text(build, "dockerfile").as_deref().unwrap_or("Dockerfile")));
    let push = build.get("push").and_then(boolean).unwrap_or(true);

    let mut command = Command::new(runtime);
    let operation = match runtime {
        "docker" => {
            command.args(["buildx", "build", if push { "--push" } else { "--load" }]);
            "docker buildx"
        }
        "podman" if !push => {
            command.arg("build");
            "podman build"
        }
        "podman" => {
            return Err(CliError::Runtime(
                "--push is not supported with podman runtime. Disable it or use docker runtime."
                    .to_owned(),
            ));
        }
        _ => {
            return Err(CliError::Runtime(format!(
                "Unsupported container runtime: {runtime}"
            )));
        }
    };

    command.args(["--tag", image]);
    if let Some(platform) = text(build, "platform") {
        command.args(["--platform", &platform]);
    }
    command.arg("-f").arg(dockerfile);
    if let Some(args) = build.get("buildArgs").and_then(Value::as_object) {
        for (name, value) in args {
            command
                .arg("--build-arg")
                .arg(format!("{name}={}", scalar_text(value)));
        }
    }
    let status = command
        .arg(context)
        .status()
        .map_err(|error| CliError::Runtime(format!("Failed to run {operation}: {error}")))?;
    if !status.success() {
        let failure = status
            .code()
            .map_or_else(|| status.to_string(), |code| format!("exit code {code}"));
        return Err(CliError::Runtime(format!(
            "{operation} failed with {failure}"
        )));
    }
    Ok(desired)
}

fn text(object: &Value, field: &str) -> Option<String> {
    object
        .get(field)
        .filter(|value| !value.is_null())
        .map(scalar_text)
        .filter(|text| !text.trim().is_empty())
}

fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        Value::Array(_) | Value::Object(_) => String::new(),
        _ => value.to_string(),
    }
}

fn boolean(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        Value::Number(value) => value
            .as_i64()
            .map(|n| n != 0)
            .or_else(|| value.as_u64().map(|n| n != 0)),
        Value::String(value) => value.trim().parse().ok(),
        _ => None,
    }
}

// Normalize lexically, as Java Path.normalize does. Docker owns validation
// of these paths, which can include symlinks or be absent at this point.
fn normalize(path: PathBuf) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                normalized.pop();
            }
            Component::CurDir => {}
            _ => normalized.push(component.as_os_str()),
        }
    }
    normalized
}
