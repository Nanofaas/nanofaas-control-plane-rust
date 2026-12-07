use crate::CliError;
use crate::input::normalize_path;
use crate::spec::{Spec, decode_spec, read_spec_document};
use nanofaas_protocol::ExecutionMode;
use serde_json::Value;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) fn build(file: &Path, runtime: &str, local_image: bool) -> Result<Spec, CliError> {
    let mut document = read_spec_document(file)?;
    let cli_metadata = document
        .as_object_mut()
        .and_then(|object| object.remove("x-cli"));
    let mut desired = decode_spec(file, document)?;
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
    let build_options = cli_metadata
        .as_ref()
        .and_then(|recipe| recipe.get("build"))
        .filter(|value| !value.is_null())
        .ok_or_else(|| CliError::Runtime(format!("Missing x-cli.build in {}", file.display())))?;
    let context = nonblank_text_field(build_options, "context").ok_or_else(|| {
        CliError::Runtime(format!("Missing x-cli.build.context in {}", file.display()))
    })?;

    let manifest_path =
        normalize_path(std::path::absolute(file).map_err(|error| {
            CliError::Runtime(format!("Failed to resolve recipe path: {error}"))
        })?);
    let directory = manifest_path.parent().ok_or_else(|| {
        CliError::Runtime(format!("Missing recipe directory: {}", file.display()))
    })?;
    let build_context = normalize_path(directory.join(context));
    let dockerfile = normalize_path(
        build_context.join(
            nonblank_text_field(build_options, "dockerfile")
                .as_deref()
                .unwrap_or("Dockerfile"),
        ),
    );
    let push = build_options
        .get("push")
        .and_then(scalar_bool)
        .unwrap_or(true);
    if local_image {
        if push {
            return Err(CliError::Runtime(
                "--local-image requires x-cli.build.push: false".to_owned(),
            ));
        }
        if desired.execution_mode.unwrap_or(ExecutionMode::Deployment) != ExecutionMode::Deployment
        {
            return Err(CliError::Runtime(
                "--local-image requires executionMode DEPLOYMENT".to_owned(),
            ));
        }
    }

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

    let iid_directory = local_image.then(LocalImageDirectory::create).transpose()?;
    let iidfile = iid_directory
        .as_ref()
        .map(|directory| directory.0.join("iid"));

    command.args(["--tag", image]);
    if let Some(path) = &iidfile {
        command.arg("--iidfile").arg(path);
    }
    if let Some(platform) = nonblank_text_field(build_options, "platform") {
        command.args(["--platform", &platform]);
    }
    command.arg("-f").arg(dockerfile);
    if let Some(args) = build_options.get("buildArgs").and_then(Value::as_object) {
        for (name, value) in args {
            command
                .arg("--build-arg")
                .arg(format!("{name}={}", scalar_text(value)));
        }
    }
    let status = command
        .arg(build_context)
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
    if let Some(path) = &iidfile {
        desired.image = Some(verify_local_image(runtime, path)?);
    }
    Ok(desired)
}

fn verify_local_image(runtime: &str, iidfile: &Path) -> Result<String, CliError> {
    const MAX_ID_BYTES: u64 = 128;
    let mut raw = String::new();
    std::fs::File::open(iidfile)
        .and_then(|file| file.take(MAX_ID_BYTES + 1).read_to_string(&mut raw))
        .map_err(|error| {
            CliError::Runtime(format!(
                "{runtime} did not write the local image ID to {}: {error}",
                iidfile.display()
            ))
        })?;
    if raw.len() as u64 > MAX_ID_BYTES {
        return Err(CliError::Runtime("local image ID is too long".to_owned()));
    }
    let requested = full_image_id(&raw, "local image ID")?;

    let output = Command::new(runtime)
        .args(["image", "inspect", "--format", "{{.Id}}", &requested])
        .output()
        .map_err(|error| {
            CliError::Runtime(format!(
                "Failed to inspect local image {requested} with {runtime}: {error}"
            ))
        })?;
    if !output.status.success() {
        let failure = output.status.code().map_or_else(
            || output.status.to_string(),
            |code| format!("exit code {code}"),
        );
        return Err(CliError::Runtime(format!(
            "Built image {requested} is not available in the local {runtime} image store \
             ({runtime} image inspect failed with {failure})"
        )));
    }
    let inspected = full_image_id(
        std::str::from_utf8(&output.stdout)
            .unwrap_or_default()
            .trim(),
        &format!("{runtime} image inspect"),
    )?;
    if inspected != requested {
        return Err(CliError::Runtime(format!(
            "Built image ID {requested} does not match the local {runtime} image ID {inspected}"
        )));
    }
    Ok(requested)
}

fn full_image_id(raw: &str, source: &str) -> Result<String, CliError> {
    let text = raw.trim();
    let hex = text.strip_prefix("sha256:").unwrap_or(text);
    if hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(format!("sha256:{}", hex.to_ascii_lowercase()))
    } else {
        Err(CliError::Runtime(format!(
            "{source} did not report a full sha256 image ID: '{text}'"
        )))
    }
}

struct LocalImageDirectory(PathBuf);

impl LocalImageDirectory {
    fn create() -> Result<Self, CliError> {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let path =
            std::env::temp_dir().join(format!("nanofaas-image-id-{}-{stamp}", std::process::id()));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path).map_err(|error| {
            CliError::Runtime(format!(
                "Cannot create image-ID directory {}: {error}",
                path.display()
            ))
        })?;
        Ok(Self(path))
    }
}

impl Drop for LocalImageDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn nonblank_text_field(object: &Value, field: &str) -> Option<String> {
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

fn scalar_bool(value: &Value) -> Option<bool> {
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
