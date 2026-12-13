//! Private exec credential executor.
//!
//! The optional Kubernetes provider uses this module for credential loading and
//! refresh. It owns the local child, parses credential output from stdout and
//! returns a concrete credential update.
//!
//! Corrected behavior (D30/D31):
//! - exec arguments are passed literally, without an implicit shell;
//! - diagnostic stderr is discarded, never merged into credential stdout;
//! - parser errors and diagnostics never contain raw credential bytes.
//!
//! Java-observed behavior retained: JSON and YAML output, valid output on a
//! nonzero exit, token precedence over certificate, empty token distinct from
//! absent token, ignored expiration, and missing/nonexecutable commands as a
//! no-change fallback. Command resolution uses the parent PATH before child
//! environment overrides. No output cap or timeout policy is added.

use std::fmt;
use std::io;
use std::path::Path;
use std::process::Stdio;

use kube::config::ExecConfig;
use nanofaas_execution_runtime::child_process::ChildProcess;
use serde::Deserialize;
use serde::de::IgnoredAny;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

/// Result of one exec invocation. No state persists after the call.
pub(crate) enum ExecUpdate {
    Unchanged,
    Token(String),
    Certificate {
        client_certificate_data: String,
        client_key_data: String,
    },
}

impl fmt::Debug for ExecUpdate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unchanged => formatter.write_str("Unchanged"),
            Self::Token(_) => formatter.write_str("Token(<redacted>)"),
            Self::Certificate { .. } => formatter.write_str("Certificate(<redacted>)"),
        }
    }
}

/// Redacted executor failures. Only the I/O category is retained; command
/// paths, arguments, environment, stdout, stderr and parser input are excluded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecError {
    Spawn(io::ErrorKind),
    Wait(io::ErrorKind),
}

impl fmt::Display for ExecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spawn(kind) => write!(formatter, "exec spawn failed ({kind:?})"),
            Self::Wait(kind) => write!(formatter, "exec wait failed ({kind:?})"),
        }
    }
}

impl std::error::Error for ExecError {}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecCredential {
    api_version: Option<String>,
    // Java's ExecCredential has a String kind field, although it is never used
    // for selection. Keep normal string/null parsing so malformed object-kind
    // output still fails; scalar-coercion parity needs separate oracle evidence.
    #[allow(dead_code)]
    kind: Option<String>,
    status: Option<ExecStatus>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecStatus {
    token: Option<String>,
    client_certificate_data: Option<String>,
    client_key_data: Option<String>,
}

/// Resolve against the parent's PATH, skipping candidates that cannot start.
/// Bootstrap owns rebasing explicit relative command paths.
fn spawn_exec(exec: &ExecConfig) -> Result<Option<ChildProcess>, ExecError> {
    let Some(command) = exec.command.as_deref() else {
        return Ok(None);
    };
    if command.contains(std::path::MAIN_SEPARATOR) {
        return spawn_command(Path::new(command), exec);
    }
    let Some(path) = std::env::var_os("PATH") else {
        return Ok(None);
    };
    let candidates = std::env::split_paths(&path)
        .map(|dir| dir.join(command))
        .filter(|candidate| candidate.is_file());
    for candidate in candidates {
        let Ok(candidate) = std::path::absolute(candidate) else {
            continue;
        };
        // An absolute path prevents a second lookup in the child's override PATH.
        if let Some(child) = spawn_command(&candidate, exec)? {
            return Ok(Some(child));
        }
    }
    Ok(None)
}

/// Java accepts a complete leading JSON value followed by trailing text.
/// serde-saphyr rejects that trailing text, so locate the leading JSON value
/// with a streaming serde_json deserializer (no `Value` tree) and parse only
/// that prefix with the existing serde-saphyr DTO path, retaining its observed
/// scalar coercions. Input without a complete leading JSON value, including
/// YAML, retains the full-document serde-saphyr path.
fn parse_credential(stdout: &str) -> Option<ExecCredential> {
    let input = match leading_json_len(stdout) {
        Some(length) => &stdout[..length],
        None => stdout,
    };
    serde_saphyr::from_str(input).ok()
}

fn leading_json_len(stdout: &str) -> Option<usize> {
    let mut stream = serde_json::Deserializer::from_str(stdout).into_iter::<IgnoredAny>();
    stream.next()?.ok()?;
    Some(stream.byte_offset())
}

fn spawn_command(program: &Path, exec: &ExecConfig) -> Result<Option<ChildProcess>, ExecError> {
    let mut command = Command::new(program);
    if let Some(args) = &exec.args {
        command.args(args);
    }
    if let Some(env) = &exec.env {
        for variable in env {
            let (Some(name), Some(value)) = (variable.get("name"), variable.get("value")) else {
                continue;
            };
            command.env(name, value);
        }
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    match ChildProcess::spawn(command) {
        Ok(child) => Ok(Some(child)),
        Err(error) => match error.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied => Ok(None),
            kind => Err(ExecError::Spawn(kind)),
        },
    }
}

/// Execute one local exec credential command. No output is logged or retained
/// after the call beyond the selected credential update.
pub(crate) async fn execute(exec: &ExecConfig) -> Result<ExecUpdate, ExecError> {
    let Some(mut child) = spawn_exec(exec)? else {
        return Ok(ExecUpdate::Unchanged);
    };
    let mut stdout = child.child().stdout.take().expect("piped stdout");
    let mut bytes = Vec::new();
    tokio::try_join!(child.wait(), stdout.read_to_end(&mut bytes))
        .map_err(|error| ExecError::Wait(error.kind()))?;

    // Nonzero exit does not discard valid structured stdout.
    let Ok(stdout) = std::str::from_utf8(&bytes) else {
        return Ok(ExecUpdate::Unchanged);
    };
    let Some(credential) = parse_credential(stdout) else {
        return Ok(ExecUpdate::Unchanged);
    };
    // Preserve Java `Objects.equals`: Some("") is distinct from absent.
    if credential.api_version != exec.api_version {
        return Ok(ExecUpdate::Unchanged);
    }
    let Some(status) = credential.status else {
        return Ok(ExecUpdate::Unchanged);
    };
    if let Some(token) = status.token {
        // Some token wins even when empty; it must remain distinct from absent.
        return Ok(ExecUpdate::Token(token));
    }
    match (status.client_certificate_data, status.client_key_data) {
        (Some(certificate), Some(key)) if !certificate.is_empty() && !key.is_empty() => {
            Ok(ExecUpdate::Certificate {
                client_certificate_data: certificate,
                client_key_data: key,
            })
        }
        _ => Ok(ExecUpdate::Unchanged),
    }
}

#[cfg(test)]
#[path = "../tests/support/kubernetes_exec.rs"]
mod kubernetes_exec_tests;
