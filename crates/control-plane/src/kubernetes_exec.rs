//! Private exec credential executor.
//!
//! This module is compiled for the private test suite and the optional provider
//! feature for the current private
//! milestone. It owns one local child process per call, parses structured
//! credential output from stdout only, and returns a concrete credential update.
//! It does not integrate with bootstrap or the shared client yet.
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
use std::path::PathBuf;
use std::process::Stdio;

use crate::child_process::ChildProcess;
use kube::config::ExecConfig;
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

/// Resolve a bare command against the parent PATH before child environment
/// overrides are applied. A command containing a separator is used as-is;
/// bootstrap owns relative-path rebasing. A missing command is a no-change
/// fallback, matching the Java shell-127 observation.
fn resolve_command(command: &str) -> Option<PathBuf> {
    if command.contains(std::path::MAIN_SEPARATOR) {
        return Some(PathBuf::from(command));
    }
    let path = std::env::var_os("PATH")?;
    for directory in std::env::split_paths(&path) {
        let candidate = directory.join(command);
        if candidate.exists() {
            // Return an absolute selected candidate so a later child env PATH
            // override cannot trigger a second lookup. This is a Rust executor
            // invariant; Java's empty-PATH-entry handling is not claimed here.
            return std::path::absolute(&candidate).ok();
        }
    }
    None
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

/// Execute one local exec credential command. No output is logged or retained
/// after the call beyond the selected credential update.
pub(crate) async fn execute(exec: &ExecConfig) -> Result<ExecUpdate, ExecError> {
    let Some(command_name) = exec.command.as_deref() else {
        return Ok(ExecUpdate::Unchanged);
    };
    let Some(program) = resolve_command(command_name) else {
        return Ok(ExecUpdate::Unchanged);
    };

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

    let mut child = match ChildProcess::spawn(command) {
        Ok(child) => child,
        Err(error) => match error.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied => {
                return Ok(ExecUpdate::Unchanged);
            }
            kind => return Err(ExecError::Spawn(kind)),
        },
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
