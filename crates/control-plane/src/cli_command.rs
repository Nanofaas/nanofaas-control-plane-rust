//! Bounded subprocess runner for the local container CLI adapter.
//!
//! `ChildProcess` owns the direct child's lifecycle and reaping. The runner
//! owns input delivery, the two pipe drains and the overall command deadline.
//!
//! `stdout` is the command result the adapter parses; `stderr` is diagnostic
//! text and is never interpreted as absence. Both streams are drained
//! concurrently with the child wait so a successful child that writes more than
//! a pipe buffer cannot deadlock (Java issue #310). Exceeding the configured
//! per-stream limit fails the command instead of returning truncated output, so
//! truncated discovery can never be mistaken for an absent container.
//!
//! argv is passed directly to the executable; no shell is inserted. The runner
//! never logs argv, environment values or output bytes.
//!
//! `ChildProcess` reaps direct children only. On timeout the runner drops its
//! pipe readers and the direct child, so inherited pipe handles do not keep the
//! runner waiting; descendants of that child may still exist and are not
//! claimed as terminated here.

use std::ffi::OsString;
use std::fmt;
use std::io;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

use crate::child_process::ChildProcess;

/// Java's local container executor uses a two-minute command deadline.
pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);
/// The Java regression produces 256 KiB on stdout. One MiB keeps that case
/// successful while bounding retained output. The same cap applies to stdout
/// and stderr in this increment.
pub(crate) const DEFAULT_STREAM_LIMIT: usize = 1024 * 1024;

pub(crate) struct CommandSpec {
    pub(crate) program: OsString,
    /// Passed verbatim; no shell expansion or joining occurs.
    pub(crate) args: Vec<OsString>,
    /// Overrides in the child's environment only.
    pub(crate) env: Vec<(OsString, OsString)>,
    /// Input already bounded by the command's caller.
    pub(crate) stdin: Option<Vec<u8>>,
    /// Applied independently to stdout and stderr.
    pub(crate) stream_limit: usize,
    pub(crate) timeout: Duration,
}

impl CommandSpec {
    pub(crate) fn new(program: impl Into<OsString>, args: Vec<OsString>) -> Self {
        Self {
            program: program.into(),
            args,
            env: Vec::new(),
            stdin: None,
            stream_limit: DEFAULT_STREAM_LIMIT,
            timeout: DEFAULT_TIMEOUT,
        }
    }
}

pub(crate) struct CommandOutput {
    pub(crate) status: ExitStatus,
    /// Parsed command result.
    pub(crate) stdout: Vec<u8>,
    /// Diagnostic output; never treated as an absence signal.
    pub(crate) stderr: Vec<u8>,
}

#[derive(Debug)]
pub(crate) enum CommandError {
    Spawn(io::Error),
    Wait(io::Error),
    Write(io::Error),
    Drain(io::Error),
    Timeout,
    StreamLimit,
}

impl fmt::Display for CommandError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spawn(error) => write!(formatter, "spawn failed: {error}"),
            Self::Wait(error) => write!(formatter, "wait failed: {error}"),
            Self::Write(error) => write!(formatter, "input delivery failed: {error}"),
            Self::Drain(error) => write!(formatter, "pipe drain failed: {error}"),
            Self::Timeout => formatter.write_str("command deadline exceeded"),
            Self::StreamLimit => formatter.write_str("command output exceeded its stream limit"),
        }
    }
}

impl std::error::Error for CommandError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Spawn(error) | Self::Wait(error) | Self::Write(error) | Self::Drain(error) => {
                Some(error)
            }
            _ => None,
        }
    }
}

/// Runs one command with concurrent bounded drains and one overall deadline.
///
/// The deadline covers input delivery, waiting and drains. On timeout or a drain limit, the
/// owned `ChildProcess` is dropped, which kills and schedules reaping of the
/// direct child; no second reaper or detached child is added. Inherited pipe
/// readers are dropped with the cancelled futures.
pub(crate) async fn run(spec: &CommandSpec) -> Result<CommandOutput, CommandError> {
    let mut command = Command::new(&spec.program);
    command.args(&spec.args);
    command.envs(spec.env.iter().map(|(key, value)| (key, value)));
    command
        .stdin(if spec.stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = ChildProcess::spawn(command).map_err(CommandError::Spawn)?;
    // A successful spawn with `Stdio::piped()` guarantees both handles.
    let stdout = child.child().stdout.take().expect("piped stdout");
    let stderr = child.child().stderr.take().expect("piped stderr");
    let stdin = child.child().stdin.take();

    let deadline = tokio::time::timeout(spec.timeout, async {
        let (status, stdout, stderr, ()) = tokio::try_join!(
            async { child.wait().await.map_err(CommandError::Wait) },
            read_bounded(stdout, spec.stream_limit),
            read_bounded(stderr, spec.stream_limit),
            async {
                if let (Some(mut pipe), Some(input)) = (stdin, spec.stdin.as_deref()) {
                    pipe.write_all(input).await.map_err(CommandError::Write)?;
                }
                Ok(())
            },
        )?;
        Ok(CommandOutput {
            status,
            stdout,
            stderr,
        })
    })
    .await;

    match deadline {
        Ok(result) => result,
        Err(_) => Err(CommandError::Timeout),
    }
}

async fn read_bounded<R>(mut reader: R, limit: usize) -> Result<Vec<u8>, CommandError>
where
    R: AsyncRead + Unpin,
{
    let mut collected = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let read = reader.read(&mut chunk).await.map_err(CommandError::Drain)?;
        if read == 0 {
            break;
        }
        let required = collected.len().saturating_add(read);
        if required > limit {
            return Err(CommandError::StreamLimit);
        }
        crate::body_buffer::append_within_limit(&mut collected, &chunk[..read], limit);
    }
    Ok(collected)
}
