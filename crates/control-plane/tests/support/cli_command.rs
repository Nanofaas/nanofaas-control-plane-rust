//! Fixtures for the private bounded CLI subprocess runner.
//!
//! The large-output case pins Java issue #310: a successful child writes more
//! than a pipe buffer on stdout and stderr while the parent waits. Limit and
//! spawn failures are local negative fixtures. No Docker daemon or CLI install
//! is required; the fixtures invoke standard local processes directly.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::cli_command::{CommandError, CommandSpec, DEFAULT_TIMEOUT, run};

fn shell(script: &str) -> CommandSpec {
    CommandSpec::new(
        "/bin/sh",
        vec![OsString::from("-c"), OsString::from(script)],
    )
}

async fn run_error(spec: &CommandSpec) -> CommandError {
    match run(spec).await {
        Ok(_) => panic!("command unexpectedly succeeded"),
        Err(error) => error,
    }
}

fn unique_marker() -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "nanofaas-cli-command-{}-{}.marker",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ))
}

#[tokio::test]
async fn large_stdout_and_stderr_are_drained_concurrently() {
    // 300 KiB on each stream exceeds the usual 64 KiB pipe buffer. Waiting for
    // exit before draining deadlocks; the runner must drain both concurrently.
    let mut spec = shell(
        "head -c 307200 /dev/zero | tr '\\000' a & \
         head -c 307200 /dev/zero | tr '\\000' b >&2; wait",
    );
    spec.timeout = Duration::from_secs(10);

    let output = run(&spec).await.expect("concurrent drains complete");
    assert!(output.status.success());
    assert_eq!(output.stdout.len(), 307_200);
    assert!(output.stdout.iter().all(|byte| *byte == b'a'));
    assert_eq!(output.stderr.len(), 307_200);
    assert!(output.stderr.iter().all(|byte| *byte == b'b'));
}

#[tokio::test]
async fn argv_is_exact_without_shell_expansion() {
    let spec = CommandSpec::new(
        "/bin/echo",
        vec![
            OsString::from("one two"),
            OsString::from("$HOME"),
            OsString::from("a;b"),
            OsString::from("*"),
        ],
    );

    let output = run(&spec).await.expect("echo succeeds");
    assert_eq!(output.stdout, b"one two $HOME a;b *\n");
    assert!(output.stderr.is_empty());
}

#[tokio::test]
async fn feeds_plugin_input_while_draining_its_output() {
    let mut spec = shell(
        "test \"$CNI_COMMAND\" = ADD || exit 4; \
         head -c 131072 /dev/zero >&2; cat",
    );
    spec.env.push(("CNI_COMMAND".into(), "ADD".into()));
    let input = vec![b'x'; 131_072];
    spec.stdin = Some(input.clone());
    spec.timeout = Duration::from_secs(5);

    let output = run(&spec).await.expect("full-duplex plugin exchange");
    assert!(output.status.success());
    assert_eq!(output.stdout, input);
    assert_eq!(output.stderr, vec![0; 131_072]);
}

#[tokio::test]
async fn deadline_covers_pipes_inherited_after_the_direct_child_exits() {
    let mut spec = shell("sleep 1 & exit 0");
    spec.timeout = Duration::from_millis(100);

    let error = run_error(&spec).await;
    assert!(matches!(error, CommandError::Timeout));
}

#[tokio::test]
async fn cancellation_kills_the_child_before_it_can_write() {
    let marker = unique_marker();
    let script = format!("sleep 1; printf done > '{}'", marker.display());
    let mut spec = shell(&script);
    spec.timeout = Duration::from_millis(100);

    let error = run_error(&spec).await;
    assert!(matches!(error, CommandError::Timeout));

    // Wait past the script's sleep. A live child would create the marker; the
    // existing ChildProcess owner kills and reaps the cancelled child.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(!marker.exists(), "cancelled child wrote after the deadline");
    let _ = std::fs::remove_file(&marker);
}

#[tokio::test]
async fn stdout_limit_fails_instead_of_returning_truncated_output() {
    let mut spec = shell("head -c 4096 /dev/zero");
    spec.stream_limit = 1024;

    let error = run_error(&spec).await;
    assert!(matches!(error, CommandError::StreamLimit));
}

#[tokio::test]
async fn stderr_limit_fails_instead_of_returning_truncated_diagnostics() {
    let mut spec = shell("head -c 4096 /dev/zero >&2");
    spec.stream_limit = 1024;

    let error = run_error(&spec).await;
    assert!(matches!(error, CommandError::StreamLimit));
}

#[tokio::test]
async fn output_exactly_at_the_limit_is_accepted() {
    let mut spec = shell("head -c 1024 /dev/zero");
    spec.stream_limit = 1024;

    let output = run(&spec).await.expect("the boundary is inclusive");
    assert_eq!(output.stdout.len(), 1024);
}

#[tokio::test]
async fn spawn_failure_is_reported_without_argv_or_environment() {
    let spec = CommandSpec::new(
        "/definitely/not/a/nanofaas-command",
        vec![OsString::from("secret-argument")],
    );

    let error = run_error(&spec).await;
    assert!(matches!(&error, CommandError::Spawn(_)));
    let message = error.to_string();
    assert!(!message.contains("secret-argument"));
}

#[tokio::test]
async fn diagnostic_stderr_does_not_replace_stdout() {
    let spec = shell("printf oops >&2; exit 3");

    let output = run(&spec).await.expect("the process ran");
    assert_eq!(output.status.code(), Some(3));
    assert!(output.stdout.is_empty());
    assert_eq!(output.stderr, b"oops");
}

#[tokio::test]
async fn empty_output_is_success() {
    let spec = shell("true");

    let output = run(&spec).await.expect("empty output succeeds");
    assert!(output.status.success());
    assert!(output.stdout.is_empty());
    assert!(output.stderr.is_empty());
    assert_eq!(spec.timeout, DEFAULT_TIMEOUT);
}
