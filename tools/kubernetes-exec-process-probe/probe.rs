use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

type Error = Box<dyn std::error::Error + Send + Sync>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let progressed = Arc::new(AtomicBool::new(false));
    if std::env::args().any(|arg| arg == "--blocking-control") {
        let flag = Arc::clone(&progressed);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            flag.store(true, Ordering::SeqCst);
        });
        std::process::Command::new("/bin/sleep")
            .arg("0.1")
            .status()?;
        assert!(
            progressed.load(Ordering::SeqCst),
            "blocking process prevented runtime progress"
        );
        return Ok(());
    }

    // Completion requires a different async task to write and close stdin.
    // This does not depend on winning a timer race under load.
    let mut child = Command::new("/bin/cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = child.stdin.take().expect("piped stdin");
    let flag = Arc::clone(&progressed);
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        flag.store(true, Ordering::SeqCst);
        stdin.write_all(b"synthetic-input\n").await
    });
    let output = child.wait_with_output().await?;
    writer.await??;
    assert!(progressed.load(Ordering::SeqCst));
    assert!(output.status.success());
    assert_eq!(output.stdout, b"synthetic-input\n");

    // Capture streams separately; process exit need not decide credential validity.
    let output = Command::new("/bin/sh")
        .args([
            "-c",
            "printf '%s' \"$1\"; printf '%s' \"$2\" >&2; exit 7",
            "probe",
            "synthetic-token",
            "synthetic-diagnostic",
        ])
        .kill_on_drop(true)
        .output()
        .await?;
    assert_eq!(output.status.code(), Some(7));
    assert_eq!(output.stdout, b"synthetic-token");
    assert_eq!(output.stderr, b"synthetic-diagnostic");

    // Dropping the owner kills the direct child; Tokio must also reap it while
    // this runtime remains alive. This Linux probe does not test descendants.
    let child = Command::new("/bin/sleep")
        .arg("10")
        .kill_on_drop(true)
        .spawn()?;
    let pid = child.id().expect("spawned PID");
    let owner = tokio::spawn(child.wait_with_output());
    tokio::task::yield_now().await;
    owner.abort();
    assert!(owner.await.unwrap_err().is_cancelled());
    let proc_path = format!("/proc/{pid}");
    tokio::time::timeout(Duration::from_secs(3), async {
        while std::path::Path::new(&proc_path).exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    println!(
        "async progress, separate streams/nonzero exit, direct-child cancellation and reaping passed"
    );
    Ok(())
}
