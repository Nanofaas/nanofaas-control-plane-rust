use std::{process::Stdio, time::Duration};

struct ChildOwner {
    child: Option<tokio::process::Child>,
    runtime: tokio::runtime::Handle,
}

impl Drop for ChildOwner {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
            self.runtime.spawn(async move {
                let _ = child.wait().await;
            });
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let _signal = std::env::args()
        .any(|a| a == "--signal")
        .then(|| tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child()).unwrap());
    let child = tokio::process::Command::new("/bin/sleep")
        .arg("10")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    let task = if std::env::args().any(|a| a == "--owned-cleanup") {
        tokio::spawn(async move {
            let mut owner = ChildOwner {
                child: Some(child),
                runtime: tokio::runtime::Handle::current(),
            };
            let status = owner.child.as_mut().unwrap().wait().await.unwrap();
            owner.child.take();
            status
        })
    } else {
        tokio::spawn(async move { child.wait_with_output().await.unwrap().status })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let path = format!("/proc/{pid}/status");
    let result = tokio::time::timeout(Duration::from_secs(2), async {
        while std::path::Path::new(&path).exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    if result.is_err() {
        eprintln!("{}", std::fs::read_to_string(path).unwrap_or_default());
    }
    result.expect("direct child was not reaped");
}
