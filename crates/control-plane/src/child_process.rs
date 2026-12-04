use std::io;
use std::process::ExitStatus;
use tokio::process::{Child, Command};
use tokio::runtime::Handle;

/// Owns the child until it has been reaped. Callers own pipe handling.
pub(crate) struct ChildProcess {
    child: Option<Child>,
    runtime: Handle,
}

impl ChildProcess {
    pub(crate) fn spawn(mut command: Command) -> io::Result<Self> {
        let child = command.kill_on_drop(true).spawn()?;
        Ok(Self {
            child: Some(child),
            runtime: Handle::current(),
        })
    }

    pub(crate) fn child(&mut self) -> &mut Child {
        self.child.as_mut().expect("child has not been reaped")
    }

    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.child().wait().await?;
        self.child.take();
        Ok(status)
    }
}

impl Drop for ChildProcess {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let _ = child.start_kill();
        // Tokio's kill-on-drop is the fallback during runtime shutdown. In
        // an active runtime cleanup retains only the child and reaps it.
        self.runtime.spawn(async move {
            let _ = child.wait().await;
        });
    }
}
