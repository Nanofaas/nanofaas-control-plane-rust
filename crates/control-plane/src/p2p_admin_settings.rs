//! Single owner for live P2P settings and their ordered projections.

use std::io;

use serde_json::Map;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    p2p_node_cache::LocalNodeInformation,
    p2p_remote_information::NeighborSettingsSource,
    p2p_settings::{ConfigView, P2pSettings, SettingsError},
};

/// A rejected patch or an unavailable projection owner. Validation failures
/// are the only ones that must leave every projection untouched.
pub(crate) enum PatchFailure {
    Invalid(SettingsError),
    Unavailable,
}

enum AdminRequest {
    View(oneshot::Sender<ConfigView>),
    Patch {
        values: Map<String, serde_json::Value>,
        reply: oneshot::Sender<Result<ConfigView, PatchFailure>>,
    },
}

#[derive(Clone)]
pub(crate) struct AdminSettingsHandle {
    requests: mpsc::Sender<AdminRequest>,
}

impl AdminSettingsHandle {
    pub(crate) async fn view(&self) -> Option<ConfigView> {
        let (reply, result) = oneshot::channel();
        self.requests.send(AdminRequest::View(reply)).await.ok()?;
        result.await.ok()
    }

    pub(crate) async fn patch(
        &self,
        values: Map<String, serde_json::Value>,
    ) -> Option<Result<ConfigView, PatchFailure>> {
        let (reply, result) = oneshot::channel();
        self.requests
            .send(AdminRequest::Patch { values, reply })
            .await
            .ok()?;
        result.await.ok()
    }
}

/// The runtime owns this handle so the worker and local-information lifecycle
/// are closed even when a router clone outlives the membership runtime.
pub(crate) struct AdminSettingsRuntime {
    handle: AdminSettingsHandle,
    stop: watch::Sender<bool>,
    task: JoinHandle<io::Result<()>>,
}

impl AdminSettingsRuntime {
    pub(crate) fn start(
        settings: P2pSettings,
        information: LocalNodeInformation,
        neighbors: NeighborSettingsSource,
        overrides: Option<watch::Sender<Option<Map<String, serde_json::Value>>>>,
    ) -> Self {
        let (requests, receiver) = mpsc::channel(1);
        let (stop, stopping) = watch::channel(false);
        let task = tokio::spawn(run(
            AdminSettings {
                settings,
                information,
                neighbors,
                overrides,
            },
            receiver,
            stopping,
        ));
        Self {
            handle: AdminSettingsHandle { requests },
            stop,
            task,
        }
    }

    pub(crate) fn handle(&self) -> AdminSettingsHandle {
        self.handle.clone()
    }

    pub(crate) async fn close(self) -> io::Result<()> {
        let _ = self.stop.send_replace(true);
        self.task.await.map_err(io::Error::other)?
    }
}

struct AdminSettings {
    settings: P2pSettings,
    information: LocalNodeInformation,
    neighbors: NeighborSettingsSource,
    overrides: Option<watch::Sender<Option<Map<String, serde_json::Value>>>>,
}

/// Serializes GET and PATCH so a response never observes a partially published
/// patch and concurrent patches cannot publish projections out of order.
async fn run(
    mut owner: AdminSettings,
    mut requests: mpsc::Receiver<AdminRequest>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            request = requests.recv() => {
                let Some(request) = request else { break };
                match request {
                    AdminRequest::View(reply) => {
                        let _ = reply.send(owner.settings.config_view());
                    }
                    AdminRequest::Patch { values, reply } => {
                        let _ = reply.send(owner.patch(&values).await);
                    }
                }
            }
        }
    }
    owner.information.close().await
}

impl AdminSettings {
    async fn patch(
        &mut self,
        values: &Map<String, serde_json::Value>,
    ) -> Result<ConfigView, PatchFailure> {
        // Validate the whole patch before touching any projection.
        let mut candidate = self.settings.clone();
        candidate.patch(values).map_err(PatchFailure::Invalid)?;
        let (limits, sharing) = candidate.effective();

        // Publish selection first so a service failure leaves the settings
        // authority unchanged. This owner processes requests serially, so no
        // other patch can interleave between this update and the commit.
        self.neighbors
            .apply(limits)
            .await
            .map_err(|_| PatchFailure::Unavailable)?;
        self.settings = candidate;

        // The local cache updates its published samples synchronously; disabled
        // categories become visible immediately and in-flight samples are
        // fenced by the new generation.
        self.information.apply_sharing(sharing);

        // Reuse the membership writer rather than adding a second one. The
        // watch value coalesces and the writer always persists the latest
        // validated overrides.
        if let Some(overrides) = &self.overrides {
            overrides.send_replace(Some(self.settings.overrides()));
        }
        Ok(self.settings.config_view())
    }
}
