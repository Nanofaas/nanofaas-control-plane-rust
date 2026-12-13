//! Single owner for live P2P settings and their ordered projections.

use std::io;

use serde_json::Map;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    p2p_membership_service::{ParticipationHandle, ParticipationState},
    p2p_node_cache::{LocalInformationSource, LocalNodeInformation},
    p2p_remote_information::NeighborSettingsSource,
    p2p_settings::{ConfigView, P2pSettings, SettingsError},
};

/// A rejected patch or an unavailable projection owner. Validation failures
/// are the only ones that must leave every projection untouched.
pub enum PatchFailure {
    Invalid(SettingsError),
    Unavailable,
}

enum AdminRequest {
    View(oneshot::Sender<ConfigView>),
    Patch {
        values: Map<String, serde_json::Value>,
        reply: oneshot::Sender<Result<ConfigView, PatchFailure>>,
    },
    Clear {
        reply: oneshot::Sender<Result<ConfigView, PatchFailure>>,
    },
    State(oneshot::Sender<Option<ParticipationState>>),
    SetState {
        state: ParticipationState,
        reply: oneshot::Sender<Option<ParticipationState>>,
    },
}

#[derive(Clone)]
pub struct AdminSettingsHandle {
    requests: mpsc::Sender<AdminRequest>,
}

impl AdminSettingsHandle {
    pub async fn view(&self) -> Option<ConfigView> {
        let (reply, result) = oneshot::channel();
        self.requests.send(AdminRequest::View(reply)).await.ok()?;
        result.await.ok()
    }

    pub async fn patch(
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

    /// Queued with PATCH in the same owner mailbox, so the reset observes the
    /// same order as configuration updates.
    pub async fn clear(&self) -> Option<Result<ConfigView, PatchFailure>> {
        let (reply, result) = oneshot::channel();
        self.requests
            .send(AdminRequest::Clear { reply })
            .await
            .ok()?;
        result.await.ok()
    }

    /// Read the lifecycle state from the membership owner through the same
    /// mailbox that orders configuration and participation changes.
    pub async fn state(&self) -> Option<ParticipationState> {
        let (reply, result) = oneshot::channel();
        self.requests.send(AdminRequest::State(reply)).await.ok()?;
        result.await.ok().flatten()
    }

    pub async fn set_state(&self, state: ParticipationState) -> Option<ParticipationState> {
        let (reply, result) = oneshot::channel();
        self.requests
            .send(AdminRequest::SetState { state, reply })
            .await
            .ok()?;
        result.await.ok().flatten()
    }
}

/// The runtime owns this handle so the worker and local-information lifecycle
/// are closed even when a router clone outlives the membership runtime.
pub struct AdminSettingsRuntime {
    handle: AdminSettingsHandle,
    stop: watch::Sender<bool>,
    task: JoinHandle<io::Result<()>>,
}

impl AdminSettingsRuntime {
    pub fn start<S: LocalInformationSource>(
        settings: P2pSettings,
        information: LocalNodeInformation<S>,
        neighbors: NeighborSettingsSource,
        participation: ParticipationHandle,
        persist: bool,
    ) -> Self {
        let (requests, receiver) = mpsc::channel(1);
        let (stop, stopping) = watch::channel(false);
        let task = tokio::spawn(run(
            AdminSettings {
                settings,
                information,
                neighbors,
                participation,
                persist,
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

    pub fn handle(&self) -> AdminSettingsHandle {
        self.handle.clone()
    }

    pub async fn close(self) -> io::Result<()> {
        let _ = self.stop.send_replace(true);
        self.task.await.map_err(io::Error::other)?
    }
}

struct AdminSettings<S> {
    settings: P2pSettings,
    information: LocalNodeInformation<S>,
    neighbors: NeighborSettingsSource,
    participation: ParticipationHandle,
    persist: bool,
}

/// Serializes GET and PATCH so a response never observes a partially published
/// patch and concurrent patches cannot publish projections out of order.
async fn run<S: LocalInformationSource>(
    mut owner: AdminSettings<S>,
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
                    AdminRequest::Clear { reply } => {
                        let _ = reply.send(owner.clear().await);
                    }
                    AdminRequest::State(reply) => {
                        let _ = reply.send(owner.participation.get().await.ok());
                    }
                    AdminRequest::SetState { state, reply } => {
                        let _ = reply.send(owner.set_state(state).await);
                    }
                }
            }
        }
    }
    owner.information.close().await
}

impl<S: LocalInformationSource> AdminSettings<S> {
    async fn patch(
        &mut self,
        values: &Map<String, serde_json::Value>,
    ) -> Result<ConfigView, PatchFailure> {
        let mut candidate = self.settings.clone();
        candidate.patch(values).map_err(PatchFailure::Invalid)?;
        self.apply(candidate, false).await
    }

    async fn clear(&mut self) -> Result<ConfigView, PatchFailure> {
        let mut candidate = self.settings.clone();
        candidate.clear_overrides();
        self.apply(candidate, true).await
    }

    async fn apply(
        &mut self,
        candidate: P2pSettings,
        clear_modes: bool,
    ) -> Result<ConfigView, PatchFailure> {
        let (limits, sharing) = candidate.effective();
        let overrides = self.persist.then(|| candidate.overrides());

        // The roster publishes the new selection and keeps the durable
        // projection in its own mailbox order before acknowledging the change.
        self.neighbors
            .apply(limits, clear_modes, overrides)
            .await
            .map_err(|_| PatchFailure::Unavailable)?;
        self.settings = candidate;
        self.information.apply_sharing(sharing);
        Ok(self.settings.config_view())
    }

    /// Apply the membership owner's state to both observations before
    /// acknowledging a transition, including when a rebind failed.
    async fn set_state(&mut self, target: ParticipationState) -> Option<ParticipationState> {
        let applied = self.participation.set(target).await.is_ok();
        let state = if applied {
            target
        } else {
            self.participation.get().await.ok()?
        };
        self.information
            .apply_participation(state == ParticipationState::Active);
        self.neighbors.sync_projection().await.ok()?;
        applied.then_some(state)
    }
}
