//! Ordered persistence of membership hints and durable operator overrides.
//!
//! The membership task publishes snapshots. This worker owns only the saved
//! projection and retries failed saves without replacing live membership state.

use std::{collections::BTreeMap, future::Future, io, sync::Arc, time::Duration};

use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval_at},
};

use crate::{
    p2p_file_format::{FileState, KnownPeer},
    p2p_membership_sync::Member,
    p2p_remote_information::{OverrideSnapshot, OverrideSource, OverrideUpdate},
};

pub const PERSIST_INTERVAL: Duration = Duration::from_secs(5);
pub const HINT_LIFETIME: Duration = Duration::from_secs(10 * 60);

pub async fn persist_members<F: Future<Output = io::Result<()>>>(
    mut save: impl FnMut(FileState) -> F,
    mut state: FileState,
    mut membership: watch::Receiver<Arc<[Arc<Member>]>>,
    override_source: Option<OverrideSource>,
    mut override_updates: watch::Receiver<OverrideUpdate>,
    mut dirty: bool,
) -> io::Result<()> {
    let now = Instant::now();
    let hints_deadline = now + HINT_LIFETIME;
    let mut hints: BTreeMap<_, _> = state
        .peers
        .iter()
        .map(|peer| (peer.id.clone(), peer.clone()))
        .collect();
    let mut ticks = interval_at(now + PERSIST_INTERVAL, PERSIST_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut failing = dirty;
    let mut membership_closed = false;
    let mut overrides_closed = false;

    loop {
        let snapshot = tokio::select! {
            result = membership.changed(), if !membership_closed => {
                if result.is_ok() {
                    dirty = true;
                    continue;
                }
                membership_closed = true;
                None
            }
            result = override_updates.changed(), if !overrides_closed => {
                if result.is_ok() {
                    let update = override_updates.borrow_and_update().clone();
                    match update {
                        OverrideUpdate::Unchanged => None,
                        OverrideUpdate::ConfigChanged => read_overrides(&override_source).await,
                        OverrideUpdate::Finished(snapshot) => snapshot,
                    }
                } else {
                    overrides_closed = true;
                    None
                }
            }
            _ = ticks.tick() => read_overrides(&override_source).await,
        };
        if let Some(OverrideSnapshot { config, modes }) = snapshot {
            if let Some(config) = config {
                state.overrides = config;
            }
            if let Some(modes) = modes {
                state.peer_modes = modes;
            }
            dirty = true;
        }

        if !hints.is_empty() && Instant::now() >= hints_deadline {
            hints.clear();
            dirty = true;
        }
        let stopping = membership_closed && overrides_closed;
        if dirty {
            let members = membership.borrow_and_update().clone();
            merge_peer_snapshot(&mut state, &mut hints, &members);
            match save(state.clone()).await {
                Ok(()) => {
                    dirty = false;
                    failing = false;
                }
                Err(error) => {
                    if !failing || stopping {
                        nanofaas_core_api::log_events::stderr(
                            nanofaas_core_api::log_events::Level::Warn,
                            format_args!("warning: could not persist P2P membership: {error}"),
                        );
                    }
                    failing = true;
                }
            }
        }
        if stopping {
            return Ok(());
        }
    }
}

async fn read_overrides(source: &Option<OverrideSource>) -> Option<OverrideSnapshot> {
    match source {
        Some(source) => source.snapshot().await,
        None => None,
    }
}

fn merge_peer_snapshot(
    state: &mut FileState,
    hints: &mut BTreeMap<String, KnownPeer>,
    members: &[Arc<Member>],
) {
    let mut previous: BTreeMap<_, _> = state
        .peers
        .drain(..)
        .map(|peer| (peer.id.clone(), peer))
        .collect();
    let mut peers = hints.clone();
    for member in members {
        hints.remove(&member.id);
        let mut peer = previous.remove(&member.id).unwrap_or_else(|| KnownPeer {
            id: member.id.clone(),
            address: member.address.clone(),
            rtt_ms: None,
            coord: None,
        });
        peer.address.clone_from(&member.address);
        peers.insert(member.id.clone(), peer);
    }
    state.peers = peers.into_values().collect();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn membership_snapshot_preserves_metrics_and_removes_departed_confirmed_peers() {
        let saved = KnownPeer {
            id: "seen".into(),
            address: "127.0.0.1:7946".into(),
            rtt_ms: Some(12.0),
            coord: Some(vec![1.0, 0.0, 0.0]),
        };
        let unseen = KnownPeer {
            id: "unseen".into(),
            address: "127.0.0.1:7947".into(),
            rtt_ms: None,
            coord: None,
        };
        let mut state = FileState {
            peers: vec![saved.clone(), unseen.clone()],
            ..Default::default()
        };
        let mut hints = BTreeMap::from([(saved.id.clone(), saved), (unseen.id.clone(), unseen)]);
        let member = Arc::new(Member {
            id: "seen".into(),
            alias: None,
            address: "127.0.0.1:7950".into(),
            namespace: "default".into(),
        });
        merge_peer_snapshot(&mut state, &mut hints, &[member]);
        assert_eq!(state.peers[0].address, "127.0.0.1:7950");
        assert_eq!(state.peers[0].rtt_ms, Some(12.0));
        assert_eq!(state.peers[0].coord.as_deref(), Some(&[1.0, 0.0, 0.0][..]));
        assert_eq!(hints.len(), 1);
        merge_peer_snapshot(&mut state, &mut hints, &[]);
        assert_eq!(state.peers.len(), 1);
        assert_eq!(state.peers[0].id, "unseen");
    }
}
