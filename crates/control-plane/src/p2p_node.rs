//! Serialized P2P node state shared by membership events and incoming measurements.

use std::time::Duration;

use crate::{
    p2p_latency,
    p2p_neighbors::{PeerTable, PingTarget},
    p2p_vivaldi::Vivaldi,
};

/// The service serializes access to this value. It captures the peer's ping
/// ticket before network work and returns with the same ticket on completion.
pub(crate) struct P2pNode {
    peers: PeerTable,
    vivaldi: Vivaldi,
}

impl P2pNode {
    pub(crate) fn new(peers: PeerTable, vivaldi: Vivaldi) -> Self {
        Self { peers, vivaldi }
    }

    #[cfg(feature = "p2p-membership-preview")]
    pub(crate) fn peers(&self) -> &PeerTable {
        &self.peers
    }

    #[cfg(feature = "p2p-membership-preview")]
    pub(crate) fn peers_mut(&mut self) -> &mut PeerTable {
        &mut self.peers
    }

    pub(crate) fn ping_payload(&self) -> [u8; 32] {
        p2p_latency::encode(self.vivaldi.coord(), self.vivaldi.error())
    }

    pub(crate) fn record_pong(
        &mut self,
        target: &PingTarget,
        elapsed: Duration,
        payload: &[u8],
        fallback: impl FnOnce() -> [f64; 3],
    ) -> bool {
        let Some((coordinate, error)) = p2p_latency::decode(payload) else {
            return false;
        };
        let rtt_ms = elapsed.as_nanos() as f64 / 1e6;
        if !self.peers.record_sample(target, rtt_ms, Some(coordinate)) {
            return false;
        }
        self.vivaldi.update(rtt_ms, coordinate, error, fallback);
        true
    }

    pub(crate) fn record_timeout(&mut self, target: &PingTarget, timeout: Duration) -> bool {
        self.peers
            .record_sample(target, timeout.as_millis() as f64, None)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use crate::p2p_neighbors::NeighborSettings;

    use super::*;

    fn node() -> P2pNode {
        let settings = NeighborSettings {
            max_neighbors: None,
            max_latency_ms: Some(50.0),
        };
        let mut table = PeerTable::new(settings, 4).unwrap();
        assert!(table.upsert("peer", "previous:7946"));
        P2pNode::new(table, Vivaldi::default())
    }

    #[test]
    fn p2p_node_discards_stale_and_malformed_pongs_before_updating() {
        let mut node = node();
        let stale = node.peers.ping_target("peer").unwrap();
        assert!(node.peers.upsert("peer", "current:7946"));
        let current = node.peers.ping_target("peer").unwrap();
        let elapsed = Duration::from_millis(40);
        let reply = p2p_latency::encode([0.0; 3], 1.0);
        let fallback_calls = Cell::new(0);
        let fallback = || {
            fallback_calls.set(fallback_calls.get() + 1);
            [2.0, 0.0, 0.0]
        };

        assert!(!node.record_pong(&stale, elapsed, &reply, fallback));
        assert!(!node.record_pong(&current, elapsed, &reply[..31], fallback));
        for coordinate in [[f64::NAN, 0.0, 0.0], [1e300; 3]] {
            let invalid = p2p_latency::encode(coordinate, 0.5);
            assert!(!node.record_pong(&current, elapsed, &invalid, fallback));
        }
        assert_eq!(fallback_calls.get(), 0);
        assert_eq!(node.peers.snapshot()[0].rtt_ms, None);
        assert_eq!(
            p2p_latency::decode(&node.ping_payload()),
            Some(([0.0; 3], 1.0))
        );

        assert!(node.record_pong(&current, elapsed, &reply, fallback));
        assert_eq!(fallback_calls.get(), 1);
        assert_eq!(node.peers.snapshot()[0].rtt_ms, Some(40.0));
        assert_eq!(
            p2p_latency::decode(&node.ping_payload()),
            Some(([5.0, 0.0, 0.0], 1.0))
        );
    }

    #[test]
    fn p2p_node_repeated_timeouts_replace_a_fast_median_without_moving_coordinates() {
        let mut node = node();
        let target = node.peers.ping_target("peer").unwrap();
        let reply = p2p_latency::encode([3.0, 2.0, 1.0], 0.25);
        for _ in 0..9 {
            assert!(node.record_pong(
                &target,
                Duration::from_millis(20),
                &reply,
                || unreachable!()
            ));
        }
        let local = node.ping_payload();
        for _ in 0..4 {
            assert!(node.record_timeout(&target, Duration::from_secs(1)));
        }
        assert_eq!(node.peers.snapshot()[0].rtt_ms, Some(20.0));
        assert!(node.peers.snapshot()[0].decision.active());
        assert!(node.record_timeout(&target, Duration::from_secs(1)));
        assert_eq!(node.peers.snapshot()[0].rtt_ms, Some(1000.0));
        assert!(!node.peers.snapshot()[0].decision.active());
        assert_eq!(node.ping_payload(), local);
    }

    #[test]
    fn p2p_node_timeout_changes_rtt_only_and_cannot_cross_isolation() {
        let mut node = node();
        let target = node.peers.ping_target("peer").unwrap();
        let reply = p2p_latency::encode([3.0, 2.0, 1.0], 0.25);
        assert!(node.record_pong(
            &target,
            Duration::from_micros(20_500),
            &reply,
            || unreachable!()
        ));
        assert_eq!(node.peers.snapshot()[0].rtt_ms, Some(20.5));
        let before_timeout = node.ping_payload();

        assert!(node.record_timeout(&target, Duration::from_micros(80_250)));
        let measured = node.peers.snapshot();
        assert_eq!(measured[0].rtt_ms, Some(50.25));
        assert_eq!(measured[0].coordinates, [3.0, 2.0, 1.0]);
        assert_eq!(node.ping_payload(), before_timeout);

        node.peers.set_available(false);
        node.peers.set_available(true);
        assert!(!node.record_timeout(&target, Duration::from_millis(80)));
        assert!(!node.record_pong(
            &target,
            Duration::from_millis(20),
            &reply,
            || unreachable!()
        ));
        assert_eq!(node.ping_payload(), before_timeout);
    }
}
