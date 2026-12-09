//! Transport-independent membership and neighbor selection for P2P discovery.

use std::{collections::BTreeMap, collections::VecDeque};

use crate::generation::allocate;
use crate::java_text::java_is_blank;
use crate::p2p_peer_mode::PeerMode;

const HYSTERESIS: f64 = 0.10;
const MIN_RANK_MARGIN_MS: f64 = 1.0;
const RTT_WINDOW: usize = 9;

#[derive(Clone, Copy)]
pub(crate) struct NeighborSettings {
    pub(crate) max_neighbors: Option<usize>,
    pub(crate) max_latency_ms: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decision {
    Forced,
    Selected,
    Excluded,
    NoMeasurement,
    Latency,
    OverMaxNeighbors,
    Unavailable,
}

impl Decision {
    pub(crate) fn active(self) -> bool {
        matches!(self, Self::Forced | Self::Selected)
    }
}

struct Candidate<'a> {
    id: &'a str,
    mode: PeerMode,
    measured: Option<f64>,
    hint: Option<f64>,
    was_active: bool,
}

impl Candidate<'_> {
    fn rank(&self) -> f64 {
        let order = self.measured.or(self.hint).unwrap_or(f64::MAX);
        if self.was_active {
            order - (HYSTERESIS * order).max(MIN_RANK_MARGIN_MS)
        } else {
            order
        }
    }

    fn filtered(&self, settings: NeighborSettings) -> Option<Decision> {
        match self.mode {
            PeerMode::Excluded => Some(Decision::Excluded),
            PeerMode::ForceActive => Some(Decision::Forced),
            PeerMode::Auto => match (settings.max_latency_ms, self.measured) {
                (Some(_), None) => Some(Decision::NoMeasurement),
                (Some(maximum), Some(rtt))
                    if rtt
                        > maximum
                            * if self.was_active {
                                1.0 + HYSTERESIS
                            } else {
                                1.0
                            } =>
                {
                    Some(Decision::Latency)
                }
                _ => None,
            },
        }
    }
}

fn select<'a>(
    candidates: impl Iterator<Item = Candidate<'a>>,
    settings: NeighborSettings,
) -> Vec<Decision> {
    let mut ranked = Vec::new();
    let mut decisions = Vec::new();
    let mut forced = 0;
    for (index, candidate) in candidates.enumerate() {
        if let Some(decision) = candidate.filtered(settings) {
            forced += usize::from(decision == Decision::Forced);
            decisions.push(decision);
        } else {
            ranked.push((index, candidate));
            decisions.push(Decision::OverMaxNeighbors);
        }
    }
    ranked.sort_unstable_by(|(_, left), (_, right)| {
        left.rank()
            .total_cmp(&right.rank())
            .then_with(|| left.id.encode_utf16().cmp(right.id.encode_utf16()))
    });
    let limit = settings
        .max_neighbors
        .unwrap_or(usize::MAX)
        .saturating_sub(forced);
    for (index, _) in ranked.into_iter().take(limit) {
        decisions[index] = Decision::Selected;
    }
    decisions
}

#[derive(Default)]
struct RttWindow(VecDeque<f64>);

impl RttWindow {
    fn record(&mut self, rtt_ms: f64) {
        if self.0.len() == RTT_WINDOW {
            self.0.pop_front();
        }
        self.0.push_back(rtt_ms);
    }

    fn median(&self) -> Option<f64> {
        let n = self.0.len();
        if n == 0 {
            return None;
        }
        let mut values = [0.0; RTT_WINDOW];
        for (in_order, &sample) in values.iter_mut().zip(&self.0) {
            *in_order = sample;
        }
        values[..n].sort_unstable_by(f64::total_cmp);
        let mid = n / 2;
        Some(if n.is_multiple_of(2) {
            (values[mid - 1] + values[mid]) / 2.0
        } else {
            values[mid]
        })
    }
}

struct Peer {
    address: String,
    membership: u64,
    activation: u64,
    rtt: RttWindow,
    hint: Option<f64>,
    coordinates: [f64; 3],
    decision: Decision,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PingTarget {
    pub(crate) id: String,
    pub(crate) address: String,
    membership: u64,
}

#[cfg(any(test, feature = "p2p-membership-preview"))]
pub(crate) struct PeerSnapshot<'a> {
    pub(crate) id: &'a str,
    pub(crate) address: &'a str,
    pub(crate) mode: PeerMode,
    pub(crate) rtt_ms: Option<f64>,
    pub(crate) coordinates: [f64; 3],
    pub(crate) decision: Decision,
}

/// The caller serializes membership events, mode changes and measurement completions.
pub(crate) struct PeerTable {
    peers: BTreeMap<String, Peer>,
    operator_modes: BTreeMap<String, PeerMode>,
    api_modes: BTreeMap<String, PeerMode>,
    settings: NeighborSettings,
    capacity: usize,
    available: bool,
}

fn valid_policy(settings: NeighborSettings) -> bool {
    settings
        .max_latency_ms
        .is_none_or(|latency| latency.is_finite() && latency >= 0.0)
}

impl PeerTable {
    pub(crate) fn new(settings: NeighborSettings, capacity: usize) -> Option<Self> {
        valid_policy(settings).then(|| Self {
            peers: BTreeMap::new(),
            operator_modes: BTreeMap::new(),
            api_modes: BTreeMap::new(),
            settings,
            capacity,
            available: true,
        })
    }

    pub(crate) fn upsert(&mut self, id: &str, address: &str) -> bool {
        if java_is_blank(id) || java_is_blank(address) {
            return false;
        }
        match self.peers.get(id) {
            Some(peer) if peer.address == address => return true,
            None if self.peers.len() == self.capacity => return false,
            _ => {}
        }
        let Some(membership) = allocate() else {
            return false;
        };
        self.peers.insert(
            id.into(),
            Peer {
                address: address.into(),
                membership,
                activation: 0,
                rtt: RttWindow::default(),
                hint: None,
                coordinates: [0.0; 3],
                decision: Decision::Unavailable,
            },
        );
        self.recompute();
        true
    }

    pub(crate) fn remove(&mut self, id: &str) {
        self.peers.remove(id);
        self.recompute();
    }

    /// The caller restores hints only after membership confirms the peer.
    #[cfg(test)]
    pub(crate) fn restore_hint(
        &mut self,
        id: &str,
        hint: Option<f64>,
        coordinates: [f64; 3],
    ) -> bool {
        let Some(peer) = self.peers.get_mut(id) else {
            return false;
        };
        if !hint.is_none_or(|value| value.is_finite() && value >= 0.0)
            || !coordinates.iter().all(|coordinate| coordinate.is_finite())
        {
            return false;
        }
        peer.hint = hint;
        peer.coordinates = coordinates;
        self.recompute();
        true
    }

    pub(crate) fn ping_target(&self, id: &str) -> Option<PingTarget> {
        if !self.available {
            return None;
        }
        let peer = self.peers.get(id).filter(|peer| peer.membership != 0)?;
        Some(PingTarget {
            id: id.into(),
            address: peer.address.clone(),
            membership: peer.membership,
        })
    }

    /// A timeout supplies its configured duration and no coordinates.
    /// The caller updates its Vivaldi coordinates only after acceptance.
    pub(crate) fn record_sample(
        &mut self,
        probe: &PingTarget,
        rtt_ms: f64,
        coordinates: Option<[f64; 3]>,
    ) -> bool {
        if !self.available
            || !rtt_ms.is_finite()
            || rtt_ms < 0.0
            || coordinates.is_some_and(|coord| !coord.iter().all(|value| value.abs() <= 1e6))
        {
            return false;
        }
        let Some(peer) = self
            .peers
            .get_mut(&probe.id)
            .filter(|peer| peer.membership == probe.membership)
        else {
            return false;
        };
        peer.rtt.record(rtt_ms);
        if let Some(coordinates) = coordinates {
            peer.coordinates = coordinates;
        }
        self.recompute();
        true
    }

    pub(crate) fn set_operator_mode(&mut self, id: &str, mode: PeerMode) -> bool {
        if java_is_blank(id)
            || (!self.operator_modes.contains_key(id) && self.operator_modes.len() == self.capacity)
        {
            return false;
        }
        self.operator_modes.insert(id.into(), mode);
        self.recompute();
        true
    }

    pub(crate) fn set_api_mode(&mut self, id: &str, mode: Option<PeerMode>) -> bool {
        if java_is_blank(id) {
            return false;
        }
        if let Some(mode) = mode {
            self.api_modes.insert(id.into(), mode);
        } else {
            self.api_modes.remove(id);
        }
        self.recompute();
        true
    }

    pub(crate) fn api_modes(&self) -> &BTreeMap<String, PeerMode> {
        &self.api_modes
    }

    pub(crate) fn set_settings(&mut self, settings: NeighborSettings, clear_modes: bool) -> bool {
        if !valid_policy(settings) {
            return false;
        }
        self.settings = settings;
        if clear_modes {
            self.api_modes.clear();
        }
        self.recompute();
        true
    }

    /// Participation isolation closes every selection and measurement path
    /// while keeping the table's known peers available for the roster view.
    pub(crate) fn set_available(&mut self, available: bool) {
        if self.available == available {
            return;
        }
        self.available = available;
        if !available {
            for peer in self.peers.values_mut() {
                // Invalidate outstanding ping tickets even if the table is
                // reopened before the caller clears its membership view.
                peer.membership = allocate().unwrap_or(0);
            }
        }
        self.recompute();
    }

    pub(crate) fn active_address(&self, id: &str) -> Option<(&str, u64)> {
        let peer = self.peers.get(id).filter(|peer| peer.decision.active())?;
        Some((&peer.address, peer.activation))
    }

    #[cfg(any(test, feature = "p2p-membership-preview"))]
    pub(crate) fn snapshot(&self) -> Vec<PeerSnapshot<'_>> {
        let mut peers: Vec<_> = self
            .peers
            .iter()
            .map(|(id, peer)| PeerSnapshot {
                id,
                address: &peer.address,
                mode: self.mode(id),
                rtt_ms: peer.rtt.median().or(peer.hint),
                coordinates: peer.coordinates,
                decision: peer.decision,
            })
            .collect();
        peers.sort_unstable_by(|left, right| left.id.encode_utf16().cmp(right.id.encode_utf16()));
        peers
    }

    fn mode(&self, id: &str) -> PeerMode {
        self.api_modes
            .get(id)
            .or_else(|| self.operator_modes.get(id))
            .copied()
            .unwrap_or(PeerMode::Auto)
    }

    fn recompute(&mut self) {
        if !self.available {
            for peer in self.peers.values_mut() {
                peer.decision = Decision::Unavailable;
            }
            return;
        }
        let decisions = select(
            self.peers.iter().map(|(id, peer)| Candidate {
                id,
                mode: self.mode(id),
                measured: peer.rtt.median(),
                hint: peer.hint,
                was_active: peer.decision.active(),
            }),
            self.settings,
        );
        for (peer, decision) in self.peers.values_mut().zip(decisions) {
            if decision.active() && !peer.decision.active() {
                let Some(activation) = allocate() else {
                    peer.decision = Decision::Unavailable;
                    continue;
                };
                peer.activation = activation;
            }
            peer.decision = decision;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(limit: Option<usize>, latency: Option<f64>) -> NeighborSettings {
        NeighborSettings {
            max_neighbors: limit,
            max_latency_ms: latency,
        }
    }

    fn result<'a>(table: &'a PeerTable, id: &str) -> PeerSnapshot<'a> {
        table
            .snapshot()
            .into_iter()
            .find(|peer| peer.id == id)
            .unwrap()
    }

    fn record(table: &mut PeerTable, id: &str, ms: f64) {
        let target = table.ping_target(id).unwrap();
        assert!(table.record_sample(&target, ms, Some([1.0, 0.0, 0.0])));
    }

    #[test]
    fn rtt_window_uses_even_and_odd_medians_and_evicts_the_oldest_sample() {
        let mut window = RttWindow::default();
        assert_eq!(window.median(), None);
        for sample in [90.0, 10.0, 30.0] {
            window.record(sample);
        }
        assert_eq!(window.median(), Some(30.0));
        window.record(20.0);
        assert_eq!(window.median(), Some(25.0));
        for sample in [40.0, 50.0, 60.0, 70.0, 80.0] {
            window.record(sample);
        }
        assert_eq!(window.median(), Some(50.0));
        window.record(0.0);
        assert_eq!(window.median(), Some(40.0));
        window.record(100.0);
        assert_eq!(window.median(), Some(50.0));
    }

    fn candidate(
        id: &str,
        measured: Option<f64>,
        hint: Option<f64>,
        was_active: bool,
    ) -> Candidate<'_> {
        Candidate {
            id,
            mode: PeerMode::Auto,
            measured,
            hint,
            was_active,
        }
    }

    #[test]
    fn neighbor_rank_orders_hints_and_breaks_ties_by_id() {
        let ranked = [
            candidate("a", Some(30.0), None, false),
            candidate("b", Some(10.0), None, false),
            candidate("c", None, Some(20.0), false),
            candidate("d", None, None, false),
        ];
        assert_eq!(
            select(ranked.into_iter(), settings(Some(2), None)),
            [
                Decision::OverMaxNeighbors,
                Decision::Selected,
                Decision::Selected,
                Decision::OverMaxNeighbors
            ]
        );
        for [first, second] in [["b", "a"], ["\u{e000}", "😀"]] {
            let tied = [first, second].map(|id| candidate(id, Some(10.0), None, false));
            assert_eq!(
                select(tied.into_iter(), settings(Some(1), None)),
                [Decision::OverMaxNeighbors, Decision::Selected]
            );
        }
    }

    #[test]
    fn zero_auto_slots_keep_forced_peers_only() {
        let automatic = candidate("a", None, None, false);
        let forced = Candidate {
            mode: PeerMode::ForceActive,
            ..candidate("f", Some(999.0), None, false)
        };
        assert_eq!(
            select([automatic, forced].into_iter(), settings(Some(0), None)),
            [Decision::OverMaxNeighbors, Decision::Forced]
        );
        assert_eq!(
            select(
                ["a", "b"]
                    .map(|id| candidate(id, None, None, false))
                    .into_iter(),
                settings(None, None)
            ),
            [Decision::Selected, Decision::Selected]
        );
    }

    #[test]
    fn threshold_hysteresis_and_rank_margin_have_distinct_boundaries() {
        // A 10 ms limit gives an exactly representable boundary of 11 ms.
        let contenders = [
            candidate("active", Some(11.0), None, true),
            candidate("idle", Some(11.0), None, false),
            candidate("above", Some(11.0_f64.next_up()), None, true),
        ];
        assert_eq!(
            select(contenders.into_iter(), settings(None, Some(10.0))),
            [Decision::Selected, Decision::Latency, Decision::Latency]
        );
        for (holder, challenger, expected) in [
            (1.05, 0.9, [Decision::Selected, Decision::OverMaxNeighbors]),
            (30.0, 10.0, [Decision::OverMaxNeighbors, Decision::Selected]),
        ] {
            let candidates = [
                candidate("a", Some(holder), None, true),
                candidate("b", Some(challenger), None, false),
            ];
            assert_eq!(
                select(candidates.into_iter(), settings(Some(1), None)),
                expected
            );
        }
    }

    #[test]
    fn retired_ping_cannot_meet_the_latency_threshold_for_a_replacement() {
        let mut table = PeerTable::new(settings(Some(1), Some(25.0)), 4).unwrap();
        assert!(table.upsert("node", "old:7946"));
        let old = table.ping_target("node").unwrap();
        assert_eq!(old.address, "old:7946");
        table.remove("node");
        assert!(table.upsert("node", "new:7946"));
        assert!(!table.record_sample(&old, 5.0, Some([1.0, 2.0, 3.0])));
        assert!(!table.record_sample(&old, 100.0, None));
        let peer = result(&table, "node");
        assert_eq!(peer.address, "new:7946");
        assert_eq!(peer.rtt_ms, None);
        assert_eq!(peer.coordinates, [0.0; 3]);
        assert_eq!(peer.decision, Decision::NoMeasurement);

        record(&mut table, "node", 5.0);
        let (address, activation) = table.active_address("node").unwrap();
        assert_eq!(address, "new:7946");

        let previous = table.ping_target("node").unwrap();
        assert!(table.upsert("node", "next:7946"));
        assert!(!table.record_sample(&previous, 5.0, None));
        record(&mut table, "node", 8.0);
        assert_ne!(table.active_address("node").unwrap().1, activation);
        let mut replacement_table = PeerTable::new(settings(None, None), 4).unwrap();
        assert!(replacement_table.upsert("node", "new:7946"));
        assert!(!replacement_table.record_sample(&previous, 5.0, None));
    }

    #[test]
    fn api_modes_grow_independently_of_peer_capacity() {
        let mut table = PeerTable::new(settings(None, None), 1).unwrap();
        for index in 0..18 {
            assert!(table.set_api_mode(&format!("peer-{index}"), Some(PeerMode::Excluded)));
        }
        assert!(table.upsert("peer-17", "127.0.0.1:7946"));
        assert!(!result(&table, "peer-17").decision.active());
        assert!(!table.upsert("next", "127.0.0.1:7947"));
        assert!(table.set_api_mode("peer-17", None));
        assert!(result(&table, "peer-17").decision.active());
    }

    #[test]
    fn modes_hints_and_max_neighbors_follow_java_precedence() {
        let mut table = PeerTable::new(settings(Some(1), Some(25.0)), 4).unwrap();
        for id in ["a", "b", "c"] {
            assert!(table.upsert(id, "host:7946"));
        }
        assert!(table.restore_hint("a", Some(1.0), [2.0, 1.0, 0.0]));
        let hinted = result(&table, "a");
        assert_eq!(hinted.rtt_ms, Some(1.0));
        assert_eq!(hinted.decision, Decision::NoMeasurement);
        record(&mut table, "b", 20.0);
        record(&mut table, "c", 30.0);
        assert_eq!(result(&table, "b").decision, Decision::Selected);
        assert_eq!(result(&table, "c").decision, Decision::Latency);

        assert!(table.set_operator_mode("a", PeerMode::ForceActive));
        assert_eq!(result(&table, "b").decision, Decision::OverMaxNeighbors);
        assert!(table.set_api_mode("a", Some(PeerMode::Excluded)));
        assert_eq!(result(&table, "a").mode, PeerMode::Excluded);
        assert_eq!(result(&table, "b").decision, Decision::Selected);
        assert!(table.set_api_mode("a", None));
        assert_eq!(result(&table, "a").decision, Decision::Forced);

        assert!(table.set_operator_mode("c", PeerMode::ForceActive));
        assert_eq!(result(&table, "c").decision, Decision::Forced);
        assert!(table.set_operator_mode("a", PeerMode::Auto));
        assert!(table.set_operator_mode("c", PeerMode::Auto));
        assert!(table.set_settings(settings(Some(1), None), false));
        assert_eq!(result(&table, "a").decision, Decision::Selected);
    }

    #[test]
    fn window_threshold_and_rank_hysteresis_are_independent() {
        let mut table = PeerTable::new(settings(Some(1), Some(20.0)), 2).unwrap();
        assert!(table.upsert("a", "a:7946"));
        assert!(table.upsert("b", "b:7946"));
        record(&mut table, "a", 19.0);
        for _ in 0..RTT_WINDOW {
            record(&mut table, "a", 21.0);
        }
        assert_eq!(result(&table, "a").rtt_ms, Some(21.0));
        assert_eq!(result(&table, "a").decision, Decision::Selected);
        record(&mut table, "b", 19.0);
        assert_eq!(result(&table, "a").decision, Decision::Selected);
        let timed = table.ping_target("a").unwrap();
        for _ in 0..RTT_WINDOW {
            assert!(table.record_sample(&timed, 25.0, None));
        }
        assert_eq!(result(&table, "a").rtt_ms, Some(25.0));
        assert_eq!(result(&table, "a").decision, Decision::Latency);
        assert_eq!(result(&table, "b").decision, Decision::Selected);
        assert!(!table.upsert("c", "c:7946"));
    }

    #[test]
    fn active_address_tracks_policy_replacement_and_removal() {
        let mut table = PeerTable::new(settings(None, None), 2).unwrap();
        assert!(table.upsert("a", "old:7946"));
        assert!(table.upsert("b", "b:7946"));
        assert_eq!(table.active_address("a").unwrap().0, "old:7946");
        assert!(table.active_address("missing").is_none());
        record(&mut table, "a", 30.0);
        record(&mut table, "b", 10.0);
        assert!(table.set_settings(settings(Some(1), Some(50.0)), false));
        assert!(table.active_address("a").is_none());
        assert_eq!(table.active_address("b").unwrap().0, "b:7946");

        assert!(table.upsert("a", "new:7946"));
        assert!(
            table
                .snapshot()
                .iter()
                .all(|peer| peer.address != "old:7946")
        );
        assert_eq!(result(&table, "a").address, "new:7946");
        table.remove("b");
        assert!(table.active_address("b").is_none());
        assert!(table.active_address("a").is_none());
        record(&mut table, "a", 20.0);
        assert_eq!(table.active_address("a").unwrap().0, "new:7946");
        table.remove("a");
        assert!(table.snapshot().is_empty());
        assert!(table.active_address("a").is_none());
    }

    #[test]
    fn availability_fences_measurements_and_peer_requests() {
        let mut table = PeerTable::new(settings(None, None), 1).unwrap();
        assert!(table.upsert("a", "a:7946"));
        let old = table.ping_target("a").unwrap();
        let initial = table.active_address("a").unwrap().1;
        table.set_available(false);
        assert_eq!(table.active_address("a"), None);
        assert_eq!(table.ping_target("a"), None);
        table.set_available(true);
        assert_ne!(table.active_address("a").unwrap().1, initial);
        assert!(!table.record_sample(&old, 12.0, None));
        assert!(table.record_sample(&table.ping_target("a").unwrap(), 13.0, None));
    }
}
