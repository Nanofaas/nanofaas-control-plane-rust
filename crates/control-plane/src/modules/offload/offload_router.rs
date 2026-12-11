//! Single-hop destination selection over an installed one-shot plan.

use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::time::Instant;

use crate::offload_auction_state::Assignment;
use crate::offload_routing_plan::{FunctionPlan, RoutingPlan};

const MAX_ROUTED_ASSIGNMENTS: usize = 4096;

#[derive(Clone, Copy)]
enum Destination {
    Local,
    Peer(usize),
    Cloud,
}

struct Picker {
    weights: Vec<(Destination, f64)>,
}

impl Picker {
    fn new(mut weights: Vec<(Destination, f64)>) -> Result<Self, RouteError> {
        let mut total = 0.0;
        let mut correction = 0.0;
        for &(_, weight) in &weights {
            if !weight.is_finite() || weight < 0.0 {
                return Err(RouteError::InvalidWeights);
            }
            // DoubleStream.sum uses compensated summation before normalization.
            let adjusted = weight - correction;
            let next = total + adjusted;
            correction = (next - total) - adjusted;
            total = next;
        }
        total -= correction;
        if !total.is_finite() || total <= 0.0 {
            return Err(RouteError::InvalidWeights);
        }
        weights.retain(|&(_, weight)| weight > 0.0);
        for (_, weight) in &mut weights {
            *weight /= total;
        }
        Ok(Self { weights })
    }

    fn from_function(plan: &FunctionPlan, quantum: f64) -> Result<Self, RouteError> {
        let mut by_id: Vec<_> = (0..plan.outbound.len()).collect();
        by_id.sort_by(|&left, &right| {
            plan.outbound[left]
                .id
                .encode_utf16()
                .cmp(plan.outbound[right].id.encode_utf16())
        });
        let mut weights = Vec::with_capacity(by_id.len() + 2);
        weights.push((Destination::Local, plan.local_rate));
        weights.extend(by_id.into_iter().map(|index| {
            (
                Destination::Peer(index),
                plan.outbound[index].quantity as f64 * quantum,
            )
        }));
        weights.push((Destination::Cloud, plan.cloud_rate));
        Self::new(weights)
    }

    fn select(&self, draw: f64) -> Result<Destination, RouteError> {
        if !(0.0..1.0).contains(&draw) {
            return Err(RouteError::InvalidDraw);
        }
        let mut cumulative = 0.0;
        for &(destination, weight) in &self.weights {
            cumulative += weight;
            if draw < cumulative {
                return Ok(destination);
            }
        }
        // A rounded cumulative sum can end just below one.
        Ok(self.weights.last().expect("positive total weight").0)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RouteError {
    AssignmentLimit,
    ProvisionalAssignment,
    InvalidWeights,
    InvalidDraw,
    FunctionGeneration,
    InactiveNeighbor,
    NeighborEpoch,
    NoActivePlan,
    AssignmentAbsent,
    Unavailable,
}

#[derive(Clone, Copy)]
pub(crate) enum Origin<'a> {
    Original,
    Neighbor {
        node: &'a str,
        incarnation: &'a str,
        epoch: i64,
        assignment: &'a str,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Route<'a> {
    Local,
    LocalThenCloud,
    Peer(&'a Assignment),
    Cloud,
}

pub(crate) struct PlanRouter {
    plan: Arc<RoutingPlan>,
    picks: BTreeMap<String, Picker>,
    local_fallback: bool,
    logical_expiry: Option<Instant>,
}

impl PlanRouter {
    pub(crate) fn new(
        plan: impl Into<Arc<RoutingPlan>>,
        local_fallback: bool,
        logical_expiry: Option<Instant>,
    ) -> Result<Self, RouteError> {
        let plan = plan.into();
        let count = plan
            .functions
            .values()
            .map(|row| row.inbound.len() + row.outbound.len())
            .sum::<usize>();
        if count > MAX_ROUTED_ASSIGNMENTS {
            return Err(RouteError::AssignmentLimit);
        }
        if plan
            .functions
            .values()
            .flat_map(|row| row.inbound.iter().chain(&row.outbound))
            .any(|grant| !grant.ready)
        {
            return Err(RouteError::ProvisionalAssignment);
        }
        let mut picks = BTreeMap::new();
        if !local_fallback {
            for (name, row) in &plan.functions {
                if row.forecast_rate > 0.0 {
                    picks.insert(name.clone(), Picker::from_function(row, plan.quantum)?);
                }
            }
        }
        Ok(Self {
            plan,
            picks,
            local_fallback,
            logical_expiry,
        })
    }

    #[cfg(unix)]
    pub(crate) fn plan(&self) -> &Arc<RoutingPlan> {
        &self.plan
    }

    pub(crate) fn logical_expired(&self) -> bool {
        self.logical_expiry
            .is_some_and(|expiry| Instant::now() >= expiry)
    }

    #[cfg(all(unix, feature = "forecasting", offload_profiles))]
    pub(crate) fn local_fallback(&self) -> bool {
        self.local_fallback
    }

    /// The caller validates calibration and classifies ingress before selecting a route.
    /// The peer predicate must use active transport identities, not labels from JSON.
    pub(crate) fn route(
        &self,
        function: &str,
        generation: i64,
        now: i128,
        origin: Origin<'_>,
        draw: f64,
        peer_is_active: impl Fn(&str, &str) -> bool,
    ) -> Result<Route<'_>, RouteError> {
        let valid = match self.logical_expiry {
            Some(_) => !self.logical_expired(),
            None => self.plan.valid_at(now),
        };
        if !valid {
            return match origin {
                Origin::Original => Ok(Route::Cloud),
                Origin::Neighbor { .. } => Err(RouteError::NoActivePlan),
            };
        }
        let row = self
            .plan
            .functions
            .get(function)
            .filter(|row| row.generation == generation)
            .ok_or(RouteError::FunctionGeneration)?;
        if let Origin::Neighbor {
            node,
            incarnation,
            epoch,
            assignment,
        } = origin
        {
            if !peer_is_active(node, incarnation) {
                return Err(RouteError::InactiveNeighbor);
            }
            if epoch < 0 {
                return Err(RouteError::NeighborEpoch);
            }
            if epoch < self.plan.local.epoch {
                // Older queued neighbor work uses current local admission.
                return Ok(Route::Local);
            }
            if epoch != self.plan.local.epoch {
                return Err(RouteError::NeighborEpoch);
            }
            if row.inbound.iter().any(|grant| {
                grant.id == assignment
                    && grant.buyer == node
                    && grant.buyer_incarnation == incarnation
                    && grant.ready
            }) {
                return Ok(Route::Local);
            }
            return Err(RouteError::AssignmentAbsent);
        }

        if self.local_fallback && row.ready_replicas > 0 {
            return Ok(Route::LocalThenCloud);
        }
        let Some(picker) = self.picks.get(function) else {
            return Ok(Route::Cloud);
        };
        match picker.select(draw)? {
            Destination::Local => Ok(Route::Local),
            Destination::Cloud => Ok(Route::Cloud),
            Destination::Peer(index) => {
                let grant = &row.outbound[index];
                if peer_is_active(&grant.seller, &grant.seller_incarnation) {
                    Ok(Route::Peer(grant))
                } else {
                    Ok(Route::Cloud)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offload_auction_state::RoundEnvelope;

    const JAVA: &str =
        include_str!("../../../../../tools/java-oracles/one-shot-route-picker/results.tsv");

    #[test]
    fn roulette_matches_java_at_boundaries_and_with_zero_weights() {
        for line in JAVA.lines() {
            let [_, local, peer, cloud, draw, expected] =
                line.split('\t').collect::<Vec<_>>().try_into().unwrap();
            let weights = vec![
                (Destination::Local, local.parse().unwrap()),
                (Destination::Peer(0), peer.parse().unwrap()),
                (Destination::Cloud, cloud.parse().unwrap()),
            ];
            let selected = match Picker::new(weights)
                .unwrap()
                .select(draw.parse().unwrap())
                .unwrap()
            {
                Destination::Local => "local",
                Destination::Peer(_) => "peer",
                Destination::Cloud => "cloud",
            };
            assert_eq!(selected, expected, "{line}");
        }
        let picker = Picker::new(vec![(Destination::Local, 1.0)]).unwrap();
        for draw in [-1.0, 1.0, f64::NAN, f64::INFINITY] {
            assert!(matches!(picker.select(draw), Err(RouteError::InvalidDraw)));
        }
        for weight in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(matches!(
                Picker::new(vec![(Destination::Local, weight)]),
                Err(RouteError::InvalidWeights)
            ));
        }
    }

    fn grant(buyer: &str, seller: &str, id: &str) -> Assignment {
        Assignment {
            id: id.into(),
            buyer: buyer.into(),
            buyer_incarnation: format!("{buyer}-run"),
            seller: seller.into(),
            seller_incarnation: format!("{seller}-run"),
            function: "f".into(),
            version: "v1".into(),
            seller_generation: 1,
            buyer_generation: 1,
            epoch: 2,
            quantity: 1,
            ready: true,
        }
    }

    fn plan() -> RoutingPlan {
        RoutingPlan {
            local: RoundEnvelope {
                sender: "edge".into(),
                incarnation: "edge-run".into(),
                target: "".into(),
                round: 0,
                message: "".into(),
                epoch: 2,
                start: 10,
                end: 100,
                revision: 1,
            },
            quantum: 1.0,
            functions: BTreeMap::from([(
                "f".into(),
                FunctionPlan {
                    version: "v1".into(),
                    generation: 1,
                    ready_replicas: 2,
                    local_rate: 1.0,
                    cloud_rate: 1.0,
                    forecast_rate: 4.0,
                    memory_mib: 1,
                    demand_seconds: 1.0,
                    utilization: 1.0,
                    inbound: vec![grant("buyer", "edge", "in")],
                    outbound: vec![
                        grant("edge", "seller-b", "b"),
                        grant("edge", "seller-a", "a"),
                    ],
                },
            )]),
        }
    }

    #[test]
    fn routes_only_to_active_peer_incarnations_and_falls_back_to_cloud() {
        let router = PlanRouter::new(plan(), false, None).unwrap();
        let peers =
            |node: &str, incarnation: &str| node == "seller-a" && incarnation == "seller-a-run";
        assert_eq!(
            router.route("f", 1, 10, Origin::Original, 0.0, peers),
            Ok(Route::Local)
        );
        let route = router.route("f", 1, 10, Origin::Original, 0.25, peers);
        assert!(matches!(route, Ok(Route::Peer(grant)) if grant.id == "a"));
        assert_eq!(
            router.route("f", 1, 10, Origin::Original, 0.5, peers),
            Ok(Route::Cloud)
        );
        assert_eq!(
            router.route("f", 1, 100, Origin::Original, 0.0, peers),
            Ok(Route::Cloud)
        );
        assert_eq!(
            router.route("f", 2, 10, Origin::Original, 0.0, peers),
            Err(RouteError::FunctionGeneration)
        );
        let fallback = PlanRouter::new(plan(), true, None).unwrap();
        assert_eq!(
            fallback.route("f", 1, 10, Origin::Original, 0.0, peers),
            Ok(Route::LocalThenCloud)
        );
    }

    #[test]
    fn refuses_provisional_and_unbounded_assignment_sets() {
        let mut provisional = plan();
        provisional.functions.get_mut("f").unwrap().outbound[0].ready = false;
        assert!(matches!(
            PlanRouter::new(provisional, false, None),
            Err(RouteError::ProvisionalAssignment)
        ));
        let mut unbounded = plan();
        unbounded.functions.get_mut("f").unwrap().outbound =
            vec![grant("edge", "seller-a", "a"); MAX_ROUTED_ASSIGNMENTS];
        assert!(matches!(
            PlanRouter::new(unbounded, false, None),
            Err(RouteError::AssignmentLimit)
        ));
    }

    #[test]
    fn even_delayed_neighbor_work_never_selects_another_hop() {
        let router = PlanRouter::new(plan(), false, None).unwrap();
        let inbound = |epoch, assignment| Origin::Neighbor {
            node: "buyer",
            incarnation: "buyer-run",
            epoch,
            assignment,
        };
        let active = |node: &str, incarnation: &str| node == "buyer" && incarnation == "buyer-run";
        assert_eq!(
            router.route("f", 1, 15, inbound(2, "in"), 0.75, active),
            Ok(Route::Local)
        );
        assert_eq!(
            router.route("f", 1, 15, inbound(1, "expired"), 0.75, active),
            Ok(Route::Local)
        );
        assert_eq!(
            router.route("f", 1, 15, inbound(2, "unknown"), 0.75, active),
            Err(RouteError::AssignmentAbsent)
        );
        assert_eq!(
            router.route("f", 1, 15, inbound(3, "in"), 0.75, active),
            Err(RouteError::NeighborEpoch)
        );
        assert_eq!(
            router.route("f", 1, 15, inbound(2, "in"), 0.75, |_, _| false),
            Err(RouteError::InactiveNeighbor)
        );
        assert_eq!(
            router.route("f", 1, 100, inbound(1, "in"), 0.75, active),
            Err(RouteError::NoActivePlan)
        );
    }
}
