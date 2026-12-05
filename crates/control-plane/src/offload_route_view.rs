//! Publish one logical route view without sharing the mutable epoch lifecycle.

use std::{collections::BTreeMap, sync::Arc};

use tokio::{sync::watch, time::Instant};

use crate::offload_auction_state::Assignment;
use crate::offload_router::{Origin, PlanRouter, Route, RouteError};

pub(super) enum RoutePublication {
    Idle,
    Transition {
        epoch: i64,
        revision: i64,
        deadline: Instant,
        generations: BTreeMap<String, i64>,
    },
    Active(Arc<PlanRouter>),
}

#[derive(Clone)]
pub(crate) struct RouteView(pub(super) watch::Receiver<RoutePublication>);

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InvocationRoute {
    Local(i64),
    LocalThenCloud(i64),
    Cloud(i64),
    Peer(Box<Assignment>),
}

impl RouteView {
    // The caller supplies already authenticated origin and a detached peer view.
    // The watch read guard covers selection only, never dispatch or catalog I/O.
    pub(crate) fn select(
        &self,
        function: &str,
        generation: i64,
        origin: Origin<'_>,
        draw: f64,
        peers: &BTreeMap<String, String>,
        revision: Option<i64>,
    ) -> Result<Option<InvocationRoute>, RouteError> {
        let peer_is_active = |node: &str, incarnation: &str| {
            peers.get(node).is_some_and(|active| active == incarnation)
        };
        let owner_open = self.0.has_changed().is_ok();
        let published = self.0.borrow();
        match &*published {
            RoutePublication::Active(router) if owner_open && !router.logical_expired() => {
                if revision.is_some_and(|expected| router.plan().local.revision != expected) {
                    return Err(RouteError::NoActivePlan);
                }
                let epoch = router.plan().local.epoch;
                // Logical plans use the monotonic expiry, independent of UTC.
                let choice =
                    match router.route(function, generation, 0, origin, draw, peer_is_active)? {
                        Route::Local => InvocationRoute::Local(epoch),
                        Route::LocalThenCloud => InvocationRoute::LocalThenCloud(epoch),
                        Route::Cloud => InvocationRoute::Cloud(epoch),
                        Route::Peer(grant) => InvocationRoute::Peer(Box::new(grant.clone())),
                    };
                Ok(Some(choice))
            }
            RoutePublication::Transition {
                epoch,
                revision: transition_revision,
                deadline,
                generations,
            } if owner_open && Instant::now() < *deadline => {
                if revision.is_some_and(|expected| *transition_revision != expected) {
                    return Err(RouteError::NoActivePlan);
                }
                if generations.get(function).copied() != Some(generation) {
                    return Err(RouteError::FunctionGeneration);
                }
                if let Origin::Neighbor {
                    node,
                    incarnation,
                    epoch: incoming,
                    ..
                } = origin
                {
                    if !peer_is_active(node, incarnation) {
                        return Err(RouteError::InactiveNeighbor);
                    }
                    if incoming < 0 || incoming >= *epoch {
                        return Err(RouteError::AssignmentAbsent);
                    }
                }
                Ok(Some(InvocationRoute::Local(*epoch)))
            }
            _ if matches!(origin, Origin::Original) => Ok(None),
            _ => Err(RouteError::NoActivePlan),
        }
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn admit_local(
        &self,
        function: &str,
        generation: i64,
        revision: i64,
        epoch: i64,
        admit: impl FnOnce() -> bool,
    ) -> bool {
        if self.0.has_changed().is_err() {
            return false;
        }
        let published = self.0.borrow();
        matches!(&*published, RoutePublication::Active(router)
            if !router.logical_expired()
                && router.plan().local.epoch == epoch
                && router.plan().local.revision == revision
                && router.plan().functions.get(function).is_some_and(|row| row.generation == generation))
            && admit()
    }
}

#[test]
fn offload_route_view_stops_selecting_when_the_owner_disappears() {
    let (owner, current) = watch::channel(RoutePublication::Transition {
        epoch: 1,
        revision: 1,
        deadline: Instant::now() + std::time::Duration::from_secs(60),
        generations: BTreeMap::from([("f".into(), 1)]),
    });
    let view = RouteView(current);
    let select = || view.select("f", 1, Origin::Original, 0.0, &BTreeMap::new(), None);
    assert_eq!(select(), Ok(Some(InvocationRoute::Local(1))));
    drop(owner);
    assert_eq!(select(), Ok(None));
}
