//! Publish route decisions without sharing the mutable epoch lifecycle.

use std::{collections::BTreeMap, sync::Arc};

use tokio::{sync::watch, time::Instant};

use crate::offload_auction_state::Assignment;
use crate::offload_router::{Origin, PlanRouter, Route, RouteError};
use crate::offload_settings::Snapshot;

pub enum RoutePublication {
    Idle,
    Draining,
    Closing,
    Transition {
        epoch: i64,
        revision: i64,
        local: (String, String),
        deadline: Instant,
        generations: BTreeMap<String, i64>,
        configuration: Option<Arc<Snapshot>>,
    },
    Active(Arc<PlanRouter>, Option<Arc<Snapshot>>),
    Legacy(Arc<PlanRouter>, Option<Arc<Snapshot>>, LegacyRouteClock),
}

#[derive(Clone)]
pub struct RouteView(pub watch::Receiver<RoutePublication>);

type LocalIdentity<'a> = (&'a str, &'a str);
/// UTC sampled only when the membership owner's clock observation is healthy.
pub type LegacyRouteClock = Arc<dyn Fn() -> Option<jiff::Timestamp> + Send + Sync>;

struct RoutablePlan<'a> {
    router: &'a Arc<PlanRouter>,
    configuration: &'a Option<Arc<Snapshot>>,
    utc_nanos: i128,
}

impl RoutePublication {
    fn routable(&self, local: Option<LocalIdentity<'_>>) -> Option<RoutablePlan<'_>> {
        let (router, configuration, utc_nanos) = match self {
            Self::Active(router, configuration) if !router.logical_expired() => {
                (router, configuration, 0)
            }
            Self::Legacy(router, configuration, clock) => {
                let utc_nanos = clock()?.as_nanosecond();
                if !router.plan().valid_at(utc_nanos) {
                    return None;
                }
                (router, configuration, utc_nanos)
            }
            _ => return None,
        };
        let plan = &router.plan().local;
        belongs_to((&plan.sender, &plan.incarnation), local).then_some(RoutablePlan {
            router,
            configuration,
            utc_nanos,
        })
    }
}

fn belongs_to(published: LocalIdentity<'_>, current: Option<LocalIdentity<'_>>) -> bool {
    current.is_none_or(|local| local == published)
}

#[derive(Debug, PartialEq, Eq)]
pub enum InvocationRoute {
    Local(i64),
    LocalThenCloud(i64),
    Cloud(i64),
    Peer(Box<Assignment>),
}

impl RouteView {
    pub fn is_closing(&self) -> bool {
        matches!(*self.0.borrow(), RoutePublication::Closing)
    }

    pub async fn wait_until_closing(&mut self) {
        let _ = self
            .0
            .wait_for(|publication| matches!(publication, RoutePublication::Closing))
            .await;
    }

    // The caller supplies already authenticated origin and a detached peer view.
    // The watch read guard covers selection only, never dispatch or catalog I/O.
    pub fn select(
        &self,
        function: &str,
        generation: i64,
        origin: Origin<'_>,
        draw: f64,
        peer_is_active: impl Fn(&str, &str) -> bool,
        scope: Option<(i64, LocalIdentity<'_>)>,
    ) -> Result<Option<InvocationRoute>, RouteError> {
        let local = scope.map(|(_, local)| local);
        let owner_open = self.0.has_changed().is_ok();
        let published = self.0.borrow();
        if owner_open && let Some(plan) = published.routable(local) {
            let router = plan.router;
            if scope.is_some_and(|(revision, _)| router.plan().local.revision != revision) {
                return Err(RouteError::Unavailable);
            }
            let epoch = router.plan().local.epoch;
            let choice = match router.route(
                function,
                generation,
                plan.utc_nanos,
                origin,
                draw,
                peer_is_active,
            )? {
                Route::Local => InvocationRoute::Local(epoch),
                Route::LocalThenCloud => InvocationRoute::LocalThenCloud(epoch),
                Route::Cloud => InvocationRoute::Cloud(epoch),
                Route::Peer(grant) => InvocationRoute::Peer(Box::new(grant.clone())),
            };
            return Ok(Some(choice));
        }
        match &*published {
            RoutePublication::Transition {
                epoch,
                revision: transition_revision,
                local: (node, incarnation),
                deadline,
                generations,
                ..
            } if owner_open
                && belongs_to((node, incarnation), local)
                && Instant::now() < *deadline =>
            {
                if scope.is_some_and(|(revision, _)| *transition_revision != revision) {
                    return Err(RouteError::Unavailable);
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
                    if incoming < 0 {
                        return Err(RouteError::NeighborEpoch);
                    }
                    if incoming >= *epoch {
                        return Err(RouteError::NoActivePlan);
                    }
                }
                Ok(Some(InvocationRoute::Local(*epoch)))
            }
            _ if matches!(origin, Origin::Original) => Ok(None),
            RoutePublication::Draining | RoutePublication::Closing => Err(RouteError::Unavailable),
            _ if !owner_open => Err(RouteError::Unavailable),
            _ => Err(RouteError::NoActivePlan),
        }
    }

    pub fn configuration(&self, local: Option<LocalIdentity<'_>>) -> Option<Arc<Snapshot>> {
        let published = self.0.borrow();
        match &*published {
            RoutePublication::Transition {
                local: (node, incarnation),
                configuration,
                ..
            } if belongs_to((node, incarnation), local) => configuration.clone(),
            _ => published.routable(local)?.configuration.clone(),
        }
    }

    pub fn active_router(&self, local: LocalIdentity<'_>) -> Option<Arc<PlanRouter>> {
        if self.0.has_changed().is_err() {
            return None;
        }
        self.0
            .borrow()
            .routable(Some(local))
            .map(|plan| Arc::clone(plan.router))
    }

    pub fn with_no_plan<T>(
        &self,
        local: Option<LocalIdentity<'_>>,
        access: impl FnOnce() -> T,
    ) -> Option<T> {
        if self.0.has_changed().is_err() {
            return None;
        }
        let publication = self.0.borrow();
        let idle = match &*publication {
            RoutePublication::Idle => true,
            RoutePublication::Active(..) | RoutePublication::Legacy(..) => {
                publication.routable(local).is_none()
            }
            RoutePublication::Transition {
                local: (node, incarnation),
                ..
            } => !belongs_to((node, incarnation), local),
            RoutePublication::Draining | RoutePublication::Closing => false,
        };
        idle.then(access)
    }

    pub fn with_active<T>(
        &self,
        function: &str,
        generation: i64,
        revision: i64,
        epoch: i64,
        local: LocalIdentity<'_>,
        access: impl FnOnce() -> T,
    ) -> Option<T> {
        if self.0.has_changed().is_err() {
            return None;
        }
        let published = self.0.borrow();
        let plan = published.routable(Some(local))?.router.plan();
        (plan.local.epoch == epoch
            && plan.local.revision == revision
            && plan
                .functions
                .get(function)
                .is_some_and(|row| row.generation == generation))
        .then(access)
    }
}

#[test]
fn offload_route_view_stops_selecting_when_the_owner_disappears() {
    let (owner, current) = watch::channel(RoutePublication::Transition {
        epoch: 1,
        revision: 1,
        local: ("edge".into(), "edge-run".into()),
        deadline: Instant::now() + std::time::Duration::from_secs(60),
        generations: BTreeMap::from([("f".into(), 1)]),
        configuration: None,
    });
    let view = RouteView(current);
    assert!(view.configuration(None).is_none());
    let select = || view.select("f", 1, Origin::Original, 0.0, |_, _| false, None);
    let select_neighbor = || {
        view.select(
            "f",
            1,
            Origin::Neighbor {
                node: "buyer",
                incarnation: "buyer-run",
                epoch: 0,
                assignment: "old-grant",
            },
            0.0,
            |_, _| true,
            None,
        )
    };
    assert_eq!(select(), Ok(Some(InvocationRoute::Local(1))));
    assert_eq!(select_neighbor(), Ok(Some(InvocationRoute::Local(1))));
    drop(owner);
    assert_eq!(select(), Ok(None));
    assert_eq!(select_neighbor(), Err(RouteError::Unavailable));
}

#[test]
fn offload_local_admission_survives_publication_of_an_outbound_grant() {
    use crate::offload_auction_state::RoundEnvelope;
    use crate::offload_routing_plan::{FunctionPlan, RoutingPlan};

    let active = |outbound, cloud_rate| {
        let plan = RoutingPlan {
            local: RoundEnvelope {
                epoch: 1,
                revision: 1,
                start: 0,
                end: 100,
                round: 1,
                sender: "edge".into(),
                incarnation: "edge-run".into(),
                message: "route".into(),
                target: String::new(),
            },
            quantum: 1.0,
            functions: BTreeMap::from([(
                "f".into(),
                FunctionPlan {
                    version: "v1".into(),
                    generation: 3,
                    ready_replicas: 1,
                    local_rate: 1.0,
                    cloud_rate,
                    forecast_rate: 2.0,
                    memory_mib: 1,
                    demand_seconds: 1.0,
                    utilization: 1.0,
                    inbound: Vec::new(),
                    outbound,
                },
            )]),
        };
        let expiry = Instant::now() + std::time::Duration::from_secs(30);
        RoutePublication::Active(
            Arc::new(PlanRouter::new(plan, false, Some(expiry)).unwrap()),
            None,
        )
    };
    let (owner, receiver) = watch::channel(active(Vec::new(), 1.0));
    let view = RouteView(receiver);
    let select = |draw| {
        view.select(
            "f",
            3,
            Origin::Original,
            draw,
            |node, incarnation| (node, incarnation) == ("seller", "seller-run"),
            Some((1, ("edge", "edge-run"))),
        )
    };
    assert_eq!(select(0.0), Ok(Some(InvocationRoute::Local(1))));
    assert_eq!(select(0.75), Ok(Some(InvocationRoute::Cloud(1))));

    owner.send_replace(active(
        vec![Assignment {
            id: "grant".into(),
            buyer: "edge".into(),
            buyer_incarnation: "edge-run".into(),
            seller: "seller".into(),
            seller_incarnation: "seller-run".into(),
            function: "f".into(),
            version: "v1".into(),
            seller_generation: 7,
            buyer_generation: 3,
            epoch: 1,
            quantity: 1,
            ready: true,
        }],
        0.0,
    ));
    assert_eq!(select(0.0), Ok(Some(InvocationRoute::Local(1))));
    assert!(matches!(select(0.75), Ok(Some(InvocationRoute::Peer(grant))) if grant.id == "grant"));
}
