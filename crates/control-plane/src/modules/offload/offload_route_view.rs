//! Publish route decisions without sharing the mutable epoch lifecycle.

use std::{collections::BTreeMap, sync::Arc};

use tokio::{sync::watch, time::Instant};

use crate::offload_auction_state::Assignment;
use crate::offload_router::{Origin, PlanRouter, Route, RouteError};
use crate::offload_settings::Snapshot;

pub(super) enum RoutePublication {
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
pub(crate) struct RouteView(pub(super) watch::Receiver<RoutePublication>);

type LocalIdentity<'a> = (&'a str, &'a str);
/// UTC sampled only when the membership owner's clock observation is healthy.
pub(super) type LegacyRouteClock = Arc<dyn Fn() -> Option<jiff::Timestamp> + Send + Sync>;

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
pub(crate) enum InvocationRoute {
    Local(i64),
    LocalThenCloud(i64),
    Cloud(i64),
    Peer(Box<Assignment>),
}

impl RouteView {
    #[cfg(all(feature = "forecasting", offload_profiles))]
    pub(super) fn is_closing(&self) -> bool {
        matches!(*self.0.borrow(), RoutePublication::Closing)
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    pub(super) async fn wait_until_closing(&mut self) {
        let _ = self
            .0
            .wait_for(|publication| matches!(publication, RoutePublication::Closing))
            .await;
    }

    // The caller supplies already authenticated origin and a detached peer view.
    // The watch read guard covers selection only, never dispatch or catalog I/O.
    pub(crate) fn select(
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

    pub(crate) fn configuration(&self, local: Option<LocalIdentity<'_>>) -> Option<Arc<Snapshot>> {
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

    #[cfg(all(feature = "forecasting", offload_profiles))]
    pub(crate) fn active_router(&self, local: LocalIdentity<'_>) -> Option<Arc<PlanRouter>> {
        if self.0.has_changed().is_err() {
            return None;
        }
        self.0
            .borrow()
            .routable(Some(local))
            .map(|plan| Arc::clone(plan.router))
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    pub(crate) fn with_no_plan<T>(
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

    #[cfg(all(feature = "forecasting", offload_profiles))]
    pub(crate) fn with_active<T>(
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

#[cfg(all(test, feature = "forecasting", offload_profiles))]
#[tokio::test]
async fn offload_cloud_dispatch_and_direct_fallback_keep_origin_id() {
    #[cfg(any(feature = "sync-queue", feature = "async-queue"))]
    exercise_cloud_fallback(crate::config::AdmissionProfile::Direct).await;
    #[cfg(not(any(feature = "sync-queue", feature = "async-queue")))]
    exercise_cloud_fallback().await;
}

#[cfg(all(
    test,
    feature = "forecasting",
    offload_profiles,
    feature = "sync-queue"
))]
#[tokio::test]
async fn offload_sync_queue_pressure_falls_back_before_accepting_a_ticket() {
    exercise_cloud_fallback(crate::config::AdmissionProfile::SyncQueue).await;
}

#[cfg(all(
    test,
    feature = "forecasting",
    offload_profiles,
    any(feature = "sync-queue", feature = "async-queue")
))]
#[tokio::test]
async fn offload_function_queue_pressure_falls_back_before_accepting_a_ticket() {
    exercise_cloud_fallback(crate::config::AdmissionProfile::FunctionQueue).await;
}

#[cfg(all(test, feature = "forecasting", offload_profiles))]
async fn exercise_cloud_fallback(
    #[cfg(any(feature = "sync-queue", feature = "async-queue"))]
    profile: crate::config::AdmissionProfile,
) {
    use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};
    use crate::offload_auction_state::RoundEnvelope;
    use crate::offload_invocation::{IngressRoute, OffloadIngress, RouteRefusal};
    use crate::offload_routing_plan::{FunctionPlan, RoutingPlan};
    use crate::offload_settings::OneShotSettings;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::{Value, json};
    use std::time::Duration;
    use tower::ServiceExt;

    let cloud = Fixture::start().await;
    let path = "/edge/v1/functions/f:invoke";
    cloud.push(
        "POST",
        path,
        Reply::Json(
            200,
            json!({
                "executionId": "cloud.123", "status": "success", "output": { "answer": 42 },
                "headers": {"X-NanoFaaS-Terminal-Execution-Id": "spoofed"}
            }),
        ),
    );
    cloud.push(
        "POST",
        path,
        Reply::Json(
            503,
            json!({
                "executionId": "cloud.456", "status": "error",
                "error": {"code":"OVERLOADED", "message":"cloud is busy"}
            }),
        ),
    );
    let local_path = "/local/invoke";
    cloud.push("POST", path, Reply::DelayedResponse {
        code: 200,
        value: json!({"executionId": "cloud.fallback", "status": "success", "output": { "served": "cloud" }}),
        delay: Duration::from_millis(25),
    });
    cloud.push(
        "POST",
        local_path,
        Reply::Json(200, json!({"served":"local"})),
    );
    let state = crate::AppState::new(crate::Config {
        experimental_in_memory: true,
        #[cfg(any(feature = "sync-queue", feature = "async-queue"))]
        admission_profile: profile,
        #[cfg(feature = "sync-queue")]
        sync_queue: crate::config::SyncQueueConfig {
            max_depth: 1,
            ..Default::default()
        },
        ..crate::Config::default()
    })
    .await
    .unwrap();
    state.start_background();
    let app = crate::router(state.clone());
    let register = Request::post("/v1/functions")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "name":"f","image":"unused","executionMode":"EXTERNAL",
                "endpointUrl":format!("http://{}{local_path}", cloud.addr),
                "concurrency":1,"queueSize":1,"timeoutMs":2000,"maxRetries":3
            })
            .to_string(),
        ))
        .unwrap();
    let registered = app.clone().oneshot(register).await.unwrap();
    assert_eq!(registered.status(), StatusCode::CREATED);
    let crate::registry::DispatchLookup::Available(_, generation) = state.dispatch_lookup("f")
    else {
        panic!("registered function missing");
    };
    let slot = state
        .invocation()
        .capacity()
        .try_acquire_direct("f", 1)
        .unwrap();
    let settings = |prefix| {
        let mut settings = OneShotSettings::decode(include_bytes!(
            "../../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap();
        settings.cloud_uri = format!("http://{}/{prefix}/", cloud.addr);
        let calibrated = settings.functions.get_mut("f").unwrap();
        calibrated.generation = generation as i64;
        calibrated.input_hash =
            "sha256:43258cff783fe7036d8a43033f830adfc60ec037382473548ac742b888292777".into();
        settings
    };
    let store = state.offload_inputs();
    let snapshot = store.replace(0, settings("edge"), true, true).unwrap();
    let version = snapshot.settings.functions["f"].image_digest.clone();
    let router = |local_first, expiry| {
        PlanRouter::new(
            RoutingPlan {
                local: RoundEnvelope {
                    epoch: if local_first { 8 } else { 7 },
                    revision: 1,
                    sender: "edge".into(),
                    incarnation: "edge-run".into(),
                    start: 0,
                    end: 100,
                    round: 1,
                    message: "route".into(),
                    target: String::new(),
                },
                quantum: 1.0,
                functions: BTreeMap::from([(
                    "f".into(),
                    FunctionPlan {
                        version: version.clone(),
                        generation: generation as i64,
                        ready_replicas: i32::from(local_first),
                        local_rate: 0.0,
                        cloud_rate: 1.0,
                        forecast_rate: 1.0,
                        memory_mib: 1,
                        demand_seconds: 1.0,
                        utilization: 1.0,
                        inbound: Vec::new(),
                        outbound: Vec::new(),
                    },
                )]),
            },
            local_first,
            Some(expiry),
        )
        .unwrap()
    };
    let (owner, current) = watch::channel(RoutePublication::Idle);
    let select = |ingress: &OffloadIngress| {
        ingress.select(
            "f",
            generation,
            serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap(),
            &axum::http::HeaderMap::new(),
        )
    };
    let unidentified = OffloadIngress::new(Arc::clone(store), RouteView(current.clone()), || None);
    assert!(matches!(
        select(&unidentified),
        Err(RouteRefusal::Unavailable)
    ));
    let endpoint = |incarnation| {
        Arc::new(crate::p2p_api::Endpoint::new("edge", incarnation, "http://edge").unwrap())
    };
    let initial = endpoint("edge-run");
    let (session_owner, session) = watch::channel(Some(Arc::clone(&initial)));
    let buyer =
        Arc::new(crate::p2p_api::Endpoint::new("buyer", "buyer-run", "http://buyer").unwrap());
    // The configuration lookup sees an idle publication. Membership lookup
    // publishes readiness before this same inbound request selects its route.
    let (raced_owner, raced_current) = watch::channel(RoutePublication::Idle);
    let publish_once = std::sync::Once::new();
    let ready = Arc::new(router(false, Instant::now() + Duration::from_secs(30)));
    let ready_configuration = Arc::clone(&snapshot);
    let active = Arc::clone(&initial);
    let incoming_buyer = Arc::clone(&buyer);
    let raced_ingress =
        OffloadIngress::new(Arc::clone(store), RouteView(raced_current), move || {
            Some(Arc::clone(&active))
        })
        .with_peer_endpoints(move || {
            publish_once.call_once(|| {
                raced_owner.send_replace(RoutePublication::Active(
                    Arc::clone(&ready),
                    Some(Arc::clone(&ready_configuration)),
                ));
            });
            vec![Arc::clone(&incoming_buyer)]
        });
    let mut delayed = axum::http::HeaderMap::new();
    for (header, value) in [
        ("x-nanofaas-offload-hop", "1"),
        ("x-nanofaas-offload-version", "1"),
        ("x-nanofaas-offload-origin", "buyer@buyer-run"),
        ("x-nanofaas-offload-epoch", "6"),
        ("x-nanofaas-offload-assignment", "obsolete-grant"),
    ] {
        delayed.insert(header, axum::http::HeaderValue::from_static(value));
    }
    let raced = raced_ingress
        .select(
            "f",
            generation,
            serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap(),
            &delayed,
        )
        .unwrap();
    assert!(matches!(raced, Some(IngressRoute::Local(fence)) if fence.local_node() == "edge"));

    let (peer_owner, peers) = watch::channel(vec![buyer]);
    let ingress = OffloadIngress::new(Arc::clone(store), RouteView(current), move || {
        session.borrow().clone()
    })
    .with_peer_endpoints(move || peers.borrow().clone());
    let Some(IngressRoute::Remote(idle)) = select(&ingress).unwrap() else {
        panic!("expected cloud without an active plan");
    };
    assert_eq!(idle.headers["x-nanofaas-offload-epoch"], "0");
    assert_eq!(idle.headers["x-nanofaas-offload-origin"], "edge@edge-run");
    let target = crate::execution_runtime_api::FunctionGeneration::new("f", generation).unwrap();
    session_owner.send_replace(None);
    assert!(matches!(select(&ingress), Err(RouteRefusal::Unavailable)));
    assert!(
        !idle
            .fence
            .admit(&target, || panic!("idle route survived isolation"))
    );
    session_owner.send_replace(Some(endpoint("edge-next")));
    let Some(IngressRoute::Remote(rejoined)) = select(&ingress).unwrap() else {
        panic!("expected idle cloud after rejoin");
    };
    assert_eq!(
        rejoined.headers["x-nanofaas-offload-origin"],
        "edge@edge-next"
    );
    assert!(
        !idle
            .fence
            .admit(&target, || panic!("old session route survived rejoin"))
    );
    assert!(rejoined.fence.admit(&target, || true));
    session_owner.send_replace(Some(Arc::clone(&initial)));
    owner.send_replace(RoutePublication::Active(
        Arc::new(router(false, Instant::now() + Duration::from_secs(30))),
        Some(Arc::clone(&snapshot)),
    ));
    let Some(IngressRoute::Remote(active)) = select(&ingress).unwrap() else {
        panic!("expected cloud from the active plan");
    };
    assert!(active.fence.admit(&target, || true));
    session_owner.send_replace(Some(endpoint("edge-next")));
    let Some(IngressRoute::Remote(fallback)) = select(&ingress).unwrap() else {
        panic!("expected idle cloud when the previous session still owns the published plan");
    };
    assert_eq!(fallback.headers["x-nanofaas-offload-epoch"], "0");
    assert_eq!(
        fallback.headers["x-nanofaas-offload-origin"],
        "edge@edge-next"
    );
    assert!(fallback.fence.admit(&target, || true));
    assert!(
        !active
            .fence
            .admit(&target, || panic!("old active route survived rejoin"))
    );
    session_owner.send_replace(Some(Arc::clone(&initial)));
    owner.send_replace(RoutePublication::Transition {
        epoch: 7,
        revision: 1,
        local: ("edge".into(), "edge-run".into()),
        deadline: Instant::now() + Duration::from_secs(30),
        generations: BTreeMap::from([("f".into(), generation as i64)]),
        configuration: Some(Arc::clone(&snapshot)),
    });
    assert!(matches!(select(&ingress), Ok(Some(IngressRoute::Local(_)))));
    assert!(
        !idle
            .fence
            .admit(&target, || panic!("idle route survived transition"))
    );
    session_owner.send_replace(Some(endpoint("edge-next")));
    let Some(IngressRoute::Remote(during_transition)) = select(&ingress).unwrap() else {
        panic!("expected idle cloud when the previous session still owns the transition");
    };
    assert_eq!(during_transition.headers["x-nanofaas-offload-epoch"], "0");
    assert_eq!(
        during_transition.headers["x-nanofaas-offload-origin"],
        "edge@edge-next"
    );
    assert!(during_transition.fence.admit(&target, || true));
    session_owner.send_replace(Some(initial));
    owner.send_replace(RoutePublication::Active(
        Arc::new(router(false, Instant::now())),
        Some(Arc::clone(&snapshot)),
    ));
    assert!(matches!(
        select(&ingress),
        Ok(Some(IngressRoute::Remote(_)))
    ));
    owner.send_replace(RoutePublication::Idle);
    state.attach_offload_ingress(ingress);
    let invoke = |key| {
        app.clone().oneshot(
            Request::post("/v1/functions/f:invoke")
                .header("content-type", "application/json")
                .header("idempotency-key", key)
                .body(Body::from(r#"{"input":{"b":2,"a":1}}"#))
                .unwrap(),
        )
    };

    let response = invoke("same-key").await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(response["output"]["answer"], 42);
    assert_ne!(response["executionId"], "cloud.123");
    assert_eq!(
        response["headers"]["x-nanofaas-terminal-execution-id"],
        "cloud.123"
    );
    let replay = invoke("same-key").await.unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    let replay: Value =
        serde_json::from_slice(&to_bytes(replay.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(replay["executionId"], response["executionId"]);

    store.replace(1, settings("new-cloud"), true, true).unwrap();
    assert!(!idle.fence.admit(&target, || panic!(
        "idle route survived configuration change"
    )));
    owner.send_replace(RoutePublication::Active(
        Arc::new(router(false, Instant::now() + Duration::from_secs(30))),
        Some(Arc::clone(&snapshot)),
    ));
    assert!(
        !idle
            .fence
            .admit(&target, || panic!("idle route survived activation"))
    );
    let capacity = state.invocation().capacity();
    let retries_before_error = capacity.application_metric_snapshot()["f"].retry;
    let unavailable = invoke("other-key").await.unwrap();
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    let unavailable: Value =
        serde_json::from_slice(&to_bytes(unavailable.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(unavailable["error"]["code"], "OVERLOADED");
    assert_eq!(
        capacity.application_metric_snapshot()["f"].retry,
        retries_before_error
    );
    let requests = cloud.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|request| request.path() == path));
    assert_eq!(requests[0].json()["input"], json!({"a":1,"b":2}));
    owner.send_replace(RoutePublication::Active(
        Arc::new(router(true, Instant::now() + Duration::from_secs(30))),
        Some(Arc::clone(&snapshot)),
    ));
    // With a queue, retain the first ticket while its replica capacity is
    // occupied. A second request is refused before the queue owns it.
    #[cfg(any(feature = "sync-queue", feature = "async-queue"))]
    let pending = if profile != crate::config::AdmissionProfile::Direct {
        let queued = tokio::spawn(invoke("queued-key"));
        tokio::time::timeout(Duration::from_secs(1), async {
            while !state.queue().is_queue_full("f") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        Some(queued)
    } else {
        None
    };

    let (fallback, duplicate) = tokio::join!(invoke("fallback-key"), invoke("fallback-key"));
    let fallback = fallback.unwrap();
    let duplicate = duplicate.unwrap();
    assert_eq!(fallback.status(), StatusCode::OK);
    let duplicate: Value =
        serde_json::from_slice(&to_bytes(duplicate.into_body(), 8192).await.unwrap()).unwrap();
    let fallback: Value =
        serde_json::from_slice(&to_bytes(fallback.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(fallback["output"]["served"], "cloud");
    assert_ne!(fallback["executionId"], "cloud.fallback");
    assert_eq!(duplicate["executionId"], fallback["executionId"]);
    let replay = invoke("fallback-key").await.unwrap();
    let replay: Value =
        serde_json::from_slice(&to_bytes(replay.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(replay["executionId"], fallback["executionId"]);
    assert_eq!(cloud.requests().len(), 3);

    drop(slot);
    #[cfg(any(feature = "sync-queue", feature = "async-queue"))]
    let local = if let Some(queued) = pending {
        queued.await.unwrap().unwrap()
    } else {
        invoke("local-key").await.unwrap()
    };
    #[cfg(not(any(feature = "sync-queue", feature = "async-queue")))]
    let local = invoke("local-key").await.unwrap();
    assert_eq!(local.status(), StatusCode::OK);
    let local: Value =
        serde_json::from_slice(&to_bytes(local.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(local["output"]["served"], "local");
    let requests = cloud.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[3].path(), local_path);
    owner.send_replace(RoutePublication::Active(
        Arc::new(router(true, Instant::now())),
        Some(snapshot),
    ));
    let Some(IngressRoute::Remote(current)) = select(state.offload_ingress().unwrap()).unwrap()
    else {
        panic!("expired plan must use the current configuration");
    };
    assert!(
        current
            .endpoint
            .ends_with("/new-cloud/v1/functions/f:invoke")
    );
    owner.send_replace(RoutePublication::Draining);
    assert_eq!(
        invoke("draining-key").await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(
        !idle
            .fence
            .admit(&target, || panic!("idle route survived drain"))
    );
    assert_eq!(cloud.requests().len(), 4);

    let expiry = Instant::now() + Duration::from_secs(30);
    let mut peer_plan = router(false, expiry).plan().as_ref().clone();
    let current_snapshot = store.snapshot().unwrap();
    peer_plan.local.revision = current_snapshot.revision;
    let function = peer_plan.functions.get_mut("f").unwrap();
    function.ready_replicas = 1;
    function.inbound.push(Assignment {
        id: "buyer-grant".into(),
        buyer: "buyer".into(),
        buyer_incarnation: "buyer-run".into(),
        seller: "edge".into(),
        seller_incarnation: "edge-run".into(),
        function: "f".into(),
        version: function.version.clone(),
        seller_generation: generation as i64,
        buyer_generation: 1,
        epoch: 7,
        quantity: 1,
        ready: true,
    });
    owner.send_replace(RoutePublication::Active(
        Arc::new(PlanRouter::new(peer_plan, false, Some(expiry)).unwrap()),
        Some(current_snapshot),
    ));
    cloud.push(
        "POST",
        local_path,
        Reply::Json(200, json!({"served":"seller"})),
    );
    let peer_request = |origin, epoch, assignment| {
        Request::post("/v1/functions/f:invoke")
            .header("content-type", "application/json")
            .header("x-nanofaas-offload-hop", "1")
            .header("x-nanofaas-offload-version", "1")
            .header("x-nanofaas-offload-origin", origin)
            .header("x-nanofaas-offload-epoch", epoch)
            .header("x-nanofaas-offload-assignment", assignment)
            .body(Body::from(r#"{"input":{"b":2,"a":1}}"#))
            .unwrap()
    };
    let receive_peer =
        |origin, epoch, assignment| app.clone().oneshot(peer_request(origin, epoch, assignment));
    let peer = receive_peer("buyer@buyer-run", "7", "buyer-grant")
        .await
        .unwrap();
    assert_eq!(peer.status(), StatusCode::OK);
    let peer: Value =
        serde_json::from_slice(&to_bytes(peer.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(peer["output"]["served"], "seller");
    let requests = cloud.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[4].path(), local_path);
    let assert_refusal = |response: axum::response::Response, reason: &str| {
        let expected = json!({"error":"ONE_SHOT_ADMISSION_REJECTED", "message":reason});
        async move {
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            assert!(!response.headers().contains_key("x-execution-id"));
            let body: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap())
                    .unwrap();
            assert_eq!(body, expected);
        }
    };
    for (origin, epoch, assignment, reason) in [
        (
            "buyer@old-run",
            "7",
            "buyer-grant",
            "native ready assignment required",
        ),
        (
            "buyer@buyer-run",
            "8",
            "buyer-grant",
            "native ready assignment required",
        ),
        (
            "buyer@buyer-run",
            "7",
            "another-grant",
            "inbound assignment absent",
        ),
    ] {
        let refusal = receive_peer(origin, epoch, assignment).await.unwrap();
        assert_refusal(refusal, reason).await;
    }
    let active = owner.send_replace(RoutePublication::Idle);
    let no_plan = receive_peer("buyer@buyer-run", "7", "buyer-grant")
        .await
        .unwrap();
    assert_refusal(no_plan, "seller has no active ready plan").await;
    owner.send_replace(RoutePublication::Draining);
    let draining = receive_peer("buyer@buyer-run", "7", "buyer-grant")
        .await
        .unwrap();
    assert_eq!(draining.status(), StatusCode::SERVICE_UNAVAILABLE);
    owner.send_replace(active);
    let mut legacy = peer_request("buyer@buyer-run", "7", "buyer-grant");
    for header in [
        "x-nanofaas-offload-version",
        "x-nanofaas-offload-origin",
        "x-nanofaas-offload-epoch",
        "x-nanofaas-offload-assignment",
    ] {
        legacy.headers_mut().remove(header);
    }
    let legacy = app.clone().oneshot(legacy).await.unwrap();
    assert_refusal(legacy, "native ready assignment required").await;
    assert_eq!(cloud.requests().len(), 5);
    let mut duplicate = peer_request("buyer@buyer-run", "7", "buyer-grant");
    duplicate.headers_mut().append(
        "x-nanofaas-offload-assignment",
        axum::http::HeaderValue::from_static("buyer-grant"),
    );
    let duplicate = app.clone().oneshot(duplicate).await.unwrap();
    assert_eq!(duplicate.status(), StatusCode::BAD_REQUEST);
    let response: Value =
        serde_json::from_slice(&to_bytes(duplicate.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(response, json!({"error":"INVALID_ONE_SHOT_METADATA"}));

    let expected_requests = 5;
    #[cfg(any(feature = "sync-queue", feature = "async-queue"))]
    let expected_requests = if profile == crate::config::AdmissionProfile::FunctionQueue {
        let slot = state
            .invocation()
            .capacity()
            .try_acquire_direct("f", 1)
            .unwrap();
        let snapshot = store.snapshot().unwrap();
        let active = owner.send_replace(RoutePublication::Transition {
            epoch: 7,
            revision: snapshot.revision,
            local: ("edge".into(), "edge-run".into()),
            deadline: expiry,
            generations: BTreeMap::from([("f".into(), generation as i64)]),
            configuration: Some(snapshot),
        });
        let current_epoch = receive_peer("buyer@buyer-run", "7", "buyer-grant")
            .await
            .unwrap();
        assert_refusal(current_epoch, "seller has no active ready plan").await;
        cloud.push(
            "POST",
            local_path,
            Reply::Json(200, json!({"served":"successor"})),
        );
        let queued = tokio::spawn(receive_peer("buyer@buyer-run", "6", "obsolete-grant"));
        tokio::time::timeout(Duration::from_secs(1), async {
            while !state.queue().is_queue_full("f") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("an old request from a live peer must reserve the transition ticket");
        assert!(!queued.is_finished());
        assert_eq!(cloud.requests().len(), expected_requests);
        let overflow = receive_peer("buyer@buyer-run", "6", "obsolete-grant")
            .await
            .unwrap();
        assert_eq!(overflow.status(), StatusCode::TOO_MANY_REQUESTS);
        owner.send_replace(active);
        drop(slot);
        let response = queued.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(response["output"]["served"], "successor");
        let requests = cloud.requests();
        assert_eq!(requests.len(), expected_requests + 1);
        assert_eq!(requests[expected_requests].path(), local_path);
        expected_requests + 1
    } else {
        expected_requests
    };

    let pending = peer_request("buyer@buyer-run", "7", "buyer-grant");
    let Some(IngressRoute::Local(peer_fence)) = state
        .offload_ingress()
        .unwrap()
        .select(
            "f",
            generation,
            serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap(),
            pending.headers(),
        )
        .unwrap()
    else {
        panic!("expected local seller route");
    };
    peer_owner.send_replace(Vec::new());
    assert!(!peer_fence.admit(&target, || panic!("removed peer was admitted")));
    let refused = receive_peer("buyer@buyer-run", "7", "buyer-grant")
        .await
        .unwrap();
    assert_refusal(refused, "native ready assignment required").await;
    assert_eq!(cloud.requests().len(), expected_requests);

    let disconnected_path = "/new-cloud/v1/functions/f:invoke";
    cloud.push("POST", disconnected_path, Reply::Close);
    let active_snapshot = store.snapshot().unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut disconnected_plan = router(false, deadline).plan().as_ref().clone();
    disconnected_plan.local.revision = active_snapshot.revision;
    owner.send_replace(RoutePublication::Active(
        Arc::new(PlanRouter::new(disconnected_plan, false, Some(deadline)).unwrap()),
        Some(active_snapshot),
    ));
    let e2e = || {
        state
            .invocation()
            .capacity()
            .function_timer_snapshot("f")
            .unwrap()
            .e2e
    };
    let available = capacity
        .try_acquire_direct("f", 1)
        .expect("local capacity is available before the selected cloud fails");
    drop(available);
    let retries_before_disconnect = capacity.application_metric_snapshot()["f"].retry;
    let before_failure = e2e();
    let mut origin_id = None;
    for _ in 0..2 {
        let failed = invoke("disconnected-key").await.unwrap();
        assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
        let response: Value =
            serde_json::from_slice(&to_bytes(failed.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(response["error"]["code"], "OFFLOAD_FAILED");
        let id = response["executionId"].as_str().unwrap();
        assert_eq!(id, origin_id.get_or_insert_with(|| id.to_owned()));
    }
    let requests = cloud.requests();
    assert_eq!(requests.len(), expected_requests + 1);
    assert_eq!(requests[expected_requests].path(), disconnected_path);
    assert_eq!(
        capacity.application_metric_snapshot()["f"].retry,
        retries_before_disconnect
    );
    let after_replay = e2e();
    assert_eq!(after_replay.count, before_failure.count + 1);
    assert!(after_replay.sum_nanos >= before_failure.sum_nanos);

    let target = format!("http://{}/new-cloud", cloud.addr);
    let refusal = json!({
        "error": "ONE_SHOT_ADMISSION_REJECTED", "message": "assignment unavailable",
    });
    let message = format!("remote {target} returned 429: {refusal}");
    let gate = Arc::new(Gate::new(2));
    cloud.push(
        "POST",
        disconnected_path,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::JsonWithHeaders(
                429,
                refusal,
                vec![("Retry-After".into(), "2".into())],
            )),
        },
    );
    let first = tokio::spawn(invoke("native-refusal"));
    let second = tokio::spawn(invoke("native-refusal"));
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.invocation_snapshot().waiters_global != 2 {
            tokio::task::yield_now().await;
        }
        gate.arrive_and_wait().await;
    })
    .await
    .expect("both waiters attach before the remote refusal");
    let first = first.await.unwrap().unwrap();
    let second = second.await.unwrap().unwrap();
    let replay = invoke("native-refusal").await.unwrap();
    for response in [first, second] {
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "2");
        assert_eq!(response.headers()["x-nanofaas-offloaded"], target);
        assert!(!response.headers().contains_key("x-execution-id"));
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(body, json!({"error":"OFFLOAD_FAILED", "message":message}));
    }
    assert_eq!(replay.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(replay.headers()["retry-after"], "2");
    assert!(!replay.headers().contains_key("x-nanofaas-offloaded"));
    let id = replay.headers()["x-execution-id"].clone();
    let replay: Value =
        serde_json::from_slice(&to_bytes(replay.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(replay["executionId"], id.to_str().unwrap());
    assert_eq!(
        replay["error"],
        json!({"code":"OFFLOAD_FAILED", "message":message})
    );
    assert_eq!(cloud.requests().len(), expected_requests + 2);

    drop(owner);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    cloud.shutdown().await;
}

#[cfg(all(test, feature = "forecasting", offload_profiles))]
#[path = "../../../tests/support/offload_peer_dispatch.rs"]
mod peer_dispatch;
