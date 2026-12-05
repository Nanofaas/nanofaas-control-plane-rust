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
    pub(crate) fn with_active<T>(
        &self,
        function: &str,
        generation: i64,
        revision: i64,
        epoch: i64,
        access: impl FnOnce(&crate::offload_auction_state::RoundEnvelope) -> T,
    ) -> Option<T> {
        if self.0.has_changed().is_err() {
            return None;
        }
        let published = self.0.borrow();
        let RoutePublication::Active(router) = &*published else {
            return None;
        };
        let plan = router.plan();
        (!router.logical_expired()
            && plan.local.epoch == epoch
            && plan.local.revision == revision
            && plan
                .functions
                .get(function)
                .is_some_and(|row| row.generation == generation))
        .then(|| access(&plan.local))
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

#[cfg(all(test, feature = "forecasting", feature = "offload-profile-api"))]
#[tokio::test]
async fn offload_cloud_dispatch_bypasses_local_capacity_and_keeps_origin_id() {
    use crate::kubernetes_http_fixture::{Fixture, Reply};
    use crate::offload_auction_state::RoundEnvelope;
    use crate::offload_invocation::OffloadIngress;
    use crate::offload_routing_plan::{FunctionPlan, RoutingPlan};
    use crate::offload_settings::{OneShotSettings, Snapshot};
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
    let state = crate::AppState::new(crate::Config {
        experimental_in_memory: true,
        #[cfg(feature = "sync-queue")]
        admission_profile: crate::config::AdmissionProfile::FunctionQueue,
        ..crate::Config::default()
    })
    .await
    .unwrap();
    let app = crate::router(state.clone());
    let register = Request::post("/v1/functions")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"name":"f","image":"unused","executionMode":"EXTERNAL","endpointUrl":"http://127.0.0.1:1/unreachable","concurrency":1,"timeoutMs":1000,"maxRetries":3}"#))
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
    let mut settings = OneShotSettings::decode(include_bytes!(
        "../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
    ))
    .unwrap();
    settings.cloud_uri = format!("http://{}/edge/", cloud.addr);
    let calibrated = settings.functions.get_mut("f").unwrap();
    calibrated.generation = generation as i64;
    calibrated.input_hash =
        "sha256:43258cff783fe7036d8a43033f830adfc60ec037382473548ac742b888292777".into();
    let router = PlanRouter::new(
        RoutingPlan {
            local: RoundEnvelope {
                epoch: 7,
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
                    version: calibrated.image_digest.clone(),
                    generation: generation as i64,
                    ready_replicas: 0,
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
        false,
        Some(Instant::now() + Duration::from_secs(30)),
    )
    .unwrap();
    let (owner, current) = watch::channel(RoutePublication::Active(Arc::new(router)));
    let ingress = OffloadIngress::new(
        Arc::new(Snapshot {
            revision: 1,
            settings,
        }),
        RouteView(current),
    );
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

    let unavailable = invoke("other-key").await.unwrap();
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    let unavailable: Value =
        serde_json::from_slice(&to_bytes(unavailable.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(unavailable["error"]["code"], "OVERLOADED");
    let requests = cloud.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|request| request.path() == path));
    assert_eq!(requests[0].json()["input"], json!({"a":1,"b":2}));
    drop(owner);
    drop(slot);
    state.join_shutdown().await.unwrap();
    cloud.shutdown().await;
}
