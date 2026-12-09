use super::{ApplicationRoute, MembershipRuntime};
use crate::{
    AppState,
    config::{Config, P2pMembershipConfig},
    resolve::resolve,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use serde_json::{Value, json};
use std::{
    future::ready,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tower::ServiceExt;

const STATE: &str = "/v1/admin/p2p/state";
const CONFIG: &str = "/v1/admin/p2p/config";
const PEERS: &str = "/v1/admin/p2p/peers";
const WAIT: Duration = Duration::from_secs(30);
const REQUEST: Duration = Duration::from_secs(1);

async fn start(id: &str, seed: Option<SocketAddr>) -> MembershipRuntime {
    let config = Config {
        experimental_in_memory: true,
        p2p_membership: P2pMembershipConfig {
            enabled: true,
            admin_enabled: true,
            external_host: Some("127.0.0.1".into()),
            node_id: Some(id.into()),
            seeds: seed.into_iter().map(|seed| seed.to_string()).collect(),
            share_functions: true,
            ping_interval: Duration::from_millis(100),
            ping_timeout: REQUEST,
            ..P2pMembershipConfig::default()
        },
        ..Config::default()
    };
    let marker = resolve(
        serde_json::from_value(json!({
            "name":format!("node-{id}"),"image":"unused","executionMode":"LOCAL"
        }))
        .unwrap(),
        config.function_defaults,
        config.max_lifetime,
    )
    .unwrap();
    let state = AppState::new(config).await.unwrap();
    state.register_function(marker).await.unwrap();
    MembershipRuntime::start_with_routes(&state, |selected| {
        vec![ApplicationRoute::deferred(
            "echo",
            REQUEST,
            move |peer, payload| {
                selected(peer).then(|| {
                    let mut reply = peer.id.as_bytes().to_vec();
                    reply.extend_from_slice(payload);
                    Box::pin(ready(reply)) as crate::p2p_membership_service::ReplyFuture
                })
            },
        )]
    })
    .await
    .unwrap()
    .unwrap()
}

async fn call(routes: &Router, method: Method, path: &str, body: Value) -> Value {
    let response = timeout(
        WAIT,
        routes.clone().oneshot(
            Request::builder()
                .method(method.clone())
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("{method} {path} timed out"))
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK, "{method} {path}");
    serde_json::from_slice(&to_bytes(response.into_body(), 32 * 1024).await.unwrap()).unwrap()
}

async fn wait_for_members(node: &MembershipRuntime, expected: &[&str], budget: Duration) {
    let mut members = node.service.subscribe();
    let _ = timeout(
        budget,
        members.wait_for(|peers| {
            peers
                .iter()
                .map(|peer| peer.id.as_str())
                .eq(expected.iter().copied())
        }),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected members {expected:?} on {}",
            node.service.address()
        )
    })
    .unwrap();
}

async fn wait_for_measured_peers(routes: &Router) {
    timeout(WAIT, async {
        loop {
            let peers = call(routes, Method::GET, PEERS, Value::Null).await;
            let peers = peers.as_array().unwrap();
            if peers.len() == 2
                && peers
                    .iter()
                    .all(|peer| peer["active"] == true && peer["rttMs"].is_number())
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("seed has two active peers with measured RTT");
}

async fn assert_override(routes: &Router) {
    let config = call(routes, Method::GET, CONFIG, Value::Null).await;
    assert_eq!(config["effective"]["maxNeighbors"], 1);
    assert_eq!(config["overrides"]["maxNeighbors"], 1);
    let peers = call(routes, Method::GET, PEERS, Value::Null).await;
    let c = peers
        .as_array()
        .unwrap()
        .iter()
        .find(|peer| peer["id"] == "c")
        .unwrap();
    assert_eq!(c["mode"], "EXCLUDED");
    assert_eq!(c["active"], false);
    assert_eq!(
        peers.as_array().unwrap().len(),
        2,
        "c must still be a known peer"
    );
}

#[tokio::test]
async fn p2p_three_nodes_keep_handlers_and_overrides_through_failure_and_leave() {
    let a = start("a", None).await;
    let seed = SocketAddr::from((Ipv4Addr::LOCALHOST, a.service.address().port()));
    let b = start("b", Some(seed)).await;
    let c = start("c", Some(seed)).await;
    let a_routes = a.admin_routes().unwrap();
    let b_routes = b.admin_routes().unwrap();
    let b_address = SocketAddr::from((Ipv4Addr::LOCALHOST, b.service.address().port())).to_string();
    let assert_b_address = || {
        let members = a.service.subscribe();
        let peers = members.borrow();
        assert_eq!(
            peers.iter().find(|peer| peer.id == "b").unwrap().address,
            b_address
        );
    };
    let all = || async {
        tokio::join!(
            wait_for_members(&a, &["b", "c"], WAIT),
            wait_for_members(&b, &["a", "c"], WAIT),
            wait_for_members(&c, &["a", "b"], WAIT),
        );
    };
    all().await;
    wait_for_measured_peers(&a_routes).await;

    timeout(WAIT, async {
        for id in ["b", "c"] {
            let path = format!("{PEERS}/{id}/information");
            loop {
                let response = call(&a_routes, Method::GET, &path, Value::Null).await;
                if response["state"] == "CURRENT" {
                    let information = &response["information"];
                    assert_eq!(information["nodeId"], id);
                    assert_eq!(
                        information["functions"]["data"][0]["name"],
                        format!("node-{id}")
                    );
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        }
    })
    .await
    .expect("the production poller delivers both peer catalogs");

    let a_client = a.application_client();
    let b_client = b.application_client();
    let echo = |bytes| a_client.request("b", "echo", vec![bytes], REQUEST);
    assert_eq!(echo(1).await.unwrap(), [b'a', 1]);
    call(&b_routes, Method::PATCH, CONFIG, json!({"maxNeighbors":1})).await;
    call(
        &b_routes,
        Method::PUT,
        &format!("{PEERS}/c"),
        json!({"mode":"EXCLUDED"}),
    )
    .await;
    let set_b = |value| call(&b_routes, Method::PUT, STATE, json!({"state":value}));

    for _ in 0..2 {
        assert_eq!(set_b("ISOLATED").await["state"], "ISOLATED");
    }
    assert_eq!(
        b_client
            .request("a", "echo", vec![99], REQUEST)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotConnected
    );
    // The isolated listener drops sockets without reading. The write can fail
    // immediately, or succeed locally and leave the request waiting for a reply.
    let error = echo(2).await.unwrap_err();
    assert!(
        matches!(
            error.kind(),
            ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::TimedOut
        ),
        "unexpected isolation error: {error}"
    );
    assert_b_address();
    assert!(
        c.service
            .subscribe()
            .borrow()
            .iter()
            .any(|peer| peer.id == "b")
    );
    tokio::join!(
        wait_for_members(&a, &["c"], WAIT),
        wait_for_members(&c, &["a"], WAIT),
    );

    assert_eq!(set_b("ACTIVE").await["state"], "ACTIVE");
    all().await;
    wait_for_measured_peers(&a_routes).await;
    assert_b_address();
    assert_override(&b_routes).await;
    assert_eq!(echo(3).await.unwrap(), [b'a', 3]);

    for _ in 0..2 {
        assert_eq!(set_b("LEFT").await["state"], "LEFT");
    }
    assert_eq!(
        call(&b_routes, Method::GET, PEERS, Value::Null).await,
        json!([])
    );
    tokio::join!(
        wait_for_members(&a, &["c"], Duration::from_secs(3)),
        wait_for_members(&c, &["a"], Duration::from_secs(3)),
    );
    assert_eq!(echo(4).await.unwrap_err().kind(), ErrorKind::NotFound);
    assert_eq!(set_b("ACTIVE").await["state"], "ACTIVE");
    all().await;
    wait_for_measured_peers(&a_routes).await;
    assert_b_address();
    assert_override(&b_routes).await;
    assert_eq!(echo(5).await.unwrap(), [b'a', 5]);

    c.close().await.unwrap();
    b.close().await.unwrap();
    a.close().await.unwrap();
}
