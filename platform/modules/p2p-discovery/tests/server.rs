#![cfg(feature = "server")]
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use nanofaas_p2p_discovery::facade::{MembershipNode, router};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tower::ServiceExt;

#[tokio::test]
async fn server_exposes_live_peer_membership_over_http() {
    let node = Arc::new(
        MembershipNode::bind(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            "node",
            "default",
            Vec::new(),
            8,
        )
        .await
        .unwrap(),
    );
    let app = router(Arc::clone(&node));
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/admin/p2p/peers")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let peers: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(peers.is_array());
    tokio::time::sleep(Duration::from_millis(10)).await;
    Arc::try_unwrap(node).ok().unwrap().close().await.unwrap();
}
