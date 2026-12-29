use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use nanofaas_control_plane::{AppState, Config, router};
use tower::ServiceExt;

const PATH: &str = "/v1/admin/offload/one-shot/profiles/profile";

async fn app(one_shot: bool) -> axum::Router {
    #[cfg(not(offload_one_shot))]
    let _ = one_shot;
    let state = AppState::new(Config {
        experimental_in_memory: true,
        #[cfg(offload_one_shot)]
        p2p_membership: nanofaas_control_plane::config::P2pMembershipConfig {
            enabled: one_shot,
            external_host: Some("127.0.0.1".into()),
            invocation_uri: Some("http://127.0.0.1:8080/".into()),
            ..Default::default()
        },
        #[cfg(offload_one_shot)]
        forecasting: nanofaas_control_plane::config::ForecastingConfig {
            enabled: one_shot,
            node_id: "edge".into(),
            window: std::time::Duration::from_secs(1),
            max_age: std::time::Duration::from_secs(60),
            ..Default::default()
        },
        #[cfg(offload_one_shot)]
        offload_one_shot: nanofaas_control_plane::config::OneShotRuntimeConfig {
            enabled: one_shot,
            peer_timeout: std::time::Duration::from_millis(100),
            preparation_budget: std::time::Duration::from_secs(1),
            clock_threshold: Some(std::time::Duration::from_millis(100)),
            clock_max_age: std::time::Duration::from_secs(60),
            ..Default::default()
        },
        ..Config::default()
    })
    .await
    .unwrap();
    router(state)
}

#[cfg(any(not(feature = "offload-profile-api"), feature = "offload"))]
#[tokio::test]
async fn core_does_not_mount_the_profile_endpoint() {
    let request = Request::put(PATH).body(Body::empty()).unwrap();
    assert_eq!(
        app(false).await.oneshot(request).await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
}

#[cfg(any(
    offload_one_shot,
    all(feature = "offload-profile-api", not(feature = "offload"))
))]
include!("../../../modules/offload/tests/http/offload_profile_http.rs");
