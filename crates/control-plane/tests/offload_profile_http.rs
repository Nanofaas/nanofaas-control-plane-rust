use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use nanofaas_control_plane::{AppState, Config, router};
use tower::ServiceExt;

const PATH: &str = "/v1/admin/offload/one-shot/profiles/profile";

async fn app() -> axum::Router {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    router(state)
}

#[cfg(not(offload_profiles))]
#[tokio::test]
async fn core_does_not_mount_the_profile_endpoint() {
    let request = Request::put(PATH).body(Body::empty()).unwrap();
    assert_eq!(
        app().await.oneshot(request).await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
}

#[cfg(offload_profiles)]
include!("../../../platform/modules/offload/tests/http/offload_profile_http.rs");
