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

#[cfg(not(feature = "offload-profile-api"))]
#[tokio::test]
async fn core_does_not_mount_the_profile_endpoint() {
    let request = Request::put(PATH).body(Body::empty()).unwrap();
    assert_eq!(
        app().await.oneshot(request).await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
}

#[cfg(feature = "offload-profile-api")]
#[tokio::test]
async fn profiles_publish_immutable_revisions_through_the_application_router() {
    use aws_lc_rs::digest::{SHA256, digest};
    use axum::body::to_bytes;
    use serde_json::Value;

    let raw = include_str!("../../../tools/java-oracles/one-shot-service-profiles/profile.json");
    let hash_body = |body: &[u8]| {
        let hex: String = digest(&SHA256, body)
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        format!("sha256:{hex}")
    };
    let hash = hash_body(raw.as_bytes());
    let app = app().await;
    let upload = |revision: &'static str, hash: &str, body: Body| {
        Request::put(PATH)
            .header("Content-Type", "application/json; charset=utf-8")
            .header("If-Match", revision)
            .header("X-Content-SHA256", hash)
            .body(body)
            .unwrap()
    };
    for (revision, content_hash, body, expected) in [
        ("0", hash.as_str(), raw, StatusCode::OK),
        ("0", "invalid", "invalid", StatusCode::CONFLICT),
        ("1", hash.as_str(), "changed", StatusCode::BAD_REQUEST),
        ("1", hash.as_str(), raw, StatusCode::OK),
    ] {
        if revision == "1" && expected == StatusCode::OK {
            let valid: Value = serde_json::from_str(raw).unwrap();
            for pointer in [
                "/schemaVersion",
                "/functions/0/memoryMiB",
                "/functions/0/replicas",
            ] {
                let mut invalid = valid.clone();
                let field = invalid.pointer_mut(pointer).unwrap();
                assert_eq!(*field, 1, "{pointer}");
                *field = Value::from(1.9);
                let bytes = serde_json::to_vec(&invalid).unwrap();
                let hash = hash_body(&bytes);
                let rejected = app
                    .clone()
                    .oneshot(upload("1", &hash, Body::from(bytes)))
                    .await
                    .unwrap();
                assert_eq!(rejected.status(), StatusCode::BAD_REQUEST, "{pointer}");
                let error: Value =
                    serde_json::from_slice(&to_bytes(rejected.into_body(), 8192).await.unwrap())
                        .unwrap();
                assert_eq!(error["error"], "INVALID_ONE_SHOT_INPUT", "{pointer}");
                assert_eq!(error["message"], "invalid service profile", "{pointer}");
            }
        }
        let response = app
            .clone()
            .oneshot(upload(revision, content_hash, Body::from(body)))
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        let decoded: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        match expected {
            StatusCode::OK => {
                assert_eq!(decoded["revision"], revision.parse::<i64>().unwrap() + 1);
                assert_eq!(decoded["contentHash"], hash);
                assert_eq!(decoded["profile"]["profileId"], "profile");
                assert_eq!(decoded["bytes"], raw.len());
            }
            StatusCode::CONFLICT => assert_eq!(decoded["error"], "ONE_SHOT_CONFLICT"),
            _ => assert_eq!(decoded["error"], "INVALID_ONE_SHOT_INPUT"),
        }
    }

    let oversize = app
        .clone()
        .oneshot(upload(
            "2",
            &hash,
            Body::from(vec![b' '; 8 * 1024 * 1024 + 1]),
        ))
        .await
        .unwrap();
    assert_eq!(oversize.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let missing_header = Request::put(PATH)
        .header("Content-Type", "application/json")
        .header("If-Match", "2")
        .body(Body::from(raw))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(missing_header).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    let wrong_media_type = Request::put(PATH)
        .header("Content-Type", "text/plain")
        .header("If-Match", "2")
        .header("X-Content-SHA256", &hash)
        .body(Body::from(raw))
        .unwrap();
    assert_eq!(
        app.oneshot(wrong_media_type).await.unwrap().status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
}
