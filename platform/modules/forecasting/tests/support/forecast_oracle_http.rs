use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use nanofaas_forecasting::{
    api::HoltWeights,
    forecast_observations::{ForecastObservations, ForecastSettings},
    forecast_oracle::OracleForecastStore,
    server::{
        Forecasting,
        api::{ForecastProvider, ForecastSelection},
    },
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

const TRACE: &str = "/v1/admin/forecasting/trace";

fn payload() -> Value {
    json!({
        "schemaVersion": 1,
        "nodeId": "edge",
        "revision": 1,
        "provider": "oracle",
        "producedAt": "2026-10-04T12:00:00.123456789-04:00",
        "entries": [{
            "function": "echo",
            "generation": 1,
            "start": "2026-10-04T16:00:01Z",
            "end": "2026-10-04T16:00:02Z",
            "rate": 12,
            "unit": "requests/s"
        }]
    })
}

fn upload(expected: &str, body: impl Into<Body>) -> Request<Body> {
    Request::put(TRACE)
        .header("Content-Type", "application/json")
        .header("If-Match", expected)
        .body(body.into())
        .unwrap()
}

async fn decoded(response: axum::response::Response) -> Value {
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn trace_endpoint_validates_and_replaces_the_installed_snapshot() {
    let store = Arc::new(OracleForecastStore::new(Duration::from_secs(60)).unwrap());
    let observations = ForecastObservations::new(ForecastSettings {
        window: Duration::from_secs(10),
        max_age: Duration::from_secs(60),
        max_functions: 2,
        history: 16,
        alpha: 0.5,
    })
    .unwrap();
    let forecast = Forecasting::with_clock(
        observations,
        Arc::clone(&store),
        || 0,
        ForecastSelection::new(
            ForecastProvider::Oracle,
            HoltWeights {
                level: 1.0,
                trend: 1.0,
                damping: 1.0,
            },
            1,
        ),
        #[cfg(feature = "runtime-config")]
        16,
        #[cfg(feature = "forecasting-wasm")]
        Box::new(|_, _, _| None),
    );
    let router = forecast.oracle_routes::<()>(|revision| revision.parse().ok());
    let res = router
        .clone()
        .oneshot(Request::get(TRACE).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        decoded(res).await,
        json!({"revision": 0, "entryCount": 0, "nodeId": null, "producedAt": null})
    );

    let res = router
        .clone()
        .oneshot(upload("0", payload().to_string()))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        decoded(res).await,
        json!({
            "revision": 1, "entryCount": 1, "nodeId": "edge", "producedAt": "2026-10-04T16:00:00.123456789Z"
        })
    );
    let stale = router
        .clone()
        .oneshot(upload("0", payload().to_string()))
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::CONFLICT);

    let mut invalid = payload();
    invalid["revision"] = json!(2);
    invalid["entries"][0]["unexpected"] = json!(true);
    let invalid = router
        .clone()
        .oneshot(upload("1", invalid.to_string()))
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);

    let accepted = store.summary();
    let incomplete = router
        .clone()
        .oneshot(upload("1", r#"{"schemaVersion":1,"revision":2}"#))
        .await
        .unwrap();
    assert_eq!(incomplete.status(), StatusCode::BAD_REQUEST);
    assert_eq!(store.summary(), accepted);
    for (field, invalid_value) in [
        ("/schemaVersion", json!(2)),
        ("/schemaVersion", json!(1.5)),
        ("/entries/0/generation", json!(1.5)),
    ] {
        let mut document = payload();
        document["revision"] = json!(2);
        *document.pointer_mut(field).unwrap() = invalid_value;
        let result = router
            .clone()
            .oneshot(upload("1", document.to_string()))
            .await
            .unwrap();
        assert_eq!(result.status(), StatusCode::BAD_REQUEST, "{field}");
        assert_eq!(store.summary(), accepted);
    }

    let too_large = router
        .oneshot(upload("1", " ".repeat(8 * 1024 * 1024 + 1)))
        .await
        .unwrap();
    assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(store.summary().revision, 1);
}
