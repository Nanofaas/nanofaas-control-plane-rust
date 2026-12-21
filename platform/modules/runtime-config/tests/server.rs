use nanofaas_runtime_config::server::{AdmissionLimits, apply_admission_patch};
use serde_json::{Map, json};

fn limits() -> AdmissionLimits {
    AdmissionLimits {
        rate_max_per_second: 10,
        executions_global: 10,
        executions_per_function: 5,
        input_bytes_global: 100,
        input_bytes_per_function: 50,
        waiters_global: 10,
        waiters_per_function: 5,
    }
}

#[test]
fn patch_changes_values_and_checks_cross_field_bounds() {
    let values = Map::from_iter([("maxExecutionsGlobal".into(), json!(8))]);
    assert_eq!(
        apply_admission_patch(limits(), &values)
            .unwrap()
            .executions_global,
        8
    );
    let invalid = Map::from_iter([("maxExecutionsGlobal".into(), json!(2))]);
    assert!(apply_admission_patch(limits(), &invalid).is_err());
}

#[test]
fn patch_keeps_java_integer_conversion_for_integral_decimal_values() {
    let values = Map::from_iter([("rateMaxPerSecond".into(), json!(30.0))]);
    assert_eq!(
        apply_admission_patch(limits(), &values)
            .unwrap()
            .rate_max_per_second,
        30
    );
}

#[tokio::test]
async fn rejected_update_preserves_revision_and_allows_the_next_change() {
    use axum::http::StatusCode;
    use nanofaas_runtime_config::api::CONTROL_PLANE;
    use nanofaas_runtime_config::runtime_config::{Backend, RuntimeConfig, Validation};
    use serde_json::Value;
    struct Owner;
    impl Backend for Owner {
        type Update = bool;
        fn namespace(&self, name: &str) -> Option<Value> {
            (name == CONTROL_PLANE).then(|| json!({}))
        }
        fn validate(&self, name: &str, values: &Map<String, Value>) -> Result<bool, Validation> {
            // The namespace registry must still guard against a permissive backend.
            if name != CONTROL_PLANE && name != "unregistered" {
                return Err(Validation::Unknown);
            }
            Ok(values.contains_key("refuse"))
        }
        async fn apply(&self, refuse: bool) -> Result<(), String> {
            if refuse {
                Err("busy".to_string())
            } else {
                Ok(())
            }
        }
        fn timestamp(&self) -> String {
            "2026-01-01T00:00:00Z".into()
        }
        fn change_id(&self) -> String {
            "test".into()
        }
    }
    let admin = RuntimeConfig::start(Owner);
    let unknown = admin.submit("unregistered".into(), 0, Map::new()).await;
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    assert_eq!(admin.metrics().revision, 0);
    assert_eq!(admin.metrics().timer.count, 0);
    let response = admin
        .submit(
            CONTROL_PLANE.into(),
            0,
            Map::from_iter([("refuse".into(), json!(true))]),
        )
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "error":"RUNTIME_CONFIG_APPLY_FAILED", "message":"Apply failed; not committed", "detail":"busy"
        })
    );
    assert_eq!(admin.metrics().revision, 0);
    assert_eq!(
        admin
            .submit(CONTROL_PLANE.into(), 0, Map::new())
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        admin
            .submit(CONTROL_PLANE.into(), 0, Map::new())
            .await
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(admin.metrics().revision, 1);
    assert_eq!(admin.metrics().updates[0], [1, 1]);
    admin.join_shutdown().await.unwrap();
}
