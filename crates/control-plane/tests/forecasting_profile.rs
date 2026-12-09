#![cfg(all(unix, feature = "forecasting"))]

mod common;
use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::request;
use std::time::Duration;

const TRACE: &str = "/v1/admin/forecasting/trace";

#[tokio::test]
async fn forecasting_trace_is_served_by_the_opt_in_binary() {
    let (api, management) = free_addr_pair();
    let mut args = volatile_args(api, management);
    args.extend([
        "--nanofaas.forecasting.enabled=true".into(),
        "--nanofaas.forecasting.node-id=edge".into(),
        "--nanofaas.forecasting.window=10s".into(),
        "--nanofaas.forecasting.max-age=1m".into(),
        #[cfg(not(feature = "forecasting-wasm"))]
        "--nanofaas.forecasting.provider=oracle".into(),
        #[cfg(feature = "forecasting-wasm")]
        "--nanofaas.forecasting.provider=holt_wasm".into(),
        #[cfg(feature = "runtime-config")]
        "--nanofaas.admin.runtime-config.enabled=true".into(),
    ]);
    let mut child = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;

    let document = request(api, "GET", "/openapi.yaml", &[], &[]).await.json();
    assert_eq!(
        document["paths"][TRACE]["get"]["operationId"],
        "getForecastTraceSummary"
    );
    #[cfg(all(feature = "forecasting-wasm", feature = "runtime-config"))]
    {
        let response = request(api, "GET", "/v1/admin/runtime-config/forecasting", &[], &[]).await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["provider"], "holt_wasm");
        let providers = &document["components"]["schemas"]["ForecastingRuntimeConfigNamespace"]["properties"]
            ["provider"]["enum"];
        assert!(
            providers
                .as_array()
                .unwrap()
                .iter()
                .any(|id| id == "holt_wasm")
        );
    }
    let empty = request(api, "GET", TRACE, &[], &[]).await;
    assert_eq!(empty.status, 200);
    assert_eq!(empty.json()["revision"], 0);
    let response = request(
        api, "PUT", TRACE,
        &[("Content-Type".into(), "application/json".into()), ("If-Match".into(), "0".into())],
        br#"{"schemaVersion":1,"nodeId":"edge","revision":1,"provider":"oracle","producedAt":"2026-10-04T12:00:00Z","entries":[]}"#,
    ).await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(response.json()["revision"], 1);

    child.sigterm();
    let output = child.wait(Duration::from_secs(5)).await;
    assert!(output.status.success());
}

#[tokio::test]
async fn forecasting_requires_node_window_and_max_age_before_binding() {
    let mut child = ServerProcess::spawn(&["--nanofaas.forecasting.enabled=true".into()], &[]);
    let output = child.wait(Duration::from_secs(5)).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("nanofaas.forecasting.node-id"));
}

#[tokio::test]
async fn forecasting_rejects_invalid_model_parameters_before_binding() {
    for (provider, property, value, invalid_field) in [
        ("holt", "holt.level", "0", "holt.level"),
        ("holt", "holt.damping", "1.5", "holt.damping"),
        ("ari", "ari.order", "0", "ari.order"),
        ("holt", "history", "3", "history"),
        ("ewma", "holt.damping", "0", "holt.damping"),
        // Ten windows meet the absolute history bound, but not the fourteen
        // required by the default ARI order. EWMA is selected in the Java case.
        ("ewma", "history", "10", "ari.order"),
    ] {
        let (api, management) = free_addr_pair();
        let mut args = volatile_args(api, management);
        args.extend([
            "--nanofaas.forecasting.enabled=true".into(),
            "--nanofaas.forecasting.node-id=edge".into(),
            "--nanofaas.forecasting.window=10s".into(),
            "--nanofaas.forecasting.max-age=1m".into(),
            format!("--nanofaas.forecasting.provider={provider}"),
            format!("--nanofaas.forecasting.{property}={value}"),
        ]);
        let mut child = ServerProcess::spawn(&args, &[]);
        let output = child.wait(Duration::from_secs(5)).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{property}={value}: {stderr}");
        let expected = format!("invalid nanofaas.forecasting.{invalid_field}");
        assert!(stderr.contains(&expected), "expected {expected}: {stderr}");
    }
}
