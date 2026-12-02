//! Independent process regressions from the pinned controller and actual HV oracle.
mod common;
use common::process::{ServerProcess, free_addr_pair, volatile_args, wait_until_ready};
use common::request;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn controller_names_use_java_blank_rules_before_lookup_or_manual_json() {
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(&volatile_args(api, management), &[]);
    wait_until_ready(management).await;
    let headers = vec![("Content-Type".into(), "application/json".into())];
    for name in [
        "",
        "%20",
        "%09",
        "%1C",
        "%E1%9A%80",
        "%E2%80%83",
        "%E2%80%A8",
        "%E3%80%80",
    ] {
        for suffix in ["invoke", "enqueue"] {
            for body in [br#"{"input":1}"#.as_slice(), b"{", b"{}"] {
                let path = format!("/v1/functions/{name}:{suffix}");
                let response = request(api, "POST", &path, &headers, body).await;
                assert_eq!(response.status, 400, "{path}: {}", response.text());
                assert_eq!(
                    response.json(),
                    json!({
                        "error":"VALIDATION_ERROR", "message":"Request validation failed",
                        "details":["name: Function name is required"]
                    }),
                    "{path}"
                );
            }
        }
        if !name.is_empty() {
            let response = request(api, "GET", &format!("/v1/executions/{name}"), &[], &[]).await;
            assert_eq!(response.status, 400, "{name}: {}", response.text());
            assert_eq!(
                response.json(),
                json!({
                    "error":"VALIDATION_ERROR", "message":"Request validation failed",
                    "details":["executionId: Execution ID is required"]
                })
            );
        }
    }
    for name in [
        "%C2%85",
        "%C2%A0",
        "%E2%80%87",
        "%E2%80%AF",
        "missing",
        "%20x%20",
    ] {
        for suffix in ["invoke", "enqueue"] {
            let response = request(
                api,
                "POST",
                &format!("/v1/functions/{name}:{suffix}"),
                &headers,
                br#"{"input":1}"#,
            )
            .await;
            assert_eq!(response.status, 404, "{name}:{suffix}: {}", response.text());
        }
        assert_eq!(
            request(api, "GET", &format!("/v1/executions/{name}"), &[], &[])
                .await
                .status,
            404
        );
    }
    assert_eq!(
        request(api, "GET", "/v1/executions/", &[], &[])
            .await
            .status,
        404
    );
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}

#[tokio::test]
async fn typed_timeout_binding_and_method_constraints_precede_nonempty_json_parsing() {
    let (api, management) = free_addr_pair();
    let mut server = ServerProcess::spawn(&volatile_args(api, management), &[]);
    wait_until_ready(management).await;
    for name in ["missing", "%20"] {
        let headers = vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-Timeout-Ms".into(), "invalid".into()),
        ];
        let response = request(
            api,
            "POST",
            &format!("/v1/functions/{name}:invoke"),
            &headers,
            b"{",
        )
        .await;
        assert_eq!(response.status, 400);
        assert_eq!(
            response.json(),
            json!({"error":"BAD_REQUEST","message":"Type mismatch."})
        );
    }
    for (timeout, expected) in [
        ("0", "timeoutMs: X-Timeout-Ms must be at least 1"),
        ("300001", "timeoutMs: X-Timeout-Ms must be at most 300000"),
    ] {
        let headers = vec![
            ("Content-Type".into(), "application/json".into()),
            ("X-Timeout-Ms".into(), timeout.into()),
        ];
        for name in ["missing", "%20"] {
            let response = request(
                api,
                "POST",
                &format!("/v1/functions/{name}:invoke"),
                &headers,
                b"{",
            )
            .await;
            assert_eq!(response.status, 400);
            let value = response.json();
            assert_eq!(value["error"], "VALIDATION_ERROR");
            assert_eq!(value["message"], "Request validation failed");
            let mut details: Vec<_> = value["details"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_str().unwrap())
                .collect();
            details.sort_unstable();
            let mut expected = vec![expected];
            if name == "%20" {
                expected.push("name: Function name is required");
            }
            expected.sort_unstable();
            assert_eq!(details, expected);
        }
    }
    let headers = vec![
        ("Content-Type".into(), "application/json".into()),
        ("X-Timeout-Ms".into(), "invalid".into()),
    ];
    let response = request(
        api,
        "POST",
        "/v1/functions/missing:enqueue",
        &headers,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(
        response.status,
        404,
        "enqueue does not bind timeout: {}",
        response.text()
    );
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}
