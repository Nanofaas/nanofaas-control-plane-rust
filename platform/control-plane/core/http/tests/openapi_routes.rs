#[path = "../../../app/tests/common/mod.rs"]
mod common;

use common::{HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn experimental_config() -> Config {
    Config {
        experimental_in_memory: true,
        ..common::direct_default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn base_public_operations() -> BTreeSet<String> {
    [
        "get /v1/functions",
        "post /v1/functions",
        "get /v1/functions/{name}",
        "delete /v1/functions/{name}",
        "patch /v1/functions/{name}",
        #[cfg(feature = "k8s-deployment-provider")]
        "get /v1/functions/{name}/replicas",
        #[cfg(feature = "k8s-deployment-provider")]
        "put /v1/functions/{name}/replicas",
        #[cfg(feature = "k8s-deployment-provider")]
        "get /v1/functions/{name}/resources",
        #[cfg(feature = "k8s-deployment-provider")]
        "put /v1/functions/{name}/resources",
        "post /v1/functions/{name}:invoke",
        "post /v1/functions/{name}:enqueue",
        "get /v1/executions/{executionId}",
        "get /v1/metrics",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

fn documented_operations(document: &Value) -> BTreeSet<String> {
    let methods = [
        "get", "put", "post", "delete", "patch", "options", "head", "trace",
    ];
    let mut operations = BTreeSet::new();
    for (path, item) in document["paths"].as_object().expect("OpenAPI paths object") {
        for method in methods {
            if item.get(method).is_some() {
                operations.insert(format!("{method} {path}"));
            }
        }
    }
    operations
}

async fn fetch_document(server: &TestServer) -> (HttpResponse, Value) {
    let response = request(server.api_addr, "GET", "/openapi.yaml", &[], &[]).await;
    assert_eq!(response.status, 200, "{}", response.text());
    let document = serde_json::from_slice(&response.body)
        .expect("the served OpenAPI document must be valid JSON (and therefore valid YAML)");
    (response, document)
}

#[test]
fn composed_document_describes_provider_and_retry_errors_for_enabled_modules() {
    let document: Value =
        serde_json::from_slice(nanofaas_control_plane::openapi::DOCUMENT).unwrap();
    let paths = &document["paths"];
    let register = &paths["/v1/functions"]["post"]["responses"];
    assert!(register.get("501").is_none());
    assert_eq!(
        register["503"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ApiError"
    );
    let headers = &paths["/v1/functions/{name}:invoke"]["post"]["responses"]["408"]["headers"];
    assert!(headers["X-Execution-Id"].is_object());
    assert_eq!(
        headers["X-NanoFaaS-Execution-Node"].is_object(),
        cfg!(offload_one_shot)
    );
    // Every forwarded failure can carry the remote refusal body.
    let forwards = cfg!(any(offload_one_shot, feature = "ordinary-offload-preview"));
    let failure = json!({"$ref": "#/components/schemas/OffloadFailure"});
    for status in ["429", "502", "503", "504"] {
        let schema = &paths["/v1/functions/{name}:invoke"]["post"]["responses"][status]["content"]
            ["application/json"]["schema"];
        let declared = schema["oneOf"]
            .as_array()
            .is_some_and(|options| options.contains(&failure));
        assert_eq!(declared, forwards, "{status}");
        assert!(schema.get("$ref").is_none() || schema.get("oneOf").is_none());
    }
}

#[cfg(all(feature = "build-metadata", feature = "runtime-config"))]
#[tokio::test]
async fn enabled_build_metadata_and_runtime_config_routes_are_documented() {
    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        ..experimental_config()
    })
    .await;
    let (_, document) = fetch_document(&server).await;
    for path in ["/modules/build-metadata", "/v1/admin/runtime-config"] {
        assert!(document["paths"][path]["get"].is_object(), "{path}");
        let response = request(server.api_addr, "GET", path, &[], &[]).await;
        assert_eq!(response.status, 200, "{path}: {}", response.text());
    }
    server.shutdown().await;
}

#[tokio::test]
async fn served_document_lists_exactly_the_compiled_operations() {
    let server = TestServer::start(experimental_config()).await;
    let (response, document) = fetch_document(&server).await;

    let content_type = response
        .header("content-type")
        .expect("Content-Type header");
    assert!(
        content_type.starts_with("application/yaml"),
        "unexpected Content-Type: {content_type}"
    );

    assert_eq!(document["openapi"], "3.0.3");
    assert_eq!(document["info"]["version"], "0.25.0");
    assert_eq!(document["info"]["title"], "nanofaas Control Plane API");
    assert!(
        document
            .as_object()
            .unwrap()
            .keys()
            .all(|key| !key.starts_with("x-")),
        "the public contract carries no build or progress metadata"
    );
    for internal in ["LOCAL", "ECHO"] {
        assert!(
            !document.to_string().contains(internal),
            "{internal} leaked into public OpenAPI"
        );
    }
    #[cfg(feature = "build-metadata")]
    let expected = {
        let mut expected = base_public_operations();
        expected.insert("get /modules/build-metadata".to_string());
        expected
    };
    #[cfg(not(feature = "build-metadata"))]
    let expected = base_public_operations();
    #[cfg(feature = "runtime-config")]
    let expected = {
        let mut expected = expected;
        expected.extend(
            [
                "get /v1/admin/runtime-config",
                "get /v1/admin/runtime-config/{namespace}",
                "patch /v1/admin/runtime-config/{namespace}",
                "post /v1/admin/runtime-config/{namespace}/validate",
            ]
            .into_iter()
            .map(str::to_string),
        );
        expected
    };
    #[cfg(feature = "p2p-discovery")]
    let expected = {
        let mut expected = expected;
        expected.extend(
            [
                "get /v1/admin/p2p/config",
                "patch /v1/admin/p2p/config",
                "get /v1/admin/p2p/information",
                "delete /v1/admin/p2p/overrides",
                "get /v1/admin/p2p/peers",
                "put /v1/admin/p2p/peers/{id}",
                "get /v1/admin/p2p/peers/{id}/information",
                "get /v1/admin/p2p/state",
                "put /v1/admin/p2p/state",
            ]
            .into_iter()
            .map(str::to_string),
        );
        expected
    };
    #[cfg(feature = "forecasting")]
    let expected = {
        let mut expected = expected;
        expected.insert("get /v1/admin/forecasting/trace".to_owned());
        expected.insert("put /v1/admin/forecasting/trace".to_owned());
        expected
    };
    #[cfg(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-deployment-provider"
    ))]
    let expected = {
        let mut expected = expected;
        expected.insert("get /v1/functions/{name}/replicas".to_owned());
        expected.insert("put /v1/functions/{name}/replicas".to_owned());
        expected.insert("get /v1/functions/{name}/resources".to_owned());
        expected.insert("put /v1/functions/{name}/resources".to_owned());
        expected
    };
    #[cfg(offload_one_shot)]
    let expected = {
        let mut expected = expected;
        let fragment: Value = serde_json::from_str(include_str!(
            "../../../../modules/offload/openapi/offload-one-shot.json"
        ))
        .unwrap();
        expected.extend(documented_operations(&fragment));
        expected
    };
    assert_eq!(documented_operations(&document), expected);

    // Explicitly absent: unimplemented methods, module routes, the management
    // listener, internal callbacks and the static self-document endpoint.
    for path in [
        #[cfg(not(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-deployment-provider"
        )))]
        "/v1/functions/{name}/replicas",
        #[cfg(not(any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-deployment-provider"
        )))]
        "/v1/functions/{name}/resources",
        "/openapi.yaml",
        "/actuator/health",
        "/v1/internal/executions/{executionId}:complete",
        #[cfg(not(feature = "runtime-config"))]
        "/v1/admin/runtime-config",
    ] {
        assert!(
            document["paths"].get(path).is_none(),
            "path {path} must not be documented"
        );
    }
    assert!(
        document["paths"]["/v1/functions/{name}"]
            .get("patch")
            .is_some(),
        "PATCH must be documented"
    );

    // Java keeps the handler's casing, so the difference must be stated.
    for schema in ["InvocationResponse", "ExecutionStatus"] {
        let description =
            document["components"]["schemas"][schema]["properties"]["headers"]["description"]
                .as_str()
                .expect("headers description");
        assert!(description.contains("lowercase"), "{schema}: {description}");
    }

    for schema in [
        "ApiError",
        "InvocationQuotaError",
        "FunctionSpec",
        "FunctionUpdateRequest",
        "FunctionResponse",
        "InvocationRequest",
        "InvocationResponse",
        "ExecutionStatus",
        "ErrorInfo",
    ] {
        assert!(
            document["components"]["schemas"].get(schema).is_some(),
            "schema {schema} is missing"
        );
    }
    #[cfg(feature = "build-metadata")]
    assert!(
        document["components"]["schemas"]
            .get("BuildMetadataResponse")
            .is_some()
    );
    #[cfg(not(feature = "build-metadata"))]
    assert!(
        document["components"]["schemas"]
            .get("BuildMetadataResponse")
            .is_none(),
        "the metadata fragment must be absent from a core build"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn openapi_self_endpoint_is_served_on_the_api_listener_only() {
    let server = TestServer::start(experimental_config()).await;
    let (_, document) = fetch_document(&server).await;

    assert!(
        document["paths"].get("/openapi.yaml").is_none(),
        "the self-document endpoint is served but intentionally not listed"
    );

    let management = request(server.management_addr, "GET", "/openapi.yaml", &[], &[]).await;
    assert_eq!(management.status, 404);

    let management_health_on_api =
        request(server.api_addr, "GET", "/actuator/health", &[], &[]).await;
    assert_eq!(management_health_on_api.status, 404);

    server.shutdown().await;
}

#[tokio::test]
async fn real_route_presence_and_absence_match_the_document() {
    let server = TestServer::start(experimental_config()).await;

    let registration = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        serde_json::to_vec(&json!({
            "name": "echo",
            "image": "img:latest",
            "executionMode": "EXTERNAL",
            "endpointUrl": "http://127.0.0.1:1/echo",
            "maxRetries": 0
        }))
        .expect("JSON body")
        .as_slice(),
    )
    .await;
    assert_eq!(registration.status, 201, "{}", registration.text());

    // Documented operations exist on the real API listener.
    assert_eq!(
        request(server.api_addr, "GET", "/v1/functions", &[], &[])
            .await
            .status,
        200
    );
    assert_eq!(
        request(server.api_addr, "GET", "/v1/functions/echo", &[], &[])
            .await
            .status,
        200
    );
    let invoke_missing_input = request(
        server.api_addr,
        "POST",
        "/v1/functions/echo:invoke",
        &json_headers(),
        br#"{"metadata":{}}"#,
    )
    .await;
    assert_eq!(invoke_missing_input.status, 400);
    let enqueue = request(
        server.api_addr,
        "POST",
        "/v1/functions/echo:enqueue",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(enqueue.status, 501);
    assert!(enqueue.body.is_empty());
    assert_eq!(
        request(server.api_addr, "GET", "/v1/executions/missing", &[], &[])
            .await
            .status,
        404
    );

    // Internal callbacks are real routes but intentionally excluded from the
    // public contract. A malformed body proves the route is bound.
    let internal = request(
        server.api_addr,
        "POST",
        "/v1/internal/executions/x:complete",
        &json_headers(),
        b"not-json",
    )
    .await;
    assert_eq!(internal.status, 400);

    // Documented PATCH is served; absent routes are not.
    let patched = request(
        server.api_addr,
        "PATCH",
        "/v1/functions/echo",
        &json_headers(),
        br#"{"concurrency":5}"#,
    )
    .await;
    assert_eq!(patched.status, 200, "{}", patched.text());
    assert_eq!(patched.json()["concurrency"], 5);
    for route in ["replicas", "resources"] {
        let path = format!("/v1/functions/echo/{route}");
        assert_eq!(
            request(server.api_addr, "GET", &path, &[], &[])
                .await
                .status,
            // This server configures no containerd provider, so it has no such route.
            if cfg!(any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )) {
                400
            } else {
                404
            },
            "{path}"
        );
    }
    assert_eq!(
        request(server.api_addr, "GET", "/actuator/health", &[], &[])
            .await
            .status,
        404
    );

    #[cfg(feature = "build-metadata")]
    assert_eq!(
        request(server.api_addr, "GET", "/modules/build-metadata", &[], &[])
            .await
            .status,
        200
    );
    #[cfg(not(feature = "build-metadata"))]
    assert_eq!(
        request(server.api_addr, "GET", "/modules/build-metadata", &[], &[])
            .await
            .status,
        404
    );

    server.shutdown().await;
}
