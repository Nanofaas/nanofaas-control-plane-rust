//! Contract tests for the build-only OpenAPI composer.
//!
//! The fixtures and `results.tsv` under `tools/java-oracles/openapi-composer`
//! are observations from the actual pinned Gradle plugin v0.1.3 composer run
//! with its declared SnakeYAML 2.7 dependency. These tests exercise the native
//! implementation against that finite observation set; they are not a full
//! OpenAPI validator or a claim of complete plugin parity.

#[path = "../src/openapi_composition.rs"]
mod openapi_composition;

use openapi_composition::compose;
use serde_json::{Value, json};

fn manifest_path(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(relative)
}

#[test]
fn embedded_managed_operations_are_selected_by_the_provider_profile() {
    let document: Value = serde_json::from_slice(nanofaas_control_plane::openapi::DOCUMENT)
        .expect("valid embedded OpenAPI");
    let replicas = document["paths"].get("/v1/functions/{name}/replicas");
    let resources = document["paths"].get("/v1/functions/{name}/resources");
    let register_responses = &document["paths"]["/v1/functions"]["post"]["responses"];
    assert!(register_responses.get("501").is_none());
    assert!(register_responses.get("503").is_some());

    if cfg!(any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-deployment-provider"
    )) {
        let replicas = replicas.expect("provider profile includes replica operations");
        assert_eq!(replicas["get"]["operationId"], "getFunctionReplicaStatus");
        assert_eq!(replicas["put"]["operationId"], "setFunctionReplicas");
        let resources = resources.expect("provider profile includes resource operations");
        assert_eq!(resources["get"]["operationId"], "getFunctionResources");
        assert_eq!(resources["put"]["operationId"], "setFunctionResources");
        assert!(register_responses.get("500").is_some());
    } else {
        assert!(replicas.is_none() && resources.is_none());
    }
}

#[cfg(feature = "async-queue")]
#[test]
fn pinned_async_fragment_removes_501_and_adds_the_202_enqueue_response() {
    let core = read_json(&manifest_path("../core/http/api/openapi/core.json"));
    let async_fragment = read_json(&manifest_path(
        "../../modules/async-queue/openapi/async-queue.json",
    ));
    let composed = compose(&core, &[("async-queue".to_string(), async_fragment)])
        .expect("the pinned async overlay composes over the core document");
    let operation = &composed["paths"]["/v1/functions/{name}:enqueue"]["post"];
    assert!(
        operation["responses"].get("501").is_none(),
        "the null overlay must remove the core 501"
    );
    assert_eq!(
        operation["responses"]["202"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/EnqueueResponse"
    );
    assert!(operation["responses"].get("429").is_some());
    assert!(operation["responses"].get("500").is_some());
    assert_eq!(
        composed["components"]["schemas"]["EnqueueResponse"]["required"],
        json!(["executionId", "status"])
    );
    assert_eq!(
        composed["components"]["schemas"]["EnqueueResponse"]["properties"]["status"]["enum"],
        json!(["queued"])
    );
}

#[cfg(feature = "sync-queue")]
#[test]
fn pinned_sync_fragment_adds_the_door_specific_429_headers() {
    let core = read_json(&manifest_path("../core/http/api/openapi/core.json"));
    let sync_fragment = read_json(&manifest_path(
        "../../modules/sync-queue/openapi/sync-queue.json",
    ));
    let composed = compose(&core, &[("sync-queue".to_string(), sync_fragment)])
        .expect("the pinned sync overlay composes over the core document");
    let headers =
        &composed["paths"]["/v1/functions/{name}:invoke"]["post"]["responses"]["429"]["headers"];
    assert_eq!(headers["Retry-After"]["schema"]["type"], "integer");
    assert_eq!(headers["X-Queue-Reject-Reason"]["schema"]["type"], "string");
    assert!(
        composed["paths"]["/v1/functions/{name}:invoke"]["post"]["operationId"]
            == "invokeFunctionSync"
    );
    assert!(
        composed["paths"]
            .get("/v1/functions/{name}:enqueue")
            .is_some(),
        "the core async route is untouched by the sync overlay"
    );
}

#[cfg(all(
    feature = "async-queue",
    feature = "sync-queue",
    feature = "build-metadata"
))]
#[test]
fn sync_and_async_and_metadata_compose_in_lexicographic_module_order() {
    let core = read_json(&manifest_path("../core/http/api/openapi/core.json"));
    let async_fragment = read_json(&manifest_path(
        "../../modules/async-queue/openapi/async-queue.json",
    ));
    let sync_fragment = read_json(&manifest_path(
        "../../modules/sync-queue/openapi/sync-queue.json",
    ));
    let metadata = read_json(&manifest_path(
        "../../modules/build-metadata/openapi/build-metadata.json",
    ));
    let composed = compose(
        &core,
        &[
            ("sync-queue".to_string(), sync_fragment),
            ("build-metadata".to_string(), metadata),
            ("async-queue".to_string(), async_fragment),
        ],
    )
    .expect("all implemented fragments compose");
    assert_eq!(
        composed["paths"]["/v1/functions/{name}:invoke"]["post"]["responses"]["429"]["headers"]["X-Queue-Reject-Reason"]
            ["schema"]["type"],
        "string"
    );
    assert_eq!(
        composed["paths"]["/v1/functions/{name}:enqueue"]["post"]["responses"]["202"]["description"],
        "Accepted"
    );
    assert!(composed["paths"]["/modules/build-metadata"]["get"].is_object());
}

#[cfg(all(feature = "async-queue", feature = "build-metadata"))]
#[test]
fn async_and_build_metadata_compose_together_in_module_order() {
    let core = read_json(&manifest_path("../core/http/api/openapi/core.json"));
    let async_fragment = read_json(&manifest_path(
        "../../modules/async-queue/openapi/async-queue.json",
    ));
    let metadata = read_json(&manifest_path(
        "../../modules/build-metadata/openapi/build-metadata.json",
    ));
    let composed = compose(
        &core,
        &[
            ("build-metadata".to_string(), metadata),
            ("async-queue".to_string(), async_fragment),
        ],
    )
    .expect("both implemented module fragments compose");
    assert!(composed["paths"]["/modules/build-metadata"]["get"].is_object());
    assert_eq!(
        composed["paths"]["/v1/functions/{name}:enqueue"]["post"]["responses"]["202"]["description"],
        "Accepted"
    );
    assert_eq!(
        composed["paths"]["/v1/functions/{name}:enqueue"]["post"]["responses"].get("501"),
        None
    );
    assert!(composed["components"]["schemas"]["BuildMetadataResponse"].is_object());
    assert!(composed["components"]["schemas"]["EnqueueResponse"].is_object());
}
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const ORACLE_RELATIVE: &str = "../../../tools/java-oracles/openapi-composer";

fn oracle_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(ORACLE_RELATIVE)
}

fn read_json(path: &Path) -> Value {
    let text = fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
    serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("{} is not valid JSON: {error}", path.display()))
}

struct CaseInput {
    core: Value,
    fragments: Vec<(String, Value)>,
}

fn load_case(case: &str) -> CaseInput {
    let directory = oracle_root().join(case);
    let core = read_json(&directory.join("core.json"));
    let mut entries: Vec<_> = fs::read_dir(&directory)
        .unwrap_or_else(|error| panic!("cannot list {}: {error}", directory.display()))
        .map(|entry| entry.expect("directory entry"))
        .filter(|entry| {
            let name = entry.file_name().into_string().expect("UTF-8 fixture name");
            name.ends_with(".json") && name != "core.json"
        })
        .collect();
    entries.sort_by_key(|entry| entry.file_name());
    let fragments = entries
        .into_iter()
        .map(|entry| {
            let name = entry.file_name().into_string().expect("UTF-8 fixture name");
            let value = read_json(&entry.path());
            (name, value)
        })
        .collect();
    CaseInput { core, fragments }
}

#[derive(Debug)]
enum Expected {
    Ok {
        responses: BTreeSet<String>,
        methods: BTreeSet<String>,
        schemas: BTreeSet<String>,
    },
    Rejected,
}

fn parse_bracketed(detail: &str, prefix: &str) -> BTreeSet<String> {
    let start = detail
        .find(prefix)
        .unwrap_or_else(|| panic!("missing {prefix:?} in {detail:?}"))
        + prefix.len();
    let rest = detail[start..]
        .strip_prefix('[')
        .unwrap_or_else(|| panic!("expected '[' after {prefix:?} in {detail:?}"));
    let end = rest
        .find(']')
        .unwrap_or_else(|| panic!("expected ']' in {detail:?}"));
    rest[..end]
        .split(',')
        .filter(|item| !item.is_empty())
        .map(|item| item.trim().to_string())
        .collect()
}

fn parse_results() -> BTreeMap<String, Expected> {
    let path = oracle_root().join("results.tsv");
    let text = fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
    let mut results = BTreeMap::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        let mut fields = line.split('\t');
        let case = fields.next().expect("case field");
        let status = fields.next().expect("status field");
        let detail = fields.next().unwrap_or("");
        let expected = match status {
            "OK" => Expected::Ok {
                responses: parse_bracketed(detail, "responses="),
                methods: parse_bracketed(detail, "methods="),
                schemas: parse_bracketed(detail, "schemas="),
            },
            "REJECTED" => Expected::Rejected,
            other => panic!("unexpected status {other:?} for case {case:?}"),
        };
        results.insert(case.to_string(), expected);
    }
    results
}

fn keys_of(value: &Value, context: &str) -> BTreeSet<String> {
    value
        .as_object()
        .unwrap_or_else(|| panic!("{context} must be an object"))
        .keys()
        .cloned()
        .collect()
}

#[test]
fn reproduces_all_nine_original_composer_observations() {
    let expected = parse_results();
    let cases_path = oracle_root().join("cases.txt");
    let cases_text = fs::read_to_string(&cases_path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", cases_path.display()));
    let cases: Vec<&str> = cases_text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();

    assert_eq!(cases.len(), 9, "the oracle observation set has nine cases");
    assert_eq!(
        cases
            .iter()
            .map(|case| case.to_string())
            .collect::<BTreeSet<_>>(),
        expected.keys().cloned().collect::<BTreeSet<_>>(),
        "cases.txt and results.tsv must describe the same observations"
    );

    for case in cases {
        let input = load_case(case);
        let result = compose(&input.core, &input.fragments);
        match &expected[case] {
            Expected::Rejected => {
                let error = result
                    .err()
                    .unwrap_or_else(|| panic!("case {case} must be rejected"));
                assert!(!error.is_empty(), "case {case} must report a diagnostic");
            }
            Expected::Ok {
                responses,
                methods,
                schemas,
            } => {
                let document =
                    result.unwrap_or_else(|error| panic!("case {case} must compose: {error}"));
                let path = document["paths"]
                    .get("/fn:enqueue")
                    .unwrap_or_else(|| panic!("case {case} must retain /fn:enqueue"));
                assert_eq!(
                    &keys_of(path, &format!("case {case} path item")),
                    methods,
                    "case {case} methods"
                );
                assert_eq!(
                    &keys_of(
                        &path["post"]["responses"],
                        &format!("case {case} post responses")
                    ),
                    responses,
                    "case {case} responses"
                );
                assert_eq!(
                    &keys_of(
                        &document["components"]["schemas"],
                        &format!("case {case} component schemas")
                    ),
                    schemas,
                    "case {case} schemas"
                );

                if case == "async_overlay" {
                    assert!(
                        path["post"]["responses"].get("501").is_none(),
                        "the 501 response must be removed by the null overlay"
                    );
                    assert_eq!(path["post"]["responses"]["202"]["description"], "Accepted");
                    assert_eq!(
                        document["components"]["schemas"]["EnqueueResponse"]["type"],
                        "object"
                    );
                }
            }
        }
    }
}

#[test]
fn rejected_cases_report_useful_deterministic_diagnostics() {
    let expectations: &[(&str, &[&str])] = &[
        ("conflicting_leaf", &["summary", "a.json", "b.json"]),
        ("unknown_operation", &["missing"]),
        ("duplicate_method", &["post /fn:enqueue"]),
        ("forbidden_root", &["info"]),
        ("duplicate_operation", &["invokeFunctionAsync"]),
    ];

    for (case, tokens) in expectations {
        let input = load_case(case);
        let error = compose(&input.core, &input.fragments)
            .err()
            .unwrap_or_else(|| panic!("case {case} must be rejected"));
        for token in *tokens {
            assert!(
                error.contains(token),
                "case {case} diagnostic {error:?} must mention {token:?}"
            );
        }
    }
}

#[test]
fn module_ids_are_sorted_independently_of_input_order() {
    // a.json removes `responses`; b.json then writes inside the removed subtree.
    // The original composer applies module ids in sorted order, so the 202
    // response survives regardless of the caller's fragment order.
    let input = load_case("remove_parent_then_child");
    let forward = compose(&input.core, &input.fragments)
        .unwrap_or_else(|error| panic!("remove_parent_then_child must compose: {error}"));
    let mut reversed_fragments = input.fragments.clone();
    reversed_fragments.reverse();
    let reversed = compose(&input.core, &reversed_fragments)
        .unwrap_or_else(|error| panic!("reversed input must compose: {error}"));
    assert_eq!(forward, reversed);
    assert_eq!(
        forward["paths"]["/fn:enqueue"]["post"]["responses"],
        json!({"202": {"description": "Accepted"}})
    );

    // The conflict diagnostic must also be independent of caller order.
    let conflicting = load_case("conflicting_leaf");
    let forward_error = compose(&conflicting.core, &conflicting.fragments)
        .expect_err("conflicting_leaf must be rejected");
    let mut reversed_fragments = conflicting.fragments.clone();
    reversed_fragments.reverse();
    let reversed_error = compose(&conflicting.core, &reversed_fragments)
        .expect_err("conflicting_leaf must be rejected in reversed order");
    assert_eq!(forward_error, reversed_error);
    assert!(forward_error.contains("'a.json'"), "{forward_error}");
    assert!(forward_error.contains("'b.json'"), "{forward_error}");
}

#[test]
fn component_categories_beyond_schemas_are_merged() {
    let core = json!({
        "openapi": "3.0.3",
        "paths": {},
        "components": {
            "parameters": {
                "Existing": {"name": "x", "in": "query"}
            }
        }
    });
    let fragment = json!({
        "components": {
            "parameters": {
                "Added": {"name": "y", "in": "query"}
            },
            "responses": {
                "NotFound": {"description": "missing"}
            }
        }
    });

    let document = compose(&core, &[("module".to_string(), fragment)])
        .unwrap_or_else(|error| panic!("non-schema components must merge: {error}"));
    assert_eq!(
        document["components"]["parameters"]["Existing"]["name"],
        "x"
    );
    assert_eq!(document["components"]["parameters"]["Added"]["name"], "y");
    assert_eq!(
        document["components"]["responses"]["NotFound"]["description"],
        "missing"
    );
}

#[test]
fn duplicate_component_names_are_rejected_for_any_category() {
    let core = json!({
        "paths": {},
        "components": {
            "parameters": {"P": {"name": "x"}}
        }
    });
    let fragment = json!({
        "components": {
            "parameters": {"P": {"name": "y"}}
        }
    });

    let error = compose(&core, &[("module".to_string(), fragment)])
        .expect_err("duplicate parameter component must be rejected");
    assert!(error.contains("parameters/P"), "{error}");
}

#[test]
fn overlays_can_patch_multiple_operations_in_one_fragment() {
    let core = json!({
        "openapi": "3.0.3",
        "paths": {
            "/a": {
                "get": {
                    "operationId": "opA",
                    "summary": "old",
                    "responses": {"200": {"description": "ok"}}
                }
            },
            "/b": {
                "post": {
                    "operationId": "opB",
                    "responses": {"201": {"description": "created"}}
                }
            }
        },
        "components": {"schemas": {}}
    });
    let fragment = json!({
        "x-nanofaas-overlays": [
            {
                "operationId": "opA",
                "patch": {
                    "summary": "new",
                    "responses": {"200": null, "202": {"description": "accepted"}}
                }
            },
            {
                "operationId": "opB",
                "patch": {
                    "responses": {"201": null, "204": {"description": "empty"}}
                }
            }
        ]
    });

    let document = compose(&core, &[("module".to_string(), fragment)])
        .unwrap_or_else(|error| panic!("multiple overlays must compose: {error}"));
    assert_eq!(document["paths"]["/a"]["get"]["summary"], "new");
    assert!(
        document["paths"]["/a"]["get"]["responses"]
            .get("200")
            .is_none()
    );
    assert_eq!(
        document["paths"]["/a"]["get"]["responses"]["202"]["description"],
        "accepted"
    );
    assert!(
        document["paths"]["/b"]["post"]["responses"]
            .get("201")
            .is_none()
    );
    assert_eq!(
        document["paths"]["/b"]["post"]["responses"]["204"]["description"],
        "empty"
    );
}

#[cfg(all(feature = "forecasting", feature = "runtime-config"))]
#[test]
fn forecast_trace_fragment_composes_with_and_without_runtime_config() {
    let core = read_json(&manifest_path("../core/http/api/openapi/core.json"));
    let forecast = read_json(&manifest_path(
        "../../modules/forecasting/openapi/forecasting.json",
    ));
    let runtime_config = read_json(&manifest_path(
        "../../modules/runtime-config/openapi/runtime-config.json",
    ));
    for include_runtime_config in [false, true] {
        let mut fragments = vec![("forecasting".into(), forecast.clone())];
        if include_runtime_config {
            fragments.push(("runtime-config".into(), runtime_config.clone()));
        }
        let document = compose(&core, &fragments).expect("forecast fragment composes");
        let trace = &document["paths"]["/v1/admin/forecasting/trace"];
        assert_eq!(trace["get"]["operationId"], "getForecastTraceSummary");
        assert_eq!(trace["put"]["operationId"], "replaceForecastTrace");
        assert_eq!(trace["put"]["parameters"][0]["name"], "If-Match");
        assert!(trace["put"]["parameters"][0]["required"].as_bool().unwrap());
        for code in ["200", "400", "404", "409", "413"] {
            assert!(trace["put"]["responses"].get(code).is_some(), "{code}");
        }
        let schemas = &document["components"]["schemas"];
        assert_eq!(
            schemas["ForecastTrace"]["properties"]["entries"]["maxItems"],
            100_000
        );
        assert_eq!(
            schemas["ForecastTrace"]["properties"]["producedAt"]["format"],
            "date-time"
        );
        assert_eq!(
            document["paths"].get("/v1/admin/runtime-config").is_some(),
            include_runtime_config
        );
    }
    assert!(core["paths"].get("/v1/admin/forecasting/trace").is_none());
}

#[cfg(feature = "p2p-discovery")]
#[test]
fn p2p_fragment_composes_the_pinned_admin_operations() {
    let core = read_json(&manifest_path("../core/http/api/openapi/core.json"));
    let p2p = read_json(&manifest_path(
        "../../modules/p2p-discovery/openapi/p2p-discovery.json",
    ));
    let document =
        compose(&core, &[("p2p-discovery".into(), p2p.clone())]).expect("P2P fragment composes");
    let operations: &[(&str, &[&str])] = &[
        ("/v1/admin/p2p/config", &["get", "patch"]),
        ("/v1/admin/p2p/information", &["get"]),
        ("/v1/admin/p2p/overrides", &["delete"]),
        ("/v1/admin/p2p/peers", &["get"]),
        ("/v1/admin/p2p/peers/{id}", &["put"]),
        ("/v1/admin/p2p/peers/{id}/information", &["get"]),
        ("/v1/admin/p2p/state", &["get", "put"]),
    ];
    assert_eq!(p2p["paths"].as_object().unwrap().len(), operations.len());
    for (path, methods) in operations {
        assert!(core["paths"].get(path).is_none(), "{path}");
        let item = document["paths"][path].as_object().unwrap();
        assert_eq!(item.len(), methods.len(), "{path}");
        for method in *methods {
            assert!(item.contains_key(*method), "{method} {path}");
        }
    }

    let state = &document["paths"]["/v1/admin/p2p/state"];
    for code in ["200", "400", "404", "409"] {
        assert!(state["put"]["responses"].get(code).is_some(), "{code}");
    }
    let schemas = &document["components"]["schemas"];
    assert_eq!(
        schemas["P2pState"]["properties"]["state"]["enum"],
        serde_json::json!(["ACTIVE", "ISOLATED", "LEFT"])
    );
    assert_eq!(schemas["P2pState"]["additionalProperties"], false);
    assert_eq!(schemas["P2pConfigPatch"]["additionalProperties"], false);
}

#[test]
fn embedded_p2p_operations_are_selected_only_by_the_public_feature() {
    let document: Value = serde_json::from_slice(nanofaas_control_plane::openapi::DOCUMENT)
        .expect("valid embedded OpenAPI");
    if !cfg!(feature = "p2p-discovery") {
        assert!(
            !document["paths"]
                .as_object()
                .unwrap()
                .keys()
                .any(|key| key.starts_with("/v1/admin/p2p/"))
        );
        assert!(
            !document["components"]["schemas"]
                .as_object()
                .unwrap()
                .keys()
                .any(|key| key.starts_with("P2p"))
        );
        return;
    }
    let p2p = read_json(&manifest_path(
        "../../modules/p2p-discovery/openapi/p2p-discovery.json",
    ));
    let enabled = cfg!(feature = "p2p-discovery");
    for (path, operations) in p2p["paths"].as_object().unwrap() {
        assert_eq!(document["paths"].get(path), enabled.then_some(operations));
    }
    let schemas = &document["components"]["schemas"];
    for (name, schema) in p2p["components"]["schemas"].as_object().unwrap() {
        assert_eq!(schemas.get(name), enabled.then_some(schema));
    }
}

#[test]
fn embedded_one_shot_operations_follow_the_runtime_profile() {
    let document: Value = serde_json::from_slice(nanofaas_control_plane::openapi::DOCUMENT)
        .expect("valid embedded OpenAPI");
    let one_shot = cfg!(offload_one_shot);
    if one_shot {
        let fragment = read_json(&manifest_path(
            "../../modules/offload/openapi/offload-one-shot.json",
        ));
        for (path, operations) in fragment["paths"].as_object().unwrap() {
            assert_eq!(document["paths"].get(path), Some(operations), "{path}");
        }
    } else {
        assert!(
            !document["paths"]
                .as_object()
                .unwrap()
                .keys()
                .any(|key| key.starts_with("/v1/admin/offload/one-shot/"))
        );
    }

    let responses = &document["paths"]["/v1/functions/{name}:invoke"]["post"]["responses"];
    let forwards = one_shot || cfg!(feature = "ordinary-offload-preview");
    for header in [
        "X-NanoFaaS-Execution-Node",
        "X-NanoFaaS-Offloaded",
        "X-NanoFaaS-Terminal-Execution-Id",
    ] {
        assert_eq!(
            responses["200"]["headers"].get(header).is_some(),
            forwards,
            "{header}"
        );
    }
    if forwards {
        assert_eq!(
            responses["504"]["content"]["application/json"]["schema"],
            serde_json::json!({"oneOf": [
                {"$ref": "#/components/schemas/OffloadFailure"},
                {"$ref": "#/components/schemas/InvocationResponse"}
            ]})
        );
    }
}

#[cfg(feature = "offload")]
#[test]
fn pinned_offload_fragment_preserves_both_one_shot_admin_protocols() {
    let core = read_json(&manifest_path("../core/http/api/openapi/core.json"));
    let offload = read_json(&manifest_path(
        "../../modules/offload/openapi/offload-one-shot.json",
    ));
    let document = compose(&core, &[("offload".into(), offload.clone())])
        .expect("the pinned offload fragment composes over the core document");
    let operations = [
        ("/config", "put", "replaceOneShotConfig"),
        ("/profiles/{id}", "put", "replaceOneShotProfile"),
        ("/status", "get", "getOneShotStatus"),
        ("/epochs/{epoch}/events", "get", "getOneShotEpochEvents"),
        ("/epochs/{epoch}/prepare", "post", "prepareOneShotEpoch"),
        ("/clock-health", "put", "replaceOneShotClockHealth"),
        ("/drain-and-release", "post", "drainOneShotOwnership"),
        (
            "/sessions/{sessionId}/epochs/{epoch}/prepare",
            "post",
            "negotiateLogicalOneShotEpoch",
        ),
        (
            "/sessions/{sessionId}/epochs/{epoch}/activate",
            "post",
            "activateLogicalOneShotEpoch",
        ),
        (
            "/sessions/{sessionId}/start",
            "post",
            "startLogicalOneShotSession",
        ),
    ];
    assert_eq!(
        offload["paths"].as_object().unwrap().len(),
        operations.len()
    );
    for (suffix, method, operation) in operations {
        let path = format!("/v1/admin/offload/one-shot{suffix}");
        assert_eq!(document["paths"][&path][method]["operationId"], operation);
        assert!(core["paths"].get(&path).is_none());
    }
    let schemas = &document["components"]["schemas"];
    assert_eq!(
        schemas["OneShotConfig"]["oneOf"].as_array().unwrap().len(),
        2
    );
    let invocation = &document["paths"]["/v1/functions/{name}:invoke"]["post"]["responses"];
    for code in ["200", "502", "504"] {
        assert!(
            invocation[code]["headers"]
                .get("X-NanoFaaS-Offloaded")
                .is_some()
        );
    }
    assert!(
        invocation["200"]["headers"]
            .get("X-NanoFaaS-Execution-Node")
            .is_some()
    );
}

#[test]
fn embedded_offload_documents_only_the_compiled_forwarding_capability() {
    let document: Value = serde_json::from_slice(nanofaas_control_plane::openapi::DOCUMENT)
        .expect("valid embedded OpenAPI");
    let invocation = &document["paths"]["/v1/functions/{name}:invoke"]["post"]["responses"];
    for code in ["200", "502", "504"] {
        let header = invocation[code]["headers"].get("X-NanoFaaS-Offloaded");
        assert_eq!(
            header.is_some(),
            cfg!(any(offload_one_shot, feature = "ordinary-offload-preview")),
            "HTTP {code}"
        );
    }
}
