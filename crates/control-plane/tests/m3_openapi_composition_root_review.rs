#[path = "../build_support/openapi_composition.rs"]
mod openapi_composition;

use openapi_composition::compose;
use serde_json::json;

#[test]
fn overlays_use_the_original_index_after_all_modules_have_merged() {
    // The pinned composer indexes operations once, after merging every module.
    // An early module can patch an operation supplied by a later module, and a
    // later overlay still addresses its original ID after an earlier rename.
    let core = json!({"paths": {}, "components": {}});
    let fragments = vec![
        (
            "c".to_string(),
            json!({"x-nanofaas-overlays": [{
                "operationId": "original", "patch": {"description": "last"}
            }]}),
        ),
        (
            "b".to_string(),
            json!({"paths": {"/added": {
                "summary": "path item summary",
                "get": {"operationId": "original", "responses": {"200": {"description": "OK"}}}
            }}}),
        ),
        (
            "a".to_string(),
            json!({"x-nanofaas-overlays": [{
                "operationId": "original", "patch": {"operationId": "renamed", "summary": "first"}
            }]}),
        ),
    ];
    let composed = compose(&core, &fragments).expect("original operation index survives overlays");
    assert_eq!(
        composed["paths"]["/added"],
        json!({
            "summary": "path item summary",
            "get": {
                "operationId": "renamed", "summary": "first", "description": "last",
                "responses": {"200": {"description": "OK"}}
            }
        })
    );
}

#[test]
fn an_object_patch_does_not_silently_replace_an_existing_scalar() {
    // Original applyPatch uses asMap on an existing child. This is deliberately
    // narrower than generic JSON Merge Patch, which would replace the scalar.
    let core = json!({"paths": {"/fn": {"post": {
        "operationId": "invoke", "summary": "scalar"
    }}}, "components": {}});
    let fragments = vec![(
        "patch".to_string(),
        json!({
            "x-nanofaas-overlays": [{"operationId": "invoke", "patch": {
                "summary": {"nested": "value"}
            }}]
        }),
    )];
    assert!(compose(&core, &fragments).is_err());
}
