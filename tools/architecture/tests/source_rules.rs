use std::path::PathBuf;

use architecture_checks::{Evaluation, RuleId, RuleReport, evaluate};
use archunit::{
    ImportKind, ProjectLocator, SourceOptions, extract_dependencies, locate_project_from,
};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join(name)
}

fn evaluate_fixture(name: &str, rules: &[RuleId]) -> Evaluation {
    evaluate(&fixture(name), rules).expect("fixture extraction should run")
}

fn report(evaluation: &Evaluation, rule: RuleId) -> &RuleReport {
    evaluation
        .rules
        .iter()
        .find(|report| report.rule == rule)
        .expect("selected rule should have a report")
}

#[test]
fn clean_project_passes_all_rules() {
    let evaluation = evaluate_fixture("clean", &RuleId::ALL);

    assert!(
        evaluation.passed(),
        "unexpected fatal conditions: {:?}; violations: {:?}",
        evaluation.fatal,
        evaluation.violations().collect::<Vec<_>>()
    );
    for selected in RuleId::ALL {
        assert!(
            report(&evaluation, selected).matched_sources > 0,
            "{} matched no sources",
            selected.as_str()
        );
    }
    assert!(
        !evaluation.diagnostics.other_diagnostics_unverified || evaluation.diagnostics.total > 0
    );
}

#[test]
fn direct_use_is_reported() {
    let evaluation = evaluate_fixture("direct_forbidden", &[RuleId::RuntimeToKubernetes]);
    let violations = &report(&evaluation, RuleId::RuntimeToKubernetes).violations;

    assert!(!evaluation.passed());
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/alpha.rs");
    assert_eq!(violations[0].target, "src/kubernetes_client.rs");
    assert_eq!(violations[0].kind, ImportKind::Use);
    assert_eq!(violations[0].line, 1);
    assert!(violations[0].referenced_path.contains("kubernetes_client"));
}

#[test]
fn concurrency_policy_requires_capacity_to_use_the_contract() {
    let rule = RuleId::ConcurrencyPolicyBoundary;
    let evaluation = evaluate_fixture("concurrency_policy_violation", &[rule]);
    let violations = &report(&evaluation, rule).violations;
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    let mut edges: Vec<_> = violations
        .iter()
        .map(|edge| (edge.source.as_str(), edge.target.as_str()))
        .collect();
    edges.sort_unstable();
    assert_eq!(
        edges,
        [
            ("src/capacity.rs", "src/concurrency_control.rs"),
            ("src/capacity.rs", "src/concurrency_governor.rs"),
            ("src/concurrency_control.rs", "src/capacity.rs"),
        ]
    );
}

#[test]
fn aliased_use_is_reported() {
    let evaluation = evaluate_fixture("aliased_use", &[RuleId::RuntimeToKubernetes]);
    let violations = &report(&evaluation, RuleId::RuntimeToKubernetes).violations;

    assert!(!evaluation.passed());
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/alpha.rs");
    assert_eq!(violations[0].target, "src/kubernetes_client.rs");
    assert_eq!(violations[0].kind, ImportKind::Use);
}

#[test]
fn qualified_path_is_reported() {
    let evaluation = evaluate_fixture("qualified_path", &[RuleId::RuntimeToKubernetes]);
    let violations = &report(&evaluation, RuleId::RuntimeToKubernetes).violations;

    assert!(!evaluation.passed());
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/alpha.rs");
    assert_eq!(violations[0].target, "src/kubernetes_client.rs");
    assert_eq!(violations[0].kind, ImportKind::PathReference);
}

#[test]
fn lib_use_is_reported_while_mod_is_allowed() {
    let evaluation = evaluate_fixture("lib_use_forbidden", &[RuleId::RuntimeToKubernetes]);
    let violations = &report(&evaluation, RuleId::RuntimeToKubernetes).violations;

    assert!(!evaluation.passed());
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/lib.rs");
    assert_eq!(violations[0].kind, ImportKind::Use);

    let clean = evaluate_fixture("clean", &[RuleId::RuntimeToKubernetes]);
    assert!(
        clean
            .rules
            .iter()
            .flat_map(|report| report.violations.iter())
            .all(|violation| violation.source != "src/lib.rs"),
        "lib.rs mod declarations must be allowed"
    );
}

#[test]
fn cfg_test_reference_is_reported() {
    let evaluation = evaluate_fixture("cfg_test", &[RuleId::RuntimeToKubernetes]);
    let violations = &report(&evaluation, RuleId::RuntimeToKubernetes).violations;

    assert!(!evaluation.passed());
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/alpha.rs");
    assert_eq!(violations[0].kind, ImportKind::Use);
}

#[test]
fn cfg_feature_reference_is_reported() {
    let evaluation = evaluate_fixture("cfg_feature", &[RuleId::RuntimeToKubernetes]);
    let violations = &report(&evaluation, RuleId::RuntimeToKubernetes).violations;

    assert!(!evaluation.passed());
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/alpha.rs");
    assert_eq!(violations[0].kind, ImportKind::Use);
}

#[test]
fn macro_body_is_not_extracted() {
    let evaluation = evaluate_fixture("macro_blindspot", &[RuleId::RuntimeToKubernetes]);

    assert_eq!(
        report(&evaluation, RuleId::RuntimeToKubernetes)
            .violations
            .len(),
        0
    );
    assert!(
        evaluation.passed(),
        "the known macro blindspot must not be reported as a detected violation: {:?}",
        evaluation.fatal
    );

    let project =
        locate_project_from(&ProjectLocator::from_path(fixture("macro_blindspot"))).unwrap();
    let extraction =
        extract_dependencies(&project, SourceOptions::new().with_dev_targets(true)).unwrap();
    let unexpected: Vec<_> = extraction
        .references()
        .iter()
        .filter(|reference| {
            reference.source() == "src/alpha.rs"
                && reference.internal_target() == Some("src/kubernetes_client.rs")
        })
        .collect();
    assert!(
        unexpected.is_empty(),
        "archunit unexpectedly extracted a path from macro body tokens: {unexpected:?}"
    );
}

#[test]
fn invalid_syntax_is_fatal() {
    let evaluation = evaluate_fixture("invalid_syntax", &[RuleId::RuntimeToKubernetes]);

    assert!(!evaluation.passed());
    assert!(
        evaluation
            .fatal
            .iter()
            .any(|fatal| fatal.contains("parse-file")),
        "expected a parse-file fatal condition: {:?}",
        evaluation.fatal
    );
}

#[test]
fn empty_selector_is_fatal() {
    let evaluation = evaluate_fixture("empty_selector", &[RuleId::CatalogToOrchestration]);

    assert!(!evaluation.passed());
    assert_eq!(
        report(&evaluation, RuleId::CatalogToOrchestration).matched_sources,
        0
    );
    assert!(
        evaluation
            .fatal
            .iter()
            .any(|fatal| fatal.contains("matched no source files")),
        "expected an empty-selector fatal condition: {:?}",
        evaluation.fatal
    );
}

#[test]
fn empty_rule_selection_is_fatal() {
    let evaluation = evaluate_fixture("clean", &[]);

    assert!(!evaluation.passed());
    assert!(evaluation.rules.is_empty());
    assert!(
        evaluation
            .fatal
            .iter()
            .any(|fatal| fatal == "no rules selected"),
        "expected a no-rules fatal condition: {:?}",
        evaluation.fatal
    );
}

#[test]
fn nested_layout_is_fatal_instead_of_silently_ignored() {
    let evaluation = evaluate_fixture("nested_layout", &[RuleId::RuntimeToKubernetes]);

    assert!(!evaluation.passed());
    assert!(
        evaluation
            .fatal
            .iter()
            .any(|fatal| fatal.contains("unsupported nested source layout")
                && fatal.contains("src/nested/evil.rs")),
        "expected a nested-layout fatal condition: {:?}",
        evaluation.fatal
    );
}

#[test]
fn test_paths_are_excluded_but_still_extracted_for_diagnostics() {
    let evaluation = evaluate_fixture("tests_excluded", &[RuleId::RuntimeToKubernetes]);

    assert!(
        evaluation.passed(),
        "tests/support must not participate in runtime rules: {:?}",
        evaluation.fatal
    );
    assert_eq!(
        report(&evaluation, RuleId::RuntimeToKubernetes)
            .violations
            .len(),
        0
    );

    let project =
        locate_project_from(&ProjectLocator::from_path(fixture("tests_excluded"))).unwrap();
    let extraction =
        extract_dependencies(&project, SourceOptions::new().with_dev_targets(true)).unwrap();
    assert!(
        extraction.references().iter().any(|reference| {
            reference.source() == "tests/support.rs"
                && reference.internal_target() == Some("src/kubernetes_client.rs")
        }),
        "the test support reference should still be visible to extraction"
    );
}

#[test]
fn application_boundary_violations_are_reported() {
    let evaluation = evaluate_fixture(
        "application_violations",
        &[
            RuleId::KubernetesToApplication,
            RuleId::CatalogToOrchestration,
            RuleId::HttpPoolToApplication,
        ],
    );
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);

    let kubernetes = report(&evaluation, RuleId::KubernetesToApplication);
    assert_eq!(
        kubernetes.violations.len(),
        1,
        "{:?}",
        kubernetes.violations
    );
    assert_eq!(kubernetes.violations[0].source, "src/kubernetes_client.rs");
    assert_eq!(kubernetes.violations[0].target, "src/api.rs");
    assert_eq!(kubernetes.violations[0].kind, ImportKind::Use);

    let catalog = report(&evaluation, RuleId::CatalogToOrchestration);
    assert_eq!(catalog.violations.len(), 1, "{:?}", catalog.violations);
    assert_eq!(catalog.violations[0].source, "src/catalog.rs");
    assert_eq!(catalog.violations[0].target, "src/catalog_coordinator.rs");

    let http_pool = report(&evaluation, RuleId::HttpPoolToApplication);
    assert_eq!(http_pool.violations.len(), 1, "{:?}", http_pool.violations);
    assert_eq!(http_pool.violations[0].source, "src/http_pool.rs");
    assert_eq!(http_pool.violations[0].target, "src/invocation.rs");
}

#[test]
fn provider_reexport_cannot_hide_a_runtime_dependency() {
    let evaluation = evaluate_fixture("reexport_bypass", &[RuleId::RuntimeToKubernetes]);
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    assert!(
        !evaluation.passed(),
        "provider re-export hid the runtime dependency"
    );
    let violations = &report(&evaluation, RuleId::RuntimeToKubernetes).violations;
    assert!(violations.iter().any(|v| v.source == "src/lib.rs"
        && v.target == "src/kubernetes_client.rs"
        && v.kind == ImportKind::PubUse));
}

#[test]
fn numeric_leaves_reject_orchestration_edges_even_under_cfg_test() {
    let rule = RuleId::ALL
        .into_iter()
        .find(|rule| rule.as_str() == "numeric-leaf-boundary")
        .expect("numeric-leaf-boundary must run in the default architecture check");
    let evaluation = evaluate_fixture("concurrency_policy_violation", &[rule]);
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    let mut edges: Vec<_> = evaluation
        .violations()
        .map(|edge| (edge.source.as_str(), edge.target.as_str()))
        .collect();
    edges.sort_unstable();
    assert_eq!(
        edges,
        [
            ("src/catalog_codec.rs", "src/capacity.rs"),
            ("src/delivery_body_cache.rs", "src/capacity.rs"),
            ("src/flow_units.rs", "src/capacity.rs"),
            ("src/flow_units.rs", "src/spring_number.rs"),
            ("src/forecast_model.rs", "src/concurrency_governor.rs"),
            ("src/forecasting_holt.rs", "src/concurrency_governor.rs"),
            ("src/invocation_input.rs", "src/capacity.rs"),
            ("src/offload_auction_memory.rs", "src/capacity.rs"),
            ("src/offload_bids.rs", "src/capacity.rs"),
            ("src/offload_solver.rs", "src/capacity.rs"),
            ("src/scaling_decision.rs", "src/capacity.rs"),
        ]
    );
}

#[test]
fn seller_auction_has_no_dependency_on_invocation_or_runtime() {
    let rule = RuleId::ALL
        .into_iter()
        .find(|rule| rule.as_str() == "auction-state-boundary")
        .expect("auction state must be checked by the default source rules");
    let evaluation = evaluate_fixture("application_violations", &[rule]);
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    let violations = &report(&evaluation, rule).violations;
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/offload_auction_state.rs");
    assert_eq!(violations[0].target, "src/invocation.rs");
}

#[test]
fn round_inbox_cannot_call_the_auction_state() {
    let rule = RuleId::AuctionInboxBoundary;
    let evaluation = evaluate_fixture("application_violations", &[rule]);
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    let violations = &report(&evaluation, rule).violations;
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/offload_round_inbox.rs");
    assert_eq!(violations[0].target, "src/offload_auction_state.rs");
}

#[test]
fn p2p_transport_keeps_membership_above_the_frame_layer() {
    let rule = RuleId::P2pTransportBoundary;
    let evaluation = evaluate_fixture("application_violations", &[rule]);
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    assert!(!evaluation.passed());
    let violations = &report(&evaluation, rule).violations;
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert_eq!(violations[0].source, "src/p2p_transport.rs");
    assert_eq!(violations[0].target, "src/p2p_membership_service.rs");
    assert_eq!(violations[0].kind, ImportKind::Use);
}

#[test]
fn nested_contracts_check_api_dependencies_and_implementation_visibility() {
    let rule = RuleId::ModuleContractBoundary;
    let evaluation = evaluate_fixture("module_contracts", &[rule]);
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    let edges: std::collections::BTreeSet<_> = report(&evaluation, rule)
        .violations
        .iter()
        .map(|edge| (edge.source.as_str(), edge.target.as_str()))
        .collect();
    assert_eq!(
        edges,
        [
            (
                "src/state.rs",
                "src/modules/deployment_provider/containerd/startup.rs",
            ),
            (
                "src/modules/offload/ingress.rs",
                "src/modules/p2p_discovery/membership.rs",
            ),
            (
                "src/modules/offload/offload_runtime.rs",
                "src/modules/p2p_discovery/p2p_membership_runtime.rs",
            ),
            ("src/api.rs", "src/modules/offload/offload_http.rs"),
            ("src/lib.rs", "src/modules/build_metadata/implementation.rs"),
            ("src/modules/deployment_provider/api.rs", "src/core/api.rs"),
            ("src/modules/deployment_provider/api.rs", "src/state.rs"),
            (
                "src/modules/deployment_provider/api.rs",
                "src/modules/build_metadata/implementation.rs",
            ),
            (
                "src/modules/deployment_provider/backend.rs",
                "src/modules/build_metadata/implementation.rs"
            ),
        ]
        .into_iter()
        .collect()
    );
}

#[test]
fn nested_provider_is_identified_by_ownership_even_with_a_short_file_name() {
    let rule = RuleId::KubernetesToApplication;
    let evaluation = evaluate_fixture("module_contracts", &[rule]);
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    let violations = &report(&evaluation, rule).violations;
    let edges: std::collections::BTreeSet<_> = violations
        .iter()
        .map(|edge| (edge.source.as_str(), edge.target.as_str()))
        .collect();
    assert_eq!(
        edges,
        [
            (
                "src/modules/deployment_provider/k8s/client.rs",
                "src/state.rs"
            ),
            ("src/modules/deployment_provider/managed.rs", "src/state.rs"),
        ]
        .into_iter()
        .collect()
    );
    assert_eq!(violations.len(), 2);
}

#[test]
fn managed_provider_adapter_cannot_reach_catalog_storage() {
    let rule = RuleId::LocalProviderBoundary;
    let evaluation = evaluate_fixture("module_contracts", &[rule]);
    assert!(evaluation.fatal.is_empty(), "{:?}", evaluation.fatal);
    let violations = &report(&evaluation, rule).violations;
    assert!(
        violations.iter().any(|edge| {
            edge.source == "src/modules/deployment_provider/managed.rs"
                && edge.target == "src/catalog.rs"
                && edge.kind == ImportKind::Use
        }),
        "{violations:?}"
    );
}
