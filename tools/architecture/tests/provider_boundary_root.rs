//! Independent positive/negative fixture for managed lifecycle integration.
use architecture_checks::{RuleId, evaluate};
use archunit::ImportKind;
use std::collections::BTreeSet;
use std::path::PathBuf;

#[test]
fn orchestration_provider_edges_do_not_open_provider_internals_or_reverse_edges() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/provider_boundary_root");
    let result = evaluate(
        &root,
        &[
            RuleId::RuntimeToKubernetes,
            RuleId::KubernetesToApplication,
            RuleId::CatalogToOrchestration,
            RuleId::HttpPoolToApplication,
        ],
    )
    .expect("extract root boundary fixture");
    assert!(result.fatal.is_empty(), "{:?}", result.fatal);
    let edges = |rule| -> BTreeSet<(String, String)> {
        result
            .rules
            .iter()
            .find(|r| r.rule == rule)
            .unwrap()
            .violations
            .iter()
            .map(|v| (v.source.clone(), v.target.clone()))
            .collect()
    };
    let expected = BTreeSet::from([
        (
            "src/docker_engine.rs".into(),
            "src/kubernetes_client.rs".into(),
        ),
        (
            "src/invocation.rs".into(),
            "src/kubernetes_client.rs".into(),
        ),
        ("src/state.rs".into(), "src/kubernetes_client.rs".into()),
        (
            "src/catalog_coordinator.rs".into(),
            "src/kubernetes_resource_manager.rs".into(),
        ),
        ("src/api.rs".into(), "src/kubernetes_provider.rs".into()),
        (
            "src/registry.rs".into(),
            "src/kubernetes_provider.rs".into(),
        ),
        ("src/catalog.rs".into(), "src/kubernetes_provider.rs".into()),
        (
            "src/http_pool.rs".into(),
            "src/kubernetes_provider.rs".into(),
        ),
    ]);
    assert_eq!(
        edges(RuleId::RuntimeToKubernetes),
        expected,
        "only state/coordinator/invocation -> provider may be exempted; details remain confined"
    );
    assert!(
        edges(RuleId::KubernetesToApplication)
            .contains(&("src/kubernetes_provider.rs".into(), "src/state.rs".into()))
    );
    assert!(
        edges(RuleId::CatalogToOrchestration)
            .contains(&("src/catalog.rs".into(), "src/kubernetes_provider.rs".into()))
    );
    assert!(edges(RuleId::HttpPoolToApplication).contains(&(
        "src/http_pool.rs".into(),
        "src/kubernetes_provider.rs".into()
    )));
    assert!(
        !result.passed(),
        "deliberate forbidden edges must fail the gate"
    );
}

#[test]
fn allowed_owner_cannot_reexport_provider_types_to_bypass_the_boundary() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/provider_reexport_root");
    let result = evaluate(&root, &[RuleId::RuntimeToKubernetes]).unwrap();
    assert!(result.fatal.is_empty(), "{:?}", result.fatal);
    assert!(
        !result.passed(),
        "state re-export must not hide api -> provider; diagnostics: {:?}",
        result.diagnostics
    );
}

#[test]
fn local_backend_internals_are_confined_to_the_local_provider() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/provider_boundary_root");
    let result = evaluate(&root, &[RuleId::LocalProviderBoundary]).unwrap();
    assert!(result.fatal.is_empty(), "{:?}", result.fatal);
    let edges: BTreeSet<_> = result.rules[0]
        .violations
        .iter()
        .map(|violation| (violation.source.as_str(), violation.target.as_str()))
        .collect();
    assert_eq!(
        edges,
        BTreeSet::from([
            ("src/api.rs", "src/cli_command.rs"),
            ("src/api.rs", "src/container_cleanup.rs"),
            ("src/api.rs", "src/container_one_shot.rs"),
            ("src/api.rs", "src/container_ports.rs"),
            ("src/api.rs", "src/containerd_cni.rs"),
            ("src/api.rs", "src/docker_engine.rs"),
            ("src/api.rs", "src/docker_lifecycle.rs"),
            ("src/api.rs", "src/docker_provider.rs"),
            ("src/cli_command.rs", "src/state.rs"),
            ("src/cli_container.rs", "src/state.rs"),
            ("src/kubernetes_client.rs", "src/container_names.rs"),
            ("src/catalog_coordinator.rs", "src/container_ports.rs"),
            ("src/catalog_coordinator.rs", "src/container_readiness.rs"),
            ("src/catalog_coordinator.rs", "src/containerd_recovery.rs"),
            ("src/catalog_coordinator.rs", "src/containerd_lifecycle.rs"),
            ("src/containerd_cni.rs", "src/docker_engine.rs"),
            ("src/containerd_cni.rs", "src/state.rs"),
            ("src/containerd_cni_attachment.rs", "src/containerd_cni.rs"),
            ("src/containerd_lifecycle.rs", "src/container_one_shot.rs"),
            ("src/containerd_recovery.rs", "src/catalog.rs"),
            ("src/containerd_recovery.rs", "src/containerd_cni.rs"),
            ("src/docker_engine.rs", "src/containerd_cni.rs"),
            ("src/docker_engine.rs", "src/registry.rs"),
            ("src/docker_lifecycle.rs", "src/catalog.rs"),
            ("src/docker_provider.rs", "src/state.rs"),
            ("src/docker_runtime.rs", "src/state.rs"),
            ("src/invocation.rs", "src/containerd_lifecycle.rs"),
            ("src/invocation.rs", "src/containerd_recovery.rs"),
            ("src/invocation.rs", "src/containerd_replica.rs"),
            ("src/invocation.rs", "src/docker_lifecycle.rs"),
            ("src/invocation.rs", "src/docker_provider.rs"),
            ("src/registry.rs", "src/containerd_recovery.rs"),
            ("src/state.rs", "src/containerd_lifecycle.rs"),
            ("src/state.rs", "src/containerd_recovery.rs"),
            ("src/state.rs", "src/docker_engine.rs"),
            ("src/state.rs", "src/docker_runtime.rs"),
        ])
    );
    let slot_violations: Vec<_> = result.rules[0]
        .violations
        .iter()
        .filter(|edge| {
            edge.source == "src/containerd_lifecycle.rs"
                && edge.target == "src/container_one_shot.rs"
        })
        .map(|edge| edge.kind)
        .collect();
    assert_eq!(slot_violations, [ImportKind::PubUse]);
    let facade_violations: Vec<_> = result.rules[0]
        .violations
        .iter()
        .filter(|violation| {
            violation.source == "src/invocation.rs" && violation.target == "src/docker_lifecycle.rs"
        })
        .map(|violation| violation.kind)
        .collect();
    assert_eq!(facade_violations, [ImportKind::PubUse]);
    let coordinator_edges: Vec<_> = result.rules[0]
        .violations
        .iter()
        .filter(|violation| violation.source == "src/catalog_coordinator.rs")
        .map(|violation| (violation.target.as_str(), violation.kind))
        .collect();
    assert!(
        !coordinator_edges.contains(&("src/containerd_lifecycle.rs", ImportKind::Use)),
        "the coordinator's private containerd lifecycle import must be allowed"
    );
    assert!(
        coordinator_edges.contains(&("src/containerd_lifecycle.rs", ImportKind::PubUse)),
        "the coordinator must not re-export the containerd lifecycle facade"
    );
    assert!(
        coordinator_edges.contains(&("src/containerd_recovery.rs", ImportKind::Use)),
        "the coordinator must not import the containerd recovery codec directly"
    );
    let containerd_state_edges: BTreeSet<_> = result.rules[0]
        .violations
        .iter()
        .filter(|violation| {
            violation.source == "src/state.rs" && violation.target.starts_with("src/containerd_")
        })
        .map(|violation| (violation.target.as_str(), violation.kind))
        .collect();
    assert_eq!(
        containerd_state_edges,
        BTreeSet::from([
            ("src/containerd_lifecycle.rs", ImportKind::PubUse),
            ("src/containerd_recovery.rs", ImportKind::Use),
        ])
    );
    let containerd_invocation_edges: BTreeSet<_> = result.rules[0]
        .violations
        .iter()
        .filter(|violation| {
            violation.source == "src/invocation.rs"
                && violation.target.starts_with("src/containerd_")
        })
        .map(|violation| (violation.target.as_str(), violation.kind))
        .collect();
    assert_eq!(
        containerd_invocation_edges,
        BTreeSet::from([
            ("src/containerd_lifecycle.rs", ImportKind::PubUse),
            ("src/containerd_recovery.rs", ImportKind::Use),
            ("src/containerd_replica.rs", ImportKind::Use),
        ]),
        "invocation may only privately use the lifecycle facade, not the codec or replica"
    );
    assert!(!result.passed());
}
