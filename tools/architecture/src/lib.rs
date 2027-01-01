//! Source-boundary architecture checks for the NanoFaaS Rust port.
//!
//! The checker operates on archunit's source-visible dependency extraction:
//! `use`, `pub use`, `mod`, qualified paths and macro path references. It is
//! deliberately not a type or call graph, and it does not parse Rust itself.
//!
//! Rules are selected by workspace-relative source paths. Test targets are
//! extracted so parser diagnostics are visible. Production source rules cover
//! registered application, shared and optional component directories.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use archunit::{
    ArchUnitError, DependencyExtraction, ExtractionDiagnostic, ExtractionDiagnosticKind,
    ImportKind, ProjectLocator, SourceOptions, enumerate_source_files, extract_dependencies,
    locate_project_from,
};

/// The precise source-boundary rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleId {
    /// Non-provider runtime modules must not reference `kubernetes_*`
    /// implementation modules. `lib.rs` may declare them with `mod`, but may
    /// never re-export provider details with `pub use`.
    RuntimeToKubernetes,
    /// `kubernetes_*` implementation modules must not reference the application
    /// `api`, `state`, `catalog_coordinator`, `invocation`, `queue` or
    /// `registry` modules. `resolve` and the protocol crate remain allowed.
    KubernetesToApplication,
    /// Catalog storage (`catalog`) must not reach orchestration modules, `api`
    /// or the private provider.
    CatalogToOrchestration,
    /// The HTTP pool transport (`http_pool`) must not reach application modules
    /// or the private provider.
    HttpPoolToApplication,
    /// Restrict local-provider helpers to their own component.
    LocalProviderBoundary,
    /// Concurrency calculations and capacity must stay independent of the governor.
    ConcurrencyPolicyBoundary,
    /// Numeric leaves may only use their named internal helpers.
    NumericLeafBoundary,
    /// The local auction owner is independent of runtime services.
    AuctionStateBoundary,
    /// A round inbox decodes wire batches without calling state or transport services.
    AuctionInboxBoundary,
    /// TCP framing stays independent of membership and application policy.
    P2pTransportBoundary,
    ModuleContractBoundary,
}

impl RuleId {
    /// Every rule, in stable report order.
    pub const ALL: [Self; 11] = [
        Self::RuntimeToKubernetes,
        Self::KubernetesToApplication,
        Self::CatalogToOrchestration,
        Self::HttpPoolToApplication,
        Self::LocalProviderBoundary,
        Self::ConcurrencyPolicyBoundary,
        Self::NumericLeafBoundary,
        Self::AuctionStateBoundary,
        Self::AuctionInboxBoundary,
        Self::P2pTransportBoundary,
        Self::ModuleContractBoundary,
    ];

    /// Stable report and command-line spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RuntimeToKubernetes => "runtime-to-kubernetes",
            Self::KubernetesToApplication => "kubernetes-to-application",
            Self::CatalogToOrchestration => "catalog-to-orchestration",
            Self::HttpPoolToApplication => "http-pool-to-application",
            Self::LocalProviderBoundary => "local-provider-boundary",
            Self::ConcurrencyPolicyBoundary => "concurrency-policy-boundary",
            Self::NumericLeafBoundary => "numeric-leaf-boundary",
            Self::AuctionStateBoundary => "auction-state-boundary",
            Self::AuctionInboxBoundary => "auction-inbox-boundary",
            Self::P2pTransportBoundary => "p2p-transport-boundary",
            Self::ModuleContractBoundary => "module-contract-boundary",
        }
    }
}

/// One selected rule and its human-readable contract.
#[derive(Debug, Clone, Copy)]
pub struct Rule {
    pub id: RuleId,
    pub summary: &'static str,
}

/// Tiny explicit rule table. There is no generic selector framework.
pub const RULES: &[Rule] = &[
    Rule {
        id: RuleId::RuntimeToKubernetes,
        summary: "non-provider runtime modules must not reference kubernetes_* implementation",
    },
    Rule {
        id: RuleId::KubernetesToApplication,
        summary: "kubernetes_* implementation must not reference application api/state/catalog_coordinator/invocation/queue/registry",
    },
    Rule {
        id: RuleId::CatalogToOrchestration,
        summary: "catalog storage must not reach orchestration, api or the private provider",
    },
    Rule {
        id: RuleId::HttpPoolToApplication,
        summary: "http_pool transport must not reach application modules or the private provider",
    },
    Rule {
        id: RuleId::LocalProviderBoundary,
        summary: "local provider code stays private and independent of application orchestration and Kubernetes",
    },
    Rule {
        id: RuleId::ConcurrencyPolicyBoundary,
        summary: "concurrency policy must be independent of application orchestration and capacity must not reference the governor",
    },
    Rule {
        id: RuleId::NumericLeafBoundary,
        summary: "forecasting, scaling and offload calculations may only reference their named internal helpers",
    },
    Rule {
        id: RuleId::AuctionStateBoundary,
        summary: "auction state may only reference auction calculations, the solver and Java text helpers",
    },
    Rule {
        id: RuleId::AuctionInboxBoundary,
        summary: "the round inbox may use the wire codec and has no access to the auction state or runtime",
    },
    Rule {
        id: RuleId::P2pTransportBoundary,
        summary: "P2P TCP transport may only reference the frame codec",
    },
    Rule {
        id: RuleId::ModuleContractBoundary,
        summary: "owned contracts use approved dependencies and private implementations stay inside their owner",
    },
];

/// Returns the rule table entry for `id`.
#[must_use]
pub fn summary(id: RuleId) -> &'static str {
    RULES
        .iter()
        .find(|rule| rule.id == id)
        .map_or("", |rule| rule.summary)
}

/// Application modules named explicitly by the Kubernetes boundary rule.
const API_STATE_COORDINATION: &[&str] = &[
    "api",
    "state",
    "catalog_coordinator",
    "invocation",
    "queue",
    "registry",
];

/// Orchestration/application modules forbidden to catalog storage and the HTTP
/// pool transport. The list is explicit so a new module requires a deliberate
/// rule review rather than silent inclusion.
const ORCHESTRATION_AND_API: &[&str] = &[
    "api",
    "catalog_coordinator",
    "invocation",
    "capacity",
    "queue",
    "registry",
    "state",
    "scheduler",
    "scheduler_engine",
    "scheduler_worker",
    "concurrency_control",
    "concurrency_governor",
    "managed_replica_pool",
    "pending_work",
];

fn file_stem(path: &str) -> &str {
    let file = path.rsplit('/').next().unwrap_or(path);
    file.strip_suffix(".rs").unwrap_or(file)
}

const MODULE_OWNERS: [&str; 13] = [
    "async_queue",
    "autoscaler",
    "build_metadata",
    "concurrency_control",
    "deployment_provider",
    "scheduler",
    "forecasting",
    "forecasting_wasm",
    "managed_deployment",
    "offload",
    "p2p_discovery",
    "runtime_config",
    "sync_queue",
];

fn control_plane_source(path: &str) -> Option<&str> {
    let relative = path
        .strip_prefix("platform/control-plane/app/src/")
        .or_else(|| path.strip_prefix("src/"));
    if let Some(relative) = relative {
        return relative.ends_with(".rs").then_some(relative);
    }
    let module_file = path.strip_prefix("platform/modules/p2p-discovery/src/")?;
    let name = module_file.rsplit('/').next()?;
    Some(match name {
        "api.rs" | "mod.rs" => "adapters/p2p_discovery/api.rs",
        "p2p_admin_settings.rs" => "adapters/p2p_discovery/p2p_admin_settings.rs",
        "p2p_application_envelope.rs" => "adapters/p2p_discovery/p2p_application_envelope.rs",
        "p2p_application_requests.rs" => "adapters/p2p_discovery/p2p_application_requests.rs",
        "p2p_bootstrap_policy.rs" => "adapters/p2p_discovery/p2p_bootstrap_policy.rs",
        "p2p_endpoint.rs" => "adapters/p2p_discovery/p2p_endpoint.rs",
        "p2p_failure_probe.rs" => "adapters/p2p_discovery/p2p_failure_probe.rs",
        "p2p_failure_relay.rs" => "adapters/p2p_discovery/p2p_failure_relay.rs",
        "p2p_file_format.rs" => "adapters/p2p_discovery/p2p_file_format.rs",
        "p2p_gossip_rounds.rs" => "adapters/p2p_discovery/p2p_gossip_rounds.rs",
        "p2p_latency.rs" => "adapters/p2p_discovery/p2p_latency.rs",
        "p2p_membership_admission.rs" => "adapters/p2p_discovery/p2p_membership_admission.rs",
        "p2p_membership_bootstrap.rs" => "adapters/p2p_discovery/p2p_membership_bootstrap.rs",
        "p2p_membership_runtime.rs" | "runtime.rs" => {
            "adapters/p2p_discovery/p2p_membership_runtime.rs"
        }
        "p2p_membership_service.rs" => "adapters/p2p_discovery/p2p_membership_service.rs",
        "p2p_messaging.rs" => "adapters/p2p_discovery/p2p_messaging.rs",
        "p2p_neighbors.rs" => "adapters/p2p_discovery/p2p_neighbors.rs",
        "p2p_node.rs" => "adapters/p2p_discovery/p2p_node.rs",
        "p2p_node_cache.rs" => "adapters/p2p_discovery/p2p_node_cache.rs",
        "p2p_node_collector.rs" => "adapters/p2p_discovery/p2p_node_collector.rs",
        "p2p_node_information.rs" => "adapters/p2p_discovery/p2p_node_information.rs",
        "p2p_peer_mode.rs" => "adapters/p2p_discovery/p2p_peer_mode.rs",
        "p2p_remote_information.rs" => "adapters/p2p_discovery/p2p_remote_information.rs",
        "p2p_settings.rs" => "adapters/p2p_discovery/p2p_settings.rs",
        "p2p_state_file.rs" => "adapters/p2p_discovery/p2p_state_file.rs",
        "p2p_transport.rs" => "adapters/p2p_discovery/p2p_transport.rs",
        "p2p_vivaldi.rs" => "adapters/p2p_discovery/p2p_vivaldi.rs",
        "facade.rs" => "adapters/p2p_discovery/facade.rs",
        _ => return None,
    })
}

fn contract_owner(path: &str) -> Option<&str> {
    let path = control_plane_source(path)?;
    match path {
        "lib.rs" | "main.rs" => return Some("root"),
        "core/api.rs" | "core/mod.rs" => return Some("core"),
        _ => {}
    }
    let (parent, _) = path.rsplit_once('/')?;
    match parent {
        "bootstrap" | "shared" => Some(parent),
        "core/http" | "core/catalog" | "core/config" | "core/invocation" | "core/transport"
        | "core/observability" => Some("core"),
        _ => {
            let (owner, _) = path.strip_prefix("adapters/")?.split_once('/')?;
            MODULE_OWNERS.contains(&owner).then_some(owner)
        }
    }
}

fn is_component_api(path: &str) -> bool {
    match control_plane_source(path) {
        Some("core/api.rs") => true,
        Some(relative) => relative
            .strip_prefix("adapters/")
            .and_then(|path| path.strip_suffix("/api.rs"))
            .is_some_and(|owner| MODULE_OWNERS.contains(&owner)),
        None => false,
    }
}

fn is_production_module(path: &str) -> bool {
    // Standalone rule fixtures use src/*.rs. The real workspace requires
    // an owner for every production file, including new files at the root.
    contract_owner(path).is_some()
        || path
            .strip_prefix("src/")
            .is_some_and(|f| f == "adapters/mod.rs" || (!f.contains('/') && f.ends_with(".rs")))
}

fn belongs_to_provider(path: &str, backend: &str) -> bool {
    control_plane_source(path)
        .and_then(|path| path.strip_prefix("adapters/deployment_provider/"))
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(directory, _)| directory == backend)
}

fn is_managed_facade(path: &str) -> bool {
    control_plane_source(path) == Some("adapters/deployment_provider/managed.rs")
}

fn is_kubernetes_impl(path: &str) -> bool {
    belongs_to_provider(path, "k8s")
        || (is_production_module(path) && file_stem(path).starts_with("kubernetes_"))
}

fn contract_edge_allowed(source: &str, target: &str, kind: ImportKind, reference: &str) -> bool {
    let source_owner = contract_owner(source);
    let target_owner = contract_owner(target);
    // The host mounts the optional router. Handlers and DTOs stay private.
    if control_plane_source(source) == Some("core/http/api.rs")
        && control_plane_source(target) == Some("adapters/managed_deployment/http.rs")
    {
        return matches!(
            (kind, reference),
            (ImportKind::Mod, "crate::api::managed_deployment")
                | (ImportKind::PathReference, "managed_deployment::routes")
        );
    }
    if kind == ImportKind::PubUse
        && source_owner == target_owner
        && matches!(
            (control_plane_source(source), control_plane_source(target)),
            (
                Some("adapters/forecasting_wasm/forecasting_wasm.rs"),
                Some("adapters/forecasting_wasm/server.rs")
            ) | (
                Some("adapters/build_metadata/mod.rs" | "adapters/build_metadata/lib.rs"),
                Some("adapters/build_metadata/server.rs")
            ) | (
                Some(
                    "adapters/concurrency_control/host.rs" | "adapters/concurrency_control/lib.rs"
                ),
                Some("adapters/concurrency_control/controller.rs")
            ) | (
                _,
                Some(
                    "adapters/deployment_provider/k8s/provider_contract.rs"
                        | "adapters/deployment_provider/container/provider_contract.rs"
                        | "adapters/deployment_provider/containerd/provider_contract.rs"
                )
            )
        )
    {
        return true;
    }
    // ArchUnit resolves these two local super::api constructors against
    // core/http/api.rs; Cargo resolves them in the standalone package.
    if control_plane_source(source) == Some("adapters/concurrency_control/controller.rs")
        && control_plane_source(target) == Some("core/http/api.rs")
        && matches!(reference, "AdaptiveState::new" | "Demand::new")
    {
        return true;
    }
    // Forwarding is optional, while capacity always needs the admission trigger.
    if matches!(
        (
            control_plane_source(source),
            control_plane_source(target),
            kind,
            reference
        ),
        (
            Some("adapters/offload/api.rs"),
            Some("core/invocation/admission.rs"),
            ImportKind::Use,
            "crate::admission::OffloadTrigger"
        ) | (
            Some("lib.rs"),
            Some("adapters/offload/api.rs"),
            ImportKind::PubUse,
            "crate::forwarding"
        )
    ) {
        return true;
    }
    // CLI extension files live with the owner but compile into nanofaas-cli.
    let is_cli = |path| {
        control_plane_source(path)
            .and_then(|path| path.strip_prefix("adapters/"))
            .and_then(|path| path.split_once('/'))
            .is_some_and(|(_, rest)| rest.starts_with("cli/"))
    };
    if is_cli(source) || is_cli(target) {
        return is_cli(source) && is_cli(target) && source_owner == target_owner;
    }
    if source == target {
        return true;
    }
    if kind == ImportKind::Mod {
        return !is_component_api(source)
            && (target_owner.is_none()
                || matches!(
                    control_plane_source(source),
                    Some("lib.rs" | "adapters/mod.rs")
                )
                || source_owner == target_owner
                || matches!(
                    (control_plane_source(source), control_plane_source(target)),
                    (
                        Some("bootstrap/state.rs"),
                        Some("adapters/autoscaler/autoscaler.rs")
                    )
                )
                || (control_plane_source(source) == Some("forecasting.rs")
                    && target_owner == Some("forecasting")
                    && is_component_api(target)));
    }
    if source_owner == Some("shared") {
        return target_owner == Some("shared");
    }
    if is_component_api(source) {
        return (matches!(source_owner, Some("scheduler" | "deployment_provider"))
            && control_plane_source(target) == Some("shared/java_text.rs"))
            || (source_owner == Some("runtime_config")
                && control_plane_source(target) == Some("core/observability/timer.rs"))
            || is_component_api(target)
                && matches!(
                    (source_owner, target_owner),
                    (Some("core"), Some("scheduler" | "deployment_provider"))
                        | (
                            Some("sync_queue" | "offload" | "forecasting"),
                            Some("scheduler")
                        )
                );
    }
    // Inline cfg(test) fault injection re-exports only this hook. Remove
    // this exception when those tests import the atomic writer directly.
    if kind == ImportKind::PubUse
        && control_plane_source(source) == Some("core/catalog/catalog.rs")
        && control_plane_source(target) == Some("shared/atomic_file.rs")
        && reference == "crate::atomic_file::test_hooks"
    {
        return true;
    }
    if matches!(target_owner, Some("core" | "bootstrap" | "shared" | "root"))
        && !is_component_api(target)
    {
        return application_edge_allowed(source, target, kind);
    }
    if kind == ImportKind::PubUse && target_owner.is_some() {
        return (source_owner == target_owner && is_component_api(target))
            || existing_module_reexport(source, target);
    }
    if is_component_api(target)
        && target_owner == Some("core")
        && (source_owner == Some("deployment_provider")
            || is_kubernetes_impl(source)
            || is_containerd_impl(source)
            || is_docker_impl(source))
    {
        return false;
    }
    target_owner.is_none()
        || is_component_api(target)
        // The provider-specific rules keep these existing facade callers explicit
        // while provisioning and admission move behind the shared contract.
        || (target_owner == Some("deployment_provider")
            && managed_provider_edge_allowed(source, target, kind))
        || source_owner == target_owner
        || existing_module_wiring(source, target)
        || matches!(
            (control_plane_source(source), control_plane_source(target)),
            (Some("core/http/api.rs"), Some("adapters/build_metadata/mod.rs" | "adapters/runtime_config/runtime_config.rs"))
            | (Some("core/catalog/catalog_coordinator.rs" | "bootstrap/state.rs"), Some("adapters/deployment_provider/managed.rs"))
            | (Some("bootstrap/state.rs"), Some("adapters/autoscaler/autoscaler.rs" | "adapters/autoscaler/scaling_metrics.rs"))
            | (Some("bootstrap/state.rs"), Some("adapters/scheduler/queue_metrics.rs"))
            | (Some("bootstrap/state.rs"), Some("adapters/runtime_config/runtime_config.rs"))
                | (
                    Some("adapters/scheduler/queue.rs"),
                    Some("adapters/sync_queue/sync_queue.rs")
                )
                | (
                    Some("core/http/api.rs" | "core/invocation/invocation.rs" | "bootstrap/state.rs"
                        | "core/invocation/retry_publication.rs"
                        | "adapters/p2p_discovery/p2p_node_collector.rs" | "adapters/concurrency_control/concurrency_governor.rs"
                        | "adapters/runtime_config/runtime_config.rs"),
                    Some("adapters/scheduler/queue.rs")
                )
                | (
                    Some("adapters/p2p_discovery/p2p_frame.rs"),
                    Some("adapters/deployment_provider/shared/child_process.rs")
                )
        )
}

// These paths are existing Rust export points. Re-exports do not grant any
// new caller access to the implementation files.
fn existing_module_reexport(source: &str, target: &str) -> bool {
    matches!(
        (control_plane_source(source), control_plane_source(target)),
        (
            Some("core/config/config.rs"),
            Some("adapters/forecasting/api.rs")
        ) | (
            Some("adapters/forecasting/forecasting.rs"),
            Some("adapters/forecasting/forecasting_service.rs")
        ) | (
            Some("adapters/offload/offload_epoch_lifecycle.rs"),
            Some(
                "adapters/offload/offload_epoch_service.rs"
                    | "adapters/offload/offload_round_inbox.rs"
                    | "adapters/offload/offload_route_view.rs"
            )
        ) | (
            Some("adapters/offload/offload_epoch_service.rs"),
            Some(
                "adapters/offload/offload_clock_health.rs"
                    | "adapters/offload/offload_legacy_schedule.rs"
                    | "adapters/offload/offload_prepare_service.rs"
                    | "adapters/offload/offload_scheduled_service.rs"
            )
        )
    )
}

// Composition and the remaining core adapters identified during the directory
// move. Keep this list file-scoped so new callers must use the module APIs.
fn existing_module_wiring(source: &str, target: &str) -> bool {
    matches!(
        (control_plane_source(source), control_plane_source(target)),
        (Some("core/config/config.rs"), Some("adapters/scheduler/external.rs"))
        | (Some("adapters/scheduler/scheduler_engine.rs" | "adapters/scheduler/queue.rs" | "core/config/config.rs"),
            Some("adapters/async_queue/strategy.rs" | "adapters/sync_queue/strategy.rs"))
            | (Some("bootstrap/state.rs"), Some("adapters/concurrency_control/concurrency_governor.rs"))
            | (Some("core/http/api.rs" | "bootstrap/state.rs"), Some(
                "adapters/forecasting/forecast_observations.rs" | "adapters/forecasting/forecast_oracle.rs"
            ))
            | (Some("bootstrap/state.rs" | "adapters/runtime_config/runtime_config.rs"), Some("adapters/forecasting/forecasting.rs"))
            | (Some("bootstrap/state.rs" | "adapters/forecasting/forecasting.rs"),
               Some("adapters/forecasting_wasm/forecasting_wasm.rs"))
            | (Some("core/invocation/invocation.rs"), Some("adapters/offload/offload_http.rs"))
            | (Some("core/http/api.rs" | "core/invocation/invocation.rs" | "bootstrap/state.rs"), Some("adapters/offload/offload_invocation.rs"))
            | (Some("core/http/api.rs"), Some("adapters/offload/offload_profile_http.rs"))
            | (Some("bootstrap/state.rs"), Some("adapters/offload/offload_epoch_input.rs" | "adapters/offload/offload_epoch_forecast.rs" | "adapters/offload/offload_settings.rs" | "adapters/offload/service_profiles.rs"))
            | (Some("bootstrap/server.rs"), Some("adapters/offload/offload_runtime.rs"))
            | (Some("bootstrap/server.rs"), Some("adapters/p2p_discovery/p2p_membership_runtime.rs"))
            | (Some("bootstrap/startup_input.rs"), Some("adapters/p2p_discovery/p2p_endpoint.rs" | "adapters/p2p_discovery/p2p_settings.rs"))
            | (Some("bootstrap/state.rs"), Some("adapters/p2p_discovery/p2p_messaging.rs"))
            // Inline integration fixtures exercise the backing stores.
            | (Some("adapters/forecasting/forecast_oracle.rs"), Some("adapters/offload/flow_units.rs"))
            | (Some("adapters/offload/offload_epoch_forecast.rs"), Some("adapters/forecasting/forecasting.rs"))
            | (Some("adapters/offload/offload_scheduled_service.rs"), Some("adapters/p2p_discovery/p2p_membership_service.rs"))
    )
}

// Shared leaves are available to implementation code. Existing reverse
// edges into application state are explicit until replaced by narrow views.
fn application_edge_allowed(source: &str, target: &str, kind: ImportKind) -> bool {
    let from = contract_owner(source);
    let to = contract_owner(target);
    if from == to || from == Some("root") {
        return true;
    }
    if kind == ImportKind::PubUse {
        return false;
    }
    if matches!(to, Some("shared" | "root")) || (from == Some("bootstrap") && to == Some("core")) {
        return true;
    }
    let pair = (control_plane_source(source), control_plane_source(target));
    matches!(
        pair,
        (
            Some("adapters/managed_deployment/http.rs"),
            Some(
                "bootstrap/state.rs"
                    | "core/http/api.rs"
                    | "core/observability/log_event.rs"
                    | "core/observability/replica_reads.rs"
            )
        ) | (
            Some(
                "core/http/api.rs"
                    | "core/http/management.rs"
                    | "adapters/autoscaler/autoscaler.rs"
            ),
            Some("bootstrap/state.rs")
        ) | (
            Some("adapters/runtime_config/runtime_config.rs"),
            Some("core/http/api.rs")
        ) | (
            Some(
                "adapters/autoscaler/autoscaler.rs"
                    | "adapters/autoscaler/scaling_metrics.rs"
                    | "adapters/autoscaler/scaling_observation.rs"
                    | "adapters/concurrency_control/concurrency_governor.rs"
                    | "adapters/scheduler/scheduler_engine.rs"
                    | "adapters/scheduler/queue.rs"
            ),
            Some("core/invocation/capacity.rs")
        ) | (
            Some(
                "adapters/autoscaler/autoscaler.rs"
                    | "adapters/offload/offload_epoch_input.rs"
                    | "adapters/p2p_discovery/p2p_node_collector.rs"
            ),
            Some("core/catalog/catalog.rs")
        ) | (
            Some("adapters/offload/epoch_host.rs" | "adapters/p2p_discovery/p2p_node_collector.rs"),
            Some("core/catalog/catalog_coordinator.rs")
        ) | (
            Some(
                "adapters/autoscaler/autoscaler.rs"
                    | "adapters/offload/offload_http.rs"
                    | "adapters/runtime_config/runtime_config.rs"
                    | "adapters/scheduler/queue.rs"
            ),
            Some("core/invocation/invocation.rs")
        ) | (
            Some(
                "adapters/autoscaler/autoscaler.rs"
                    | "adapters/autoscaler/scaling_metrics.rs"
                    | "adapters/concurrency_control/concurrency_governor.rs"
                    | "adapters/offload/epoch_host.rs"
            ),
            Some("core/catalog/registry.rs")
        ) | (
            Some(
                "adapters/offload/offload_epoch_input.rs"
                    | "adapters/p2p_discovery/p2p_node_collector.rs"
            ),
            Some("core/catalog/resolve.rs")
        ) | (
            Some(
                "adapters/concurrency_control/concurrency_governor.rs"
                    | "adapters/scheduler/scheduler_engine.rs"
                    | "adapters/scheduler/queue.rs"
                    | "adapters/runtime_config/runtime_config.rs"
            ),
            Some("core/observability/timer.rs")
        ) | (
            Some("adapters/scheduler/queue.rs"),
            Some("core/observability/log_event.rs")
        ) | (_, Some("core/config/config.rs"))
    )
}

fn is_named_application_module(path: &str, names: &[&str]) -> bool {
    if is_component_api(path) {
        return contract_owner(path) == Some("forecasting") && names.contains(&"forecasting_holt");
    }
    is_production_module(path) && names.contains(&file_stem(path))
}

fn source_matches(rule: RuleId, path: &str) -> bool {
    match rule {
        RuleId::RuntimeToKubernetes => is_production_module(path) && !is_kubernetes_impl(path),
        RuleId::KubernetesToApplication => is_kubernetes_impl(path) || is_managed_facade(path),
        RuleId::CatalogToOrchestration => {
            is_production_module(path) && file_stem(path) == "catalog"
        }
        RuleId::HttpPoolToApplication => {
            is_production_module(path) && file_stem(path) == "http_pool"
        }
        RuleId::LocalProviderBoundary | RuleId::ModuleContractBoundary => {
            is_production_module(path)
        }
        RuleId::ConcurrencyPolicyBoundary => {
            is_named_application_module(path, &["capacity", "concurrency_control"])
        }
        RuleId::AuctionStateBoundary => {
            is_named_application_module(path, &["offload_auction_state"])
        }
        RuleId::AuctionInboxBoundary => is_named_application_module(path, &["offload_round_inbox"]),
        RuleId::P2pTransportBoundary => is_named_application_module(path, &["p2p_transport"]),
        RuleId::NumericLeafBoundary => is_named_application_module(
            path,
            &[
                "catalog_codec",
                "delivery_body_cache",
                "flow_units",
                "forecast_model",
                "forecasting_holt",
                "invocation_input",
                "offload_auction_memory",
                "offload_bids",
                "offload_solver",
                "scaling_decision",
            ],
        ),
    }
}

fn target_matches(rule: RuleId, path: &str) -> bool {
    match rule {
        RuleId::RuntimeToKubernetes => is_kubernetes_impl(path),
        RuleId::KubernetesToApplication => {
            is_named_application_module(path, API_STATE_COORDINATION)
        }
        RuleId::CatalogToOrchestration | RuleId::HttpPoolToApplication => {
            is_named_application_module(path, ORCHESTRATION_AND_API) || is_kubernetes_impl(path)
        }
        RuleId::LocalProviderBoundary
        | RuleId::NumericLeafBoundary
        | RuleId::ModuleContractBoundary => is_production_module(path),
        RuleId::AuctionStateBoundary => {
            is_production_module(path)
                && !is_named_application_module(
                    path,
                    &[
                        "java_text",
                        "offload_auction_memory",
                        "offload_auction_state",
                        "offload_bids",
                        "offload_solver",
                    ],
                )
        }
        RuleId::AuctionInboxBoundary => {
            is_production_module(path)
                && !is_named_application_module(
                    path,
                    &["offload_auction_codec", "offload_round_inbox"],
                )
        }
        RuleId::P2pTransportBoundary => {
            is_production_module(path)
                && !is_named_application_module(path, &["p2p_frame", "p2p_transport"])
        }
        RuleId::ConcurrencyPolicyBoundary => {
            is_named_application_module(path, ORCHESTRATION_AND_API)
        }
    }
}

/// `lib.rs` may structurally declare provider modules. Re-exports hide their
/// origin from downstream reference extraction and are forbidden. Any other
/// syntax from any runtime module is forbidden.
fn kind_allowed(rule: RuleId, source: &str, kind: ImportKind) -> bool {
    match rule {
        RuleId::RuntimeToKubernetes => file_stem(source) == "lib" && kind == ImportKind::Mod,
        RuleId::KubernetesToApplication
        | RuleId::CatalogToOrchestration
        | RuleId::HttpPoolToApplication
        | RuleId::LocalProviderBoundary
        | RuleId::ConcurrencyPolicyBoundary
        | RuleId::NumericLeafBoundary
        | RuleId::AuctionStateBoundary
        | RuleId::AuctionInboxBoundary
        | RuleId::P2pTransportBoundary
        | RuleId::ModuleContractBoundary => false,
    }
}

/// Only the owners that compose, serialize lifecycle or dispatch attempts may
/// reference a concrete provider facade. Application state and the serialized
/// coordinator reach containerd through private imports of its facade.
fn managed_provider_edge_allowed(source: &str, target: &str, kind: ImportKind) -> bool {
    if is_managed_facade(source) {
        return matches!(
            file_stem(target),
            "kubernetes_provider" | "docker_lifecycle"
        ) && matches!(kind, ImportKind::Use | ImportKind::PathReference);
    }
    matches!(
        (file_stem(source), file_stem(target), kind),
        (
            "state" | "catalog_coordinator" | "invocation",
            "containerd_lifecycle",
            ImportKind::Use
        ) | (
            "state" | "catalog_coordinator" | "invocation",
            "kubernetes_provider" | "docker_lifecycle",
            ImportKind::Use | ImportKind::PathReference
        )
    )
}

fn is_docker_impl(path: &str) -> bool {
    belongs_to_provider(path, "container")
        || is_production_module(path)
            && matches!(
                file_stem(path),
                "cgroup_usage"
                    | "cli_command"
                    | "cli_container"
                    | "container_cleanup"
                    | "container_names"
                    | "container_one_shot"
                    | "container_ports"
                    | "container_readiness"
                    | "docker_engine"
                    | "docker_lifecycle"
                    | "docker_provider"
                    | "docker_runtime"
            )
}

fn is_containerd_impl(path: &str) -> bool {
    belongs_to_provider(path, "containerd")
        || (is_production_module(path) && file_stem(path).starts_with("containerd_"))
}

fn local_provider_edge_forbidden(source: &str, target: &str, kind: ImportKind) -> bool {
    if is_managed_facade(source) && file_stem(target) == "catalog" {
        return true;
    }
    let leaf_dependency = match file_stem(source) {
        "containerd_cni_attachment" => Some("atomic_file"),
        "containerd_recovery" => Some("deployment_result"),
        _ => None,
    };
    if let Some(dependency) = leaf_dependency {
        return source != target
            && file_stem(target) != dependency
            && !(dependency == "deployment_result"
                && ((is_component_api(target)
                    && contract_owner(target) == Some("deployment_provider"))
                    || control_plane_source(target)
                        == Some("adapters/deployment_provider/containerd/provider_contract.rs")));
    }
    if file_stem(source) == "containerd_lifecycle"
        && matches!(
            file_stem(target),
            "container_ports" | "container_readiness" | "container_one_shot"
        )
        && matches!(kind, ImportKind::Use | ImportKind::PathReference)
    {
        return false;
    }
    let source_docker = is_docker_impl(source);
    let source_containerd = is_containerd_impl(source);
    let target_docker = is_docker_impl(target);
    let target_containerd = is_containerd_impl(target);
    if source_docker || source_containerd {
        return is_named_application_module(target, API_STATE_COORDINATION)
            || file_stem(target) == "catalog"
            || (source_docker && target_containerd)
            || (source_containerd && target_docker && file_stem(target) != "cli_command");
    }
    (target_docker || target_containerd)
        && !(file_stem(source) == "lib" && kind == ImportKind::Mod)
        && !managed_provider_edge_allowed(source, target, kind)
}

fn numeric_leaf_edge_allowed(source: &str, target: &str) -> bool {
    source == target
        || (file_stem(source) == "forecast_model"
            && is_component_api(target)
            && contract_owner(target) == Some("forecasting"))
        || (is_component_api(source)
            && contract_owner(source) == Some("forecasting")
            && is_component_api(target)
            && contract_owner(target) == Some("scheduler"))
        || (file_stem(source) == "scaling_decision"
            && is_component_api(target)
            && contract_owner(target) == Some("autoscaler"))
        || matches!(
            (file_stem(source), file_stem(target)),
            (
                "catalog_codec",
                "bounded_json" | "catalog" | "java_text" | "resolve"
            ) | ("forecast_model", "forecasting_holt")
                | ("invocation_input", "config")
                | ("offload_solver" | "scaling_decision", "java_text")
                | ("scaling_decision", "spring_number")
        )
}

/// One source-visible dependency that violates a selected rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub rule: RuleId,
    pub source: String,
    pub target: String,
    pub referenced_path: String,
    pub line: usize,
    pub kind: ImportKind,
}

/// Per-rule result, including whether the selector matched anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleReport {
    pub rule: RuleId,
    pub matched_sources: usize,
    pub violations: Vec<Violation>,
}

/// One non-fatal diagnostic retained for the report. It is not a claim that the
/// diagnostic is harmless.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticSample {
    pub source: String,
    pub line: Option<usize>,
    pub kind: String,
    pub subject: Option<String>,
    pub detail: Option<String>,
}

/// Extraction diagnostics, grouped and sampled. Fatal diagnostics also appear
/// in [`Evaluation::fatal`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticsReport {
    pub total: usize,
    pub by_kind: BTreeMap<String, usize>,
    pub samples: Vec<DiagnosticSample>,
    /// True when non-fatal diagnostics remain. The check does not claim those
    /// references are clean.
    pub other_diagnostics_unverified: bool,
}

/// The complete result of evaluating the selected source rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evaluation {
    pub root: PathBuf,
    pub rules: Vec<RuleReport>,
    /// Rule-selection and extraction failures that make the verdict invalid.
    pub fatal: Vec<String>,
    pub diagnostics: DiagnosticsReport,
}

impl Evaluation {
    /// Passes only when extraction produced no fatal condition and every rule
    /// found zero violations.
    #[must_use]
    pub fn passed(&self) -> bool {
        self.fatal.is_empty() && self.rules.iter().all(|rule| rule.violations.is_empty())
    }

    /// Returns every violation in rule order.
    pub fn violations(&self) -> impl Iterator<Item = &Violation> {
        self.rules.iter().flat_map(|rule| rule.violations.iter())
    }
}

fn is_explicit_internal(path: &str) -> bool {
    path.starts_with("crate::") || path.starts_with("super::") || path.starts_with("self::")
}

fn is_fatal(diagnostic: &ExtractionDiagnostic) -> bool {
    match diagnostic.kind() {
        ExtractionDiagnosticKind::ReadFile
        | ExtractionDiagnosticKind::ParseFile
        | ExtractionDiagnosticKind::MissingModule
        | ExtractionDiagnosticKind::AmbiguousModule
        | ExtractionDiagnosticKind::ModuleCycle
        | ExtractionDiagnosticKind::InvalidPathAttribute
        | ExtractionDiagnosticKind::AmbiguousReference => true,
        ExtractionDiagnosticKind::UnknownReference => {
            diagnostic.subject().is_some_and(is_explicit_internal)
        }
        _ => false,
    }
}

fn diagnostic_line(diagnostic: &ExtractionDiagnostic) -> String {
    match diagnostic.line() {
        Some(line) => format!("{}:{}", diagnostic.source(), line),
        None => diagnostic.source().to_owned(),
    }
}

fn summarize_diagnostics(
    diagnostics: &[ExtractionDiagnostic],
    fatal: &mut Vec<String>,
) -> DiagnosticsReport {
    let mut by_kind = BTreeMap::new();
    let mut samples = Vec::new();
    let mut other_diagnostics_unverified = false;

    for diagnostic in diagnostics {
        *by_kind
            .entry(diagnostic.kind().as_str().to_owned())
            .or_insert(0) += 1;
        if is_fatal(diagnostic) {
            let subject = diagnostic.subject().unwrap_or("");
            fatal.push(format!(
                "{}: {} {}",
                diagnostic_line(diagnostic),
                diagnostic.kind().as_str(),
                subject
            ));
        } else {
            other_diagnostics_unverified = true;
            if samples.len() < 20 {
                samples.push(DiagnosticSample {
                    source: diagnostic.source().to_owned(),
                    line: diagnostic.line(),
                    kind: diagnostic.kind().as_str().to_owned(),
                    subject: diagnostic.subject().map(str::to_owned),
                    detail: diagnostic.detail().map(str::to_owned),
                });
            }
        }
    }

    DiagnosticsReport {
        total: diagnostics.len(),
        by_kind,
        samples,
        other_diagnostics_unverified,
    }
}

/// Keep the same ownership rules for code compiled by the host and code in
/// standalone crates. Report violations against the original physical paths.
fn owner_path(path: &str) -> std::borrow::Cow<'_, str> {
    // Map host-bound sources to the same logical paths used by rule fixtures.
    for (directory, component) in [
        (
            "platform/control-plane/core/core-services/src/catalog/",
            "catalog",
        ),
        (
            "platform/control-plane/core/execution-runtime/src/invocation/",
            "invocation",
        ),
        ("platform/control-plane/core/metrics/src/", "observability"),
        ("platform/control-plane/core/http/src/", "http"),
    ] {
        if let Some(file) = path.strip_prefix(directory) {
            return format!("src/core/{component}/{file}").into();
        }
    }
    // Standalone rule fixtures model the same owners under src/modules.
    if let Some(relative) = path.strip_prefix("src/modules/") {
        if let Some(file) = relative.strip_prefix("execution_runtime/") {
            return format!("src/adapters/scheduler/{file}").into();
        }
        return format!("src/adapters/{relative}").into();
    }
    let Some((id, file)) = path
        .strip_prefix("platform/modules/")
        .and_then(|s| s.split_once('/'))
    else {
        return path.into();
    };
    let file = match file {
        // Preserve the names of the reviewed host adapters in the rule set.
        "src/host/runtime.rs" if id == "p2p-discovery" => "p2p_membership_runtime.rs",
        "src/host/p2p_node_collector.rs" if id == "p2p-discovery" => "p2p_node_collector.rs",
        "src/worker.rs" if id == "autoscaler" => "autoscaler.rs",
        "src/governor.rs" if id == "concurrency-control" => "concurrency_governor.rs",
        "src/direct.rs" if id == "build-metadata" => "mod.rs",
        "src/direct.rs" if id == "forecasting-wasm" => "forecasting_wasm.rs",
        "api/mod.rs" if id.ends_with("-deployment-provider") => "provider_contract.rs",
        "api/mod.rs" => "api.rs",
        _ => match file.strip_prefix("src/") {
            Some(file) => file,
            None => return path.into(),
        },
    };
    let owner = match id.strip_suffix("-deployment-provider") {
        Some(backend) => format!("deployment_provider/{backend}"),
        None => id.replace('-', "_"),
    };
    format!("platform/control-plane/app/src/adapters/{owner}/{file}").into()
}

/// Explicit binding points from the binary composition root into each
/// provider or algorithm. This does not allow access from application code.
fn composed_import(source: &str, target: &str, kind: ImportKind) -> bool {
    kind == ImportKind::Use
        && control_plane_source(source) == Some("lib.rs")
        && matches!(
            control_plane_source(target),
            Some(
                "adapters/autoscaler/scaling_decision.rs"
                    | "adapters/autoscaler/scaling_observation.rs"
                    | "adapters/forecasting/forecast_model.rs"
                    | "adapters/forecasting/forecast_observations.rs"
                    | "adapters/forecasting/forecast_oracle.rs"
                    | "adapters/offload/host.rs"
                    | "adapters/deployment_provider/container/container_names.rs"
                    | "adapters/deployment_provider/containerd/containerd_recovery.rs"
                    | "adapters/deployment_provider/k8s/kubernetes_resources.rs"
            )
        )
}

/// Extracts the project at `root` and evaluates `rules`.
///
/// Test, example and benchmark targets are included so extraction diagnostics
/// are surfaced. Every production source requires an owner.
pub fn evaluate(root: &Path, rules: &[RuleId]) -> Result<Evaluation, ArchUnitError> {
    let project = locate_project_from(&ProjectLocator::from_path(root))?;
    let options = SourceOptions::new().with_dev_targets(true);
    let sources = enumerate_source_files(&project, options)?;
    let extraction: DependencyExtraction = extract_dependencies(&project, options)?;

    let mut reports = Vec::with_capacity(rules.len());
    let mut fatal = Vec::new();

    if rules.is_empty() {
        fatal.push("no rules selected".to_owned());
    }
    for source in &sources {
        let path = owner_path(source.identifier());
        if control_plane_source(&path).is_some() && !is_production_module(&path) {
            fatal.push(format!(
                "unsupported nested source layout: {} (register the owning component before relocating)",
                source.identifier()
            ));
        }
    }

    for &rule in rules {
        let matched_sources = sources
            .iter()
            .filter(|source| source_matches(rule, &owner_path(source.identifier())))
            .count();
        if matched_sources == 0 {
            fatal.push(format!("rule {} matched no source files", rule.as_str()));
        }

        let mut violations = Vec::new();
        for reference in extraction.references() {
            let Some(target) = reference.internal_target() else {
                continue;
            };
            let source_file = owner_path(reference.source());
            let target_file = owner_path(target);
            let (source, destination) = (source_file.as_ref(), target_file.as_ref());
            if composed_import(source, destination, reference.kind())
                || !source_matches(rule, source)
                || !target_matches(rule, destination)
                || kind_allowed(rule, source, reference.kind())
                || (rule == RuleId::RuntimeToKubernetes
                    && managed_provider_edge_allowed(source, destination, reference.kind()))
                || (rule == RuleId::LocalProviderBoundary
                    && !local_provider_edge_forbidden(source, destination, reference.kind()))
                || (rule == RuleId::ConcurrencyPolicyBoundary
                    && (source == destination
                        || (file_stem(source) == "capacity"
                            && !matches!(
                                file_stem(destination),
                                "concurrency_control" | "concurrency_governor"
                            ))))
                || (rule == RuleId::ModuleContractBoundary
                    && contract_edge_allowed(
                        source,
                        destination,
                        reference.kind(),
                        reference.referenced_path(),
                    ))
                || (rule == RuleId::NumericLeafBoundary
                    && numeric_leaf_edge_allowed(source, destination))
            {
                continue;
            }
            violations.push(Violation {
                rule,
                source: reference.source().to_owned(),
                target: target.to_owned(),
                referenced_path: reference.referenced_path().to_owned(),
                line: reference.line(),
                kind: reference.kind(),
            });
        }

        reports.push(RuleReport {
            rule,
            matched_sources,
            violations,
        });
    }

    let diagnostics = summarize_diagnostics(extraction.diagnostics(), &mut fatal);
    Ok(Evaluation {
        root: root.to_path_buf(),
        rules: reports,
        fatal,
        diagnostics,
    })
}

#[cfg(test)]
mod ownership_tests {
    use super::*;
    #[test]
    fn production_files_must_have_a_registered_home() {
        for file in [
            "lib.rs",
            "main.rs",
            "core/api.rs",
            "core/catalog/catalog.rs",
            "core/http/api.rs",
            "bootstrap/state.rs",
            "shared/body_buffer.rs",
            "adapters/scheduler/queue.rs",
        ] {
            let path = format!("platform/control-plane/app/src/{file}");
            assert!(is_production_module(&path), "{file}");
            assert!(contract_owner(&path).is_some(), "{file}");
        }
        for file in [
            "forgotten.rs",
            "core/other/stray.rs",
            "core/stray.rs",
            "adapters/unknown/api.rs",
            "shared/unknown/stray.rs",
        ] {
            assert!(
                !is_production_module(&format!("platform/control-plane/app/src/{file}")),
                "{file}"
            );
        }
        assert!(!is_component_api("src/core/http/api.rs"));
        assert!(is_component_api("src/core/api.rs"));
        let api = owner_path("platform/modules/managed-deployment/api/mod.rs");
        let handler = owner_path("platform/modules/managed-deployment/src/http.rs");
        assert!(is_component_api(&api));
        assert!(!is_component_api(&handler));
        assert_eq!(contract_owner(&api), Some("managed_deployment"));
        assert_eq!(contract_owner(&api), contract_owner(&handler));
    }

    #[test]
    fn host_mounts_the_managed_router_without_reaching_into_handlers() {
        let host = "src/core/http/api.rs";
        let handler = "src/adapters/managed_deployment/http.rs";
        let allows = |name| contract_edge_allowed(host, handler, ImportKind::PathReference, name);
        assert!(allows("managed_deployment::routes"));
        assert!(!allows("managed_deployment::set_replicas"));
        assert!(!contract_edge_allowed(
            handler,
            "src/core/catalog/catalog.rs",
            ImportKind::Use,
            "crate::catalog::Catalog"
        ));
    }

    #[test]
    fn only_the_catalog_fault_hook_can_be_reexported() {
        let allows = |name| {
            contract_edge_allowed(
                "src/core/catalog/catalog.rs",
                "src/shared/atomic_file.rs",
                ImportKind::PubUse,
                name,
            )
        };
        assert!(allows("crate::atomic_file::test_hooks"));
        assert!(!allows("crate::atomic_file::replace"));
    }

    #[test]
    fn cli_and_server_cannot_import_each_other_even_within_one_owner() {
        let cli = "src/adapters/offload/cli/command.rs";
        let server = "src/adapters/offload/api.rs";
        for kind in [ImportKind::Mod, ImportKind::Use, ImportKind::PubUse] {
            for (from, to) in [
                (cli, server),
                (server, cli),
                ("src/lib.rs", cli),
                (cli, "src/adapters/forecasting/cli/command.rs"),
            ] {
                assert!(!contract_edge_allowed(from, to, kind, ""), "{from} -> {to}");
            }
        }
    }

    #[test]
    fn nested_sources_do_not_bypass_the_contract() {
        let allows = |from: &str, to: &str| {
            contract_edge_allowed(
                &format!("src/{from}"),
                &format!("src/{to}"),
                ImportKind::Use,
                "",
            )
        };
        assert!(allows("core/http/api.rs", "bootstrap/state.rs"));
        assert!(allows("core/catalog/catalog.rs", "shared/atomic_file.rs"));
        assert!(!allows("shared/atomic_file.rs", "core/catalog/catalog.rs"));
        assert!(!allows("core/catalog/catalog.rs", "bootstrap/server.rs"));
        assert!(!allows(
            "adapters/offload/new.rs",
            "core/invocation/invocation.rs"
        ));
        assert!(!allows(
            "core/config/config.rs",
            "adapters/offload/offload_http.rs"
        ));
        assert!(!allows(
            "core/http/api.rs",
            "adapters/deployment_provider/container/docker_engine.rs"
        ));
        assert!(allows("core/http/api.rs", "adapters/scheduler/queue.rs"));
        assert!(allows(
            "core/invocation/invocation.rs",
            "adapters/scheduler/queue.rs"
        ));
        assert!(allows(
            "core/invocation/retry_publication.rs",
            "adapters/scheduler/queue.rs"
        ));
        assert!(!allows(
            "core/invocation/retry_state.rs",
            "adapters/scheduler/queue.rs"
        ));
        // A module's metrics reach the endpoint through the composed list only.
        for source in [
            "adapters/autoscaler/scaling_metrics.rs",
            "adapters/scheduler/queue_metrics.rs",
            "adapters/runtime_config/runtime_config.rs",
        ] {
            assert!(allows("bootstrap/state.rs", source));
            assert!(!allows("core/http/management.rs", source));
        }
        assert!(!allows(
            "adapters/autoscaler/scaling_metrics.rs",
            "bootstrap/state.rs"
        ));
    }
}
