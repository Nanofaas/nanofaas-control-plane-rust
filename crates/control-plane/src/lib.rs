#[path = "core/http/api.rs"]
pub mod api;
#[path = "shared/atomic_file.rs"]
mod atomic_file;
#[path = "shared/body_buffer.rs"]
mod body_buffer;
#[path = "shared/boot_duration.rs"]
pub(crate) mod boot_duration;
#[path = "shared/bounded_json.rs"]
mod bounded_json;
#[cfg(external_queue)]
#[path = "modules/execution_runtime/external.rs"]
mod external_queue;
#[cfg(feature = "build-metadata")]
#[cfg(composed_modules)]
pub use nanofaas_build_metadata as build_metadata;
#[cfg(all(feature = "build-metadata", not(composed_modules)))]
#[path = "../../../platform/modules/build-metadata/src/direct.rs"]
pub mod build_metadata;
#[path = "shared/caffeine_expiry.rs"]
pub(crate) mod caffeine_expiry;
#[path = "core/invocation/capacity.rs"]
pub(crate) mod capacity;
#[path = "core/catalog/catalog.rs"]
pub(crate) mod catalog;
#[path = "core/catalog/catalog_codec.rs"]
mod catalog_codec;
#[path = "core/catalog/catalog_coordinator.rs"]
pub(crate) mod catalog_coordinator;
#[cfg(any(
    feature = "k8s-deployment-provider",
    all(unix, feature = "container-deployment-provider"),
    all(unix, feature = "containerd-backend"),
    all(test, unix, feature = "p2p-discovery")
))]
#[path = "modules/deployment_provider/shared/child_process.rs"]
mod child_process;
#[cfg(all(
    unix,
    any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    )
))]
#[path = "modules/deployment_provider/shared/cli_command.rs"]
mod cli_command;
#[cfg(all(
    test,
    unix,
    any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-deployment-provider"
    )
))]
#[path = "../tests/support/cli_command.rs"]
mod cli_command_tests;
#[cfg(all(test, unix, feature = "container-deployment-provider"))]
#[path = "../tests/support/cli_container.rs"]
mod cli_container_tests;
#[path = "core/config/config.rs"]
pub mod config;
#[cfg(all(unix, feature = "containerd-backend"))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/containerd-deployment-provider/src/containerd_cni.rs"]
mod containerd_cni;
#[cfg(all(unix, feature = "containerd-backend"))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/containerd-deployment-provider/src/containerd_cni_attachment.rs"]
mod containerd_cni_attachment;
#[cfg(all(
    test,
    feature = "containerd-backend",
    target_os = "linux",
    composed_modules
))]
use nanofaas_containerd_deployment_provider::containerd_cni_attachment;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/containerd-deployment-provider/src/containerd_cni_lifecycle.rs"]
mod containerd_cni_lifecycle;
#[cfg(all(
    test,
    feature = "containerd-backend",
    target_os = "linux",
    composed_modules
))]
use nanofaas_containerd_deployment_provider::containerd_cni_lifecycle;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/containerd-deployment-provider/src/containerd_lifecycle.rs"]
mod containerd_lifecycle;
#[cfg(all(feature = "containerd-backend", target_os = "linux", composed_modules))]
use nanofaas_containerd_deployment_provider::containerd_lifecycle;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/containerd-deployment-provider/src/containerd_replica.rs"]
mod containerd_replica;
#[cfg(all(
    test,
    feature = "containerd-backend",
    target_os = "linux",
    composed_modules
))]
use nanofaas_containerd_deployment_provider::containerd_replica;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/containerd-deployment-provider/src/containerd_resources.rs"]
mod containerd_resources;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[path = "modules/deployment_provider/containerd/traits.rs"]
mod containerd_traits;
#[path = "core/transport/delivery_body_cache.rs"]
mod delivery_body_cache;
#[cfg(all(feature = "containerd-backend", not(target_os = "linux")))]
compile_error!("containerd-backend requires a Linux target");
#[path = "core/api.rs"]
mod core_api;
#[path = "modules/deployment_provider/api.rs"]
mod deployment_result;
#[path = "modules/execution_runtime/api.rs"]
mod execution_runtime_api;
#[path = "shared/generation.rs"]
mod generation;
#[path = "core/invocation/idempotency.rs"]
pub(crate) mod idempotency;
#[path = "core/invocation/invocation.rs"]
pub mod invocation;
#[path = "core/invocation/invocation_input.rs"]
mod invocation_input;
#[path = "shared/java_text.rs"]
mod java_text;
#[path = "core/observability/log_event.rs"]
mod log_event;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
#[path = "modules/deployment_provider/managed.rs"]
mod managed_deployment;
#[path = "core/http/management.rs"]
pub mod management;
#[path = "core/http/openapi.rs"]
pub mod openapi;
#[path = "core/invocation/rate.rs"]
pub(crate) mod rate;
#[path = "core/catalog/registry.rs"]
pub mod registry;
#[path = "core/catalog/resolve.rs"]
pub mod resolve;
#[path = "core/invocation/retry.rs"]
pub mod retry;
#[path = "bootstrap/server.rs"]
pub mod server;
#[path = "shared/spring_number.rs"]
pub(crate) mod spring_number;
#[path = "bootstrap/startup_input.rs"]
pub mod startup_input;
#[path = "bootstrap/state.rs"]
pub mod state;
#[path = "core/transport/text_charset.rs"]
pub(crate) mod text_charset;
#[path = "core/observability/timer.rs"]
pub(crate) mod timer;
#[path = "shared/utc_time.rs"]
mod utc_time;

pub use api::router;
pub use config::{Config, ConfigError};
pub use invocation::InvocationSnapshot;
pub use management::management_router;
pub use registry::RegistryStats;
pub use server::{bind_listeners, serve_with_shutdown};
pub use state::{AppState, AppStateError};

#[path = "core/transport/http_pool.rs"]
pub(crate) mod http_pool;

#[cfg(all(feature = "concurrency-control", not(composed_modules)))]
#[path = "../../../platform/modules/concurrency-control/src/host.rs"]
mod concurrency_control;
#[cfg(all(feature = "concurrency-control", composed_modules))]
use nanofaas_concurrency_control as concurrency_control;

#[cfg(feature = "concurrency-control")]
#[path = "modules/concurrency_control/concurrency_governor.rs"]
mod concurrency_governor;

#[path = "core/invocation/admission.rs"]
mod admission;
mod offload_api {
    pub(crate) use crate::admission::OffloadTrigger;
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    pub(crate) use crate::forwarding::*;
}
#[cfg(all(
    not(composed_modules),
    any(feature = "ordinary-offload-preview", offload_profiles)
))]
#[path = "../../../platform/modules/offload/src/host.rs"]
mod offload_module;
#[cfg(all(composed_modules, feature = "offload"))]
use nanofaas_offload as offload_module;
#[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
#[path = "modules/offload/api.rs"]
mod forwarding;
#[cfg(feature = "runtime-config")]
#[path = "modules/runtime_config/runtime_config.rs"]
mod runtime_config;
#[cfg(all(feature = "runtime-config", not(composed_modules)))]
#[path = "../../../platform/modules/runtime-config/src/host.rs"]
mod runtime_config_module;
#[cfg(all(feature = "runtime-config", composed_modules))]
use nanofaas_runtime_config as runtime_config_module;
#[cfg(feature = "runtime-config")]
use runtime_config_module::api as runtime_config_api;

#[cfg(all(feature = "forecasting", not(composed_modules)))]
#[path = "../../../platform/modules/forecasting/src/host.rs"]
mod forecasting_module;
#[cfg(all(test, feature = "forecasting", feature = "forecasting-wasm"))]
use forecasting_module::forecast_model;
#[cfg(feature = "forecasting")]
use forecasting_module::{forecast_observations, forecast_oracle};
#[cfg(all(feature = "forecasting", composed_modules))]
use nanofaas_forecasting as forecasting_module;
#[cfg(all(test, feature = "forecasting", feature = "forecasting-wasm"))]
#[path = "../../../platform/modules/forecasting/tests/support/forecasting_holt_sweep.rs"]
mod holt_wasm_parity;
#[cfg(all(
    test,
    feature = "forecasting",
    any(feature = "offload", offload_one_shot)
))]
#[path = "../../../platform/modules/forecasting/tests/support/one_shot_grid.rs"]
mod one_shot_grid;

#[cfg(feature = "forecasting")]
#[path = "modules/forecasting/forecasting.rs"]
mod forecasting;

#[cfg(all(feature = "forecasting-wasm", not(composed_modules)))]
#[path = "../../../platform/modules/forecasting-wasm/src/direct.rs"]
pub(crate) mod forecasting_wasm;
#[cfg(all(composed_modules, feature = "forecasting-wasm"))]
pub(crate) use nanofaas_forecasting_wasm::server as forecasting_wasm;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/offload/src/flow_units.rs"]
mod flow_units;
#[cfg(all(
    composed_modules,
    any(offload_one_shot, all(test, feature = "offload"))
))]
use offload_module::flow_units;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/offload/src/offload_solver.rs"]
mod offload_solver;
#[cfg(all(
    composed_modules,
    any(offload_one_shot, all(test, feature = "offload"))
))]
use offload_module::offload_solver;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/offload/src/offload_bids.rs"]
mod offload_bids;
#[cfg(all(
    composed_modules,
    any(offload_one_shot, all(test, feature = "offload"))
))]
use offload_module::offload_bids;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_auction_memory.rs"]
mod offload_auction_memory;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_auction_state.rs"]
mod offload_auction_state;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_auction_state;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_auction_codec.rs"]
mod offload_auction_codec;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_auction_codec;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_round_inbox.rs"]
mod offload_round_inbox;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_round_inbox;

#[cfg(all(
    unix,
    any(
        offload_one_shot,
        all(test, feature = "offload", feature = "forecasting", offload_profiles)
    )
))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/offload/src/offload_inbound.rs"]
mod offload_inbound;
#[cfg(all(
    unix,
    any(
        offload_one_shot,
        all(test, feature = "offload", feature = "forecasting", offload_profiles)
    )
))]
#[cfg(composed_modules)]
use nanofaas_offload::offload_inbound;

#[cfg(all(offload_one_shot, not(composed_modules)))]
#[path = "../../../platform/modules/offload/src/offload_route_view.rs"]
mod offload_route_view;
#[cfg(all(offload_one_shot, composed_modules))]
use nanofaas_offload::offload_route_view;
#[cfg(all(test, offload_one_shot))]
#[path = "../../../platform/modules/offload/tests/support/offload_route_view.rs"]
mod offload_route_view_tests;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_coordinator.rs"]
mod offload_coordinator;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_coordinator;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_readiness.rs"]
mod offload_readiness;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_readiness;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_routing_plan.rs"]
mod offload_routing_plan;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_routing_plan;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_router.rs"]
mod offload_router;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_router;

#[cfg(all(offload_one_shot, any(not(composed_modules), test)))]
#[path = "../../../platform/modules/offload/src/offload_clock_health.rs"]
mod offload_clock_health;
#[cfg(all(offload_one_shot, composed_modules, not(test)))]
use nanofaas_offload::offload_clock_health;
#[cfg(all(offload_one_shot, any(not(composed_modules), test)))]
#[path = "../../../platform/modules/offload/src/offload_epoch_events.rs"]
mod offload_epoch_events;
#[cfg(all(offload_one_shot, composed_modules, not(test)))]
use nanofaas_offload::offload_epoch_events;
#[cfg(all(offload_one_shot, any(not(composed_modules), test)))]
#[path = "../../../platform/modules/offload/src/offload_initiation_codec.rs"]
mod offload_initiation_codec;
#[cfg(all(offload_one_shot, composed_modules, not(test)))]
use nanofaas_offload::offload_initiation_codec;
#[cfg(all(offload_one_shot, any(not(composed_modules), test)))]
#[path = "../../../platform/modules/offload/src/offload_actuation.rs"]
mod offload_actuation;
#[cfg(all(offload_one_shot, composed_modules, not(test)))]
use nanofaas_offload::offload_actuation;
#[cfg(all(offload_one_shot, any(not(composed_modules), test)))]
#[path = "../../../platform/modules/offload/src/offload_epoch_lifecycle.rs"]
mod offload_epoch_lifecycle;
#[cfg(all(offload_one_shot, composed_modules, not(test)))]
use nanofaas_offload::offload_epoch_lifecycle;
#[cfg(offload_one_shot)]
#[path = "modules/offload/epoch_host.rs"]
mod epoch_host;

#[cfg(all(composed_modules, feature = "p2p-discovery"))]
pub use nanofaas_p2p_discovery::api as p2p_discovery_contract;

#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_admin_settings.rs"]
mod p2p_admin_settings;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_admin_settings;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/api.rs"]
mod p2p_api;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_api;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_application_envelope.rs"]
mod p2p_application_envelope;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_application_requests.rs"]
mod p2p_application_requests;
#[cfg(all(
    feature = "p2p-membership-preview",
    composed_modules,
    not(test),
    offload_one_shot
))]
use nanofaas_p2p_discovery::p2p_application_requests;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_bootstrap_policy.rs"]
mod p2p_bootstrap_policy;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_bootstrap_policy;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_endpoint.rs"]
mod p2p_endpoint;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_endpoint;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_failure_probe.rs"]
mod p2p_failure_probe;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_failure_relay.rs"]
mod p2p_failure_relay;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_file_format.rs"]
mod p2p_file_format;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_file_format;
#[cfg(all(
    test,
    feature = "p2p-membership-preview",
    any(
        feature = "k8s-deployment-provider",
        all(unix, feature = "container-deployment-provider"),
        all(unix, feature = "containerd-backend")
    )
))]
#[path = "../../../platform/modules/p2p-discovery/tests/support/p2p_frame.rs"]
mod p2p_frame;
#[cfg(all(
    feature = "p2p-membership-preview",
    any(test, not(composed_modules)),
    any(
        not(test),
        not(any(
            feature = "k8s-deployment-provider",
            all(unix, feature = "container-deployment-provider"),
            all(unix, feature = "containerd-backend")
        ))
    )
))]
use nanofaas_scalecube_wire::frame as p2p_frame;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_gossip_rounds.rs"]
mod p2p_gossip_rounds;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_latency.rs"]
mod p2p_latency;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_membership_admission.rs"]
mod p2p_membership_admission;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_membership_bootstrap.rs"]
mod p2p_membership_bootstrap;
#[cfg(feature = "p2p-membership-preview")]
#[path = "modules/p2p_discovery/p2p_membership_runtime.rs"]
mod p2p_membership_runtime;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_membership_service.rs"]
mod p2p_membership_service;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_membership_service;
#[cfg(feature = "p2p-membership-preview")]
use nanofaas_scalecube_wire::membership as p2p_membership_sync;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_persistence.rs"]
mod p2p_persistence;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_persistence;
#[cfg(all(feature = "p2p-discovery", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_messaging.rs"]
pub mod p2p_messaging;
#[cfg(all(feature = "p2p-discovery", composed_modules, not(test)))]
pub use nanofaas_p2p_discovery::p2p_messaging;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_neighbors.rs"]
mod p2p_neighbors;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_neighbors;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_node.rs"]
mod p2p_node;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_node;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_node_cache.rs"]
mod p2p_node_cache;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_node_cache;
#[cfg(feature = "p2p-membership-preview")]
#[path = "modules/p2p_discovery/p2p_node_collector.rs"]
mod p2p_node_collector;
#[cfg(all(test, feature = "p2p-discovery", feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/p2p-discovery/tests/support/p2p_node_collector_kubernetes.rs"]
mod p2p_node_collector_kubernetes_tests;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_node_information.rs"]
mod p2p_node_information;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_node_information;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_peer_mode.rs"]
mod p2p_peer_mode;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_peer_mode;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_remote_information.rs"]
mod p2p_remote_information;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_remote_information;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_settings.rs"]
mod p2p_settings;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_settings;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_state_file.rs"]
mod p2p_state_file;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_state_file;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_transport.rs"]
mod p2p_transport;
#[cfg(all(feature = "p2p-membership-preview", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/p2p-discovery/src/p2p_vivaldi.rs"]
mod p2p_vivaldi;
#[cfg(all(feature = "p2p-membership-preview", composed_modules, not(test)))]
use nanofaas_p2p_discovery::p2p_vivaldi;

#[cfg(all(test, feature = "offload"))]
#[path = "../../../platform/modules/offload/tests/support/offload_round_ingress.rs"]
mod offload_round_ingress_tests;

#[cfg(any(
    offload_one_shot,
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_epoch_input.rs"]
mod offload_epoch_input;
#[cfg(any(
    offload_one_shot,
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[cfg(all(composed_modules, feature = "offload"))]
use nanofaas_offload::offload_epoch_input;
#[cfg(any(
    offload_one_shot,
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[path = "modules/offload/offload_epoch_forecast.rs"]
mod offload_epoch_forecast;

#[cfg(any(
    offload_one_shot,
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_configured_epoch.rs"]
mod offload_configured_epoch;
#[cfg(any(
    offload_one_shot,
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[cfg(all(composed_modules, feature = "offload"))]
use nanofaas_offload::offload_configured_epoch;

#[cfg(any(offload_profiles, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/service_profiles.rs"]
mod service_profiles;
#[cfg(any(offload_profiles, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::service_profiles;

#[cfg(offload_profiles)]
#[path = "modules/offload/offload_profile_http.rs"]
mod offload_profile_http;

#[cfg(any(offload_profiles, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[cfg_attr(not(any(offload_one_shot, test)), allow(dead_code))]
#[path = "../../../platform/modules/offload/src/java_json.rs"]
mod java_json;
#[cfg(any(offload_profiles, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::java_json;

#[cfg(any(
    offload_one_shot,
    all(
        test,
        unix,
        feature = "offload",
        feature = "forecasting",
        offload_profiles
    )
))]
#[path = "modules/offload/offload_invocation.rs"]
mod offload_invocation;

#[cfg(any(
    offload_one_shot,
    feature = "ordinary-offload-preview",
    all(
        test,
        unix,
        feature = "offload",
        feature = "forecasting",
        offload_profiles
    )
))]
#[path = "modules/offload/offload_http.rs"]
mod offload_http;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_workload_hash.rs"]
mod offload_workload_hash;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_workload_hash;

#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(not(all(composed_modules, feature = "offload")))]
#[path = "../../../platform/modules/offload/src/offload_settings.rs"]
mod offload_settings;
#[cfg(any(offload_one_shot, all(test, feature = "offload")))]
#[cfg(all(composed_modules, feature = "offload"))]
use offload_module::offload_settings;

#[cfg(feature = "autoscaler")]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/autoscaler/src/host.rs"]
#[allow(dead_code)]
mod autoscaler_module;
#[cfg(feature = "autoscaler")]
#[allow(unused_imports)]
use autoscaler_module::{api as autoscaler_api, scaling_decision, scaling_observation};
#[cfg(all(feature = "autoscaler", composed_modules))]
use nanofaas_autoscaler as autoscaler_module;

#[cfg(all(feature = "concurrency-control", not(queue_runtime)))]
compile_error!("concurrency-control requires async-queue or sync-queue");

#[cfg(all(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
compile_error!("managed deployment providers are mutually exclusive");

#[cfg(all(feature = "container-deployment-provider", not(unix)))]
compile_error!("container-deployment-provider requires a Unix Engine socket");

#[cfg(all(unix, feature = "container-deployment-provider"))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/container-deployment-provider/src/host.rs"]
mod container_module;
#[cfg(all(unix, feature = "container-deployment-provider"))]
use container_module::container_names;
#[cfg(all(unix, feature = "container-deployment-provider"))]
#[path = "modules/deployment_provider/container/docker_lifecycle.rs"]
mod docker_lifecycle;
#[cfg(all(unix, feature = "container-deployment-provider"))]
#[cfg(composed_modules)]
use nanofaas_container_deployment_provider as container_module;

#[cfg(any(
    all(feature = "container-deployment-provider", unix),
    all(feature = "containerd-backend", target_os = "linux")
))]
#[path = "modules/deployment_provider/shared/container_one_shot.rs"]
mod container_one_shot;

#[cfg(all(
    test,
    any(
        feature = "container-deployment-provider",
        feature = "containerd-deployment-provider"
    )
))]
#[path = "../tests/support/container_one_shot.rs"]
mod container_one_shot_tests;

#[cfg(all(
    unix,
    any(
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    )
))]
#[path = "modules/deployment_provider/shared/container_ports.rs"]
mod container_ports;

#[cfg(any(
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[path = "modules/deployment_provider/shared/container_env.rs"]
mod container_env;

#[cfg(any(
    all(feature = "container-deployment-provider", unix),
    all(feature = "containerd-backend", target_os = "linux")
))]
#[path = "modules/deployment_provider/shared/container_readiness.rs"]
mod container_readiness;

#[cfg(any(
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[path = "modules/deployment_provider/shared/cpu_quantity.rs"]
mod cpu_quantity;

#[cfg(all(test, unix, feature = "container-deployment-provider"))]
#[path = "../../../platform/modules/container-deployment-provider/tests/support/docker_engine.rs"]
mod docker_engine_tests;

#[cfg(any(
    all(test, unix, feature = "containerd-deployment-provider"),
    all(feature = "containerd-backend", target_os = "linux")
))]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/containerd-deployment-provider/src/host.rs"]
mod containerd_module;
#[cfg(any(
    all(test, unix, feature = "containerd-deployment-provider"),
    all(feature = "containerd-backend", target_os = "linux")
))]
use containerd_module::containerd_recovery;
#[cfg(any(
    all(test, unix, feature = "containerd-deployment-provider"),
    all(feature = "containerd-backend", target_os = "linux")
))]
#[cfg(composed_modules)]
use nanofaas_containerd_deployment_provider as containerd_module;

#[cfg(all(test, unix, feature = "containerd-deployment-provider"))]
#[path = "../../../platform/modules/containerd-deployment-provider/tests/support/containerd_recovery.rs"]
mod containerd_recovery_tests;

#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../../../platform/modules/containerd-deployment-provider/tests/support/containerd_catalog_intent.rs"]
mod containerd_catalog_intent_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../../../platform/modules/containerd-deployment-provider/tests/support/containerd_multi_registration.rs"]
mod containerd_multi_registration_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../../../platform/modules/containerd-deployment-provider/tests/support/containerd_native_product.rs"]
mod containerd_native_product_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../../../platform/modules/containerd-deployment-provider/tests/support/containerd_one_shot.rs"]
mod containerd_one_shot_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../../../platform/modules/containerd-deployment-provider/tests/support/containerd_scaling.rs"]
mod containerd_scaling_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../../../platform/modules/containerd-deployment-provider/tests/support/containerd_startup_save_faults.rs"]
mod containerd_startup_save_fault_tests;

#[cfg(feature = "k8s-deployment-provider")]
#[cfg(not(composed_modules))]
#[path = "../../../platform/modules/k8s-deployment-provider/src/host.rs"]
mod k8s_module;
#[cfg(feature = "k8s-deployment-provider")]
#[path = "modules/deployment_provider/kubernetes_adapter.rs"]
mod kubernetes_adapter;
#[cfg(all(feature = "k8s-deployment-provider", any(test, not(composed_modules))))]
use k8s_module::kubernetes_resources;
#[cfg(all(feature = "k8s-deployment-provider", composed_modules, test))]
use nanofaas_k8s_deployment_provider as k8s_module;
#[cfg(all(feature = "k8s-deployment-provider", composed_modules, not(test)))]
use nanofaas_k8s_deployment_provider::kubernetes_provider;

// Shared scripted HTTP server, also used to simulate container readiness.
#[cfg(all(
    test,
    any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    )
))]
#[path = "../tests/support/kubernetes_http_fixture.rs"]
mod kubernetes_http_fixture;

#[cfg(all(feature = "k8s-deployment-provider", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/k8s-deployment-provider/src/kubernetes_resource_manager.rs"]
mod kubernetes_resource_manager;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_resource_manager.rs"]
mod kubernetes_resource_manager_tests;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_resource_operations.rs"]
mod kubernetes_resource_operations_tests;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_image_inventory.rs"]
mod kubernetes_image_inventory_tests;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_environment_update.rs"]
mod kubernetes_environment_update_tests;

#[cfg(all(feature = "k8s-deployment-provider", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/k8s-deployment-provider/src/kubernetes_client.rs"]
mod kubernetes_client;

#[cfg(all(feature = "k8s-deployment-provider", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/k8s-deployment-provider/src/kubernetes_exec.rs"]
mod kubernetes_exec;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_watch_pacing.rs"]
mod kubernetes_watch_pacing_tests;

#[cfg(all(feature = "k8s-deployment-provider", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/k8s-deployment-provider/src/kubernetes_endpoints.rs"]
mod kubernetes_endpoints;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_endpointslice_watch.rs"]
mod kubernetes_endpointslice_watch_tests;

#[cfg(all(feature = "k8s-deployment-provider", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/k8s-deployment-provider/src/kubernetes_provider.rs"]
mod kubernetes_provider;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_provider.rs"]
mod kubernetes_provider_tests;

#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[path = "modules/deployment_provider/shared/managed_replica_pool.rs"]
mod managed_replica_pool;

#[cfg(all(
    test,
    any(
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-deployment-provider"
    )
))]
#[path = "../tests/support/managed_replica_pool.rs"]
mod managed_replica_pool_tests;

#[cfg(all(feature = "k8s-deployment-provider", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/k8s-deployment-provider/src/kubernetes_retry.rs"]
mod kubernetes_retry;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_shared_token_client.rs"]
mod kubernetes_shared_token_client_tests;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_management_retries.rs"]
mod kubernetes_management_retries_tests;

#[cfg(all(feature = "k8s-deployment-provider", any(test, not(composed_modules))))]
#[path = "../../../platform/modules/k8s-deployment-provider/src/kubernetes_bootstrap.rs"]
mod kubernetes_bootstrap;

#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_bootstrap.rs"]
mod kubernetes_bootstrap_tests;

#[cfg(test)]
#[path = "../tests/support/http_pool_fixture.rs"]
mod http_pool_fixture;

#[cfg(not(composed_modules))]
#[cfg(feature = "async-queue")]
#[path = "../../../platform/modules/async-queue/src/strategy.rs"]
mod async_strategy;
#[cfg(all(composed_modules, feature = "async-queue"))]
use nanofaas_async_queue::strategy as async_strategy;
#[cfg(not(composed_modules))]
#[cfg(feature = "sync-queue")]
#[path = "../../../platform/modules/sync-queue/src/strategy.rs"]
mod sync_strategy;
#[cfg(all(composed_modules, feature = "sync-queue"))]
use nanofaas_sync_queue::strategy as sync_strategy;

#[cfg(test)]
#[path = "../tests/support/capacity_generation.rs"]
mod capacity_generation;

#[cfg(queue_runtime)]
use nanofaas_scheduler::pending_work;

#[cfg(queue_runtime)]
#[path = "modules/execution_runtime/scheduler_engine.rs"]
mod scheduler_engine;

#[cfg(all(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "../../../platform/core/scheduler/tests/support/scheduler_engine.rs"]
mod scheduler_engine_tests;

#[cfg(queue_runtime)]
#[path = "modules/execution_runtime/scheduler_worker.rs"]
mod scheduler_worker;

#[cfg(all(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "../../../platform/core/scheduler/tests/support/scheduler_worker.rs"]
mod scheduler_worker_tests;

#[cfg(queue_runtime)]
#[path = "modules/execution_runtime/queue.rs"]
pub(crate) mod queue;

#[cfg(all(not(composed_modules), feature = "sync-queue"))]
#[path = "../../../platform/modules/sync-queue/api/mod.rs"]
mod sync_queue_api;
#[cfg(all(composed_modules, feature = "sync-queue"))]
use nanofaas_sync_queue::api as sync_queue_api;

#[cfg(all(feature = "sync-queue", not(composed_modules)))]
#[path = "../../../platform/modules/sync-queue/src/sync_queue.rs"]
mod sync_queue;
#[cfg(all(feature = "sync-queue", composed_modules))]
use nanofaas_sync_queue::sync_queue;

#[cfg(all(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "../../../platform/core/scheduler/tests/support/scheduler_switch.rs"]
mod scheduler_switch_tests;

#[cfg(test)]
#[path = "../tests/support/catalog_review.rs"]
mod catalog_review;

#[cfg(test)]
#[path = "../tests/support/notblank_residue.rs"]
mod notblank_residue;

#[cfg(test)]
#[path = "../tests/support/generation_ids.rs"]
mod generation_ids;

#[cfg(test)]
#[path = "../tests/support/rate_clock_review.rs"]
mod rate_clock_review;

#[cfg(all(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "../../../platform/core/scheduler/tests/support/scheduler_index_policy.rs"]
mod scheduler_index_policy;

#[cfg(test)]
#[path = "../tests/support/http_pool_root_review.rs"]
mod http_pool_root_review;

#[cfg(test)]
#[path = "../tests/support/http_pool_tls_root_review.rs"]
mod http_pool_tls_root_review;

#[cfg(all(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "../../../platform/core/scheduler/tests/support/scheduler_engine_root_review.rs"]
mod scheduler_engine_root_review;

// Private Task 5 wait-estimator foundation. Compiled into production only with
// the sync-queue module; the test build always includes it.
#[cfg(all(feature = "sync-queue", not(composed_modules)))]
#[path = "../../../platform/modules/sync-queue/src/sync_wait_estimator.rs"]
mod sync_wait_estimator;
#[cfg(all(feature = "sync-queue", composed_modules, test))]
use nanofaas_sync_queue::sync_wait_estimator;

#[cfg(all(test, feature = "sync-queue"))]
#[path = "../../../platform/modules/sync-queue/tests/support/sync_wait_estimator.rs"]
mod sync_wait_estimator_tests;

#[cfg(all(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "../../../platform/core/scheduler/tests/support/scheduler_worker_root_review.rs"]
mod scheduler_worker_root_review;

#[cfg(all(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "../../../platform/core/scheduler/tests/support/scheduler_switch_root_review.rs"]
mod scheduler_switch_root_review;

#[cfg(test)]
#[path = "../tests/support/notblank_root_review.rs"]
mod notblank_root_review;

#[cfg(test)]
#[path = "../tests/support/generation_ids_root_review.rs"]
mod generation_ids_root_review;

#[cfg(all(test, feature = "sync-queue"))]
#[path = "../../../platform/modules/sync-queue/tests/support/sync_epoch_root_review.rs"]
mod sync_epoch_root_review;

#[cfg(test)]
#[path = "../tests/support/removal_pending_root.rs"]
mod removal_pending_root;

#[cfg(all(test, feature = "p2p-discovery"))]
#[path = "../../../platform/modules/p2p-discovery/tests/support/p2p_application_requests.rs"]
mod p2p_application_requests_tests;

#[cfg(all(
    offload_one_shot,
    any(test, not(all(composed_modules, feature = "offload")))
))]
#[path = "../../../platform/modules/offload/src/offload_p2p_ingress.rs"]
mod offload_p2p_ingress;
#[cfg(all(offload_one_shot, composed_modules, feature = "offload", not(test)))]
use nanofaas_offload::offload_p2p_ingress;

#[cfg(all(
    offload_one_shot,
    any(test, not(all(composed_modules, feature = "offload")))
))]
#[path = "../../../platform/modules/offload/src/offload_runtime.rs"]
mod offload_runtime_core;
#[cfg(all(offload_one_shot, composed_modules, feature = "offload", not(test)))]
use nanofaas_offload::offload_runtime as offload_runtime_core;

#[cfg(offload_one_shot)]
#[path = "modules/offload/offload_runtime.rs"]
mod offload_runtime;

#[cfg(all(test, offload_one_shot))]
#[path = "../../../platform/modules/offload/tests/support/offload_p2p_ingress.rs"]
mod offload_p2p_ingress_tests;
