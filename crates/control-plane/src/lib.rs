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
#[cfg(feature = "build-metadata")]
#[path = "modules/build_metadata/mod.rs"]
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
    test,
    feature = "k8s-deployment-provider",
    all(unix, feature = "container-deployment-provider"),
    all(unix, feature = "containerd-backend")
))]
#[path = "modules/deployment_provider/shared/child_process.rs"]
mod child_process;
#[cfg(all(
    unix,
    any(
        test,
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    )
))]
#[path = "modules/deployment_provider/shared/cli_command.rs"]
mod cli_command;
#[cfg(all(test, unix))]
#[path = "../tests/support/cli_command.rs"]
mod cli_command_tests;
#[cfg(all(unix, any(test, feature = "container-deployment-provider")))]
#[path = "modules/deployment_provider/container/cli_container.rs"]
mod cli_container;
#[cfg(all(test, unix))]
#[path = "../tests/support/cli_container.rs"]
mod cli_container_tests;
#[path = "core/config/config.rs"]
pub mod config;
#[cfg(all(unix, any(test, feature = "containerd-backend")))]
#[path = "modules/deployment_provider/containerd/containerd_cni.rs"]
mod containerd_cni;
#[cfg(all(unix, any(test, feature = "containerd-backend")))]
#[path = "modules/deployment_provider/containerd/containerd_cni_attachment.rs"]
mod containerd_cni_attachment;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[path = "modules/deployment_provider/containerd/containerd_cni_lifecycle.rs"]
mod containerd_cni_lifecycle;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[path = "modules/deployment_provider/containerd/containerd_lifecycle.rs"]
mod containerd_lifecycle;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[path = "modules/deployment_provider/containerd/containerd_replica.rs"]
mod containerd_replica;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[path = "modules/deployment_provider/containerd/containerd_resources.rs"]
mod containerd_resources;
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
    test,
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

#[cfg(any(test, feature = "concurrency-control"))]
#[path = "modules/concurrency_control/concurrency_control.rs"]
mod concurrency_control;

#[cfg(feature = "concurrency-control")]
#[path = "modules/concurrency_control/concurrency_governor.rs"]
mod concurrency_governor;

#[path = "modules/offload/api.rs"]
mod offload_api;
#[cfg(feature = "runtime-config")]
#[path = "modules/runtime_config/runtime_config.rs"]
mod runtime_config;
#[cfg(feature = "runtime-config")]
#[path = "modules/runtime_config/api.rs"]
mod runtime_config_api;

#[cfg(any(test, feature = "forecasting"))]
#[path = "modules/forecasting/forecast_model.rs"]
mod forecast_model;

#[cfg(any(test, feature = "forecasting"))]
#[path = "modules/forecasting/forecast_observations.rs"]
mod forecast_observations;

#[cfg(any(test, feature = "forecasting"))]
#[path = "modules/forecasting/forecast_oracle.rs"]
mod forecast_oracle;

#[cfg(any(test, feature = "forecasting"))]
#[path = "modules/forecasting/forecast_oracle_http.rs"]
mod forecast_oracle_http;

#[cfg(any(test, feature = "forecasting"))]
#[path = "modules/forecasting/forecasting.rs"]
mod forecasting;

#[cfg(feature = "forecasting-wasm")]
#[path = "modules/forecasting_wasm/forecasting_wasm.rs"]
mod forecasting_wasm;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/flow_units.rs"]
mod flow_units;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_solver.rs"]
mod offload_solver;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_bids.rs"]
mod offload_bids;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_auction_memory.rs"]
mod offload_auction_memory;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_auction_state.rs"]
mod offload_auction_state;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_auction_codec.rs"]
mod offload_auction_codec;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_round_inbox.rs"]
mod offload_round_inbox;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_coordinator.rs"]
mod offload_coordinator;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_readiness.rs"]
mod offload_readiness;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_routing_plan.rs"]
mod offload_routing_plan;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_router.rs"]
mod offload_router;

#[cfg(any(offload_one_shot, all(test, unix)))]
#[path = "modules/offload/offload_actuation.rs"]
mod offload_actuation;

#[cfg(any(offload_one_shot, all(test, unix)))]
#[path = "modules/offload/offload_epoch_lifecycle.rs"]
mod offload_epoch_lifecycle;

#[cfg(feature = "p2p-membership-preview")]
#[path = "modules/p2p_discovery/p2p_admin_settings.rs"]
mod p2p_admin_settings;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/api.rs"]
mod p2p_api;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_application_envelope.rs"]
mod p2p_application_envelope;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_application_requests.rs"]
mod p2p_application_requests;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_bootstrap_policy.rs"]
mod p2p_bootstrap_policy;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_endpoint.rs"]
mod p2p_endpoint;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_failure_probe.rs"]
mod p2p_failure_probe;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_failure_relay.rs"]
mod p2p_failure_relay;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_file_format.rs"]
mod p2p_file_format;
#[cfg(test)]
#[path = "modules/p2p_discovery/p2p_frame.rs"]
mod p2p_frame;
#[cfg(not(test))]
#[cfg(feature = "p2p-membership-preview")]
use nanofaas_scalecube_wire::frame as p2p_frame;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_gossip_rounds.rs"]
mod p2p_gossip_rounds;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_latency.rs"]
mod p2p_latency;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_membership_admission.rs"]
mod p2p_membership_admission;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_membership_bootstrap.rs"]
mod p2p_membership_bootstrap;
#[cfg(feature = "p2p-membership-preview")]
#[path = "modules/p2p_discovery/p2p_membership_runtime.rs"]
mod p2p_membership_runtime;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_membership_service.rs"]
mod p2p_membership_service;
#[cfg(any(test, feature = "p2p-membership-preview"))]
use nanofaas_scalecube_wire::membership as p2p_membership_sync;
#[cfg(feature = "p2p-discovery")]
#[path = "modules/p2p_discovery/p2p_messaging.rs"]
pub mod p2p_messaging;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_neighbors.rs"]
mod p2p_neighbors;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_node.rs"]
mod p2p_node;
#[cfg(feature = "p2p-membership-preview")]
#[path = "modules/p2p_discovery/p2p_node_cache.rs"]
mod p2p_node_cache;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_node_collector.rs"]
mod p2p_node_collector;
#[cfg(test)]
#[path = "../tests/support/p2p_node_collector_kubernetes.rs"]
mod p2p_node_collector_kubernetes_tests;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_node_information.rs"]
mod p2p_node_information;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_peer_mode.rs"]
mod p2p_peer_mode;
#[cfg(feature = "p2p-membership-preview")]
#[path = "modules/p2p_discovery/p2p_remote_information.rs"]
mod p2p_remote_information;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_settings.rs"]
mod p2p_settings;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_state_file.rs"]
mod p2p_state_file;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_transport.rs"]
mod p2p_transport;
#[cfg(any(test, feature = "p2p-membership-preview"))]
#[path = "modules/p2p_discovery/p2p_vivaldi.rs"]
mod p2p_vivaldi;

#[cfg(test)]
#[path = "../tests/support/offload_round_ingress.rs"]
mod offload_round_ingress_tests;

#[cfg(any(offload_one_shot, all(test, feature = "forecasting")))]
#[path = "modules/offload/offload_epoch_input.rs"]
mod offload_epoch_input;

#[cfg(any(
    offload_one_shot,
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[path = "modules/offload/offload_configured_epoch.rs"]
mod offload_configured_epoch;

#[cfg(any(test, offload_profiles))]
#[path = "modules/offload/service_profiles.rs"]
mod service_profiles;

#[cfg(offload_profiles)]
#[path = "modules/offload/offload_profile_http.rs"]
mod offload_profile_http;

#[cfg(any(test, offload_profiles))]
#[path = "modules/offload/java_json.rs"]
mod java_json;

#[cfg(any(
    offload_one_shot,
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[path = "modules/offload/offload_invocation.rs"]
mod offload_invocation;

#[cfg(any(
    offload_one_shot,
    feature = "ordinary-offload-preview",
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[path = "modules/offload/offload_http.rs"]
mod offload_http;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_workload_hash.rs"]
mod offload_workload_hash;

#[cfg(any(offload_one_shot, test))]
#[path = "modules/offload/offload_settings.rs"]
mod offload_settings;

#[cfg(any(
    test,
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
#[path = "modules/autoscaler/api.rs"]
mod autoscaler_api;

#[cfg(any(
    test,
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
#[path = "modules/autoscaler/scaling_decision.rs"]
mod scaling_decision;

#[cfg(any(
    test,
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
#[path = "modules/autoscaler/scaling_observation.rs"]
mod scaling_observation;

#[cfg(all(
    feature = "concurrency-control",
    not(any(feature = "async-queue", feature = "sync-queue"))
))]
compile_error!("concurrency-control requires async-queue or sync-queue");

#[cfg(all(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
compile_error!("managed deployment providers are mutually exclusive");

#[cfg(all(feature = "container-deployment-provider", not(unix)))]
compile_error!("container-deployment-provider requires a Unix Engine socket");

#[cfg(any(all(test, unix), all(feature = "container-deployment-provider", unix)))]
#[path = "modules/deployment_provider/container/container_names.rs"]
mod container_names;

#[cfg(any(
    test,
    all(feature = "container-deployment-provider", unix),
    all(feature = "containerd-backend", target_os = "linux")
))]
#[path = "modules/deployment_provider/shared/container_one_shot.rs"]
mod container_one_shot;

#[cfg(test)]
#[path = "../tests/support/container_one_shot.rs"]
mod container_one_shot_tests;

#[cfg(all(
    unix,
    any(
        test,
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    )
))]
#[path = "modules/deployment_provider/shared/container_ports.rs"]
mod container_ports;

#[cfg(any(all(test, unix), all(feature = "container-deployment-provider", unix)))]
#[path = "modules/deployment_provider/container/container_cleanup.rs"]
mod container_cleanup;

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[path = "modules/deployment_provider/shared/container_env.rs"]
mod container_env;

#[cfg(any(
    test,
    all(feature = "container-deployment-provider", unix),
    all(feature = "containerd-backend", target_os = "linux")
))]
#[path = "modules/deployment_provider/shared/container_readiness.rs"]
mod container_readiness;

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[path = "modules/deployment_provider/shared/cpu_quantity.rs"]
mod cpu_quantity;

#[cfg(any(all(test, unix), all(feature = "container-deployment-provider", unix)))]
#[path = "modules/deployment_provider/container/docker_engine.rs"]
mod docker_engine;

#[cfg(any(all(test, unix), all(feature = "container-deployment-provider", unix)))]
#[path = "modules/deployment_provider/container/docker_lifecycle.rs"]
mod docker_lifecycle;

#[cfg(all(test, unix))]
#[path = "../tests/support/docker_engine.rs"]
mod docker_engine_tests;

#[cfg(any(
    all(test, unix),
    all(feature = "containerd-backend", target_os = "linux")
))]
#[path = "modules/deployment_provider/containerd/containerd_recovery.rs"]
mod containerd_recovery;

#[cfg(all(test, unix))]
#[path = "../tests/support/containerd_recovery.rs"]
mod containerd_recovery_tests;

#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../tests/support/containerd_catalog_intent.rs"]
mod containerd_catalog_intent_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../tests/support/containerd_multi_registration.rs"]
mod containerd_multi_registration_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../tests/support/containerd_one_shot.rs"]
mod containerd_one_shot_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../tests/support/containerd_scaling.rs"]
mod containerd_scaling_tests;
#[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
#[path = "../tests/support/containerd_startup_save_faults.rs"]
mod containerd_startup_save_fault_tests;

#[cfg(any(all(test, unix), all(feature = "container-deployment-provider", unix)))]
#[path = "modules/deployment_provider/container/docker_provider.rs"]
mod docker_provider;

#[cfg(any(all(test, unix), all(feature = "container-deployment-provider", unix)))]
#[path = "modules/deployment_provider/container/docker_runtime.rs"]
mod docker_runtime;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[path = "modules/deployment_provider/k8s/kubernetes_resources.rs"]
mod kubernetes_resources;

#[cfg(test)]
#[path = "../tests/support/kubernetes_resources.rs"]
mod kubernetes_resources_tests;

#[cfg(test)]
#[path = "../tests/support/kubernetes_http_fixture.rs"]
mod kubernetes_http_fixture;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[path = "modules/deployment_provider/k8s/kubernetes_resource_manager.rs"]
mod kubernetes_resource_manager;

#[cfg(test)]
#[path = "../tests/support/kubernetes_resource_manager.rs"]
mod kubernetes_resource_manager_tests;

#[cfg(test)]
#[path = "../tests/support/kubernetes_resource_operations.rs"]
mod kubernetes_resource_operations_tests;

#[cfg(test)]
#[path = "../tests/support/kubernetes_image_inventory.rs"]
mod kubernetes_image_inventory_tests;

#[cfg(test)]
#[path = "../tests/support/kubernetes_environment_update.rs"]
mod kubernetes_environment_update_tests;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[path = "modules/deployment_provider/k8s/kubernetes_client.rs"]
mod kubernetes_client;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[path = "modules/deployment_provider/k8s/kubernetes_exec.rs"]
mod kubernetes_exec;

#[cfg(test)]
#[path = "../tests/support/kubernetes_watch_pacing.rs"]
mod kubernetes_watch_pacing_tests;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[path = "modules/deployment_provider/k8s/kubernetes_endpoints.rs"]
mod kubernetes_endpoints;

#[cfg(test)]
#[path = "../tests/support/kubernetes_endpointslice_watch.rs"]
mod kubernetes_endpointslice_watch_tests;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[path = "modules/deployment_provider/k8s/kubernetes_provider.rs"]
mod kubernetes_provider;

#[cfg(test)]
#[path = "../tests/support/kubernetes_provider.rs"]
mod kubernetes_provider_tests;

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[path = "modules/deployment_provider/shared/managed_replica_pool.rs"]
mod managed_replica_pool;

#[cfg(test)]
#[path = "../tests/support/managed_replica_pool.rs"]
mod managed_replica_pool_tests;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[path = "modules/deployment_provider/k8s/kubernetes_retry.rs"]
mod kubernetes_retry;

#[cfg(test)]
#[path = "../tests/support/kubernetes_shared_token_client.rs"]
mod kubernetes_shared_token_client_tests;

#[cfg(test)]
#[path = "../tests/support/kubernetes_management_retries.rs"]
mod kubernetes_management_retries_tests;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
#[path = "modules/deployment_provider/k8s/kubernetes_bootstrap.rs"]
mod kubernetes_bootstrap;

#[cfg(test)]
#[path = "../tests/support/kubernetes_bootstrap.rs"]
mod kubernetes_bootstrap_tests;

#[cfg(test)]
#[path = "../tests/support/http_pool_fixture.rs"]
mod http_pool_fixture;

#[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "modules/execution_runtime/scheduler.rs"]
mod scheduler;

#[cfg(test)]
#[path = "../tests/support/capacity_generation.rs"]
mod capacity_generation;

#[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "modules/execution_runtime/pending_work.rs"]
mod pending_work;

#[cfg(test)]
#[path = "../tests/support/pending_work.rs"]
mod pending_work_tests;

#[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "modules/execution_runtime/scheduler_engine.rs"]
mod scheduler_engine;

#[cfg(test)]
#[path = "../tests/support/scheduler_engine.rs"]
mod scheduler_engine_tests;

#[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
#[path = "modules/execution_runtime/scheduler_worker.rs"]
mod scheduler_worker;

#[cfg(test)]
#[path = "../tests/support/scheduler_worker.rs"]
mod scheduler_worker_tests;

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
#[path = "modules/execution_runtime/queue.rs"]
pub(crate) mod queue;

#[cfg(feature = "sync-queue")]
#[path = "modules/sync_queue/api.rs"]
mod sync_queue_api;

#[cfg(feature = "sync-queue")]
#[path = "modules/sync_queue/sync_queue.rs"]
mod sync_queue;

#[cfg(test)]
#[path = "../tests/support/scheduler_switch.rs"]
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

#[cfg(test)]
#[path = "../tests/support/scheduler_index_policy.rs"]
mod scheduler_index_policy;

#[cfg(test)]
#[path = "../tests/support/http_pool_root_review.rs"]
mod http_pool_root_review;

#[cfg(test)]
#[path = "../tests/support/http_pool_tls_root_review.rs"]
mod http_pool_tls_root_review;

#[cfg(test)]
#[path = "../tests/support/pending_work_root_review.rs"]
mod pending_work_root_review;

#[cfg(test)]
#[path = "../tests/support/scheduler_engine_root_review.rs"]
mod scheduler_engine_root_review;

// Private Task 5 wait-estimator foundation. Compiled into production only with
// the sync-queue module; the test build always includes it.
#[cfg(any(test, feature = "sync-queue"))]
#[path = "modules/sync_queue/sync_wait_estimator.rs"]
mod sync_wait_estimator;

#[cfg(test)]
#[path = "../tests/support/sync_wait_estimator.rs"]
mod sync_wait_estimator_tests;

#[cfg(test)]
#[path = "../tests/support/scheduler_worker_root_review.rs"]
mod scheduler_worker_root_review;

#[cfg(test)]
#[path = "../tests/support/scheduler_switch_root_review.rs"]
mod scheduler_switch_root_review;

#[cfg(test)]
#[path = "../tests/support/notblank_root_review.rs"]
mod notblank_root_review;

#[cfg(test)]
#[path = "../tests/support/generation_ids_root_review.rs"]
mod generation_ids_root_review;

#[cfg(test)]
#[path = "../tests/support/sync_epoch_root_review.rs"]
mod sync_epoch_root_review;

#[cfg(test)]
#[path = "../tests/support/removal_pending_root.rs"]
mod removal_pending_root;

#[cfg(test)]
#[path = "../tests/support/p2p_application_requests.rs"]
mod p2p_application_requests_tests;

#[cfg(any(offload_one_shot, all(test, unix)))]
#[path = "modules/offload/offload_p2p_ingress.rs"]
mod offload_p2p_ingress;

#[cfg(offload_one_shot)]
#[path = "modules/offload/offload_runtime.rs"]
mod offload_runtime;

#[cfg(all(test, unix))]
#[path = "../tests/support/offload_p2p_ingress.rs"]
mod offload_p2p_ingress_tests;
