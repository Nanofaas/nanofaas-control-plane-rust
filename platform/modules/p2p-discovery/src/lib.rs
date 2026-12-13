#![forbid(unsafe_code)]

#[path = "../api/mod.rs"]
pub mod api;
#[cfg(feature = "cli")]
#[path = "../cli/mod.rs"]
pub mod cli;

#[cfg(feature = "server")]
pub mod facade;

#[cfg(feature = "server")]
use nanofaas_execution_runtime::generation;
#[cfg(feature = "server")]
mod java_text;

#[cfg(feature = "server")]
pub mod p2p_admin_settings;
#[cfg(feature = "server")]
#[path = "api.rs"]
pub mod p2p_api;
#[cfg(feature = "server")]
mod p2p_application_envelope;
#[cfg(feature = "server")]
pub mod p2p_application_requests;
#[cfg(feature = "server")]
pub mod p2p_bootstrap_policy;
#[cfg(feature = "server")]
pub mod p2p_endpoint;
#[cfg(feature = "server")]
mod p2p_failure_probe;
#[cfg(feature = "server")]
mod p2p_failure_relay;
#[cfg(feature = "server")]
pub mod p2p_file_format;
#[cfg(feature = "server")]
mod p2p_frame;
#[cfg(feature = "server")]
mod p2p_gossip_rounds;
#[cfg(feature = "server")]
mod p2p_latency;
#[cfg(feature = "server")]
mod p2p_membership_admission;
#[cfg(feature = "server")]
mod p2p_membership_bootstrap;
#[cfg(feature = "server")]
pub mod p2p_neighbors;
#[cfg(feature = "server")]
pub mod p2p_node;
#[cfg(feature = "server")]
pub mod p2p_node_cache;
#[cfg(feature = "server")]
pub mod p2p_node_information;
#[cfg(feature = "server")]
pub mod p2p_peer_mode;
#[cfg(feature = "server")]
pub mod p2p_persistence;
#[cfg(feature = "server")]
pub mod p2p_remote_information;
#[cfg(feature = "server")]
pub mod p2p_settings;
#[cfg(feature = "server")]
pub mod p2p_state_file;
#[cfg(feature = "server")]
pub mod p2p_vivaldi;
#[cfg(feature = "server")]
use nanofaas_scalecube_wire::membership as p2p_membership_sync;
#[cfg(feature = "server")]
pub mod p2p_membership_service;
#[cfg(feature = "server")]
pub mod p2p_messaging;
#[cfg(feature = "server")]
mod p2p_transport;
