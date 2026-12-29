//! Bounded wire codecs for the ScaleCube 2.7.12 subset NanoFaaS uses.

pub mod byte_envelope;
#[path = "p2p_frame.rs"]
pub mod frame;
#[path = "p2p_java_wire.rs"]
mod java_wire;
#[path = "p2p_membership_sync.rs"]
pub mod membership;

#[path = "../api/mod.rs"]
pub mod api;
