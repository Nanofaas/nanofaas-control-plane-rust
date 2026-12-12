//! Exercise startup neighbor policy through two real control-plane processes.
#![cfg(all(unix, feature = "p2p-membership-preview"))]

mod common;

#[cfg(all(feature = "k8s-deployment-provider", feature = "async-queue"))]
#[path = "support/kubernetes_http_fixture.rs"]
mod kubernetes_http_fixture;

include!("../../../platform/modules/p2p-discovery/tests/http/p2p_membership_process.rs");
