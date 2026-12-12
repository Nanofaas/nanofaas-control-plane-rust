//! Server facade that owns a real membership lifecycle and exposes its view.
use std::{io, net::SocketAddr, sync::Arc};

use crate::api::Peer;

pub struct MembershipNode {
    service: crate::p2p_membership_service::MembershipService,
}

impl MembershipNode {
    pub async fn bind(
        bind: SocketAddr,
        node_id: impl Into<String>,
        namespace: impl Into<String>,
        seeds: Vec<String>,
        capacity: usize,
    ) -> io::Result<Self> {
        let local = nanofaas_scalecube_wire::membership::Member {
            id: node_id.into(),
            alias: None,
            address: String::new(),
            namespace: namespace.into(),
        };
        let service =
            crate::p2p_membership_service::MembershipService::start_with_host_and_publication(
                bind, local, seeds, capacity, None, None, None,
            )
            .await?;
        Ok(Self { service })
    }

    pub fn address(&self) -> SocketAddr {
        self.service.address()
    }

    pub fn peers(&self) -> Vec<Peer> {
        self.service
            .subscribe()
            .borrow()
            .iter()
            .map(|member| Peer {
                id: member.id.clone(),
                address: member.address.clone(),
                namespace: member.namespace.clone(),
                status: "ALIVE".to_owned(),
            })
            .collect()
    }

    pub async fn close(self) -> io::Result<()> {
        self.service.close().await
    }
}

pub type SharedMembership = Arc<MembershipNode>;

pub fn router(node: SharedMembership) -> axum::Router {
    async fn list(
        axum::extract::State(node): axum::extract::State<SharedMembership>,
    ) -> axum::Json<Vec<Peer>> {
        axum::Json(node.peers())
    }
    axum::Router::new()
        .route("/v1/admin/p2p/peers", axum::routing::get(list))
        .with_state(node)
}
