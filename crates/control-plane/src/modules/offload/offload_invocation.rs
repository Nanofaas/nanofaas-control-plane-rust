//! Adapts the host's detached membership endpoint to the offload planner.

use std::{ops::Deref, sync::Arc};

use crate::offload_module::offload_invocation as wire;
use crate::offload_route_view::RouteView;
use crate::offload_settings::OneShotConfigurationStore;
use crate::p2p_api::Endpoint;

pub(crate) use wire::RouteRefusal;
pub(crate) type IngressRoute = wire::IngressRoute<Endpoint>;
pub(crate) type RouteFence = wire::RouteFence<Endpoint>;
pub(crate) type TerminalForward = wire::TerminalForward<Endpoint>;

pub(crate) struct OffloadIngress(wire::OffloadIngress<Endpoint>);

impl OffloadIngress {
    pub(crate) fn new(
        configurations: Arc<OneShotConfigurationStore>,
        routes: RouteView,
        active_endpoint: impl Fn() -> Option<Arc<Endpoint>> + Send + Sync + 'static,
    ) -> Self {
        Self(wire::OffloadIngress::new(
            configurations,
            routes,
            active_endpoint,
            wire::EndpointAccess {
                identity: |endpoint| (&endpoint.node_id, &endpoint.incarnation),
                invocation_url: Endpoint::invocation_url,
            },
            crate::offload_http::visit_application_headers,
        ))
    }

    pub(crate) fn with_peer_endpoints(
        self,
        endpoints: impl Fn() -> Vec<Arc<Endpoint>> + Send + Sync + 'static,
    ) -> Self {
        Self(self.0.with_peer_endpoints(endpoints))
    }
}

impl Deref for OffloadIngress {
    type Target = wire::OffloadIngress<Endpoint>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
