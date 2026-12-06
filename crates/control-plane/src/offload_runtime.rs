//! Compose the private manual one-shot preview with the existing server owners.

use std::{io, sync::Arc, time::Duration};

use axum::Router;
use tokio::sync::mpsc;

use crate::{
    AppState,
    offload_epoch_lifecycle::{
        ClockHealth, EpochTopic, LogicalEpochService, LogicalEpochs, PeerContact,
    },
    offload_invocation::OffloadIngress,
    offload_p2p_ingress::{AuctionIngress, READY_TOPIC, TOPIC},
    p2p_membership_runtime::MembershipRuntime,
    p2p_membership_service::ApplicationRoute,
    p2p_remote_information::PeerSelection,
};

pub(crate) struct OffloadRuntime {
    ingress: AuctionIngress,
    owner: LogicalEpochService,
    admin: Router,
}

impl OffloadRuntime {
    pub(crate) async fn start_with_membership(
        state: &AppState,
    ) -> io::Result<(Option<MembershipRuntime>, Option<Self>)> {
        let settings = &state.config().offload_one_shot;
        if !settings.enabled {
            return Ok((MembershipRuntime::start(state).await?, None));
        }
        let ingress = AuctionIngress::new();
        let membership = MembershipRuntime::start_with_routes(state, |selected| {
            Self::routes(&ingress, selected, settings.peer_timeout)
        })
        .await?
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "one-shot requires membership")
        })?;
        match Self::start(state, &membership, ingress) {
            Ok(runtime) => Ok((Some(membership), Some(runtime))),
            Err(error) => {
                let _ = membership.close().await;
                Err(error)
            }
        }
    }

    fn routes(
        ingress: &AuctionIngress,
        selected: PeerSelection,
        wait: Duration,
    ) -> Vec<ApplicationRoute> {
        let selects_auction = Arc::clone(&selected);
        vec![
            ingress.route(move |member| selects_auction(member), wait),
            ingress.readiness_route(move |member| selected(member), wait),
        ]
    }

    fn start(
        state: &AppState,
        membership: &MembershipRuntime,
        ingress: AuctionIngress,
    ) -> io::Result<Self> {
        let settings = &state.config().offload_one_shot;
        let endpoint = membership
            .local_endpoint()
            .filter(|endpoint| endpoint.node_id == state.config().forecasting.node_id)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "the advertised endpoint and forecasting must use the same node id",
                )
            })?;
        let clock = settings
            .clock_threshold
            .and_then(|threshold| jiff::SignedDuration::try_from(threshold).ok())
            .zip(jiff::SignedDuration::try_from(settings.clock_max_age).ok())
            .and_then(|(threshold, max_age)| ClockHealth::new(threshold, max_age))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid one-shot clock bounds")
            })?;

        let (sender, inbox) = mpsc::channel(1);
        let client = membership.application_client();
        let endpoints = membership.endpoint_reader();
        let peer_timeout = settings.peer_timeout;
        let owner = LogicalEpochService::start(
            LogicalEpochs::unclaimed(
                settings.drain_grace,
                settings.preparation_budget,
                peer_timeout,
            ),
            state.clone(),
            inbox,
            move |topic, peer, bytes| {
                let client = client.clone();
                async move {
                    let wire_topic = match topic {
                        EpochTopic::Auction => TOPIC,
                        EpochTopic::Readiness => READY_TOPIC,
                    };
                    client
                        .request(&peer, wire_topic, bytes.to_vec(), peer_timeout)
                        .await
                        .ok()
                }
            },
            // Selection is checked on ingress. The session owner compares the
            // live, detached roster with the snapshot captured at preparation.
            || true,
            clock,
            None,
        );
        let admin = owner.administrative_routes(contact(endpoint), move || {
            Arc::new(
                endpoints()
                    .into_iter()
                    .map(|endpoint| (endpoint.node_id.clone(), contact(&endpoint)))
                    .collect(),
            )
        });
        state.attach_offload_ingress(OffloadIngress::new(
            Arc::clone(state.offload_inputs()),
            owner.route_view(),
            Some((&endpoint.node_id, &endpoint.incarnation)),
        ));
        ingress.publish(Some(sender));
        Ok(Self {
            ingress,
            owner,
            admin,
        })
    }

    pub(crate) fn admin_routes(&self) -> Router {
        self.admin.clone()
    }

    pub(crate) async fn close(mut self) -> io::Result<()> {
        self.ingress.publish(None);
        self.owner
            .shutdown_final()
            .await
            .map_err(|error| io::Error::other(format!("one-shot shutdown failed: {error:?}")))
    }
}

fn contact(endpoint: &crate::p2p_endpoint::Endpoint) -> PeerContact {
    PeerContact {
        incarnation: endpoint.incarnation.clone(),
        invocation_uri: Some(endpoint.invocation_url()),
    }
}
