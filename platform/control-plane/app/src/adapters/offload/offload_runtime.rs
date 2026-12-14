//! Bind the one-shot owner to the host's P2P service and forwarding routes.

use std::{io, sync::Arc, time::Duration};

use crate::{
    AppState,
    offload_epoch_lifecycle::PeerContact,
    offload_invocation::OffloadIngress,
    offload_p2p_ingress::{AuctionReplies, INITIATION_TOPIC, ScheduleReplies},
    offload_round_inbox::EpochTopic,
    offload_runtime_core::{OffloadStartup as Startup, RuntimeSettings},
    p2p_api::{ApplicationPeers, ApplicationRequests, ApplicationRoute, PeerSelection},
    p2p_membership_sync::Member,
};

pub(crate) type OffloadRuntime = crate::offload_runtime_core::OffloadRuntime;

pub(crate) struct OffloadStartup(Startup);

impl OffloadStartup {
    pub(crate) fn new() -> Self {
        Self(Startup::new())
    }

    pub(crate) fn routes(&self, selected: PeerSelection, wait: Duration) -> Vec<ApplicationRoute> {
        let mut routes = [
            EpochTopic::LegacyAuction,
            EpochTopic::LegacyReadiness,
            EpochTopic::Auction,
            EpochTopic::Readiness,
        ]
        .into_iter()
        .map(|topic| {
            let selected = Arc::clone(&selected);
            auction_route(
                self.0.auction_replies(),
                topic,
                move |member| selected(member),
                wait,
            )
        })
        .collect::<Vec<_>>();
        routes.push(schedule_route(
            self.0.schedule_replies(),
            move |member| selected(member),
            wait,
        ));
        routes
    }

    pub(crate) fn start(
        self,
        state: &AppState,
        membership: &impl ApplicationPeers,
    ) -> io::Result<OffloadRuntime> {
        let settings = &state.config().offload_one_shot;
        let active_endpoint = membership.active_endpoint_reader();
        active_endpoint()
            .filter(|endpoint| endpoint.node_id == state.config().forecasting.node_id)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "the advertised endpoint and forecasting must use the same node id",
                )
            })?;
        let local = active_endpoint.clone();
        let active_contact = move || local().map(|endpoint| contact(endpoint.as_ref()));
        let endpoints = membership.endpoint_reader();
        let current_peers = endpoints.clone();
        let roster = move || {
            Arc::new(
                endpoints()
                    .into_iter()
                    .map(|endpoint| (endpoint.node_id.clone(), contact(&endpoint)))
                    .collect(),
            )
        };
        let client = membership.application_client();
        let peer_timeout = settings.peer_timeout;
        self.0.start(
            state.clone(),
            RuntimeSettings {
                clock_threshold: settings.clock_threshold,
                clock_max_age: settings.clock_max_age,
                drain_grace: settings.drain_grace,
                preparation_budget: settings.preparation_budget,
                peer_timeout,
            },
            roster,
            active_contact,
            move |peer, topic, bytes| {
                let client = client.clone();
                async move {
                    client
                        .request(&peer, topic, bytes.to_vec(), peer_timeout)
                        .await
                        .ok()
                }
            },
            |routes| {
                state.attach_offload_ingress(
                    OffloadIngress::new(
                        Arc::clone(state.offload_inputs()),
                        routes,
                        active_endpoint,
                    )
                    .with_peer_endpoints(current_peers),
                );
            },
        )
    }
}

pub(crate) fn auction_route(
    replies: AuctionReplies,
    topic: EpochTopic,
    selected: impl Fn(&Arc<Member>) -> bool + Send + Sync + 'static,
    wait: Duration,
) -> ApplicationRoute {
    ApplicationRoute::deferred(topic.wire(), wait, move |member, bytes| {
        selected(member).then(|| replies.prepare(topic, &member.id, bytes))
    })
}

pub(crate) fn schedule_route(
    replies: ScheduleReplies,
    selected: impl Fn(&Arc<Member>) -> bool + Send + Sync + 'static,
    wait: Duration,
) -> ApplicationRoute {
    ApplicationRoute::deferred(INITIATION_TOPIC, wait, move |member, bytes| {
        selected(member).then(|| replies.prepare(&member.id, bytes))
    })
}

fn contact(endpoint: &crate::p2p_api::Endpoint) -> PeerContact {
    PeerContact {
        incarnation: endpoint.incarnation.clone(),
        invocation_uri: Some(endpoint.invocation_url()),
    }
}

pub(crate) fn render_one_shot_metrics(
    output: &mut String,
    snapshot: crate::offload_epoch_lifecycle::metrics::OneShotMetricsSnapshot,
) {
    use crate::prometheus::{
        emit_timer_family, labeled_header, labeled_sample, render_timer_series,
    };

    const EPOCHS: &str = "nanofaas_oneshot_epochs_total";
    const AUCTION: &str = "nanofaas_oneshot_auction_seconds";
    if snapshot.epochs.iter().any(|(_, count)| *count != 0) {
        labeled_header(
            output,
            EPOCHS,
            "Completed one-shot preparation phases.",
            "counter",
        );
        for (status, count) in snapshot.epochs.into_iter().filter(|(_, count)| *count != 0) {
            labeled_sample(output, EPOCHS, &[("status", status)], count);
        }
    }
    if snapshot.auctions.iter().any(|(_, timer)| timer.is_some()) {
        emit_timer_family(
            output,
            AUCTION,
            "One-shot auction duration in seconds.",
            false,
        );
        for (status, timer) in snapshot.auctions {
            if let Some(timer) = timer {
                render_timer_series(output, AUCTION, &[("status", status)], &timer, false);
            }
        }
    }
    for (name, help, timer) in [
        (
            "nanofaas_oneshot_operational_seconds",
            "Completed one-shot preparation duration in seconds.",
            snapshot.operational,
        ),
        (
            "nanofaas_oneshot_solver_seconds",
            "One-shot solver duration in seconds.",
            snapshot.solver,
        ),
    ] {
        if let Some(timer) = timer {
            emit_timer_family(output, name, help, false);
            render_timer_series(output, name, &[], &timer, false);
        }
    }
}
