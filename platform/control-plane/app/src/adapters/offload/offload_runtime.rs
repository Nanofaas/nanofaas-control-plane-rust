//! Bind the one-shot owner to the host's P2P service and forwarding routes.

use std::{io, sync::Arc, time::Duration};

use crate::{
    AppState,
    offload_epoch_lifecycle::{PeerContact, metrics::OneShotMetrics},
    offload_invocation::OffloadIngress,
    offload_p2p_ingress::{AuctionReplies, INITIATION_TOPIC, ScheduleReplies},
    offload_round_inbox::EpochTopic,
    offload_runtime_core::{OffloadStartup as Startup, RuntimeSettings},
    p2p_api::{ApplicationPeers, ApplicationRequests, ApplicationRoute, PeerSelection},
    p2p_membership_sync::Member,
    prometheus::{Collecting, Exposition, MetricSource, collected},
};
use nanofaas_core_api::metrics::Family;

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

/// Java creates each of these on its first event, so a missing one is absent.
pub(crate) struct OneShotSource(pub(crate) OneShotMetrics);

impl MetricSource for OneShotSource {
    fn families(&self) -> &'static [Family] {
        const {
            &[
                Family::counter(
                    "nanofaas_oneshot_epochs_total",
                    "Completed one-shot preparation phases.",
                ),
                Family::summary(
                    "nanofaas_oneshot_auction_seconds",
                    "One-shot auction duration in seconds.",
                ),
                Family::summary(
                    "nanofaas_oneshot_operational_seconds",
                    "Completed one-shot preparation duration in seconds.",
                ),
                Family::summary(
                    "nanofaas_oneshot_solver_seconds",
                    "One-shot solver duration in seconds.",
                ),
            ]
        }
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        let snapshot = self.0.snapshot();
        for (status, count) in snapshot.epochs {
            if count != 0 {
                out.sample(
                    "nanofaas_oneshot_epochs_total",
                    &[("status", status)],
                    count,
                );
            }
        }
        for (status, timer) in &snapshot.auctions {
            if let Some(timer) = timer {
                out.timer(
                    "nanofaas_oneshot_auction_seconds",
                    &[("status", status)],
                    timer,
                );
            }
        }
        for (name, timer) in [
            (
                "nanofaas_oneshot_operational_seconds",
                &snapshot.operational,
            ),
            ("nanofaas_oneshot_solver_seconds", &snapshot.solver),
        ] {
            if let Some(timer) = timer {
                out.timer(name, &[], timer);
            }
        }
        collected()
    }
}
