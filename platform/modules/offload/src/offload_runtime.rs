//! Compose membership transport with the one-shot owner and its ingress lifetimes.

use std::{collections::BTreeMap, future::Future, io, sync::Arc, time::Duration};

use axum::Router;
use tokio::sync::mpsc;

use crate::offload_epoch_lifecycle::metrics::OneShotMetrics;

use crate::{
    offload_actuation::EpochHost,
    offload_epoch_lifecycle::{
        ClockHealth, LogicalEpochService, LogicalEpochs, PeerContact, ScheduleTransport,
    },
    offload_p2p_ingress::{
        AuctionIngress, AuctionReplies, INITIATION_TOPIC, ScheduleIngress, ScheduleReplies,
    },
    offload_route_view::RouteView,
};

pub struct RuntimeSettings {
    pub clock_threshold: Option<Duration>,
    pub clock_max_age: Duration,
    pub drain_grace: Duration,
    pub preparation_budget: Duration,
    pub peer_timeout: Duration,
}

pub struct OffloadRuntime {
    ingress: AuctionIngress,
    scheduled_ingress: ScheduleIngress,
    owner: LogicalEpochService,
    admin: Router,
}

pub struct OffloadStartup {
    ingress: AuctionIngress,
    scheduled_ingress: ScheduleIngress,
}

impl OffloadStartup {
    pub fn new() -> Self {
        Self {
            ingress: AuctionIngress::new(),
            scheduled_ingress: ScheduleIngress::new(),
        }
    }

    pub fn auction_replies(&self) -> AuctionReplies {
        self.ingress.replies()
    }

    pub fn schedule_replies(&self) -> ScheduleReplies {
        self.scheduled_ingress.replies()
    }

    /// Installs the owner and lets the host attach its detached route view
    /// before either network ingress can admit messages.
    pub fn start<S, F>(
        self,
        host: impl EpochHost,
        settings: RuntimeSettings,
        roster: impl Fn() -> Arc<BTreeMap<String, PeerContact>> + Clone + Send + Sync + 'static,
        active_contact: impl Fn() -> Option<PeerContact> + Clone + Send + Sync + 'static,
        send: S,
        attach: impl FnOnce(RouteView),
    ) -> io::Result<OffloadRuntime>
    where
        S: Fn(String, &'static str, Arc<[u8]>) -> F + Clone + Send + Sync + 'static,
        F: Future<Output = Option<Vec<u8>>> + Send + 'static,
    {
        let Self {
            ingress,
            scheduled_ingress,
        } = self;
        let clock = settings
            .clock_threshold
            .and_then(|threshold| jiff::SignedDuration::try_from(threshold).ok())
            .zip(jiff::SignedDuration::try_from(settings.clock_max_age).ok())
            .and_then(|(threshold, max_age)| ClockHealth::new(threshold, max_age))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid one-shot clock bounds")
            })?;
        let (sender, inbox) = mpsc::channel(1);
        let schedule_send = send.clone();
        let schedule = ScheduleTransport::new(
            active_contact.clone(),
            roster.clone(),
            move |peer, bytes| schedule_send(peer, INITIATION_TOPIC, bytes),
        );
        let owner = LogicalEpochService::start(
            LogicalEpochs::unclaimed(
                settings.drain_grace,
                settings.preparation_budget,
                settings.peer_timeout,
            ),
            host,
            inbox,
            move |topic, peer, bytes| send(peer, topic.wire(), bytes),
            // Ingress checks selection. The owner fences its captured peer roster at preparation.
            || true,
            clock,
            Some(schedule),
        );
        let admin = owner.administrative_routes_with_active_endpoint(roster, active_contact);
        attach(owner.route_view());
        ingress.publish(Some(sender));
        scheduled_ingress.publish(owner.initiation_inbox());
        Ok(OffloadRuntime {
            ingress,
            scheduled_ingress,
            owner,
            admin,
        })
    }
}

impl OffloadRuntime {
    pub fn admin_routes(&self) -> Router {
        self.admin.clone()
    }

    pub fn metrics_reader(&self) -> OneShotMetrics {
        self.owner.metrics_reader()
    }

    pub async fn close(mut self) -> io::Result<()> {
        self.ingress.publish(None);
        self.scheduled_ingress.publish(None);
        self.owner
            .shutdown_final()
            .await
            .map_err(|error| io::Error::other(format!("one-shot shutdown failed: {error:?}")))
    }
}
