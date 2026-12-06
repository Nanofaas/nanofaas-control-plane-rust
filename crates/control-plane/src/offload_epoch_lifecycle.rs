//! Owns the bounded handoff between negotiated, active and retiring V2 epochs.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use tokio::sync::watch;

#[path = "offload_readiness_exchange.rs"]
mod exchange;

#[path = "offload_epoch_service.rs"]
mod service;
#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
pub(crate) use service::ClockHealth;
pub(crate) use service::LogicalEpochService;
#[cfg(feature = "offload-runtime-preview")]
pub(crate) use service::{EpochTopic, ScheduleInbox};
#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
pub(crate) use service::{PeerContact, ScheduleTransport};
#[path = "offload_route_view.rs"]
mod route_view;
use route_view::RoutePublication;
pub(crate) use route_view::{InvocationRoute, RouteView};

use crate::AppState;
use crate::offload_actuation::{ActuationError, EpochActuation};
use crate::offload_auction_state::AuctionState;
use crate::offload_coordinator::{ClosedAuction, EpochCoordinator};
use crate::offload_readiness::Readiness;
use crate::offload_round_inbox::Receipt;
use crate::offload_router::PlanRouter;
use crate::offload_settings::Snapshot;

struct Pending {
    epoch: i64,
    auction: AuctionState,
    actuation: EpochActuation,
    forecasts: BTreeMap<String, f64>,
    local_fallback: bool,
    activating: bool,
    configuration: Option<Arc<Snapshot>>,
}

struct Active {
    epoch: i64,
    actuation: EpochActuation,
    configuration: Option<Arc<Snapshot>>,
}

pub(crate) struct LogicalEpochs {
    session: Option<Arc<str>>,
    drain_grace: Duration,
    preparation_budget: Duration,
    peer_timeout: Duration,
    latest: Option<i64>,
    last_closed: Option<ClosedAuction>,
    pending: Option<Pending>,
    active: Option<Active>,
    previous: Option<EpochActuation>,
    draining: bool,
    grid: Option<(jiff::Timestamp, jiff::SignedDuration)>,
    routes: watch::Sender<RoutePublication>,
}

impl LogicalEpochs {
    pub(crate) fn new(
        session: String,
        drain_grace: Duration,
        preparation_budget: Duration,
        peer_timeout: Duration,
    ) -> Self {
        Self::with_session(
            Some(session.into()),
            drain_grace,
            preparation_budget,
            peer_timeout,
        )
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn unclaimed(
        drain_grace: Duration,
        preparation_budget: Duration,
        peer_timeout: Duration,
    ) -> Self {
        Self::with_session(None, drain_grace, preparation_budget, peer_timeout)
    }

    fn with_session(
        session: Option<Arc<str>>,
        drain_grace: Duration,
        preparation_budget: Duration,
        peer_timeout: Duration,
    ) -> Self {
        Self {
            session,
            drain_grace,
            preparation_budget,
            peer_timeout,
            latest: None,
            last_closed: None,
            pending: None,
            active: None,
            previous: None,
            draining: false,
            grid: None,
            routes: watch::Sender::new(RoutePublication::Idle),
        }
    }

    /// Accept a finished negotiation, releasing any expired partial activation first.
    /// Successful and still-preparing epochs keep their existing handoff rules.
    pub(crate) async fn stage(
        &mut self,
        state: &AppState,
        mut coordinator: EpochCoordinator,
        forecasts: BTreeMap<String, f64>,
        local_fallback: bool,
        configuration: Option<Arc<Snapshot>>,
    ) -> Result<(), ActuationError> {
        let (session, epoch) = coordinator
            .logical_identity()
            .ok_or(ActuationError::Phase)?;
        if !self.can_stage(session, epoch) {
            return Err(ActuationError::Phase);
        }
        let session = self.session.clone().unwrap_or_else(|| Arc::from(session));
        let activation_deadline = coordinator
            .logical_timing()
            .ok_or(ActuationError::Phase)?
            .activation;
        let actuation = EpochActuation::from_logical_auction(&mut coordinator, self.drain_grace)
            .ok_or(ActuationError::Phase)?;
        let (auction, receipts) = coordinator
            .into_closed_auction()
            .ok_or(ActuationError::Phase)?;
        if configuration.as_ref().is_some_and(|configuration| {
            configuration.revision != auction.envelope("", "").revision
                || configuration.settings.session_id.as_deref() != Some(session.as_ref())
                || self.grid.is_some_and(|grid| {
                    grid != (configuration.settings.anchor, configuration.settings.period)
                })
        }) {
            return Err(ActuationError::Phase);
        }
        if let Some(expired) = self.pending.as_mut().filter(|pending| pending.activating) {
            // The catalog owns accepted mutations even if the activation waiter
            // was cancelled. Keep its retirement target until release succeeds.
            expired.actuation.retire(state).await?;
            self.pending = None;
        }
        if self.active.is_none() {
            // A partial activation withdrew the old route. Release its remaining
            // replicas too, including on retry after a previous release failed.
            self.retire_previous(state).await?;
        }
        if tokio::time::Instant::now() >= activation_deadline {
            return Err(ActuationError::Phase);
        }
        if let Some(configuration) = &configuration {
            self.grid = Some((configuration.settings.anchor, configuration.settings.period));
        }
        self.pending = Some(Pending {
            epoch,
            actuation,
            auction,
            forecasts,
            local_fallback,
            activating: false,
            configuration,
        });
        self.last_closed = Some(receipts);
        self.latest = Some(epoch);
        self.session = Some(session);
        Ok(())
    }

    fn accepts_session(&self, session: &str) -> bool {
        !crate::java_text::java_is_blank(session)
            && self
                .session
                .as_deref()
                .is_none_or(|claimed| claimed == session)
    }

    fn can_stage(&self, session: &str, epoch: i64) -> bool {
        !self.draining
            && self.accepts_session(session)
            && self.latest.is_none_or(|latest| epoch > latest)
            && self
                .active
                .as_ref()
                .is_none_or(|active| !active.actuation.readiness_open())
            && self.pending.as_ref().is_none_or(|pending| {
                !pending.activating || !pending.actuation.accepts_activation()
            })
    }

    pub(crate) fn replay_auction_receipt(
        &self,
        peer: &str,
        bytes: &[u8],
        peers_current: bool,
    ) -> Receipt {
        self.last_closed
            .as_ref()
            .map_or(Receipt::Rejected, |closed| {
                closed.replay(peer, bytes, peers_current)
            })
    }

    pub(crate) fn router(&self) -> Option<&PlanRouter> {
        self.active.as_ref()?.actuation.router().map(Arc::as_ref)
    }

    pub(crate) fn route_view(&self) -> RouteView {
        RouteView(self.routes.subscribe())
    }

    fn preparation_limits(&self, configuration: Option<&Snapshot>) -> (Duration, Duration) {
        configuration.map_or(
            (self.preparation_budget, self.peer_timeout),
            |configuration| {
                let settings = &configuration.settings;
                (
                    Duration::try_from(settings.preparation_budget)
                        .expect("positive preparation budget"),
                    Duration::try_from(settings.negotiation.peer_timeout)
                        .expect("positive peer timeout"),
                )
            },
        )
    }

    fn publish_active(&self) {
        let published = self
            .active
            .as_ref()
            .and_then(|active| {
                Some(RoutePublication::Active(
                    Arc::clone(active.actuation.router()?),
                    active.configuration.clone(),
                ))
            })
            .unwrap_or(RoutePublication::Idle);
        self.routes.send_replace(published);
    }

    /// Transfer the old route out of service before changing any allocation.
    /// Keep ownership in this driver across awaits so cancellation can be retried.
    pub(crate) async fn activate_local(
        &mut self,
        state: &AppState,
        session: &str,
        epoch: i64,
    ) -> Result<(), ActuationError> {
        if self.draining || self.session.as_deref() != Some(session) || self.latest != Some(epoch) {
            return Err(ActuationError::Phase);
        }
        if self
            .active
            .as_ref()
            .is_some_and(|active| active.epoch == epoch)
        {
            return Ok(());
        }
        let (preparation_budget, _) = self.preparation_limits(
            self.pending
                .as_ref()
                .and_then(|pending| pending.configuration.as_deref()),
        );
        let pending = self
            .pending
            .as_mut()
            .filter(|pending| pending.epoch == epoch && pending.actuation.accepts_activation())
            .ok_or(ActuationError::Phase)?;
        if self.active.is_some() && self.previous.is_some() {
            return Err(ActuationError::Phase);
        }
        if !pending.activating {
            pending.actuation.start_preparation(preparation_budget);
            pending.activating = true;
        }
        let envelope = pending.auction.envelope("", "");
        self.routes.send_replace(RoutePublication::Transition {
            epoch,
            revision: envelope.revision,
            local: (envelope.sender, envelope.incarnation),
            deadline: pending.actuation.preparation_deadline(),
            generations: pending
                .auction
                .final_allocations()
                .map(|row| (row.function.to_owned(), row.identity.generation))
                .collect(),
            configuration: pending.configuration.clone(),
        });
        if let Some(mut old) = self.active.take() {
            old.actuation.withdraw();
            self.previous = Some(old.actuation);
        }
        let forecasts = pending
            .forecasts
            .iter()
            .map(|(name, rate)| (name.as_str(), *rate))
            .collect();
        let activation = pending
            .actuation
            .activate_local(state, &pending.auction, &forecasts, pending.local_fallback)
            .await;
        if let Err(error) = activation {
            self.routes.send_replace(RoutePublication::Idle);
            return Err(error);
        }
        let pending = self.pending.take().expect("activated pending epoch");
        self.active = Some(Active {
            epoch,
            actuation: pending.actuation,
            configuration: pending.configuration,
        });
        self.publish_active();
        Ok(())
    }

    pub(crate) fn readiness(&mut self, session: &str, epoch: i64) -> Option<&mut Readiness> {
        self.active_for(session, epoch)?.readiness()
    }

    pub(crate) fn finish(
        &mut self,
        state: &AppState,
        session: &str,
        epoch: i64,
    ) -> Result<(), ActuationError> {
        self.active_for(session, epoch)
            .ok_or(ActuationError::Phase)?
            .finish(state, true)?;
        self.publish_active();
        Ok(())
    }

    fn active_for(&mut self, session: &str, epoch: i64) -> Option<&mut EpochActuation> {
        self.active
            .as_mut()
            .filter(|active| {
                !self.draining && self.session.as_deref() == Some(session) && active.epoch == epoch
            })
            .map(|active| &mut active.actuation)
    }

    /// Clean up replicas that the successor did not take, after the handoff.
    pub(crate) async fn retire_previous(&mut self, state: &AppState) -> Result<(), ActuationError> {
        if self
            .pending
            .as_ref()
            .is_some_and(|pending| pending.activating)
        {
            return Err(ActuationError::Phase);
        }
        if let Some(previous) = &mut self.previous {
            previous.retire(state).await?;
            self.previous = None;
        }
        Ok(())
    }

    pub(crate) async fn drain(&mut self, state: &AppState) -> Result<(), ActuationError> {
        self.draining = true;
        self.routes.send_replace(RoutePublication::Draining);
        self.last_closed = None;
        if let Some(active) = &mut self.active {
            active.actuation.withdraw();
        }
        if let Some(pending) = &mut self.pending {
            pending.actuation.retire(state).await?;
            self.pending = None;
        }
        if let Some(active) = &mut self.active {
            active.actuation.retire(state).await?;
            self.active = None;
        }
        self.retire_previous(state).await?;
        self.draining = false;
        Ok(())
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    fn can_release(&self) -> bool {
        self.active
            .as_ref()
            .is_none_or(|active| !active.actuation.has_live_commitment())
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    fn reopen_after_release(&self) {
        debug_assert!(!self.draining && self.active.is_none() && self.pending.is_none());
        self.routes.send_replace(RoutePublication::Idle);
    }
}
