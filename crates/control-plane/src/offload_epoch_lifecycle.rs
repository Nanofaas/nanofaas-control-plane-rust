//! Owns the bounded handoff between negotiated, active and retiring epochs.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use tokio::sync::watch;

#[path = "offload_readiness_exchange.rs"]
mod exchange;

#[path = "offload_epoch_service.rs"]
mod service;
#[cfg(all(feature = "forecasting", offload_profiles))]
pub(crate) use service::ClockHealth;
pub(crate) use service::LogicalEpochService;
#[cfg(offload_one_shot)]
pub(crate) use service::ScheduleInbox;
#[cfg(all(test, feature = "forecasting", offload_profiles))]
pub(crate) use service::legacy_timing_test_service;
#[cfg(all(feature = "forecasting", offload_profiles))]
pub(crate) use service::{PeerContact, ScheduleTransport};
#[path = "offload_route_view.rs"]
mod route_view;
pub(crate) use route_view::{InvocationRoute, RouteView};
use route_view::{LegacyRouteClock, RoutePublication};

use crate::AppState;
use crate::offload_actuation::{ActuationError, EpochActuation, LegacyWindow};
use crate::offload_auction_state::AuctionState;
use crate::offload_coordinator::{ClosedAuction, EpochCoordinator};
use crate::offload_readiness::Readiness;
#[cfg(offload_one_shot)]
pub(crate) use crate::offload_round_inbox::EpochTopic;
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

impl Pending {
    fn start_preparation(&mut self, budget: Duration) {
        if !self.activating {
            self.actuation.start_preparation(budget);
            self.activating = true;
        }
    }

    async fn prepare_local(&mut self, state: &AppState) -> Result<(), ActuationError> {
        let forecasts = self
            .forecasts
            .iter()
            .map(|(name, rate)| (name.as_str(), *rate))
            .collect();
        self.actuation
            .activate_local(state, &self.auction, &forecasts, self.local_fallback)
            .await
    }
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
    legacy_reserved_until: Option<i128>,
    last_closed: Option<ClosedAuction>,
    pending: Option<Pending>,
    active: Option<Active>,
    previous: Option<EpochActuation>,
    draining: bool,
    grid: Option<(jiff::Timestamp, jiff::SignedDuration)>,
    routes: Arc<watch::Sender<RoutePublication>>,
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

    #[cfg(all(feature = "forecasting", offload_profiles))]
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
            legacy_reserved_until: None,
            last_closed: None,
            pending: None,
            active: None,
            previous: None,
            draining: false,
            grid: None,
            routes: Arc::new(watch::Sender::new(RoutePublication::Idle)),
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
        let grid = configuration
            .as_ref()
            .map(|configuration| (configuration.settings.anchor, configuration.settings.period));
        self.install_pending(
            state,
            Pending {
                epoch,
                actuation,
                auction,
                forecasts,
                local_fallback,
                activating: false,
                configuration,
            },
            receipts,
            activation_deadline,
        )
        .await?;
        if grid.is_some() {
            self.grid = grid;
        }
        self.session = Some(session);
        Ok(())
    }

    /// Stage a sessionless V1 auction. The caller supplies the monotonic
    /// projection of the frozen UTC window; readiness closes at its start.
    pub(crate) async fn stage_v1(
        &mut self,
        state: &AppState,
        mut coordinator: EpochCoordinator,
        forecasts: BTreeMap<String, f64>,
        local_fallback: bool,
        configuration: Option<Arc<Snapshot>>,
        window: LegacyWindow,
        wall_now: jiff::Timestamp,
    ) -> Result<(), ActuationError> {
        let epoch = coordinator
            .sessionless_identity()
            .ok_or(ActuationError::Phase)?;
        let envelope = coordinator.auction().envelope("", "");
        if !self.can_stage_v1(epoch, envelope.start, wall_now.as_nanosecond()) {
            return Err(ActuationError::Phase);
        }
        let receive_until = window.receive_until().ok_or(ActuationError::Phase)?;
        let readiness = coordinator
            .take_readiness(Some(receive_until))
            .ok_or(ActuationError::Phase)?;
        let actuation = EpochActuation::from_legacy_window(readiness, window, self.drain_grace)
            .ok_or(ActuationError::Phase)?;
        let (auction, receipts) = coordinator
            .into_closed_auction_at(window.starts_at)
            .ok_or(ActuationError::Phase)?;
        if configuration.as_ref().is_some_and(|configuration| {
            configuration.revision != auction.envelope("", "").revision
                || configuration.settings.schema_version != 1
                || configuration.settings.session_id.is_some()
        }) {
            return Err(ActuationError::Phase);
        }
        self.install_pending(
            state,
            Pending {
                epoch,
                actuation,
                auction,
                forecasts,
                local_fallback,
                activating: false,
                configuration,
            },
            receipts,
            window.starts_at,
        )
        .await
    }

    async fn install_pending(
        &mut self,
        state: &AppState,
        pending: Pending,
        receipts: ClosedAuction,
        activation_deadline: tokio::time::Instant,
    ) -> Result<(), ActuationError> {
        if let Some(expired) = self.pending.as_mut().filter(|pending| pending.activating) {
            // Accepted catalog work can outlive the caller. Keep the retirement
            // target available until release succeeds.
            expired.actuation.retire(state).await?;
            self.pending = None;
        }
        if self.active.is_none() || pending.actuation.legacy_labels().is_some() {
            self.retire_previous(state).await?;
        }
        if tokio::time::Instant::now() >= activation_deadline {
            return Err(ActuationError::Phase);
        }
        self.latest = Some(pending.epoch);
        self.pending = Some(pending);
        self.last_closed = Some(receipts);
        Ok(())
    }

    fn accepts_session(&self, session: &str) -> bool {
        !crate::java_text::java_is_blank(session)
            && (self.session.is_some() || self.latest.is_none())
            && self
                .session
                .as_deref()
                .is_none_or(|claimed| claimed == session)
    }

    fn can_stage(&self, session: &str, epoch: i64) -> bool {
        !self.draining
            && !self.is_closing()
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

    fn can_stage_v1(&self, epoch: i64, starts_at: i128, now: i128) -> bool {
        !self.draining
            && !self.is_closing()
            && self.session.is_none()
            && now < starts_at
            && self.latest.is_none_or(|latest| epoch > latest)
            && self
                .legacy_reserved_until
                .is_none_or(|end| starts_at >= end)
            && self.active.as_ref().is_none_or(|active| {
                active
                    .actuation
                    .legacy_labels()
                    .is_some_and(|(_, end)| starts_at >= end)
            })
            && self.pending.as_ref().is_none_or(|pending| {
                if pending.actuation.finalized() {
                    pending
                        .actuation
                        .legacy_labels()
                        .is_some_and(|(_, end)| now >= end)
                } else {
                    !pending.activating || !pending.actuation.accepts_activation()
                }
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

    fn is_closing(&self) -> bool {
        matches!(*self.routes.borrow(), RoutePublication::Closing)
    }

    fn publish(&self, publication: RoutePublication) -> bool {
        self.routes.send_if_modified(|current| {
            if matches!(current, RoutePublication::Closing) {
                return false;
            }
            *current = publication;
            true
        })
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

    fn publish_active(&self) -> bool {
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
        self.publish(published)
    }

    /// Transfer the old route out of service before changing any allocation.
    /// Keep ownership in this driver across awaits so cancellation can be retried.
    pub(crate) async fn activate_local(
        &mut self,
        state: &AppState,
        session: &str,
        epoch: i64,
    ) -> Result<(), ActuationError> {
        if self.draining
            || self.is_closing()
            || self.session.as_deref() != Some(session)
            || self.latest != Some(epoch)
        {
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
        pending.start_preparation(preparation_budget);
        let envelope = pending.auction.envelope("", "");
        let transition = RoutePublication::Transition {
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
        };
        if !self.publish(transition) {
            return Err(ActuationError::Phase);
        }
        if let Some(mut old) = self.active.take() {
            old.actuation.withdraw();
            self.previous = Some(old.actuation);
        }
        let pending = self.pending.as_mut().expect("validated pending epoch");
        if let Err(error) = pending.prepare_local(state).await {
            self.publish(RoutePublication::Idle);
            return Err(error);
        }
        let pending = self.pending.take().expect("activated pending epoch");
        self.active = Some(Active {
            epoch,
            actuation: pending.actuation,
            configuration: pending.configuration,
        });
        self.publish_active()
            .then_some(())
            .ok_or(ActuationError::Phase)
    }

    /// Prepare the staged V1 auction without publishing its route. The legacy
    /// window keeps the plan unroutable until `starts_at`.
    pub(crate) async fn prepare_v1(
        &mut self,
        state: &AppState,
        epoch: i64,
    ) -> Result<(), ActuationError> {
        if self.draining || self.session.is_some() || self.latest != Some(epoch) {
            return Err(ActuationError::Phase);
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
        if pending.actuation.prepared() {
            return Ok(());
        }
        pending.start_preparation(preparation_budget);
        pending.prepare_local(state).await?;
        if pending.actuation.has_reserved_inbound() {
            let (_, end) = pending
                .actuation
                .legacy_labels()
                .ok_or(ActuationError::Phase)?;
            self.legacy_reserved_until = self.legacy_reserved_until.max(Some(end));
        }
        Ok(())
    }

    /// Finalize the V1 readiness exchange before `starts_at` without publishing
    /// the route. Activation remains a separate caller-owned seam.
    pub(crate) fn finish_v1(
        &mut self,
        state: &AppState,
        epoch: i64,
        exchange_complete: bool,
    ) -> Result<crate::offload_actuation::ActivationOutcome, ActuationError> {
        if self.draining || self.session.is_some() || self.latest != Some(epoch) {
            return Err(ActuationError::Phase);
        }
        let actuation = &mut self
            .pending
            .as_mut()
            .filter(|pending| pending.epoch == epoch)
            .ok_or(ActuationError::Phase)?
            .actuation;
        actuation.finish(state, exchange_complete)?;
        actuation.activation_outcome().ok_or(ActuationError::Phase)
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    pub(super) fn legacy_publication_window(
        &self,
    ) -> Option<(tokio::time::Instant, tokio::time::Instant)> {
        self.pending.as_ref()?.actuation.legacy_publication_window()
    }

    /// Transfer the V1 plan at the start of its reserved window. Preparation
    /// owns all catalog changes. Publication only moves the completed state.
    pub(crate) fn activate_v1(&mut self, clock: &LegacyRouteClock) -> bool {
        if self.draining || self.session.is_some() || self.previous.is_some() {
            return false;
        }
        let Some(now) = clock().map(|now| now.as_nanosecond()) else {
            return false;
        };
        let Some(router) = self
            .pending
            .as_ref()
            .filter(|pending| {
                pending.actuation.finalized()
                    && pending
                        .actuation
                        .legacy_labels()
                        .is_some_and(|(start, end)| (start..end).contains(&now))
            })
            .and_then(|pending| pending.actuation.router())
            .cloned()
        else {
            return false;
        };
        let pending = self.pending.take().expect("ready legacy plan");
        self.previous = self.active.take().map(|mut active| {
            active.actuation.withdraw();
            active.actuation
        });
        let configuration = pending.configuration.clone();
        self.active = Some(Active {
            epoch: pending.epoch,
            actuation: pending.actuation,
            configuration: pending.configuration,
        });
        self.publish(RoutePublication::Legacy(
            router,
            configuration,
            Arc::clone(clock),
        ))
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
        self.publish_active()
            .then_some(())
            .ok_or(ActuationError::Phase)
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
        self.publish(RoutePublication::Draining);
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
        self.legacy_reserved_until = None;
        self.draining = false;
        Ok(())
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    fn can_release(&self) -> bool {
        let now = jiff::Timestamp::now().as_nanosecond();
        self.legacy_reserved_until.is_none_or(|until| now >= until)
            && self
                .pending
                .as_ref()
                .is_none_or(|pending| !pending.actuation.has_live_commitment())
            && self
                .active
                .as_ref()
                .is_none_or(|active| !active.actuation.has_live_commitment())
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    fn reopen_after_release(&self) {
        debug_assert!(!self.draining && self.active.is_none() && self.pending.is_none());
        self.publish(RoutePublication::Idle);
    }
}
