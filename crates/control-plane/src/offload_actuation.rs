//! Apply a finalized one-shot auction through the owned catalog mutations.

use std::collections::BTreeMap;

use crate::AppState;
use crate::catalog_coordinator::{MutationError, PreparedOneShot};
use crate::generation::FunctionGeneration;
use crate::offload_auction_state::{AuctionState, RoundStatus};
use crate::offload_readiness::Readiness;
use crate::offload_router::{PlanRouter, RouteError};
use crate::offload_routing_plan::{
    PreparedRouting, ReplicaObservation, RoutingError, prepare_local, same_epoch,
};

pub(crate) enum ActuationError {
    Phase,
    Mutation(MutationError),
    Routing(RoutingError),
    Route(RouteError),
}

impl std::fmt::Debug for ActuationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Phase => formatter.write_str("wrong actuation phase"),
            Self::Mutation(error) => error.fmt(formatter),
            Self::Routing(error) => error.fmt(formatter),
            Self::Route(error) => error.fmt(formatter),
        }
    }
}

pub(crate) struct EpochActuation {
    readiness: Readiness,
    changes: BTreeMap<String, PreparedOneShot>,
    draft: Option<PreparedRouting>,
    router: Option<PlanRouter>,
    local_fallback: bool,
}

impl EpochActuation {
    pub(crate) fn new(readiness: Readiness) -> Self {
        Self {
            readiness,
            changes: BTreeMap::new(),
            draft: None,
            router: None,
            local_fallback: false,
        }
    }

    pub(crate) fn router(&self) -> Option<&PlanRouter> {
        self.router.as_ref()
    }

    pub(crate) fn readiness(&mut self) -> Option<&mut Readiness> {
        self.draft
            .as_ref()
            .filter(|draft| draft.advertised())
            .map(|_| &mut self.readiness)
    }

    /// Stage a local-only plan from the catalog's fenced readiness receipts.
    /// Keep successful preparations so a failed scale can be retried in place.
    pub(crate) async fn stage_local(
        &mut self,
        state: &AppState,
        auction: &AuctionState,
        forecasts: &BTreeMap<&str, f64>,
        local_fallback: bool,
    ) -> Result<(), ActuationError> {
        let epoch = self.readiness.context().0;
        if self.router.is_some()
            || auction.status() != RoundStatus::Finalized
            || !same_epoch(&auction.envelope("", ""), epoch)
        {
            return Err(ActuationError::Phase);
        }
        let mut work = Vec::new();
        for row in auction.final_allocations() {
            if !forecasts
                .get(row.function)
                .is_some_and(|rate| rate.is_finite() && *rate >= 0.0)
            {
                return Err(ActuationError::Routing(RoutingError::InvalidForecast(
                    row.function.into(),
                )));
            }
            let target = u64::try_from(row.identity.generation)
                .ok()
                .and_then(|id| FunctionGeneration::new(row.function, id).ok())
                .ok_or_else(|| {
                    ActuationError::Routing(RoutingError::InvalidObservation(row.function.into()))
                })?;
            if let Some(change) = self.changes.get(row.function) {
                if change.target() != &target
                    || change.status.desired_replicas != row.desired_replicas
                {
                    return Err(ActuationError::Phase);
                }
                continue;
            }
            let current = state
                .one_shot_desired_replicas(&target)
                .map_err(ActuationError::Mutation)?;
            work.push((row.desired_replicas > current, target, row.desired_replicas));
        }
        // Free the memory of shrinking functions before starting any growth.
        work.sort_by_key(|(grows, _, _)| *grows);
        for (_, target, count) in work {
            let change = state
                .prepare_one_shot_replicas(target, epoch.epoch, count)
                .await
                .map_err(ActuationError::Mutation)?;
            self.changes
                .insert(change.target().function.clone(), change);
        }
        let observations = self
            .changes
            .iter()
            .map(|(name, change)| {
                (
                    name.as_str(),
                    ReplicaObservation {
                        // This id was checked against the auction's i64 identity.
                        generation: change.target().id as i64,
                        ready: change.status.ready_replicas,
                    },
                )
            })
            .collect();
        let draft = prepare_local(auction, &self.readiness, &observations, forecasts)
            .map_err(ActuationError::Routing)?;
        let router = PlanRouter::new(draft.local_plan().clone(), local_fallback)
            .map_err(ActuationError::Route)?;
        self.draft = Some(draft);
        self.router = Some(router);
        self.local_fallback = local_fallback;
        Ok(())
    }

    /// Expose READY only after the installed plan's queue admissions open.
    pub(crate) async fn open_local(&mut self, state: &AppState) -> Result<(), ActuationError> {
        let draft = self
            .draft
            .as_mut()
            .filter(|draft| !draft.advertised())
            .ok_or(ActuationError::Phase)?;
        for change in self.changes.values() {
            state
                .publish_one_shot_replicas(change.clone())
                .await
                .map_err(ActuationError::Mutation)?;
        }
        draft
            .advertise(&mut self.readiness)
            .map_err(ActuationError::Routing)
    }

    /// Atomically replace the local-only picker with one that includes ACKed grants.
    pub(crate) fn finish(&mut self, state: &AppState) -> Result<(), ActuationError> {
        let draft = self.draft.as_ref().ok_or(ActuationError::Phase)?;
        let plan = draft
            .publish(&self.readiness, |name, generation| {
                matches!(state.dispatch_lookup(name),
                    crate::registry::DispatchLookup::Available(_, current)
                    if Ok(current) == u64::try_from(generation))
            })
            .map_err(ActuationError::Routing)?;
        self.router =
            Some(PlanRouter::new(plan, self.local_fallback).map_err(ActuationError::Route)?);
        self.readiness.close();
        self.draft = None;
        Ok(())
    }
}
