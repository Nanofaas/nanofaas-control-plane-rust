//! Build the immutable routing plan from the physically ready part of an auction.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::offload_auction_state::{Assignment, AuctionState, RoundEnvelope, RoundStatus};
use crate::offload_bids::MAX_EXACT_UNITS;
use crate::offload_readiness::Readiness;

#[derive(Clone, Copy)]
pub(crate) struct ReplicaObservation {
    pub(crate) generation: i64,
    pub(crate) ready: i32,
}

#[derive(Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FunctionPlan {
    pub(crate) version: String,
    pub(crate) generation: i64,
    pub(crate) ready_replicas: i32,
    pub(crate) local_rate: f64,
    pub(crate) cloud_rate: f64,
    pub(crate) forecast_rate: f64,
    #[serde(rename = "memoryMiB")]
    pub(crate) memory_mib: i64,
    pub(crate) demand_seconds: f64,
    pub(crate) utilization: f64,
    pub(crate) inbound: Vec<Assignment>,
    pub(crate) outbound: Vec<Assignment>,
}

#[derive(Clone)]
pub(crate) struct RoutingPlan {
    pub(crate) local: RoundEnvelope,
    pub(crate) quantum: f64,
    pub(crate) functions: BTreeMap<String, FunctionPlan>,
}

pub(crate) struct PreparedRouting {
    plan: Arc<RoutingPlan>,
    advertised: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RoutingError {
    WrongEpoch,
    InvalidObservation(String),
    InvalidForecast(String),
    InvalidGrant,
    Infeasible(String),
}

pub(crate) fn same_epoch(left: &RoundEnvelope, right: &RoundEnvelope) -> bool {
    left.sender == right.sender
        && left.incarnation == right.incarnation
        && (left.epoch, left.round, left.revision, left.start, left.end)
            == (
                right.epoch,
                right.round,
                right.revision,
                right.start,
                right.end,
            )
}

pub(crate) fn prepare_local(
    auction: &AuctionState,
    readiness: &Readiness,
    observed: &BTreeMap<&str, ReplicaObservation>,
    forecasts: &BTreeMap<&str, f64>,
) -> Result<PreparedRouting, RoutingError> {
    let (local, quantum) = readiness.context();
    if auction.status() != RoundStatus::Finalized
        || !same_epoch(&auction.envelope("", ""), local)
        || local.revision < 1
        || !quantum.is_finite()
        || quantum <= 0.0
    {
        return Err(RoutingError::WrongEpoch);
    }
    let local = local.clone();
    let mut functions = BTreeMap::new();
    let mut capacities = BTreeMap::new();
    for row in auction.final_allocations() {
        let observation = observed
            .get(row.function)
            .filter(|value| value.generation == row.identity.generation && value.ready >= 0)
            .ok_or_else(|| RoutingError::InvalidObservation(row.function.into()))?;
        let forecast_rate = forecasts
            .get(row.function)
            .copied()
            .filter(|rate| rate.is_finite() && *rate >= 0.0)
            .ok_or_else(|| RoutingError::InvalidForecast(row.function.into()))?;
        let ready_replicas = observation.ready.min(row.desired_replicas);
        let demand_seconds = row.solver_demand / quantum;
        if !demand_seconds.is_finite() || demand_seconds <= 0.0 {
            return Err(RoutingError::Infeasible(row.function.into()));
        }
        // Keep the multiply/divide order of the Java actuator when flooring.
        let capacity = (f64::from(ready_replicas) * row.utilization / row.solver_demand)
            .floor()
            .min(MAX_EXACT_UNITS as f64) as i64;
        capacities.insert(row.function, (capacity, row.local_units));
        functions.insert(
            row.function.into(),
            FunctionPlan {
                version: row.identity.version.clone(),
                generation: row.identity.generation,
                ready_replicas,
                local_rate: 0.0,
                cloud_rate: 0.0,
                forecast_rate,
                memory_mib: row.memory_mib,
                demand_seconds,
                utilization: row.utilization,
                inbound: Vec::new(),
                outbound: Vec::new(),
            },
        );
    }

    // Readiness owns a BTreeMap keyed by the stable grant ID. Inbound grants
    // have precedence over local traffic so the seller can honor advertised rates.
    for grant in readiness.inbound_grants() {
        let Some((capacity, _)) = capacities.get_mut(grant.function.as_str()) else {
            return Err(RoutingError::InvalidGrant);
        };
        let row: &mut FunctionPlan = functions
            .get_mut(&grant.function)
            .ok_or(RoutingError::InvalidGrant)?;
        if grant.epoch != local.epoch
            || grant.seller_incarnation != local.incarnation
            || grant.seller_generation != row.generation
            || grant.version != row.version
            || !(0..=MAX_EXACT_UNITS).contains(&grant.quantity)
        {
            return Err(RoutingError::InvalidGrant);
        }
        let quantity = grant.quantity.min(*capacity);
        *capacity -= quantity;
        if grant.ready && quantity != grant.quantity {
            return Err(RoutingError::InvalidGrant);
        }
        row.inbound.push(
            grant
                .confirmed(quantity)
                .ok_or(RoutingError::InvalidGrant)?,
        );
    }
    for (function, (capacity, local_units)) in capacities {
        let row = functions.get_mut(function).expect("prepared function");
        row.local_rate = local_units.min(capacity as f64) * quantum;
    }
    let mut plan = RoutingPlan {
        local,
        quantum,
        functions,
    };
    plan.recalculate()?;
    Ok(PreparedRouting {
        plan: Arc::new(plan),
        advertised: false,
    })
}

impl PreparedRouting {
    pub(crate) fn local_plan(&self) -> &Arc<RoutingPlan> {
        &self.plan
    }

    pub(crate) fn advertised(&self) -> bool {
        self.advertised
    }

    /// The caller first installs the seller plan and its admission fences.
    pub(crate) fn advertise(&mut self, readiness: &mut Readiness) -> Result<(), RoutingError> {
        let (local, quantum) = readiness.context();
        if !same_epoch(&self.plan.local, local) || self.plan.quantum != quantum {
            return Err(RoutingError::WrongEpoch);
        }
        let amounts = self
            .plan
            .functions
            .values()
            .flat_map(|row| row.inbound.iter())
            .map(|grant| (grant.id.clone(), grant.quantity))
            .collect();
        if !readiness.install_local(&amounts) {
            return Err(RoutingError::InvalidGrant);
        }
        self.advertised = true;
        Ok(())
    }

    pub(crate) fn publish(
        &self,
        readiness: &Readiness,
        generation_is_current: impl Fn(&str, i64) -> bool,
    ) -> Result<RoutingPlan, RoutingError> {
        if !self.advertised {
            return Err(RoutingError::InvalidGrant);
        }
        let mut plan = self.plan.as_ref().clone();
        let (local, quantum) = readiness.context();
        if !same_epoch(&plan.local, local) || plan.quantum != quantum {
            return Err(RoutingError::WrongEpoch);
        }

        for grant in readiness
            .committed()
            .filter(|grant| grant.buyer == local.sender)
        {
            let row = plan
                .functions
                .get_mut(&grant.function)
                .ok_or(RoutingError::InvalidGrant)?;
            if grant.epoch != local.epoch
                || grant.buyer_incarnation != local.incarnation
                || grant.buyer_generation != row.generation
                || grant.version != row.version
            {
                return Err(RoutingError::InvalidGrant);
            }
            row.outbound.push(grant);
        }

        for (name, row) in &plan.functions {
            if !generation_is_current(name, row.generation) {
                return Err(RoutingError::InvalidObservation(name.clone()));
            }
        }
        plan.recalculate()?;
        Ok(plan)
    }
}

impl RoutingPlan {
    fn recalculate(&mut self) -> Result<(), RoutingError> {
        let quantum = self.quantum;
        for (name, row) in &mut self.functions {
            let rate = |grants: &[Assignment]| {
                grants
                    .iter()
                    .map(|grant| i128::from(grant.quantity))
                    .sum::<i128>() as f64
                    * quantum
            };
            let inbound = rate(&row.inbound);
            let outbound = rate(&row.outbound);
            row.cloud_rate = (row.forecast_rate - row.local_rate - outbound).max(0.0);
            let capacity = f64::from(row.ready_replicas) * row.utilization / row.demand_seconds;
            if [inbound, outbound, row.local_rate, row.cloud_rate]
                .iter()
                .any(|value| !value.is_finite() || *value < 0.0)
                || (row.ready_replicas == 0 && (inbound > 0.0 || row.local_rate > 0.0))
                || (row.local_rate + inbound) > capacity + 1e-9
                || (row.local_rate + outbound + row.cloud_rate)
                    > row.forecast_rate + quantum / 2.0 + 1e-9
            {
                return Err(RoutingError::Infeasible(name.clone()));
            }
        }
        Ok(())
    }

    pub(crate) fn valid_at(&self, now: i128) -> bool {
        (self.local.start..self.local.end).contains(&now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_accepts_nearest_quantum_rounding_and_rejects_excess_rate() {
        let mut plan = RoutingPlan {
            local: RoundEnvelope {
                sender: "a".into(),
                incarnation: "run".into(),
                target: String::new(),
                round: 0,
                message: String::new(),
                epoch: 1,
                start: 0,
                end: 60,
                revision: 1,
            },
            quantum: 0.05,
            functions: BTreeMap::from([(
                "f".into(),
                FunctionPlan {
                    version: "v".into(),
                    generation: 3,
                    ready_replicas: 1,
                    local_rate: 0.25,
                    cloud_rate: 0.0,
                    forecast_rate: 0.24,
                    memory_mib: 1,
                    demand_seconds: 1.0,
                    utilization: 1.0,
                    inbound: Vec::new(),
                    outbound: Vec::new(),
                },
            )]),
        };
        assert_eq!(plan.recalculate(), Ok(()));
        assert_eq!(plan.functions["f"].local_rate, 0.25);
        assert_eq!(plan.functions["f"].cloud_rate, 0.0);

        plan.functions.get_mut("f").unwrap().local_rate = 0.27;
        assert_eq!(
            plan.recalculate(),
            Err(RoutingError::Infeasible("f".into()))
        );
    }
}
