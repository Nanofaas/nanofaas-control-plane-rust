//! One epoch owner tracks offers, bids, provisional assignments and replicas.
//! A round stages changes until the restricted replica solve succeeds.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write;
use std::sync::Arc;

use aws_lc_rs::digest::{Context, SHA256};

use super::offload_auction_memory::MemoryError;
use crate::offload_auction_memory::{
    MemoryDemand, local_fallback_replicas, remaining_memory, reserve_replicas,
};
use crate::offload_bids::{
    Bid, BidError, BidOptions, BidProposal, Demand, MAX_EXACT_UNITS, MAX_MESSAGES, Offer,
};
use crate::offload_solver::{
    LocalProblem, LocalReplicaSolver, LocalSolution, Model, SolveLimits, SolveStatus,
};
use nanofaas_core_api::java_text::java_is_blank;

pub struct AuctionEpoch {
    pub node: String,
    pub incarnation: String,
    pub epoch: i64,
    pub start: i128,
    pub end: i128,
    pub revision: i64,
}

pub struct FinalAllocation<'a> {
    pub function: &'a str,
    pub identity: &'a FunctionVersion,
    pub desired_replicas: i32,
    pub local_units: f64,
    pub memory_mib: i64,
    pub solver_demand: f64,
    pub utilization: f64,
}

pub struct FunctionVersion {
    pub version: String,
    pub generation: i64,
}

#[derive(Clone)]
pub struct RoundEnvelope {
    pub sender: String,
    pub incarnation: String,
    pub target: String,
    pub round: i32,
    pub message: String,
    pub epoch: i64,
    pub start: i128,
    pub end: i128,
    pub revision: i64,
}

pub struct ReceivedBid {
    pub envelope: RoundEnvelope,
    pub bid: Bid,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Assignment {
    pub id: String,
    #[serde(rename = "buyerId")]
    pub buyer: String,
    pub buyer_incarnation: String,
    #[serde(rename = "sellerId")]
    pub seller: String,
    pub seller_incarnation: String,
    pub function: String,
    pub version: String,
    pub seller_generation: i64,
    pub buyer_generation: i64,
    pub epoch: i64,
    pub quantity: i64,
    #[serde(rename = "readyConfirmed")]
    pub ready: bool,
}

impl Assignment {
    pub fn confirmed(&self, quantity: i64) -> Option<Self> {
        (0..=self.quantity).contains(&quantity).then(|| Self {
            quantity,
            ready: true,
            ..self.clone()
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundStatus {
    Negotiating,
    Closed,
    Finalized,
    AssignmentLimit,
    Solver(SolveStatus),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuctionError {
    InvalidInitialPlan,
    Memory(MemoryError),
}

#[derive(Clone, Copy)]
pub struct SellerPrices {
    eta: f64,
    zeta: f64,
}

impl SellerPrices {
    pub fn new(eta: f64, zeta: f64) -> Option<Self> {
        (eta.is_finite() && eta >= 0.0 && (0.0..=1.0).contains(&zeta)).then_some(Self { eta, zeta })
    }
}

struct FunctionState {
    identity: FunctionVersion,
    replicas: i32,
    price: f64,
}

pub struct AuctionState {
    epoch: AuctionEpoch,
    peers: Arc<BTreeMap<String, String>>,
    problem: LocalProblem,
    functions: Vec<FunctionState>,
    round: i32,
    offers: BTreeMap<(String, String), Offer>,
    bids: Vec<(usize, ReceivedBid)>,
    seen: HashSet<(String, String)>,
    assignments: Vec<Assignment>,
    status: RoundStatus,
    round_changed: bool,
    local_fallback: bool,
    solver_nanos: u64,
}

impl AuctionState {
    pub fn open(
        epoch: AuctionEpoch,
        peers: Arc<BTreeMap<String, String>>,
        mut problem: LocalProblem,
        identities: Vec<FunctionVersion>,
        initial: &LocalSolution,
    ) -> Result<Self, AuctionError> {
        let count = problem.functions.len();
        if count != initial.local().len()
            || count != initial.offload().len()
            || initial.status() != SolveStatus::Optimal
        {
            return Err(AuctionError::InvalidInitialPlan);
        }
        for (index, row) in problem.functions.iter_mut().enumerate() {
            row.fixed_local = initial.local()[index];
            row.fixed_offload = initial.offload()[index];
        }
        let mut auction =
            Self::open_with_counts(epoch, peers, problem, identities, initial.replicas(), false)?;
        auction.record_solve(initial);
        Ok(auction)
    }

    pub fn open_local_fallback(
        epoch: AuctionEpoch,
        peers: Arc<BTreeMap<String, String>>,
        mut problem: LocalProblem,
        identities: Vec<FunctionVersion>,
    ) -> Result<Self, AuctionError> {
        let costs: Vec<_> = problem.functions.iter().map(|row| row.memory_mib).collect();
        let replicas = local_fallback_replicas(problem.memory_capacity_mib, &costs)
            .map_err(AuctionError::Memory)?;
        for row in &mut problem.functions {
            row.fixed_local = 0.0;
            row.fixed_offload = 0.0;
            row.inbound = 0.0;
        }
        Self::open_with_counts(epoch, peers, problem, identities, &replicas, true)
    }

    fn open_with_counts(
        epoch: AuctionEpoch,
        peers: Arc<BTreeMap<String, String>>,
        problem: LocalProblem,
        identities: Vec<FunctionVersion>,
        replicas: &[i32],
        local_fallback: bool,
    ) -> Result<Self, AuctionError> {
        let count = problem.functions.len();
        if count == 0
            || count != identities.len()
            || count != replicas.len()
            || identities
                .iter()
                .any(|id| id.generation < 1 || java_is_blank(&id.version))
            || java_is_blank(&epoch.node)
            || java_is_blank(&epoch.incarnation)
            || epoch.revision < 0
            || epoch.epoch < 0
            || epoch.start >= epoch.end
        {
            return Err(AuctionError::InvalidInitialPlan);
        }
        remaining_memory(
            problem.memory_capacity_mib,
            problem
                .functions
                .iter()
                .map(|row| row.memory_mib)
                .zip(replicas.iter().copied()),
        )
        .map_err(AuctionError::Memory)?;
        let functions = identities
            .into_iter()
            .zip(replicas)
            .map(|(identity, &replicas)| FunctionState {
                identity,
                replicas,
                price: 0.0,
            })
            .collect();
        Ok(Self {
            epoch,
            peers,
            problem,
            functions,
            round: 0,
            offers: BTreeMap::new(),
            bids: Vec::new(),
            seen: HashSet::new(),
            assignments: Vec::new(),
            status: RoundStatus::Negotiating,
            round_changed: false,
            local_fallback,
            solver_nanos: 0,
        })
    }

    pub(crate) fn solver_nanos(&self) -> u64 {
        self.solver_nanos
    }

    fn record_solve(&mut self, solution: &LocalSolution) {
        self.solver_nanos = self
            .solver_nanos
            .saturating_add(solution.duration_nanos().max(0) as u64);
    }

    pub fn local_fallback(&self) -> bool {
        self.local_fallback
    }

    pub fn peers(&self) -> &Arc<BTreeMap<String, String>> {
        &self.peers
    }

    pub fn round(&self) -> i32 {
        self.round
    }

    pub fn round_changed(&self) -> bool {
        self.round_changed
    }

    pub fn status(&self) -> RoundStatus {
        self.status
    }
    pub fn take_assignments(&mut self) -> Vec<Assignment> {
        std::mem::take(&mut self.assignments)
    }

    pub fn assignments(&self) -> &[Assignment] {
        &self.assignments
    }

    pub fn desired_replicas(&self) -> impl Iterator<Item = (&str, i32)> {
        self.problem
            .functions
            .iter()
            .zip(&self.functions)
            .map(|(row, state)| (row.id.as_str(), state.replicas))
    }

    pub fn final_allocations(&self) -> impl Iterator<Item = FinalAllocation<'_>> {
        self.problem
            .functions
            .iter()
            .zip(&self.functions)
            .map(|(row, state)| FinalAllocation {
                function: &row.id,
                identity: &state.identity,
                desired_replicas: state.replicas,
                local_units: row.fixed_local,
                memory_mib: row.memory_mib,
                solver_demand: row.demand_seconds,
                utilization: row.utilization,
            })
    }

    pub fn local_offers(&self) -> Vec<Offer> {
        if self.local_fallback {
            return Vec::new();
        }
        let spare_memory = remaining_memory(
            self.problem.memory_capacity_mib,
            self.problem
                .functions
                .iter()
                .map(|row| row.memory_mib)
                .zip(self.functions.iter().map(|f| f.replicas)),
        )
        .expect("committed counts fit the memory budget");
        let committed = self.commitments(&[]);
        self.problem
            .functions
            .iter()
            .zip(&self.functions)
            .enumerate()
            .map(|(index, (row, state))| Offer {
                seller_id: self.epoch.node.clone(),
                incarnation: self.epoch.incarnation.clone(),
                function: row.id.clone(),
                version: state.identity.version.clone(),
                generation: state.identity.generation,
                quantity: spare_capacity(row, state.replicas, committed[index]),
                residual_memory_mib: spare_memory,
                memory_mib: row.memory_mib,
                demand_seconds: row.demand_seconds,
                utilization: row.utilization,
                price: state.price,
                beta: 1.0,
                latency_seconds: 0.0,
                fairness: 0.0,
            })
            .collect()
    }

    pub fn envelope(&self, target: &str, message: &str) -> RoundEnvelope {
        RoundEnvelope {
            sender: self.epoch.node.clone(),
            incarnation: self.epoch.incarnation.clone(),
            target: target.into(),
            round: self.round,
            message: message.into(),
            epoch: self.epoch.epoch,
            start: self.epoch.start,
            end: self.epoch.end,
            revision: self.epoch.revision,
        }
    }

    fn accepts(&self, envelope: &RoundEnvelope) -> bool {
        let expected = if envelope.sender == self.epoch.node {
            Some(&self.epoch.incarnation)
        } else {
            self.peers.get(&envelope.sender)
        };
        // The inbox still validates and acknowledges whole batches in fallback.
        // Their trading records cannot change the local-only allocation.
        !self.local_fallback
            && self.seen.len() < MAX_MESSAGES * 4 + 1
            && envelope.target == self.epoch.node
            && envelope.epoch == self.epoch.epoch
            && envelope.round == self.round
            && (envelope.start, envelope.end) == (self.epoch.start, self.epoch.end)
            && expected == Some(&envelope.incarnation)
            && envelope.revision >= 0
            && !java_is_blank(&envelope.message)
    }

    fn remember(&mut self, envelope: &RoundEnvelope) -> bool {
        // A sender has one expected incarnation for the entire epoch.
        self.seen
            .insert((envelope.sender.clone(), envelope.message.clone()))
    }

    pub fn receive_offer(&mut self, envelope: RoundEnvelope, offer: Offer) -> bool {
        if self.status != RoundStatus::Negotiating
            || !self.accepts(&envelope)
            || !offer.is_valid()
            || offer.seller_id != envelope.sender
            || offer.incarnation != envelope.incarnation
            || !self
                .function_index(&offer.function)
                .is_some_and(|index| self.functions[index].identity.version == offer.version)
            || !self.remember(&envelope)
        {
            return false;
        }
        self.offers
            .insert((offer.seller_id.clone(), offer.function.clone()), offer);
        true
    }

    pub fn bids_for(
        &self,
        function: &str,
        options: BidOptions,
    ) -> Result<Vec<BidProposal>, BidError> {
        if self.local_fallback {
            return Ok(Vec::new());
        }
        let index = self
            .function_index(function)
            .ok_or(BidError::InvalidDemand)?;
        let row = &self.problem.functions[index];
        let identity = &self.functions[index].identity;
        let outgoing = self.committed_for(function).outgoing;
        options.define_bids(
            Demand {
                function,
                version: &identity.version,
                generation: identity.generation,
                wanted: (row.fixed_offload as i64 - outgoing).max(0),
                gamma: row.gamma,
            },
            self.offers.values(),
        )
    }

    pub fn receive_bid(&mut self, message: ReceivedBid) -> bool {
        let envelope = &message.envelope;
        if self.status != RoundStatus::Negotiating
            || self.bids.len() == MAX_MESSAGES
            || envelope.sender == self.epoch.node
            || !self.accepts(envelope)
        {
            return false;
        }
        let bid = &message.bid;
        let Some(index) = self.function_index(&bid.function) else {
            return false;
        };
        if self.functions[index].identity.version != bid.version
            || bid.buyer_generation < 1
            || !(0..=MAX_EXACT_UNITS).contains(&bid.quantity)
            || !bid.price.is_finite()
            || bid.memory_only != (bid.quantity == 0)
            || self.problem.functions[index].fixed_offload > 0.0
            || !self.remember(envelope)
        {
            return false;
        }
        self.bids.push((index, message));
        true
    }

    fn addressed_assignment(&self, envelope: &RoundEnvelope, grant: &Assignment) -> Option<usize> {
        let index = self.function_index(&grant.function)?;
        let identity = &self.functions[index].identity;
        (self.accepts(envelope)
            && !java_is_blank(&grant.id)
            && grant.quantity >= 0
            && grant.epoch == self.epoch.epoch
            && grant.seller == envelope.sender
            && grant.seller_incarnation == envelope.incarnation
            && grant.seller_generation > 0
            && grant.buyer == self.epoch.node
            && grant.buyer_incarnation == self.epoch.incarnation
            && grant.buyer_generation == identity.generation
            && grant.version == identity.version)
            .then_some(index)
    }

    pub fn receive_grant(&mut self, envelope: RoundEnvelope, grant: Assignment) -> bool {
        let Some(index) = self.addressed_assignment(&envelope, &grant) else {
            return false;
        };
        let row = &self.problem.functions[index];
        let committed = self.committed_for(&grant.function);
        if grant.ready
            || row.inbound + committed.incoming as f64 > 0.0
            || grant.quantity > row.fixed_offload as i64 - committed.outgoing
            || self
                .assignments
                .iter()
                .any(|assignment| assignment.id == grant.id)
            || !self.remember(&envelope)
        {
            return false;
        }
        self.assignments.push(grant);
        self.round_changed = true;
        true
    }

    pub fn receive_ready(&mut self, envelope: RoundEnvelope, grant: Assignment) -> bool {
        if self.addressed_assignment(&envelope, &grant).is_none() || !grant.ready {
            return false;
        }
        let Some(index) = self
            .assignments
            .iter()
            .position(|assignment| assignment.id == grant.id)
        else {
            return false;
        };
        if self.assignments[index].confirmed(grant.quantity).as_ref() != Some(&grant)
            || !self.remember(&envelope)
        {
            return false;
        }
        self.assignments[index] = grant;
        true
    }

    pub fn confirmed_assignments(&self) -> impl Iterator<Item = &Assignment> {
        self.assignments
            .iter()
            .filter(|assignment| assignment.ready)
    }

    pub fn next_round(&mut self) -> bool {
        if self.status == RoundStatus::Negotiating {
            return false;
        }
        let Some(round) = self.round.checked_add(1) else {
            return false;
        };
        self.round = round;
        self.offers.clear();
        self.bids.clear();
        self.seen.clear();
        self.round_changed = false;
        self.status = RoundStatus::Negotiating;
        true
    }

    pub fn close_round<C: Fn() -> i64>(
        &mut self,
        solver: &LocalReplicaSolver<C>,
        limits: &SolveLimits,
        prices: SellerPrices,
    ) -> Result<Vec<Assignment>, AuctionError> {
        if self.status != RoundStatus::Negotiating {
            return Ok(Vec::new());
        }
        if self.local_fallback {
            self.status = RoundStatus::Closed;
            return Ok(Vec::new());
        }
        let mut traffic: Vec<_> = self
            .bids
            .iter()
            .filter(|(_, bid)| !bid.bid.memory_only)
            .collect();
        if self.assignments.len() + traffic.len() > MAX_MESSAGES {
            self.status = RoundStatus::AssignmentLimit;
            return Ok(Vec::new());
        }
        let old_commitments = self.commitments(&[]);
        let mut spare: Vec<_> = self
            .problem
            .functions
            .iter()
            .zip(&self.functions)
            .zip(&old_commitments)
            .map(|((row, state), &incoming)| spare_capacity(row, state.replicas, incoming))
            .collect();
        let mut price_floor = vec![None; self.functions.len()];
        let mut grants = Vec::new();
        traffic.sort_by(|(_, left), (_, right)| {
            right
                .bid
                .price
                .total_cmp(&left.bid.price)
                .then_with(|| {
                    left.envelope
                        .sender
                        .encode_utf16()
                        .cmp(right.envelope.sender.encode_utf16())
                })
                .then_with(|| {
                    left.bid
                        .function
                        .encode_utf16()
                        .cmp(right.bid.function.encode_utf16())
                })
                .then_with(|| {
                    left.envelope
                        .message
                        .encode_utf16()
                        .cmp(right.envelope.message.encode_utf16())
                })
        });
        for (index, message) in traffic.iter().copied() {
            let index = *index;
            let quantity = spare[index].min(message.bid.quantity);
            let price = &mut price_floor[index];
            // Bids arrive in descending price order. With no grant, Java uses
            // the highest bid. Otherwise the lowest accepted bid is the floor.
            if price.is_none() || quantity > 0 {
                *price = Some(message.bid.price);
            }
            if quantity > 0 {
                grants.push(self.grant(index, message, quantity));
                spare[index] -= quantity;
            }
        }
        let committed = self.commitments(&grants);
        let replicas = if traffic.is_empty() {
            self.memory_round().map_err(AuctionError::Memory)?
        } else {
            let solution = solver.solve(&self.restricted(&committed), limits);
            self.record_solve(&solution);
            if solution.status() != SolveStatus::Optimal {
                self.status = RoundStatus::Solver(solution.status());
                return Ok(Vec::new());
            }
            solution.replicas().to_vec()
        };
        for (index, (row, state)) in self
            .problem
            .functions
            .iter()
            .zip(&mut self.functions)
            .enumerate()
        {
            let old_price = state.price.to_bits();
            let old_replicas = state.replicas;
            if let Some(price) = price_floor[index] {
                let capacity = f64::from(state.replicas) * (row.utilization / row.demand_seconds);
                if capacity > 0.0 {
                    state.price = price
                        + prices.eta
                            * ((row.fixed_local + row.inbound + committed[index].incoming as f64)
                                / capacity
                                - 0.9);
                }
            } else if spare_capacity(row, state.replicas, old_commitments[index]) > 0 {
                state.price *= 1.0 - prices.zeta;
            }
            state.replicas = replicas[index];
            self.round_changed |=
                old_replicas != state.replicas || old_price != state.price.to_bits();
        }
        self.round_changed |= !grants.is_empty();
        self.assignments.extend(grants.iter().cloned());
        self.status = RoundStatus::Closed;
        Ok(grants)
    }

    pub fn confirm_ready(&mut self, id: &str, quantity: i64) -> Option<Assignment> {
        let assignment = self
            .assignments
            .iter_mut()
            .find(|grant| grant.id == id && grant.seller == self.epoch.node)?;
        let ready = assignment.confirmed(quantity)?;
        *assignment = ready.clone();
        Some(ready)
    }

    pub fn finalize<C: Fn() -> i64>(
        &mut self,
        solver: &LocalReplicaSolver<C>,
        limits: &SolveLimits,
    ) -> bool {
        if self.local_fallback {
            self.status = RoundStatus::Finalized;
            return true;
        }
        let solution = solver.solve(&self.restricted(&self.commitments(&[])), limits);
        self.record_solve(&solution);
        if solution.status() != SolveStatus::Optimal {
            self.status = RoundStatus::Solver(solution.status());
            return false;
        }
        for (state, &replicas) in self.functions.iter_mut().zip(solution.replicas()) {
            state.replicas = replicas;
        }
        self.status = RoundStatus::Finalized;
        true
    }

    fn function_index(&self, name: &str) -> Option<usize> {
        self.problem.functions.iter().position(|row| row.id == name)
    }

    fn memory_round(&self) -> Result<Vec<i32>, MemoryError> {
        let mut requests = vec![0_u32; self.functions.len()];
        for (index, _) in &self.bids {
            requests[*index] += 1;
        }
        let rows: Vec<_> = self
            .problem
            .functions
            .iter()
            .zip(&self.functions)
            .zip(requests)
            .map(|((row, state), requests)| MemoryDemand {
                function: &row.id,
                memory_mib: row.memory_mib,
                current: state.replicas,
                requests,
            })
            .collect();
        reserve_replicas(self.problem.memory_capacity_mib, &rows)
    }

    fn committed_for(&self, function: &str) -> CommittedFlows {
        let mut flows = CommittedFlows::default();
        for assignment in self
            .assignments
            .iter()
            .filter(|assignment| assignment.function == function)
        {
            flows.record(&self.epoch.node, assignment);
        }
        flows
    }

    fn commitments(&self, grants: &[Assignment]) -> Vec<CommittedFlows> {
        let mut flows = vec![CommittedFlows::default(); self.functions.len()];
        for grant in self.assignments.iter().chain(grants) {
            let index = self
                .function_index(&grant.function)
                .expect("assignments only name configured functions");
            flows[index].record(&self.epoch.node, grant);
        }
        flows
    }

    fn restricted(&self, committed: &[CommittedFlows]) -> LocalProblem {
        let mut problem = self.problem.clone();
        problem.model = Model::LsPrX;
        for (row, flows) in problem.functions.iter_mut().zip(committed) {
            row.inbound += flows.incoming as f64;
            row.fixed_offload = flows.outgoing as f64;
            row.price = 0.0;
        }
        problem
    }

    fn grant(&self, index: usize, message: &ReceivedBid, quantity: i64) -> Assignment {
        let function = &self.functions[index].identity;
        Assignment {
            id: stable_id([
                &self.epoch.incarnation,
                &self.epoch.epoch.to_string(),
                &self.round.to_string(),
                &message.envelope.sender,
                &message.envelope.message,
            ]),
            buyer: message.envelope.sender.clone(),
            buyer_incarnation: message.envelope.incarnation.clone(),
            seller: self.epoch.node.clone(),
            seller_incarnation: self.epoch.incarnation.clone(),
            function: message.bid.function.clone(),
            version: function.version.clone(),
            seller_generation: function.generation,
            buyer_generation: message.bid.buyer_generation,
            epoch: self.epoch.epoch,
            quantity,
            ready: false,
        }
    }
}

#[derive(Clone, Copy, Default)]
struct CommittedFlows {
    incoming: i64,
    outgoing: i64,
}

impl CommittedFlows {
    fn record(&mut self, local_node: &str, grant: &Assignment) {
        if grant.seller == local_node {
            self.incoming += grant.quantity;
        }
        if grant.buyer == local_node {
            self.outgoing += grant.quantity;
        }
    }
}

fn spare_capacity(
    row: &crate::offload_solver::Function,
    replicas: i32,
    committed: CommittedFlows,
) -> i64 {
    if row.fixed_offload > 0.0 || committed.outgoing > 0 {
        return 0;
    }
    let capacity = f64::from(replicas) * (row.utilization / row.demand_seconds);
    let used_inbound = row.inbound + committed.incoming as f64;
    (capacity - row.fixed_local - used_inbound)
        .floor()
        .clamp(0.0, MAX_EXACT_UNITS as f64) as i64
}

fn stable_id(parts: [&str; 5]) -> String {
    let mut hash = Context::new(&SHA256);
    for part in parts {
        hash.update(&(part.len() as u32).to_be_bytes());
        hash.update(part.as_bytes());
    }
    let mut id = String::with_capacity(64);
    for byte in hash.finish().as_ref() {
        write!(id, "{byte:02x}").expect("writing into a String cannot fail");
    }
    id
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offload_solver::Function;

    fn seller() -> AuctionState {
        let problem = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 256,
            functions: vec![Function {
                id: "f".into(),
                load: 0.0,
                demand_seconds: 1.0,
                utilization: 1.0,
                memory_mib: 128,
                alpha: 1.0,
                delta: 0.9,
                gamma: 0.1,
                price: 0.0,
                fixed_local: 0.0,
                fixed_offload: 0.0,
                inbound: 0.0,
            }],
        };
        let (solver, limits) = solver();
        let initial = solver.solve(&problem, &limits);
        let epoch = AuctionEpoch {
            node: "seller".into(),
            incarnation: "s-run".into(),
            epoch: 1,
            start: 0,
            end: 100,
            revision: 1,
        };
        let peers = BTreeMap::from([("a".into(), "a-run".into()), ("b".into(), "b-run".into())]);
        let identities = vec![FunctionVersion {
            version: "v1".into(),
            generation: 7,
        }];
        AuctionState::open(epoch, peers.into(), problem, identities, &initial).unwrap()
    }

    const SELLER_JAVA: &str =
        include_str!("../../../../tools/java-oracles/one-shot-auction/seller.tsv");
    const FLOW_JAVA: &str =
        include_str!("../../../../tools/java-oracles/one-shot-auction/flows.tsv");

    fn check_java(expected: &str, label: &str, values: String) {
        let expected = expected
            .lines()
            .find(|line| line.split_once('\t').unwrap().0 == label)
            .unwrap();
        assert_eq!(format!("{label}\t{values}"), expected);
    }

    fn solver() -> (LocalReplicaSolver<impl Fn() -> i64>, SolveLimits) {
        (
            LocalReplicaSolver::new(|| 0),
            SolveLimits::new(1_000, 10_000, i64::MAX).unwrap(),
        )
    }

    fn bid(round: i32, sender: &str, message: &str, quantity: i64, price: f64) -> ReceivedBid {
        ReceivedBid {
            envelope: RoundEnvelope {
                sender: sender.into(),
                incarnation: format!("{sender}-run"),
                target: "seller".into(),
                round,
                message: message.into(),
                epoch: 1,
                start: 0,
                end: 100,
                revision: 1,
            },
            bid: Bid {
                function: "f".into(),
                version: "v1".into(),
                buyer_generation: 3,
                quantity,
                price,
                memory_only: quantity == 0,
            },
        }
    }

    #[test]
    fn stages_memory_selects_winning_grant_and_confirms_only_ready_capacity() {
        let mut seller = seller();
        let (solver, limits) = solver();
        let prices = SellerPrices::new(0.0, 0.0).unwrap();
        assert_eq!(seller.local_offers()[0].quantity, 0);
        assert!(seller.receive_bid(bid(0, "a", "memory-a", 0, 0.0)));
        assert!(
            seller
                .close_round(&solver, &limits, prices)
                .unwrap()
                .is_empty()
        );
        assert!(seller.assignments().is_empty());
        assert_eq!(seller.local_offers()[0].quantity, 2);
        check_java(
            SELLER_JAVA,
            "memory",
            format!("{}\t0", seller.desired_replicas().next().unwrap().1),
        );
        assert!(seller.next_round());
        assert!(!seller.receive_bid(bid(0, "a", "stale", 2, 1.0)));
        assert!(seller.receive_bid(bid(1, "a", "low", 2, 0.01)));
        assert!(seller.receive_bid(bid(1, "b", "winner", 2, 0.02)));
        assert!(!seller.receive_bid(bid(1, "b", "winner", 2, 0.02)));
        let grants = seller.close_round(&solver, &limits, prices).unwrap();
        assert_eq!(grants.len(), 1);
        let grant = &grants[0];
        assert_eq!(
            (&*grant.buyer, grant.quantity, grant.ready),
            ("b", 2, false)
        );
        assert_eq!(seller.local_offers()[0].price, 0.02);
        check_java(
            SELLER_JAVA,
            "grant",
            format!(
                "{}\t{}\t{}\t{}\t{:016x}",
                grant.id,
                grant.buyer,
                grant.quantity,
                grant.ready,
                seller.local_offers()[0].price.to_bits()
            ),
        );
        assert!(!seller.receive_bid(bid(1, "a", "late", 2, 100.0)));
        assert!(seller.confirm_ready(&grant.id, 3).is_none());
        let ready = seller.confirm_ready(&grant.id, 1).unwrap();
        assert_eq!((ready.quantity, ready.ready), (1, true));
        assert!(seller.finalize(&solver, &limits));
        check_java(
            SELLER_JAVA,
            "final",
            format!(
                "{}\t{}\t{}",
                seller.desired_replicas().next().unwrap().1,
                ready.quantity,
                ready.ready
            ),
        );
        assert_eq!(seller.local_offers()[0].quantity, 0);
    }

    #[test]
    fn seller_rejects_a_different_image_and_keeps_distinct_local_generations() {
        let mut state = seller();
        let (solver, limits) = solver();
        let prices = SellerPrices::new(0.0, 0.0).unwrap();
        assert!(state.receive_bid(bid(0, "a", "memory", 0, 0.0)));
        assert!(
            state
                .close_round(&solver, &limits, prices)
                .unwrap()
                .is_empty()
        );
        assert!(state.next_round());

        let mut wrong_image = bid(1, "a", "demand", 1, 0.01);
        wrong_image.bid.version = "v2".into();
        assert!(!state.receive_bid(wrong_image));
        assert!(state.bids.is_empty());
        assert!(state.receive_bid(bid(1, "a", "demand", 1, 0.01)));
        let grants = state.close_round(&solver, &limits, prices).unwrap();
        let [grant] = grants.as_slice() else {
            panic!("expected exactly one grant, got {grants:?}");
        };
        assert_eq!(
            (&*grant.buyer, &*grant.version, grant.quantity),
            ("a", "v1", 1)
        );
        assert_eq!((grant.buyer_generation, grant.seller_generation), (3, 7));
    }

    #[test]
    fn higher_bid_in_the_next_round_cannot_take_a_previous_buyers_capacity() {
        let mut state = seller();
        let (solver, limits) = solver();
        let prices = SellerPrices::new(0.0, 0.0).unwrap();
        assert!(state.receive_bid(bid(0, "a", "memory", 0, 0.0)));
        assert!(
            state
                .close_round(&solver, &limits, prices)
                .unwrap()
                .is_empty()
        );
        assert!(state.next_round());
        assert!(state.receive_bid(bid(1, "a", "first", 2, 0.01)));
        let first = state.close_round(&solver, &limits, prices).unwrap();
        let [original] = first.as_slice() else {
            panic!("expected one grant for the first buyer, got {first:?}");
        };
        assert_eq!((&*original.buyer, original.quantity), ("a", 2));
        assert!(state.next_round());
        assert!(state.receive_bid(bid(2, "b", "better", 2, 100.0)));
        assert!(
            state
                .close_round(&solver, &limits, prices)
                .unwrap()
                .is_empty()
        );
        assert_eq!(state.status, RoundStatus::Closed);
        assert_eq!(state.assignments(), std::slice::from_ref(original));
    }

    #[test]
    fn aggregate_and_unit_bids_preserve_quantities_price_and_buyer_ties() {
        let (solver, limits) = solver();
        let prices = SellerPrices::new(0.0, 0.0).unwrap();
        for (orders, expected) in [
            (
                [("a", 1, 0.02), ("b", 3, 0.01)],
                BTreeMap::from([("a".to_owned(), 1), ("b".to_owned(), 1)]),
            ),
            (
                [("a", 3, 0.01), ("b", 3, 0.01)],
                BTreeMap::from([("a".to_owned(), 2)]),
            ),
        ] {
            for reverse in [false, true] {
                for unit_bids in [false, true] {
                    let mut state = seller();
                    assert!(state.receive_bid(bid(0, "a", "memory", 0, 0.0)));
                    assert!(
                        state
                            .close_round(&solver, &limits, prices)
                            .unwrap()
                            .is_empty()
                    );
                    assert!(state.next_round());

                    let mut messages = Vec::new();
                    for (buyer, count, price) in orders {
                        if unit_bids {
                            for index in 0..count {
                                messages.push(bid(1, buyer, &index.to_string(), 1, price));
                            }
                        } else {
                            messages.push(bid(1, buyer, "aggregate", count, price));
                        }
                    }
                    if reverse {
                        messages.reverse();
                    }
                    for message in messages {
                        assert!(state.receive_bid(message));
                    }
                    let grants = state.close_round(&solver, &limits, prices).unwrap();
                    let mut quantities = BTreeMap::new();
                    for grant in grants {
                        assert!(!grant.ready);
                        *quantities.entry(grant.buyer).or_default() += grant.quantity;
                    }
                    assert_eq!(
                        quantities, expected,
                        "reverse={reverse} unit_bids={unit_bids}"
                    );
                    assert_eq!(state.local_offers()[0].price, 0.01);
                    assert_eq!(state.desired_replicas().next().unwrap().1, 2);
                }
            }
        }
    }

    #[test]
    fn failed_restricted_solve_retains_the_plan_and_emits_no_grant() {
        let mut seller = seller();
        let (solver, limits) = solver();
        let prices = SellerPrices::new(0.0, 0.0).unwrap();
        seller.receive_bid(bid(0, "a", "memory", 0, 0.0));
        seller.close_round(&solver, &limits, prices).unwrap();
        assert!(seller.next_round());
        seller.receive_bid(bid(1, "a", "traffic", 2, 0.05));
        let expired = SolveLimits::new(1_000, 10_000, 0).unwrap();
        assert!(
            seller
                .close_round(&solver, &expired, prices)
                .unwrap()
                .is_empty()
        );
        assert_eq!(seller.status(), RoundStatus::Solver(SolveStatus::Deadline));
        check_java(
            SELLER_JAVA,
            "deadline",
            format!(
                "SOLVER_DEADLINE\t0\t{}\t{:016x}",
                seller.desired_replicas().next().unwrap().1,
                seller.local_offers()[0].price.to_bits()
            ),
        );
        assert_eq!(seller.local_offers()[0].quantity, 2);
        assert_eq!(seller.local_offers()[0].price, 0.0);
        assert!(seller.assignments().is_empty());
    }

    #[test]
    fn accepted_bids_are_bounded_and_ids_are_scoped_by_peer() {
        let mut seller = seller();
        let mut replaced = bid(0, "a", "same-id", 0, 0.0);
        replaced.envelope.incarnation = "old-a".into();
        assert!(!seller.receive_bid(replaced));
        assert!(seller.receive_bid(bid(0, "a", "same-id", 0, 0.0)));
        assert!(seller.receive_bid(bid(0, "b", "same-id", 0, 0.0)));
        for i in 2..MAX_MESSAGES {
            assert!(seller.receive_bid(bid(0, "a", &i.to_string(), 0, 0.0)));
        }
        assert!(!seller.receive_bid(bid(0, "a", "beyond-cap", 0, 0.0)));
        let (solver, limits) = solver();
        let prices = SellerPrices::new(0.0, 0.0).unwrap();
        assert!(
            seller
                .close_round(&solver, &limits, prices)
                .unwrap()
                .is_empty()
        );
        assert!(seller.next_round());
        assert!(seller.receive_bid(bid(1, "a", "same-id", 0, 0.0)));
    }

    #[test]
    fn three_nodes_conserve_demand_after_ready_confirmations() {
        let (solver, limits) = solver();
        let options = crate::offload_bids::BidOptions::new(0.01, 0.0, 0.0, false).unwrap();
        let prices = SellerPrices::new(0.0, 0.0).unwrap();
        let mut nodes = BTreeMap::new();
        for (node, load, generation) in [("a", 7.0, 3), ("b", 0.0, 7), ("c", 0.0, 9)] {
            let problem = LocalProblem {
                model: Model::Lsp,
                memory_capacity_mib: 2,
                functions: vec![Function {
                    id: "f".into(),
                    load,
                    demand_seconds: 1.0,
                    utilization: 1.0,
                    memory_mib: 1,
                    alpha: 1.0,
                    delta: 0.9,
                    gamma: 0.1,
                    price: 0.0,
                    fixed_local: 0.0,
                    fixed_offload: 0.0,
                    inbound: 0.0,
                }],
            };
            let initial = solver.solve(&problem, &limits);
            let epoch = AuctionEpoch {
                node: node.into(),
                incarnation: format!("{node}-run"),
                epoch: 1,
                start: 0,
                end: 100,
                revision: generation,
            };
            let peers = ["a", "b", "c"]
                .into_iter()
                .filter(|peer| *peer != node)
                .map(|peer| (peer.into(), format!("{peer}-run")))
                .collect::<BTreeMap<_, _>>();
            nodes.insert(
                node,
                AuctionState::open(
                    epoch,
                    peers.into(),
                    problem,
                    vec![FunctionVersion {
                        version: "v1".into(),
                        generation,
                    }],
                    &initial,
                )
                .unwrap(),
            );
        }
        for round in 0..2 {
            for seller in ["b", "c"] {
                let offer = nodes[seller].local_offers().pop().unwrap();
                let envelope = nodes[seller].envelope("a", "offer");
                assert!(nodes.get_mut("a").unwrap().receive_offer(envelope, offer));
            }
            for (index, offer) in nodes["a"]
                .bids_for("f", options)
                .unwrap()
                .into_iter()
                .enumerate()
            {
                let envelope = nodes["a"].envelope(&offer.target, &format!("bid{index}"));
                assert!(
                    nodes
                        .get_mut(offer.target.as_str())
                        .unwrap()
                        .receive_bid(ReceivedBid {
                            envelope,
                            bid: offer.bid
                        })
                );
            }
            for seller in ["b", "c"] {
                let grants = nodes
                    .get_mut(seller)
                    .unwrap()
                    .close_round(&solver, &limits, prices)
                    .unwrap();
                for grant in grants {
                    let envelope = nodes[seller].envelope("a", &format!("grant:{}", grant.id));
                    let mut wrong_generation = grant.clone();
                    wrong_generation.buyer_generation += 1;
                    assert!(
                        !nodes
                            .get_mut("a")
                            .unwrap()
                            .receive_grant(envelope.clone(), wrong_generation)
                    );
                    assert!(
                        nodes
                            .get_mut("a")
                            .unwrap()
                            .receive_grant(envelope.clone(), grant.clone())
                    );
                    assert!(!nodes.get_mut("a").unwrap().receive_grant(envelope, grant));
                }
            }
            nodes
                .get_mut("a")
                .unwrap()
                .close_round(&solver, &limits, prices)
                .unwrap();
            if round == 0 {
                for auction in nodes.values_mut() {
                    assert!(auction.next_round());
                }
            }
        }
        assert_eq!(
            nodes["a"]
                .assignments()
                .iter()
                .map(|grant| grant.quantity)
                .sum::<i64>(),
            4
        );
        assert_eq!(nodes["a"].confirmed_assignments().count(), 0);
        check_java(
            FLOW_JAVA,
            "provisional",
            format!(
                "{}\t{}",
                nodes["a"]
                    .assignments()
                    .iter()
                    .map(|grant| grant.quantity)
                    .sum::<i64>(),
                nodes["a"].confirmed_assignments().count()
            ),
        );
        for (seller, quantity) in [("b", 1), ("c", 2)] {
            let auction = nodes.get_mut(seller).unwrap();
            let id = auction.assignments()[0].id.clone();
            let ready = auction.confirm_ready(&id, quantity).unwrap();
            let envelope = auction.envelope("a", &format!("ready:{id}"));
            let mut expanded = ready.clone();
            expanded.quantity = 3;
            assert!(
                !nodes
                    .get_mut("a")
                    .unwrap()
                    .receive_ready(envelope.clone(), expanded)
            );
            assert!(
                nodes
                    .get_mut("a")
                    .unwrap()
                    .receive_ready(envelope.clone(), ready.clone())
            );
            assert!(!nodes.get_mut("a").unwrap().receive_ready(envelope, ready));
        }
        for seller in ["b", "c"] {
            let quantity = nodes["a"]
                .confirmed_assignments()
                .find(|grant| grant.seller == seller)
                .unwrap()
                .quantity;
            check_java(FLOW_JAVA, &format!("ready-{seller}"), quantity.to_string());
        }
        let buyer = nodes.get_mut("a").unwrap();
        assert!(buyer.finalize(&solver, &limits));
        let local = buyer.problem.functions[0].fixed_local as i64;
        let edge = buyer
            .confirmed_assignments()
            .map(|grant| grant.quantity)
            .sum::<i64>();
        assert_eq!((local, edge, 7 - local - edge), (2, 3, 2));
        check_java(
            FLOW_JAVA,
            "settled",
            format!("{local}\t{edge}\t{}", 7 - local - edge),
        );
    }
}
