//! The seller owns accepted bids, provisional assignments and replica counts.
//! A round stages changes until the restricted replica solve succeeds.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write;

use aws_lc_rs::digest::{Context, SHA256};

use crate::java_text::java_is_blank;
use crate::offload_auction_memory::{
    MemoryDemand, MemoryError, remaining_memory, reserve_replicas,
};
use crate::offload_bids::{Bid, MAX_EXACT_UNITS, MAX_MESSAGES, Offer};
use crate::offload_solver::{
    LocalProblem, LocalReplicaSolver, LocalSolution, Model, SolveLimits, SolveStatus,
};

pub(crate) struct SellerEpoch {
    pub(crate) node: String,
    pub(crate) incarnation: String,
    pub(crate) epoch: i64,
    pub(crate) start: i128,
    pub(crate) end: i128,
}

pub(crate) struct FunctionVersion {
    pub(crate) version: String,
    pub(crate) generation: i64,
}

pub(crate) struct ReceivedBid {
    pub(crate) sender: String,
    pub(crate) incarnation: String,
    pub(crate) target: String,
    pub(crate) round: i32,
    pub(crate) message: String,
    pub(crate) epoch: i64,
    pub(crate) start: i128,
    pub(crate) end: i128,
    pub(crate) bid: Bid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Assignment {
    pub(crate) id: String,
    pub(crate) buyer: String,
    pub(crate) buyer_incarnation: String,
    pub(crate) seller: String,
    pub(crate) seller_incarnation: String,
    pub(crate) function: String,
    pub(crate) version: String,
    pub(crate) seller_generation: i64,
    pub(crate) buyer_generation: i64,
    pub(crate) epoch: i64,
    pub(crate) quantity: i64,
    pub(crate) ready: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoundStatus {
    Negotiating,
    Closed,
    Finalized,
    AssignmentLimit,
    Solver(SolveStatus),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AuctionError {
    InvalidInitialPlan,
    Memory(MemoryError),
}

#[derive(Clone, Copy)]
pub(crate) struct SellerPrices {
    eta: f64,
    zeta: f64,
}

impl SellerPrices {
    pub(crate) fn new(eta: f64, zeta: f64) -> Option<Self> {
        (eta.is_finite() && eta >= 0.0 && (0.0..=1.0).contains(&zeta)).then_some(Self { eta, zeta })
    }
}

struct FunctionState {
    identity: FunctionVersion,
    replicas: i32,
    price: f64,
}

pub(crate) struct SellerAuction {
    epoch: SellerEpoch,
    peers: BTreeMap<String, String>,
    problem: LocalProblem,
    functions: Vec<FunctionState>,
    round: i32,
    bids: Vec<(usize, ReceivedBid)>,
    seen: HashSet<(String, String)>,
    assignments: Vec<Assignment>,
    status: RoundStatus,
}

impl SellerAuction {
    pub(crate) fn open(
        epoch: SellerEpoch,
        peers: BTreeMap<String, String>,
        mut problem: LocalProblem,
        identities: Vec<FunctionVersion>,
        initial: &LocalSolution,
    ) -> Result<Self, AuctionError> {
        let count = problem.functions.len();
        if count == 0
            || count != identities.len()
            || count != initial.replicas().len()
            || count != initial.local().len()
            || count != initial.offload().len()
            || initial.status() != SolveStatus::Optimal
            || identities
                .iter()
                .any(|id| id.generation < 1 || java_is_blank(&id.version))
            || java_is_blank(&epoch.node)
            || java_is_blank(&epoch.incarnation)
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
                .zip(initial.replicas().iter().copied()),
        )
        .map_err(AuctionError::Memory)?;
        for (index, row) in problem.functions.iter_mut().enumerate() {
            row.fixed_local = initial.local()[index];
            row.fixed_offload = initial.offload()[index];
        }
        let functions = identities
            .into_iter()
            .zip(initial.replicas())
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
            bids: Vec::new(),
            seen: HashSet::new(),
            assignments: Vec::new(),
            status: RoundStatus::Negotiating,
        })
    }

    pub(crate) fn status(&self) -> RoundStatus {
        self.status
    }
    pub(crate) fn assignments(&self) -> &[Assignment] {
        &self.assignments
    }

    pub(crate) fn desired_replicas(&self) -> impl Iterator<Item = (&str, i32)> {
        self.problem
            .functions
            .iter()
            .zip(&self.functions)
            .map(|(row, state)| (row.id.as_str(), state.replicas))
    }

    pub(crate) fn local_offers(&self) -> Vec<Offer> {
        let spare_memory = remaining_memory(
            self.problem.memory_capacity_mib,
            self.problem
                .functions
                .iter()
                .map(|row| row.memory_mib)
                .zip(self.functions.iter().map(|f| f.replicas)),
        )
        .expect("committed counts fit the memory budget");
        let incoming = self.incoming(&[]);
        self.problem
            .functions
            .iter()
            .zip(&self.functions)
            .enumerate()
            .map(|(index, (row, state))| Offer {
                seller_id: self.epoch.node.clone(),
                function: row.id.clone(),
                version: state.identity.version.clone(),
                generation: state.identity.generation,
                quantity: spare_capacity(row, state.replicas, incoming[index]),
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

    pub(crate) fn receive_bid(&mut self, message: ReceivedBid) -> bool {
        if self.status != RoundStatus::Negotiating
            || self.bids.len() == MAX_MESSAGES
            || message.target != self.epoch.node
            || message.epoch != self.epoch.epoch
            || message.round != self.round
            || (message.start, message.end) != (self.epoch.start, self.epoch.end)
            || message.sender == self.epoch.node
            || java_is_blank(&message.message)
            || self.peers.get(&message.sender) != Some(&message.incarnation)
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
        {
            return false;
        }
        // Incarnations are fixed by the epoch below this owner. An ID is
        // scoped by the sender, so delimiters in IDs need no special handling.
        if !self
            .seen
            .insert((message.sender.clone(), message.message.clone()))
        {
            return false;
        }
        self.bids.push((index, message));
        true
    }

    pub(crate) fn next_round(&mut self) -> bool {
        if self.status == RoundStatus::Negotiating {
            return false;
        }
        let Some(round) = self.round.checked_add(1) else {
            return false;
        };
        self.round = round;
        self.bids.clear();
        self.seen.clear();
        self.status = RoundStatus::Negotiating;
        true
    }

    pub(crate) fn close_round<C: Fn() -> i64>(
        &mut self,
        solver: &LocalReplicaSolver<C>,
        limits: &SolveLimits,
        prices: SellerPrices,
    ) -> Result<Vec<Assignment>, AuctionError> {
        if self.status != RoundStatus::Negotiating {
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
        let old_inbound = self.incoming(&[]);
        let mut spare: Vec<_> = self
            .problem
            .functions
            .iter()
            .zip(&self.functions)
            .zip(&old_inbound)
            .map(|((row, state), &incoming)| spare_capacity(row, state.replicas, incoming))
            .collect();
        let mut price_floor = vec![None; self.functions.len()];
        let mut grants = Vec::new();
        traffic.sort_by(|(_, left), (_, right)| {
            right
                .bid
                .price
                .total_cmp(&left.bid.price)
                .then_with(|| left.sender.encode_utf16().cmp(right.sender.encode_utf16()))
                .then_with(|| {
                    left.bid
                        .function
                        .encode_utf16()
                        .cmp(right.bid.function.encode_utf16())
                })
                .then_with(|| {
                    left.message
                        .encode_utf16()
                        .cmp(right.message.encode_utf16())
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
        let incoming = self.incoming(&grants);
        let replicas = if traffic.is_empty() {
            self.memory_round().map_err(AuctionError::Memory)?
        } else {
            let solution = solver.solve(&self.restricted(&incoming), limits);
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
            if let Some(price) = price_floor[index] {
                let capacity = f64::from(state.replicas) * (row.utilization / row.demand_seconds);
                if capacity > 0.0 {
                    state.price = price
                        + prices.eta
                            * ((row.fixed_local + row.inbound + incoming[index] as f64) / capacity
                                - 0.9);
                }
            } else if spare_capacity(row, state.replicas, old_inbound[index]) > 0 {
                state.price *= 1.0 - prices.zeta;
            }
            state.replicas = replicas[index];
        }
        self.assignments.extend(grants.iter().cloned());
        self.status = RoundStatus::Closed;
        Ok(grants)
    }

    pub(crate) fn confirm_ready(&mut self, id: &str, quantity: i64) -> Option<Assignment> {
        let assignment = self.assignments.iter_mut().find(|grant| grant.id == id)?;
        if !(0..=assignment.quantity).contains(&quantity) {
            return None;
        }
        assignment.quantity = quantity;
        assignment.ready = true;
        Some(assignment.clone())
    }

    pub(crate) fn finalize<C: Fn() -> i64>(
        &mut self,
        solver: &LocalReplicaSolver<C>,
        limits: &SolveLimits,
    ) -> bool {
        let solution = solver.solve(&self.restricted(&self.incoming(&[])), limits);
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

    fn incoming(&self, grants: &[Assignment]) -> Vec<i64> {
        let mut incoming = vec![0_i64; self.functions.len()];
        for grant in self.assignments.iter().chain(grants) {
            let index = self
                .function_index(&grant.function)
                .expect("assignments only name configured functions");
            incoming[index] += grant.quantity;
        }
        incoming
    }

    fn restricted(&self, incoming: &[i64]) -> LocalProblem {
        let mut problem = self.problem.clone();
        problem.model = Model::LsPrX;
        for (row, &incoming) in problem.functions.iter_mut().zip(incoming) {
            row.inbound += incoming as f64;
            row.fixed_offload = 0.0;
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
                &message.sender,
                &message.message,
            ]),
            buyer: message.sender.clone(),
            buyer_incarnation: message.incarnation.clone(),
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

fn spare_capacity(row: &crate::offload_solver::Function, replicas: i32, incoming: i64) -> i64 {
    if row.fixed_offload > 0.0 {
        return 0;
    }
    let capacity = f64::from(replicas) * (row.utilization / row.demand_seconds);
    let used_inbound = row.inbound + incoming as f64;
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

    fn seller() -> SellerAuction {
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
        let epoch = SellerEpoch {
            node: "seller".into(),
            incarnation: "s-run".into(),
            epoch: 1,
            start: 0,
            end: 100,
        };
        let peers = BTreeMap::from([("a".into(), "a-run".into()), ("b".into(), "b-run".into())]);
        let identities = vec![FunctionVersion {
            version: "v1".into(),
            generation: 7,
        }];
        SellerAuction::open(epoch, peers, problem, identities, &initial).unwrap()
    }

    fn check_java(label: &str, values: String) {
        let expected = include_str!("../../../tools/java-oracles/one-shot-auction/seller.tsv");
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
            sender: sender.into(),
            incarnation: format!("{sender}-run"),
            target: "seller".into(),
            round,
            message: message.into(),
            epoch: 1,
            start: 0,
            end: 100,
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
        replaced.incarnation = "old-a".into();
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
}
