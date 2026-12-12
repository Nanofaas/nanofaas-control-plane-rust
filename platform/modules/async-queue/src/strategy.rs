use nanofaas_core_api::scheduling::{
    FunctionGeneration, IndexError, SchedulingIndex, SchedulingTicket, StrategyKind, TicketId,
};
use std::collections::{HashMap, VecDeque};
use std::time::Instant;

pub const STRATEGY: StrategyKind = StrategyKind::PerFunction;

/// One FIFO per function name, round-robin turns, batch of two.
#[derive(Default)]
pub struct PerFunctionIndex {
    by_function: HashMap<String, VecDeque<SchedulingTicket>>,
    /// Round-robin order of function names that currently hold at least one ticket.
    active_order: VecDeque<String>,
    owner_by_ticket: HashMap<TicketId, String>,
    turn_function: Option<String>,
    turn_count: usize,
}

impl PerFunctionIndex {
    pub fn new() -> Self {
        Self {
            by_function: HashMap::new(),
            active_order: VecDeque::new(),
            owner_by_ticket: HashMap::new(),
            turn_function: None,
            turn_count: 0,
        }
    }
}

impl SchedulingIndex for PerFunctionIndex {
    fn add(&mut self, ticket: SchedulingTicket) -> Result<(), IndexError> {
        if self.owner_by_ticket.contains_key(&ticket.id) {
            return Err(IndexError::DuplicateTicketId);
        }
        let function = ticket.generation.function.clone();
        let becomes_active = self
            .by_function
            .get(&function)
            .is_none_or(|fifo| fifo.is_empty());
        let id = ticket.id.clone();
        self.by_function
            .entry(function.clone())
            .or_default()
            .push_back(ticket);
        self.owner_by_ticket.insert(id, function.clone());
        if becomes_active {
            self.active_order.push_back(function);
        }
        Ok(())
    }

    fn remove(&mut self, id: &TicketId) {
        let Some(function) = self.owner_by_ticket.remove(id) else {
            return;
        };
        let Some(fifo) = self.by_function.get_mut(&function) else {
            return;
        };
        let Some(position) = fifo.iter().position(|ticket| &ticket.id == id) else {
            return;
        };
        fifo.remove(position);

        let drained = fifo.is_empty();
        if self.turn_function.as_deref() == Some(function.as_str()) {
            self.turn_count += 1;
        } else {
            self.turn_function = Some(function.clone());
            self.turn_count = 1;
        }

        if drained {
            self.by_function.remove(&function);
        }
        if drained || self.turn_count >= 2 {
            if let Some(position) = self
                .active_order
                .iter()
                .position(|active| active == &function)
            {
                self.active_order.remove(position);
            }
            if !drained {
                self.active_order.push_back(function);
            }
            self.turn_function = None;
            self.turn_count = 0;
        }
    }

    fn select<F>(&self, now: Instant, mut runnable: F) -> Option<SchedulingTicket>
    where
        F: FnMut(&FunctionGeneration) -> bool,
    {
        for function in &self.active_order {
            let Some(fifo) = self.by_function.get(function) else {
                continue;
            };
            let Some(head) = fifo.front() else {
                continue;
            };
            if head.not_before <= now && runnable(&head.generation) {
                return Some(head.clone());
            }
        }
        None
    }

    fn size(&self) -> usize {
        self.owner_by_ticket.len()
    }

    fn clear(&mut self) {
        self.by_function.clear();
        self.active_order.clear();
        self.owner_by_ticket.clear();
        self.turn_function = None;
        self.turn_count = 0;
    }
}
