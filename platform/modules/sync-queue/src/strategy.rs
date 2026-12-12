use nanofaas_core_api::scheduling::{
    FunctionGeneration, IndexError, SchedulingIndex, SchedulingTicket, StrategyKind, TicketId,
};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::time::Instant;

pub const STRATEGY: StrategyKind = StrategyKind::SharedQueue;

/// One FIFO per generation plus each generation's head, ordered globally by sequence.
#[derive(Default)]
pub struct SharedQueueIndex {
    by_generation: HashMap<FunctionGeneration, VecDeque<SchedulingTicket>>,
    owner_by_ticket: HashMap<TicketId, FunctionGeneration>,
    heads: BTreeSet<SchedulingTicket>,
}

impl SharedQueueIndex {
    pub fn new() -> Self {
        Self {
            by_generation: HashMap::new(),
            owner_by_ticket: HashMap::new(),
            heads: BTreeSet::new(),
        }
    }
}

impl SchedulingIndex for SharedQueueIndex {
    fn add(&mut self, ticket: SchedulingTicket) -> Result<(), IndexError> {
        if self.owner_by_ticket.contains_key(&ticket.id) {
            return Err(IndexError::DuplicateTicketId);
        }
        let generation = ticket.generation.clone();
        let becomes_head = self
            .by_generation
            .get(&generation)
            .is_none_or(|fifo| fifo.is_empty());
        if becomes_head {
            self.heads.insert(ticket.clone());
        }
        let id = ticket.id.clone();
        self.by_generation
            .entry(generation.clone())
            .or_default()
            .push_back(ticket);
        self.owner_by_ticket.insert(id, generation);
        Ok(())
    }

    fn remove(&mut self, id: &TicketId) {
        let Some(generation) = self.owner_by_ticket.remove(id) else {
            return;
        };
        let Some(fifo) = self.by_generation.get_mut(&generation) else {
            return;
        };
        let is_head = fifo.front().is_some_and(|head| &head.id == id);
        if is_head {
            if let Some(head) = fifo.pop_front() {
                self.heads.remove(&head);
                if let Some(next) = fifo.front() {
                    self.heads.insert(next.clone());
                } else {
                    self.by_generation.remove(&generation);
                }
            }
            return;
        }
        if let Some(position) = fifo.iter().position(|ticket| &ticket.id == id) {
            fifo.remove(position);
        }
    }

    fn select<F>(&self, now: Instant, mut runnable: F) -> Option<SchedulingTicket>
    where
        F: FnMut(&FunctionGeneration) -> bool,
    {
        for head in &self.heads {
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
        self.by_generation.clear();
        self.owner_by_ticket.clear();
        self.heads.clear();
    }
}
