use nanofaas_core_api::scheduling::{
    FunctionGeneration, IndexError, SchedulingIndex, SchedulingTicket, StrategyKind, TicketId,
};
use std::collections::VecDeque;
use std::time::Instant;

pub const STRATEGY: StrategyKind = StrategyKind::External("redis-queue");

/// A deliberately small in-memory FIFO standing in for a Redis backed queue.
#[derive(Default)]
pub struct Index {
    entries: VecDeque<SchedulingTicket>,
}

impl Index {
    pub fn create(strategy: StrategyKind) -> Self {
        assert_eq!(
            strategy, STRATEGY,
            "unexpected strategy for Redis queue index"
        );
        Self::default()
    }

    pub fn kind(&self) -> StrategyKind {
        STRATEGY
    }
}

impl SchedulingIndex for Index {
    fn add(&mut self, ticket: SchedulingTicket) -> Result<(), IndexError> {
        if self.entries.iter().any(|entry| entry.id == ticket.id) {
            return Err(IndexError::DuplicateTicketId);
        }
        self.entries.push_back(ticket);
        Ok(())
    }

    fn remove(&mut self, id: &TicketId) {
        if let Some(position) = self.entries.iter().position(|ticket| &ticket.id == id) {
            self.entries.remove(position);
        }
    }

    fn select<F>(&self, now: Instant, mut runnable: F) -> Option<SchedulingTicket>
    where
        F: FnMut(&FunctionGeneration) -> bool,
    {
        self.entries
            .iter()
            .find(|ticket| ticket.not_before <= now && runnable(&ticket.generation))
            .cloned()
    }

    fn size(&self) -> usize {
        self.entries.len()
    }

    fn clear(&mut self) {
        self.entries.clear();
    }
}
