use super::FunctionGeneration;
use crate::java_text::java_is_blank;
use std::{cmp::Ordering, time::Instant};

/// Identity of one attempt of one execution inside an index.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TicketId {
    pub execution_id: String,
    pub attempt: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketIdError {
    BlankExecutionId,
    NonPositiveAttempt,
}

impl TicketId {
    pub fn new(execution_id: impl Into<String>, attempt: i32) -> Result<Self, TicketIdError> {
        let execution_id = execution_id.into();
        if java_is_blank(&execution_id) {
            return Err(TicketIdError::BlankExecutionId);
        }
        if attempt <= 0 {
            return Err(TicketIdError::NonPositiveAttempt);
        }
        Ok(Self {
            execution_id,
            attempt,
        })
    }

    /// Compares the execution IDs as UTF-16 code units, as Java does.
    pub fn compare_for_scheduling(&self, other: &Self) -> Ordering {
        self.execution_id
            .encode_utf16()
            .cmp(other.execution_id.encode_utf16())
            .then_with(|| self.attempt.cmp(&other.attempt))
    }
}

/// A schedulable unit held by an index: identity, ordering and timing only.
#[derive(Debug, Clone)]
pub struct SchedulingTicket {
    pub id: TicketId,
    pub generation: FunctionGeneration,
    pub sequence: i64,
    pub enqueued_at: Instant,
    pub not_before: Instant,
    pub queue_deadline: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketError {
    NegativeSequence,
}

impl SchedulingTicket {
    pub fn new(
        id: TicketId,
        generation: FunctionGeneration,
        sequence: i64,
        enqueued_at: Instant,
        not_before: Instant,
        queue_deadline: Option<Instant>,
    ) -> Result<Self, TicketError> {
        if sequence < 0 {
            return Err(TicketError::NegativeSequence);
        }
        Ok(Self {
            id,
            generation,
            sequence,
            enqueued_at,
            not_before,
            queue_deadline,
        })
    }
}

impl PartialEq for SchedulingTicket {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for SchedulingTicket {}

impl PartialOrd for SchedulingTicket {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SchedulingTicket {
    fn cmp(&self, other: &Self) -> Ordering {
        self.sequence
            .cmp(&other.sequence)
            .then_with(|| self.id.compare_for_scheduling(&other.id))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexError {
    DuplicateTicketId,
}

/// Passive, gate-confined ordering structure. `select` is a pure scan.
pub trait SchedulingIndex {
    fn add(&mut self, ticket: SchedulingTicket) -> Result<(), IndexError>;
    fn remove(&mut self, id: &TicketId);
    fn select<F>(&self, now: Instant, runnable: F) -> Option<SchedulingTicket>
    where
        F: FnMut(&FunctionGeneration) -> bool;
    fn size(&self) -> usize;
    fn clear(&mut self);
}

/// A registered strategy. External names are static identifiers supplied by the selected crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StrategyKind {
    PerFunction,
    SharedQueue,
    External(&'static str),
}

impl StrategyKind {
    /// Java `SchedulingStrategy.id()` value used as the `scheduler_active`
    /// strategy tag.
    pub const fn id(self) -> &'static str {
        match self {
            Self::PerFunction => "per-function",
            Self::SharedQueue => "shared-queue",
            Self::External(name) => name,
        }
    }
}

/// Total reservations one switch may rebuild, including claimed/submitting/delayed.
pub const MAX_SWITCH_REBUILD_TICKETS: usize = 10_000;
