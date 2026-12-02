//! Private, test-only scheduling-index foundation.
//!
//! This module is compiled only under `#[cfg(test)]` in the M3-1 increment. It is not a
//! delivered queue module and is not present in the production binary.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::time::Instant;

/// Internal function incarnation identity. Defined once here and reused by the later
/// capacity task; it is never part of a public identifier or metric label.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FunctionGeneration {
    pub(crate) function: String,
    pub(crate) id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GenerationError {
    BlankFunction,
    NonPositiveId,
}

impl FunctionGeneration {
    pub(crate) fn new(function: impl Into<String>, id: u64) -> Result<Self, GenerationError> {
        let function = function.into();
        if is_java_blank(&function) {
            return Err(GenerationError::BlankFunction);
        }
        if id == 0 {
            return Err(GenerationError::NonPositiveId);
        }
        Ok(Self { function, id })
    }
}

/// Identity of one attempt of one execution inside an index.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TicketId {
    pub(crate) execution_id: String,
    pub(crate) attempt: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TicketIdError {
    BlankExecutionId,
    NonPositiveAttempt,
}

impl TicketId {
    pub(crate) fn new(
        execution_id: impl Into<String>,
        attempt: i32,
    ) -> Result<Self, TicketIdError> {
        let execution_id = execution_id.into();
        if is_java_blank(&execution_id) {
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
}

/// A schedulable unit held by an index: identity, ordering and timing only.
#[derive(Debug, Clone)]
pub(crate) struct SchedulingTicket {
    pub(crate) id: TicketId,
    pub(crate) generation: FunctionGeneration,
    pub(crate) sequence: i64,
    pub(crate) enqueued_at: Instant,
    pub(crate) not_before: Instant,
    pub(crate) queue_deadline: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TicketError {
    NegativeSequence,
}

impl SchedulingTicket {
    pub(crate) fn new(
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
            .then_with(|| java_string_cmp(&self.id.execution_id, &other.id.execution_id))
            .then_with(|| self.id.attempt.cmp(&other.id.attempt))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexError {
    DuplicateTicketId,
}

/// Passive, gate-confined ordering structure. `select` is a pure scan and `defer` /
/// `advance_scan_window` are order-preserving no-ops for both built-in indexes.
pub(crate) trait SchedulingIndex {
    fn add(&mut self, ticket: SchedulingTicket) -> Result<(), IndexError>;
    fn remove(&mut self, id: &TicketId);
    fn select<F>(&self, now: Instant, runnable: F) -> Option<SchedulingTicket>
    where
        F: FnMut(&FunctionGeneration) -> bool;
    fn defer(&mut self, _id: &TicketId) {}
    fn advance_scan_window(&mut self) {}
    fn size(&self) -> usize;
    fn clear(&mut self);
}

/// One FIFO per function name, round-robin turns, batch of two.
pub(crate) struct PerFunctionIndex {
    by_function: HashMap<String, VecDeque<SchedulingTicket>>,
    /// Round-robin order of function names that currently hold at least one ticket.
    active_order: VecDeque<String>,
    owner_by_ticket: HashMap<TicketId, String>,
    turn_function: Option<String>,
    turn_count: usize,
}

impl PerFunctionIndex {
    pub(crate) fn new() -> Self {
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

/// One FIFO per generation plus each generation's head, ordered globally by sequence.
pub(crate) struct SharedQueueIndex {
    by_generation: HashMap<FunctionGeneration, VecDeque<SchedulingTicket>>,
    owner_by_ticket: HashMap<TicketId, FunctionGeneration>,
    heads: BTreeSet<SchedulingTicket>,
}

impl SharedQueueIndex {
    pub(crate) fn new() -> Self {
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

/// Java `String.compareTo` compares UTF-16 code units, not Rust's UTF-8 byte order.
fn java_string_cmp(left: &str, right: &str) -> Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

/// Java `String.isBlank` semantics: empty or only `Character.isWhitespace` code points.
fn is_java_blank(value: &str) -> bool {
    value.chars().all(is_java_whitespace)
}

fn is_java_whitespace(character: char) -> bool {
    matches!(
        character,
        '\u{0009}'..='\u{000D}'
            | '\u{001C}'..='\u{001F}'
            | '\u{0020}'
            | '\u{1680}'
            | '\u{2000}'..='\u{2006}'
            | '\u{2008}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{205F}'
            | '\u{3000}'
    )
}
