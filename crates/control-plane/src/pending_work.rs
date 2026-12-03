#![cfg_attr(not(test), allow(dead_code))]
//! Private, test-only pending-work store foundation (M3 Task 3a1).
//!
//! Compiled only under `#[cfg(test)]`. This module is not a queue module, engine,
//! worker or production binary content. The future engine owns the gate: this store
//! has no internal lock, worker, callback, timer, atomic gauge framework or disk
//! persistence, and mutates only through `&mut self`. Reads are safe while the caller
//! holds that gate; this increment does not recreate Java's volatile outside-gate
//! gauge reads.
//!
//! Rejected offers and removed/finished entries return owned entries to the caller so
//! payload cleanup can happen outside the gate. No payload is cloned or invoked.
//!
//! # Native adaptations
//!
//! - `snapshot_all` and `snapshot_pending` borrow entries and never clone payloads.
//!   `snapshot_pending` is a stable sort by ticket sequence, preserving Java's
//!   insertion-order tie-break rather than `SchedulingTicket`'s identity tie-break.
//! - `offer` returns the rejected owned entry instead of a bare `false`.
//! - `remove` and `finish_submit` return the removed owned entry so the caller can
//!   drop it outside the gate. Java's `finishSubmit` returns `void`.
//! - `finish_submit` only settles a `Submitting` entry. Java's implementation would
//!   also remove a pending or claimed entry without returning ownership; the native
//!   invariant refuses that illegal private transition instead.
//! - Counts are maintained as plain fields because all mutation is under the future
//!   engine gate; there is no volatile/concurrent gauge map in this increment.

use std::collections::{BTreeMap, HashMap};

use crate::scheduler::{SchedulingTicket, TicketId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingWorkError {
    NotClaimed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingPhase {
    Pending,
    Claimed,
    Submitting,
}

/// One pending unit: the index-visible ticket paired with the engine's owned payload.
#[derive(Debug)]
pub(crate) struct PendingEntry<T> {
    pub(crate) ticket: SchedulingTicket,
    pub(crate) payload: T,
}

impl<T> PendingEntry<T> {
    pub(crate) fn new(ticket: SchedulingTicket, payload: T) -> Self {
        Self { ticket, payload }
    }
}

struct StoredEntry<T> {
    entry: PendingEntry<T>,
    phase: PendingPhase,
}

pub(crate) struct PendingWorkStore<T> {
    max_pending: usize,
    /// Hash lookup of the insertion position; accessing the ordered entry is O(log n).
    by_id: HashMap<TicketId, u128>,
    /// Insertion sequence -> stored entry, preserving Java `LinkedHashMap` order.
    ordered: BTreeMap<u128, StoredEntry<T>>,
    next_insertion: u128,
    reserved_by_function: HashMap<String, usize>,
    claimed: usize,
    submitting: usize,
}

impl<T> PendingWorkStore<T> {
    /// Rejects a non-positive reservation budget, as the source constructor does.
    pub(crate) fn new(max_pending: usize) -> Self {
        assert!(max_pending > 0, "maxPending must be positive");
        Self {
            max_pending,
            by_id: HashMap::new(),
            ordered: BTreeMap::new(),
            next_insertion: 0,
            reserved_by_function: HashMap::new(),
            claimed: 0,
            submitting: 0,
        }
    }

    /// Admits one entry under its ticket id's reservation. A duplicate id in any
    /// phase, or a full reservation budget, returns the same owned entry unchanged.
    pub(crate) fn offer(&mut self, entry: PendingEntry<T>) -> Result<(), PendingEntry<T>> {
        let id = entry.ticket.id.clone();
        if self.by_id.contains_key(&id) {
            return Err(entry);
        }
        if self.ordered.len() >= self.max_pending {
            return Err(entry);
        }

        let function = entry.ticket.generation.function.clone();
        let insertion = self.next_insertion;
        self.next_insertion = self
            .next_insertion
            .checked_add(1)
            .expect("pending insertion sequence exhausted");
        self.by_id.insert(id, insertion);
        self.ordered.insert(
            insertion,
            StoredEntry {
                entry,
                phase: PendingPhase::Pending,
            },
        );
        *self.reserved_by_function.entry(function).or_insert(0) += 1;
        Ok(())
    }

    pub(crate) fn get(&self, id: &TicketId) -> Option<&PendingEntry<T>> {
        let insertion = self.by_id.get(id)?;
        self.ordered.get(insertion).map(|stored| &stored.entry)
    }

    /// Provisional claim: the entry and its reservation are untouched. Refused for
    /// an absent, already-claimed or submitting ticket.
    pub(crate) fn claim(&mut self, id: &TicketId) -> Option<&PendingEntry<T>> {
        let insertion = *self.by_id.get(id)?;
        let stored = self.ordered.get_mut(&insertion)?;
        if stored.phase != PendingPhase::Pending {
            return None;
        }
        stored.phase = PendingPhase::Claimed;
        self.claimed += 1;
        Some(&stored.entry)
    }

    /// Reverses a claim. A repeated abort, or one on an entry that is not claimed,
    /// is harmless.
    pub(crate) fn abort(&mut self, id: &TicketId) {
        let Some(insertion) = self.by_id.get(id).copied() else {
            return;
        };
        let Some(stored) = self.ordered.get_mut(&insertion) else {
            return;
        };
        if stored.phase == PendingPhase::Claimed {
            stored.phase = PendingPhase::Pending;
            self.claimed -= 1;
        }
    }

    /// Moves a claim to submitting, keeping the entry and its reservation. Reports
    /// `NotClaimed` without mutation for any other state.
    pub(crate) fn commit(&mut self, id: &TicketId) -> Result<&PendingEntry<T>, PendingWorkError> {
        let insertion = *self.by_id.get(id).ok_or(PendingWorkError::NotClaimed)?;
        let stored = self
            .ordered
            .get_mut(&insertion)
            .ok_or(PendingWorkError::NotClaimed)?;
        if stored.phase != PendingPhase::Claimed {
            return Err(PendingWorkError::NotClaimed);
        }
        stored.phase = PendingPhase::Submitting;
        self.claimed -= 1;
        self.submitting += 1;
        Ok(&stored.entry)
    }

    /// Finishes a committed submit, successful or failed: removes its reservation
    /// and returns the owned entry to the caller. A repeated call, or one on a non-submitting entry, is
    /// a no-op and returns `None`.
    pub(crate) fn finish_submit(&mut self, id: &TicketId) -> Option<PendingEntry<T>> {
        let insertion = *self.by_id.get(id)?;
        if self.ordered.get(&insertion)?.phase != PendingPhase::Submitting {
            return None;
        }
        let stored = self.ordered.remove(&insertion)?;
        self.by_id.remove(id);
        self.submitting -= 1;
        self.release_reservation(&stored.entry);
        Some(stored.entry)
    }

    /// Removes a pending or claimed entry, returning it and releasing its one
    /// reservation. A submitting entry is left untouched and returns `None`.
    pub(crate) fn remove(&mut self, id: &TicketId) -> Option<PendingEntry<T>> {
        let insertion = *self.by_id.get(id)?;
        let phase = self.ordered.get(&insertion)?.phase;
        if phase == PendingPhase::Submitting {
            return None;
        }
        let stored = self.ordered.remove(&insertion)?;
        self.by_id.remove(id);
        if phase == PendingPhase::Claimed {
            self.claimed -= 1;
        }
        self.release_reservation(&stored.entry);
        Some(stored.entry)
    }

    /// Outstanding reservations: pending, claimed and submitting.
    pub(crate) fn reserved_count(&self) -> usize {
        self.ordered.len()
    }

    /// Outstanding reservations of one function name; zero when it has none.
    pub(crate) fn reserved_count_for(&self, function: &str) -> usize {
        self.reserved_by_function
            .get(function)
            .copied()
            .unwrap_or(0)
    }

    /// Clones the maintained per-function reservation counts once. This is
    /// bounded by function names, not by pending tickets, and is not a backlog
    /// scan.
    #[cfg(feature = "async-queue")]
    pub(crate) fn reserved_counts(&self) -> HashMap<String, usize> {
        self.reserved_by_function.clone()
    }

    /// Entries that are neither claimed nor submitting. Not the reservation count.
    pub(crate) fn pending_count(&self) -> usize {
        self.ordered.len() - self.claimed - self.submitting
    }

    pub(crate) fn claimed_count(&self) -> usize {
        self.claimed
    }

    pub(crate) fn submitting_count(&self) -> usize {
        self.submitting
    }

    /// Number of function-name buckets retained; a name is pruned at zero.
    pub(crate) fn reserved_function_count(&self) -> usize {
        self.reserved_by_function.len()
    }

    /// All reservations in insertion order, including claims and submits in progress.
    pub(crate) fn snapshot_all(&self) -> Vec<&PendingEntry<T>> {
        self.ordered.values().map(|stored| &stored.entry).collect()
    }

    /// Pending entries only, ordered by ticket sequence with stable insertion-order
    /// ties. This deliberately does not use `SchedulingTicket`'s identity tie-break.
    pub(crate) fn snapshot_pending(&self) -> Vec<&PendingEntry<T>> {
        let mut pending: Vec<&PendingEntry<T>> = self
            .ordered
            .values()
            .filter(|stored| stored.phase == PendingPhase::Pending)
            .map(|stored| &stored.entry)
            .collect();
        pending.sort_by_key(|entry| entry.ticket.sequence);
        pending
    }

    fn release_reservation(&mut self, entry: &PendingEntry<T>) {
        let function = &entry.ticket.generation.function;
        let prune = if let Some(count) = self.reserved_by_function.get_mut(function) {
            *count -= 1;
            *count == 0
        } else {
            false
        };
        if prune {
            self.reserved_by_function.remove(function);
        }
    }
}
