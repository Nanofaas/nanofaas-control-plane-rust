//! Generation and scheduling contracts shared by the core and queue modules.

use crate::java_text::java_is_blank;

/// Internal function incarnation identity: the function name plus the
/// monotonic id minted by the shared allocator. It is never a public identifier
/// or metric label.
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
        if java_is_blank(&function) {
            return Err(GenerationError::BlankFunction);
        }
        if id == 0 {
            return Err(GenerationError::NonPositiveId);
        }
        Ok(Self { function, id })
    }
}

#[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
pub(crate) use tickets::*;

#[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
mod tickets {
    use super::{FunctionGeneration, java_is_blank};
    use std::{cmp::Ordering, time::Instant};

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
        pub(crate) fn compare_for_scheduling(&self, other: &Self) -> Ordering {
            self.execution_id
                .encode_utf16()
                .cmp(other.execution_id.encode_utf16())
                .then_with(|| self.attempt.cmp(&other.attempt))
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
                .then_with(|| self.id.compare_for_scheduling(&other.id))
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum IndexError {
        DuplicateTicketId,
    }

    /// Passive, gate-confined ordering structure. `select` is a pure scan.
    pub(crate) trait SchedulingIndex {
        fn add(&mut self, ticket: SchedulingTicket) -> Result<(), IndexError>;
        fn remove(&mut self, id: &TicketId);
        fn select<F>(&self, now: Instant, runnable: F) -> Option<SchedulingTicket>
        where
            F: FnMut(&FunctionGeneration) -> bool;
        fn size(&self) -> usize;
        fn clear(&mut self);
    }

    /// Closed constructor choice between the two accepted index policies. There is no string
    /// parser or fallback in this increment, so an unknown name cannot reach the gate or the
    /// switch observer. A future public runtime-config seam must validate before either.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum StrategyKind {
        PerFunction,
        SharedQueue,
    }

    impl StrategyKind {
        /// Java `SchedulingStrategy.id()` value used as the `scheduler_active`
        /// strategy tag.
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        pub(crate) fn id(self) -> &'static str {
            match self {
                Self::PerFunction => "per-function",
                Self::SharedQueue => "shared-queue",
            }
        }
    }

    /// Total reservations one switch may rebuild, including claimed/submitting/delayed.
    pub(crate) const MAX_SWITCH_REBUILD_TICKETS: usize = 10_000;
}
