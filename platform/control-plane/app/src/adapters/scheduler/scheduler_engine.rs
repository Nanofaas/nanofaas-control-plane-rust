//! Bind the selected queue policies and capacity leases to the shared engine.
#[cfg(feature = "async-queue")]
use crate::async_strategy::PerFunctionIndex;
use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::execution_runtime_api::{
    FunctionGeneration, IndexError, SchedulingIndex, SchedulingTicket, TicketId,
};
#[cfg(feature = "sync-queue")]
use crate::sync_strategy::SharedQueueIndex;
use std::time::Instant;

#[allow(unused_imports)]
pub(crate) use nanofaas_scheduler::engine::*;
use nanofaas_scheduler::engine::{Capacity, Lease, Policy};
pub(crate) type SchedulerEngine<T> =
    nanofaas_scheduler::engine::SchedulerEngine<T, CapacityRegistry, IndexChoice, Observations>;
pub(crate) type SubmitFailure<T> = nanofaas_scheduler::engine::SubmitFailure<T, DispatchLease>;

impl Capacity for CapacityRegistry {
    type Permit = DispatchLease;
    fn is_active(&self, generation: &FunctionGeneration) -> bool {
        self.is_active(generation)
    }
    fn can_dispatch(&self, generation: &FunctionGeneration) -> bool {
        self.can_dispatch(generation)
    }
}

impl Lease for DispatchLease {
    fn release(&mut self) {
        self.release();
    }
}

#[cfg(not(test))]
type Observations = ();

#[cfg(test)]
#[derive(Default)]
pub(crate) struct Observations {
    passes: std::sync::atomic::AtomicU64,
    pub(crate) before_switch: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
#[cfg(test)]
impl nanofaas_scheduler::engine::Observer for Observations {
    fn pass_started(&self) {
        self.passes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    fn before_switch(&self) {
        let callback = self.before_switch.lock().unwrap().take();
        if let Some(callback) = callback {
            callback();
        }
    }
}
#[cfg(test)]
impl Observations {
    pub(crate) fn pass_count(&self) -> u64 {
        self.passes.load(std::sync::atomic::Ordering::SeqCst)
    }
}
pub(crate) enum IndexChoice {
    #[cfg(external_queue)]
    External(crate::external_queue::Index),
    #[cfg(feature = "async-queue")]
    PerFunction(PerFunctionIndex),
    #[cfg(feature = "sync-queue")]
    SharedQueue(SharedQueueIndex),
}

impl Policy for IndexChoice {
    fn new(strategy: StrategyKind) -> Self {
        match strategy {
            #[cfg(feature = "async-queue")]
            StrategyKind::PerFunction => Self::PerFunction(PerFunctionIndex::new()),
            #[cfg(feature = "sync-queue")]
            StrategyKind::SharedQueue => Self::SharedQueue(SharedQueueIndex::new()),
            #[cfg(external_queue)]
            StrategyKind::External(_) => {
                Self::External(crate::external_queue::Index::create(strategy))
            }
            #[cfg(not(all(feature = "async-queue", feature = "sync-queue", external_queue)))]
            _ => unreachable!("queue strategy was not registered"),
        }
    }

    fn strategy(&self) -> StrategyKind {
        match self {
            #[cfg(external_queue)]
            Self::External(idx) => idx.kind(),
            #[cfg(feature = "async-queue")]
            Self::PerFunction(_) => StrategyKind::PerFunction,
            #[cfg(feature = "sync-queue")]
            Self::SharedQueue(_) => StrategyKind::SharedQueue,
        }
    }
}
impl SchedulingIndex for IndexChoice {
    fn clear(&mut self) {
        *self = Self::new(self.strategy());
    }
    fn add(&mut self, ticket: SchedulingTicket) -> Result<(), IndexError> {
        match self {
            #[cfg(external_queue)]
            Self::External(idx) => idx.add(ticket),
            #[cfg(feature = "async-queue")]
            Self::PerFunction(index) => index.add(ticket),
            #[cfg(feature = "sync-queue")]
            Self::SharedQueue(index) => index.add(ticket),
        }
    }

    fn remove(&mut self, id: &TicketId) {
        match self {
            #[cfg(external_queue)]
            Self::External(idx) => idx.remove(id),
            #[cfg(feature = "async-queue")]
            Self::PerFunction(index) => index.remove(id),
            #[cfg(feature = "sync-queue")]
            Self::SharedQueue(index) => index.remove(id),
        }
    }

    fn select<F>(&self, now: Instant, runnable: F) -> Option<SchedulingTicket>
    where
        F: FnMut(&FunctionGeneration) -> bool,
    {
        match self {
            #[cfg(external_queue)]
            Self::External(idx) => idx.select(now, runnable),
            #[cfg(feature = "async-queue")]
            Self::PerFunction(index) => index.select(now, runnable),
            #[cfg(feature = "sync-queue")]
            Self::SharedQueue(index) => index.select(now, runnable),
        }
    }

    fn size(&self) -> usize {
        match self {
            #[cfg(external_queue)]
            Self::External(idx) => idx.size(),
            #[cfg(feature = "async-queue")]
            Self::PerFunction(index) => index.size(),
            #[cfg(feature = "sync-queue")]
            Self::SharedQueue(index) => index.size(),
        }
    }
}
