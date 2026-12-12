//! Each selected external queue supplies a concrete scheduling index.
//! Keep static dispatch, including the generic predicate of SchedulingIndex.
use crate::execution_runtime_api::{
    FunctionGeneration, IndexError, SchedulingIndex, SchedulingTicket, StrategyKind, TicketId,
};
use std::time::Instant;

macro_rules! external_queues {
    ($($variant:ident => $module:ident,)+) => {
        pub(crate) const STRATEGIES:&[StrategyKind]=&[
            #[cfg(feature="async-queue")] crate::async_strategy::STRATEGY,
            #[cfg(feature="sync-queue")] crate::sync_strategy::STRATEGY,
            $($module::strategy::STRATEGY,)+
        ];
        pub(crate) const IDS:&[&str]=&[
            #[cfg(feature="async-queue")] crate::async_strategy::STRATEGY.id(),
            #[cfg(feature="sync-queue")] crate::sync_strategy::STRATEGY.id(),
            $($module::strategy::STRATEGY.id(),)+
        ];
        pub(crate) enum Index { $($variant($module::strategy::Index),)+ }
        impl Index {
            pub(crate) fn create(kind: StrategyKind) -> Self {
                $(if kind == $module::strategy::STRATEGY { return Self::$variant(Default::default()); })+
                unreachable!("unregistered external strategy")
            }
            pub(crate) fn kind(&self)->StrategyKind {
                match self { $(Self::$variant(_) => $module::strategy::STRATEGY,)+ }
            }
        }
        impl SchedulingIndex for Index {
            fn add(&mut self, ticket:SchedulingTicket)->Result<(),IndexError>{
                match self { $(Self::$variant(i) => i.add(ticket),)+ }
            }
            fn remove(&mut self,id:&TicketId){ match self { $(Self::$variant(i) => i.remove(id),)+ } }
            fn select<F:FnMut(&FunctionGeneration)->bool>(&self,now:Instant,runnable:F)->Option<SchedulingTicket>{
                match self { $(Self::$variant(i) => i.select(now,runnable),)+ }
            }
            fn size(&self)->usize { match self { $(Self::$variant(i) => i.size(),)+ } }
            fn clear(&mut self) { match self { $(Self::$variant(i) => i.clear(),)+ } }
        }
    }
}
include!(concat!(env!("CARGO_MANIFEST_DIR"), "/.queues.rs"));
