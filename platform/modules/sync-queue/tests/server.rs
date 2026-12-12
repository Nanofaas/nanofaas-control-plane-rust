#![cfg(feature = "server")]
use nanofaas_core_api::scheduling::{
    FunctionGeneration, IndexError, SchedulingIndex, SchedulingTicket, TicketId,
};
use nanofaas_sync_queue::strategy::{STRATEGY, SharedQueueIndex};
use std::time::Instant;

#[test]
fn registered_strategy_preserves_order_and_rejects_duplicate_tickets() {
    assert_eq!(STRATEGY.id(), "shared-queue");
    let now = Instant::now();
    let mut index = SharedQueueIndex::new();
    for (sequence, function) in ["a", "a", "a", "b"].into_iter().enumerate() {
        let ticket = SchedulingTicket::new(
            TicketId::new(sequence.to_string(), 1).unwrap(),
            FunctionGeneration::new(function, 1).unwrap(),
            sequence as i64,
            now,
            now,
            None,
        )
        .unwrap();
        index.add(ticket.clone()).unwrap();
        assert_eq!(index.add(ticket), Err(IndexError::DuplicateTicketId));
    }
    let mut order = Vec::new();
    while let Some(ticket) = index.select(now, |_| true) {
        order.push(ticket.sequence);
        index.remove(&ticket.id);
    }
    assert_eq!(order, [0, 1, 2, 3]);
    assert_eq!(index.size(), 0);
}
