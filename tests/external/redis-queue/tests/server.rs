use nanofaas_core_api::scheduling::{
    FunctionGeneration, SchedulingIndex, SchedulingTicket, StrategyKind, TicketId,
};
use nanofaas_redis_queue::strategy::{Index, STRATEGY};
use std::time::Instant;

fn ticket(id: &str, sequence: i64, now: Instant) -> SchedulingTicket {
    SchedulingTicket::new(
        TicketId::new(id, 1).unwrap(),
        FunctionGeneration::new("demo", 1).unwrap(),
        sequence,
        now,
        now,
        None,
    )
    .unwrap()
}

#[test]
fn fifo_index_obeys_the_external_scheduler_contract() {
    assert_eq!(STRATEGY, StrategyKind::External("redis-queue"));
    let now = Instant::now();
    let mut index = Index::default();
    index.add(ticket("first", 1, now)).unwrap();
    index.add(ticket("second", 2, now)).unwrap();
    assert_eq!(index.size(), 2);
    assert_eq!(
        index.select(now, |_| true).unwrap().id.execution_id,
        "first"
    );
    index.remove(&TicketId::new("first", 1).unwrap());
    assert_eq!(
        index.select(now, |_| true).unwrap().id.execution_id,
        "second"
    );
    index.clear();
    assert_eq!(index.size(), 0);
}
