//! Independent replay of the executed Java store observations (legal transitions).
use nanofaas_core_api::scheduling::{FunctionGeneration, SchedulingTicket, TicketId};
use nanofaas_scheduler::pending_work::{PendingEntry, PendingWorkStore};
use std::time::Instant;

type Store = PendingWorkStore<Box<u8>>;
fn entry(id: &str, function: &str, generation: u64, sequence: i64) -> PendingEntry<Box<u8>> {
    let now = Instant::now();
    PendingEntry::new(
        SchedulingTicket::new(
            TicketId::new(id, 1).unwrap(),
            FunctionGeneration::new(function, generation).unwrap(),
            sequence,
            now,
            now,
            None,
        )
        .unwrap(),
        Box::new(1),
    )
}
fn counts(store: &Store) -> String {
    format!(
        "{},{},{},{}",
        store.reserved_count(),
        store.pending_count(),
        store.claimed_count(),
        store.submitting_count()
    )
}
fn ids(entries: Vec<&PendingEntry<Box<u8>>>) -> String {
    entries
        .iter()
        .map(|e| e.ticket.id.execution_id.as_str())
        .collect::<Vec<_>>()
        .join(",")
}
#[test]
fn legal_store_transitions_match_the_executed_java_oracle() {
    let mut observed = Vec::new();
    macro_rules! out {
        ($name:literal,$value:expr) => {
            observed.push(format!("{}\t{}", $name, $value));
        };
    }
    let zero_rejected = std::panic::catch_unwind(|| Store::new(0)).is_err();
    out!(
        "invalid-capacity",
        if zero_rejected {
            "rejected"
        } else {
            "accepted"
        }
    );
    let mut s = Store::new(1);
    let a = entry("a", "fn", 1, 0);
    let id = a.ticket.id.clone();
    let original = a.payload.as_ref() as *const u8;
    out!("offer", format!("{},{}", s.offer(a).is_ok(), counts(&s)));
    let duplicate = s.offer(entry("a", "other", 2, 4)).is_ok();
    out!(
        "duplicate-preserves-original",
        format!(
            "{},{},{}",
            duplicate,
            std::ptr::eq(s.get(&id).unwrap().payload.as_ref(), original),
            s.reserved_count_for("other")
        )
    );
    let same = std::ptr::eq(s.claim(&id).unwrap().payload.as_ref(), original);
    let full = s.offer(entry("b", "fn", 1, 1)).is_ok();
    out!(
        "claim-keeps-reservation",
        format!("{},{},{}", same, counts(&s), full)
    );
    out!("double-claim", s.claim(&id).is_none());
    s.abort(&id);
    s.abort(&id);
    out!("abort", counts(&s));
    assert!(s.commit(&id).is_err());
    out!("commit-without-claim", counts(&s));
    s.claim(&id);
    let same = std::ptr::eq(s.commit(&id).unwrap().payload.as_ref(), original);
    out!("commit", format!("{},{}", same, counts(&s)));
    let claim_refused = s.claim(&id).is_none();
    let remove_refused = s.remove(&id).is_none();
    let full = s.offer(entry("b", "fn", 1, 1)).is_ok();
    out!(
        "submitting-fences",
        format!(
            "{},{},{},{}",
            claim_refused,
            remove_refused,
            full,
            ids(s.snapshot_all())
        )
    );
    s.finish_submit(&id);
    s.finish_submit(&id);
    out!(
        "finish-idempotent",
        format!("{},{}", counts(&s), s.reserved_count_for("fn"))
    );

    let mut order = Store::new(3);
    let z = entry("z", "same", 1, 5);
    let x = entry("a", "same", 2, 5);
    let low = entry("low", "other", 1, 1);
    let (zid, xid, lowid) = (
        z.ticket.id.clone(),
        x.ticket.id.clone(),
        low.ticket.id.clone(),
    );
    let xpayload = x.payload.as_ref() as *const u8;
    order.offer(z).unwrap();
    order.offer(x).unwrap();
    order.offer(low).unwrap();
    out!("all-insertion", ids(order.snapshot_all()));
    out!("pending-stable-sequence", ids(order.snapshot_pending()));
    order.claim(&xid);
    order.claim(&lowid);
    order.commit(&lowid).unwrap();
    out!(
        "pending-excludes-owned",
        format!("{},{}", ids(order.snapshot_pending()), counts(&order))
    );
    out!("same-name-generations", order.reserved_count_for("same"));
    let removed = order.remove(&xid).unwrap();
    out!(
        "remove-claimed",
        format!(
            "{},{},{}",
            std::ptr::eq(removed.payload.as_ref(), xpayload),
            order.reserved_count_for("same"),
            counts(&order)
        )
    );
    order.remove(&zid);
    order.finish_submit(&lowid);
    out!(
        "pruned-names",
        format!("{},{}", order.reserved_function_count(), counts(&order))
    );

    let expected: Vec<_> = include_str!("../../../../tools/java-oracles/pending-work-results.tsv")
        .lines()
        .filter(|line| !line.starts_with("source-invalid-"))
        .collect();
    assert_eq!(observed.len(), 16);
    assert_eq!(observed, expected);
}
