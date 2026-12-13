//! Behavioral tests for the private, test-only pending-work store.
//!
//! Included from `lib.rs` under `#[cfg(test)]`. The store has no internal locking;
//! these tests exercise its observable lifecycle, counts, insertion order and owned
//! payload transfer. No sleeps, mocks or shared task machinery are used.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use nanofaas_core_api::scheduling::{FunctionGeneration, SchedulingTicket, TicketId};
use nanofaas_scheduler::pending_work::{PendingEntry, PendingWorkError, PendingWorkStore};

fn ticket(
    execution_id: &str,
    function: &str,
    generation_id: u64,
    sequence: i64,
) -> SchedulingTicket {
    let base = Instant::now();
    SchedulingTicket::new(
        TicketId::new(execution_id, 1).expect("ticket id"),
        FunctionGeneration::new(function, generation_id).expect("generation"),
        sequence,
        base,
        base,
        None,
    )
    .expect("ticket")
}

fn count() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

/// A deliberately non-Clone payload whose destruction is observable.
#[derive(Debug)]
struct DropProbe {
    id: u32,
    drops: Arc<AtomicUsize>,
}

impl DropProbe {
    fn new(drops: Arc<AtomicUsize>, id: u32) -> Self {
        Self { id, drops }
    }
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn claim_still_consumes_its_queue_reservation() {
    let mut store = PendingWorkStore::new(1);
    let first = ticket("e1", "echo", 1, 0);
    assert!(store.offer(PendingEntry::new(first.clone(), ())).is_ok());
    assert!(store.claim(&first.id).is_some());

    let second = ticket("e2", "echo", 1, 1);
    assert!(store.offer(PendingEntry::new(second, ())).is_err());

    store.abort(&first.id);
    assert_eq!(store.pending_count(), 1);
    assert_eq!(store.claimed_count(), 0);
    assert_eq!(store.reserved_count(), 1);
}

#[test]
fn duplicate_offer_is_rejected_in_every_phase_without_replacing_the_first_payload() {
    let mut store = PendingWorkStore::new(3);
    let drops = count();

    let pending = ticket("p", "echo", 1, 0);
    assert!(
        store
            .offer(PendingEntry::new(
                pending.clone(),
                DropProbe::new(Arc::clone(&drops), 1),
            ))
            .is_ok()
    );
    let rejected_pending = store
        .offer(PendingEntry::new(
            pending.clone(),
            DropProbe::new(Arc::clone(&drops), 2),
        ))
        .unwrap_err();
    assert_eq!(rejected_pending.payload.id, 2);
    assert_eq!(store.get(&pending.id).expect("pending").payload.id, 1);

    let claimed = ticket("c", "echo", 1, 1);
    assert!(
        store
            .offer(PendingEntry::new(
                claimed.clone(),
                DropProbe::new(Arc::clone(&drops), 3),
            ))
            .is_ok()
    );
    assert!(store.claim(&claimed.id).is_some());
    let rejected_claimed = store
        .offer(PendingEntry::new(
            claimed.clone(),
            DropProbe::new(Arc::clone(&drops), 4),
        ))
        .unwrap_err();
    assert_eq!(rejected_claimed.payload.id, 4);
    assert_eq!(store.get(&claimed.id).expect("claimed").payload.id, 3);
    assert_eq!(store.claimed_count(), 1);

    let submitting = ticket("s", "echo", 1, 2);
    assert!(
        store
            .offer(PendingEntry::new(
                submitting.clone(),
                DropProbe::new(Arc::clone(&drops), 5),
            ))
            .is_ok()
    );
    assert!(store.claim(&submitting.id).is_some());
    store.commit(&submitting.id).expect("commit");
    let rejected_submitting = store
        .offer(PendingEntry::new(
            submitting.clone(),
            DropProbe::new(Arc::clone(&drops), 6),
        ))
        .unwrap_err();
    assert_eq!(rejected_submitting.payload.id, 6);
    assert_eq!(store.get(&submitting.id).expect("submitting").payload.id, 5);
    assert_eq!(store.submitting_count(), 1);
    assert_eq!(store.reserved_count(), 3);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    drop(rejected_pending);
    drop(rejected_claimed);
    drop(rejected_submitting);
    assert_eq!(drops.load(Ordering::SeqCst), 3);
}

#[test]
fn remove_during_claim_returns_the_owned_entry_and_releases_its_reservation() {
    let mut store = PendingWorkStore::new(2);
    let drops = count();
    let t = ticket("e1", "echo", 1, 0);
    assert!(
        store
            .offer(PendingEntry::new(
                t.clone(),
                DropProbe::new(Arc::clone(&drops), 7),
            ))
            .is_ok()
    );
    assert!(store.claim(&t.id).is_some());

    let removed = store.remove(&t.id).expect("removed claimed entry");

    assert_eq!(removed.ticket, t);
    assert_eq!(removed.payload.id, 7);
    assert!(store.get(&t.id).is_none());
    assert_eq!(store.claimed_count(), 0);
    assert_eq!(store.pending_count(), 0);
    assert_eq!(store.reserved_count(), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    drop(removed);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn abort_reverses_only_a_claim_and_repeated_abort_is_harmless() {
    let mut store = PendingWorkStore::new(2);
    let t = ticket("e1", "echo", 1, 0);
    store
        .offer(PendingEntry::new(t.clone(), ()))
        .expect("offer");
    store.claim(&t.id).expect("claim");

    store.abort(&t.id);
    store.abort(&t.id);

    assert_eq!(store.claimed_count(), 0);
    assert_eq!(store.pending_count(), 1);
    assert_eq!(store.reserved_count(), 1);

    // Aborting a never-claimed pending entry is a no-op.
    store.abort(&t.id);
    assert_eq!(store.pending_count(), 1);
    assert_eq!(store.claimed_count(), 0);
}

#[test]
fn commit_without_claim_is_an_error_and_does_not_mutate() {
    let mut store = PendingWorkStore::new(2);
    let t = ticket("e1", "echo", 1, 0);
    store
        .offer(PendingEntry::new(t.clone(), ()))
        .expect("offer");

    match store.commit(&t.id) {
        Err(PendingWorkError::NotClaimed) => {}
        Ok(_) => panic!("commit without claim must fail"),
    }
    assert_eq!(store.pending_count(), 1);
    assert_eq!(store.claimed_count(), 0);
    assert_eq!(store.submitting_count(), 0);
    assert_eq!(store.reserved_count(), 1);

    store.claim(&t.id).expect("claim");
    store.commit(&t.id).expect("commit");
    match store.commit(&t.id) {
        Err(PendingWorkError::NotClaimed) => {}
        Ok(_) => panic!("commit of a submitting ticket must fail"),
    }
    assert_eq!(store.submitting_count(), 1);
    assert_eq!(store.claimed_count(), 0);
    assert_eq!(store.reserved_count(), 1);
}

#[test]
fn remove_of_a_pending_entry_returns_it_and_prunes_its_function() {
    let mut store = PendingWorkStore::new(2);
    let drops = count();
    let t = ticket("e1", "old", 1, 0);
    store
        .offer(PendingEntry::new(
            t.clone(),
            DropProbe::new(Arc::clone(&drops), 8),
        ))
        .expect("offer");

    let removed = store.remove(&t.id).expect("removed pending entry");

    assert_eq!(removed.ticket, t);
    assert_eq!(removed.payload.id, 8);
    assert!(store.get(&t.id).is_none());
    assert_eq!(store.pending_count(), 0);
    assert_eq!(store.reserved_count(), 0);
    assert_eq!(store.reserved_count_for("old"), 0);
    assert_eq!(store.reserved_function_count(), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    drop(removed);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn snapshot_pending_excludes_claimed_and_submitting_without_releasing_them() {
    let mut store = PendingWorkStore::new(3);
    let drops = count();
    let pending = ticket("e1", "echo", 1, 0);
    let claimed = ticket("e2", "echo", 1, 1);
    let submitting = ticket("e3", "echo", 1, 2);
    store
        .offer(PendingEntry::new(
            pending.clone(),
            DropProbe::new(Arc::clone(&drops), 1),
        ))
        .expect("pending");
    store
        .offer(PendingEntry::new(
            claimed.clone(),
            DropProbe::new(Arc::clone(&drops), 2),
        ))
        .expect("claimed");
    store
        .offer(PendingEntry::new(
            submitting.clone(),
            DropProbe::new(Arc::clone(&drops), 3),
        ))
        .expect("submitting");
    store.claim(&claimed.id).expect("claim claimed");
    store.claim(&submitting.id).expect("claim submitting");
    store.commit(&submitting.id).expect("commit");

    let snapshot = store.snapshot_pending();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].ticket, pending);
    assert_eq!(snapshot[0].payload.id, 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(snapshot);

    assert_eq!(store.claimed_count(), 1);
    assert_eq!(store.submitting_count(), 1);
    assert!(store.get(&claimed.id).is_some());
    assert!(store.get(&submitting.id).is_some());
    assert_eq!(store.reserved_count(), 3);
}

#[test]
fn commit_moves_a_claim_to_submitting_and_keeps_entry_and_reservation() {
    let mut store = PendingWorkStore::new(1);
    let t = ticket("e1", "echo", 1, 0);
    store
        .offer(PendingEntry::new(t.clone(), ()))
        .expect("offer");
    store.claim(&t.id).expect("claim");

    {
        let committed = store.commit(&t.id).expect("commit");
        assert_eq!(committed.ticket, t);
    }

    assert_eq!(store.claimed_count(), 0);
    assert_eq!(store.submitting_count(), 1);
    assert_eq!(store.pending_count(), 0);
    assert_eq!(store.reserved_count(), 1);
    assert!(
        store
            .offer(PendingEntry::new(ticket("e2", "echo", 1, 1), ()))
            .is_err()
    );
}

#[test]
fn remove_during_submitting_refuses_and_preserves_the_entry() {
    let mut store = PendingWorkStore::new(2);
    let drops = count();
    let t = ticket("e1", "echo", 1, 0);
    store
        .offer(PendingEntry::new(
            t.clone(),
            DropProbe::new(Arc::clone(&drops), 1),
        ))
        .expect("offer");
    store.claim(&t.id).expect("claim");
    store.commit(&t.id).expect("commit");

    let removed = store.remove(&t.id);

    assert!(removed.is_none());
    assert!(store.get(&t.id).is_some());
    assert_eq!(store.submitting_count(), 1);
    assert_eq!(store.pending_count(), 0);
    assert_eq!(store.reserved_count(), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
}

#[test]
fn finish_submit_returns_the_entry_and_releases_its_reservation() {
    let mut store = PendingWorkStore::new(1);
    let drops = count();
    let t = ticket("e1", "echo", 1, 0);
    store
        .offer(PendingEntry::new(
            t.clone(),
            DropProbe::new(Arc::clone(&drops), 1),
        ))
        .expect("offer");
    store.claim(&t.id).expect("claim");
    store.commit(&t.id).expect("commit");

    let finished = store.finish_submit(&t.id).expect("finish submit");

    assert_eq!(finished.ticket, t);
    assert_eq!(finished.payload.id, 1);
    assert!(store.get(&t.id).is_none());
    assert_eq!(store.submitting_count(), 0);
    assert_eq!(store.pending_count(), 0);
    assert_eq!(store.reserved_count(), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    drop(finished);
    assert_eq!(drops.load(Ordering::SeqCst), 1);

    assert!(
        store
            .offer(PendingEntry::new(
                ticket("e2", "echo", 1, 1),
                DropProbe::new(Arc::clone(&drops), 2),
            ))
            .is_ok()
    );
}

#[test]
fn claim_refuses_duplicate_claimed_and_submitting_tickets() {
    let mut store = PendingWorkStore::new(2);
    let claimed = ticket("c", "echo", 1, 0);
    let submitting = ticket("s", "echo", 1, 1);
    store
        .offer(PendingEntry::new(claimed.clone(), ()))
        .expect("claimed offer");
    store
        .offer(PendingEntry::new(submitting.clone(), ()))
        .expect("submitting offer");

    store.claim(&claimed.id).expect("first claim");
    assert!(store.claim(&claimed.id).is_none());
    assert_eq!(store.claimed_count(), 1);

    store.claim(&submitting.id).expect("claim submitting");
    store.commit(&submitting.id).expect("commit");
    assert!(store.claim(&submitting.id).is_none());
    assert_eq!(store.claimed_count(), 1);
    assert_eq!(store.submitting_count(), 1);
    assert_eq!(store.pending_count(), 0);
    assert_eq!(store.reserved_count(), 2);
}

#[test]
fn snapshots_preserve_insertion_order_and_sort_pending_by_sequence() {
    let mut store = PendingWorkStore::new(3);
    let five = ticket("e5", "echo", 1, 5);
    let one = ticket("e1", "echo", 1, 1);
    let three = ticket("e3", "echo", 1, 3);
    store
        .offer(PendingEntry::new(five.clone(), ()))
        .expect("five");
    store
        .offer(PendingEntry::new(one.clone(), ()))
        .expect("one");
    store
        .offer(PendingEntry::new(three.clone(), ()))
        .expect("three");

    let pending = store.snapshot_pending();
    assert_eq!(pending.len(), 3);
    assert_eq!(pending[0].ticket, one);
    assert_eq!(pending[1].ticket, three);
    assert_eq!(pending[2].ticket, five);
    drop(pending);

    let all = store.snapshot_all();
    assert_eq!(all.len(), 3);
    assert_eq!(all[0].ticket, five);
    assert_eq!(all[1].ticket, one);
    assert_eq!(all[2].ticket, three);
}

#[test]
fn reservations_follow_entries_across_submit_and_repeated_settlement() {
    let mut store = PendingWorkStore::new(1);
    let t = ticket("e1", "echo", 1, 0);
    assert!(store.offer(PendingEntry::new(t.clone(), ())).is_ok());
    assert!(store.offer(PendingEntry::new(t.clone(), ())).is_err());
    assert_eq!(store.reserved_count(), 1);
    assert_eq!(store.reserved_count_for("echo"), 1);

    store.claim(&t.id).expect("claim");
    store.commit(&t.id).expect("commit");
    assert!(store.remove(&t.id).is_none());
    assert_eq!(store.reserved_count_for("echo"), 1);

    let finished = store.finish_submit(&t.id).expect("finish");
    assert!(store.finish_submit(&t.id).is_none());
    assert!(store.remove(&t.id).is_none());
    assert_eq!(store.reserved_count(), 0);
    assert_eq!(store.reserved_count_for("echo"), 0);
    assert_eq!(store.reserved_function_count(), 0);
    drop(finished);
}

#[test]
fn removing_a_claim_releases_only_its_own_function() {
    let mut store = PendingWorkStore::new(2);
    let a = ticket("a", "echo", 1, 0);
    let b = ticket("b", "other", 1, 1);
    store.offer(PendingEntry::new(a.clone(), ())).expect("a");
    store.offer(PendingEntry::new(b.clone(), ())).expect("b");
    store.claim(&a.id).expect("claim a");

    let removed_a = store.remove(&a.id).expect("remove a");
    store.abort(&a.id);
    assert!(store.remove(&a.id).is_none());

    assert_eq!(store.reserved_count(), 1);
    assert_eq!(store.reserved_count_for("echo"), 0);
    assert_eq!(store.reserved_count_for("other"), 1);
    assert_eq!(store.reserved_function_count(), 1);
    drop(removed_a);
}

#[test]
fn completed_function_names_do_not_accumulate() {
    let mut store = PendingWorkStore::new(1);
    for i in 0_i64..1000 {
        let name = format!("fn{i}");
        let t = ticket(&format!("e{i}"), &name, i as u64 + 1, i);
        store
            .offer(PendingEntry::new(t.clone(), ()))
            .expect("offer");
        let removed = store.remove(&t.id).expect("remove");
        drop(removed);
    }
    assert_eq!(store.reserved_count(), 0);
    assert_eq!(store.reserved_function_count(), 0);
}

#[test]
fn snapshot_pending_uses_stable_insertion_order_for_equal_sequences() {
    let mut store = PendingWorkStore::new(2);
    let z = ticket("z", "echo", 1, 5);
    let a = ticket("a", "echo", 1, 5);
    store.offer(PendingEntry::new(z.clone(), ())).expect("z");
    store.offer(PendingEntry::new(a.clone(), ())).expect("a");

    let pending = store.snapshot_pending();
    assert_eq!(pending.len(), 2);
    // Java's stable sort preserves insertion order for equal sequences. The
    // SchedulingTicket Ord tie-break would instead order "a" before "z".
    assert_eq!(pending[0].ticket.id.execution_id, "z");
    assert_eq!(pending[1].ticket.id.execution_id, "a");
}

#[test]
fn per_function_counts_aggregate_same_name_across_generations() {
    let mut store = PendingWorkStore::new(3);
    let g1 = ticket("e1", "echo", 1, 0);
    let g2 = ticket("e2", "echo", 2, 1);
    let other = ticket("e3", "other", 1, 2);
    store.offer(PendingEntry::new(g1.clone(), ())).expect("g1");
    store.offer(PendingEntry::new(g2.clone(), ())).expect("g2");
    store
        .offer(PendingEntry::new(other.clone(), ()))
        .expect("other");

    assert_eq!(store.reserved_count(), 3);
    assert_eq!(store.reserved_count_for("echo"), 2);
    assert_eq!(store.reserved_count_for("other"), 1);

    store.remove(&g1.id).expect("remove g1");
    assert_eq!(store.reserved_count_for("echo"), 1);
    store.remove(&g2.id).expect("remove g2");
    assert_eq!(store.reserved_count_for("echo"), 0);
    assert_eq!(store.reserved_count_for("other"), 1);
    assert_eq!(store.reserved_function_count(), 1);
}

#[test]
fn a_full_store_returns_the_rejected_entry_without_consuming_it() {
    let mut store = PendingWorkStore::new(1);
    let drops = count();
    let first = ticket("e1", "echo", 1, 0);
    assert!(
        store
            .offer(PendingEntry::new(
                first.clone(),
                DropProbe::new(Arc::clone(&drops), 1),
            ))
            .is_ok()
    );

    let rejected = store
        .offer(PendingEntry::new(
            ticket("e2", "echo", 1, 1),
            DropProbe::new(Arc::clone(&drops), 2),
        ))
        .unwrap_err();

    assert_eq!(rejected.payload.id, 2);
    assert_eq!(store.pending_count(), 1);
    assert_eq!(store.reserved_count(), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    drop(rejected);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn non_clone_payload_survives_offer_claim_commit_and_snapshots_until_returned_entry_drops() {
    let mut store = PendingWorkStore::new(2);
    let drops = count();
    let t = ticket("e1", "echo", 1, 0);
    let entry = PendingEntry::new(t.clone(), DropProbe::new(Arc::clone(&drops), 1));

    assert!(store.offer(entry).is_ok());
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    assert!(store.claim(&t.id).is_some());
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    store.commit(&t.id).expect("commit");
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    {
        let all = store.snapshot_all();
        let pending = store.snapshot_pending();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].payload.id, 1);
        assert_eq!(pending.len(), 0);
    }
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let finished = store.finish_submit(&t.id).expect("finish");
    assert_eq!(finished.payload.id, 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    drop(finished);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn finish_submit_ignores_pending_and_claimed_entries() {
    // Native counterpart of the Java probe's invalid diagnostic: finishing a
    // claimed entry before commit leaves the native counts coherent instead of
    // reproducing Java's stale claimed set and negative pending count.
    let mut single = PendingWorkStore::new(1);
    let t = ticket("a", "fn", 1, 0);
    single
        .offer(PendingEntry::new(t.clone(), ()))
        .expect("offer");
    single.claim(&t.id).expect("claim");
    assert!(single.finish_submit(&t.id).is_none());
    assert_eq!(single.reserved_count(), 1);
    assert_eq!(single.pending_count(), 0);
    assert_eq!(single.claimed_count(), 1);
    assert_eq!(single.submitting_count(), 0);
    assert!(single.get(&t.id).is_some());

    let mut store = PendingWorkStore::new(2);
    let pending = ticket("p", "echo", 1, 0);
    let claimed = ticket("c", "echo", 1, 1);
    store
        .offer(PendingEntry::new(pending.clone(), ()))
        .expect("pending");
    store
        .offer(PendingEntry::new(claimed.clone(), ()))
        .expect("claimed");
    store.claim(&claimed.id).expect("claim");

    assert!(store.finish_submit(&pending.id).is_none());
    assert!(store.finish_submit(&claimed.id).is_none());
    assert_eq!(store.pending_count(), 1);
    assert_eq!(store.claimed_count(), 1);
    assert_eq!(store.submitting_count(), 0);
    assert_eq!(store.reserved_count(), 2);
}
