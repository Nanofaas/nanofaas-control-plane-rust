//! Trace and conformance tests for the private, test-only scheduling indexes.
//!
//! The expected rows come from the root-executed Java oracle in
//! `tools/java-oracles/scheduling-index-results.tsv`. This module is included from
//! `lib.rs` under `#[cfg(test)]`; it is not production code.

use std::time::{Duration, Instant};

use crate::scheduler::{
    FunctionGeneration, PerFunctionIndex, SchedulingIndex, SchedulingTicket, SharedQueueIndex,
    TicketId,
};

const ORACLE_TSV: &str =
    include_str!("../../../../tools/java-oracles/scheduling-index-results.tsv");
const REVIEW_ORACLE_TSV: &str =
    include_str!("../../../../tools/java-oracles/scheduling-index-review-results.tsv");

fn ticket(
    id: &str,
    function: &str,
    generation: u64,
    sequence: i64,
    delay_secs: u64,
    base: Instant,
) -> SchedulingTicket {
    SchedulingTicket::new(
        TicketId::new(id, 1).expect("valid test ticket id"),
        FunctionGeneration::new(function, generation).expect("valid test generation"),
        sequence,
        base,
        base + Duration::from_secs(delay_secs),
        None,
    )
    .expect("valid test ticket")
}

fn ticket_id(id: &str) -> TicketId {
    TicketId::new(id, 1).expect("valid test ticket id")
}

/// A test-only wrapper so a single trace helper can drive either concrete index without
/// introducing a production strategy registry or factory framework.
enum AnyIndex {
    PerFunction(PerFunctionIndex),
    Shared(SharedQueueIndex),
}

impl AnyIndex {
    fn per_function() -> Self {
        Self::PerFunction(PerFunctionIndex::new())
    }

    fn shared() -> Self {
        Self::Shared(SharedQueueIndex::new())
    }

    fn add(&mut self, ticket: SchedulingTicket) -> Result<(), crate::scheduler::IndexError> {
        match self {
            Self::PerFunction(index) => index.add(ticket),
            Self::Shared(index) => index.add(ticket),
        }
    }

    fn remove(&mut self, id: &TicketId) {
        match self {
            Self::PerFunction(index) => index.remove(id),
            Self::Shared(index) => index.remove(id),
        }
    }

    fn select<F>(&self, now: Instant, runnable: F) -> Option<SchedulingTicket>
    where
        F: FnMut(&FunctionGeneration) -> bool,
    {
        match self {
            Self::PerFunction(index) => index.select(now, runnable),
            Self::Shared(index) => index.select(now, runnable),
        }
    }

    fn defer(&mut self, id: &TicketId) {
        match self {
            Self::PerFunction(index) => index.defer(id),
            Self::Shared(index) => index.defer(id),
        }
    }

    fn advance_scan_window(&mut self) {
        match self {
            Self::PerFunction(index) => index.advance_scan_window(),
            Self::Shared(index) => index.advance_scan_window(),
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::PerFunction(index) => index.size(),
            Self::Shared(index) => index.size(),
        }
    }

    fn clear(&mut self) {
        match self {
            Self::PerFunction(index) => index.clear(),
            Self::Shared(index) => index.clear(),
        }
    }
}

fn selected_id(index: &AnyIndex, now: Instant) -> String {
    index
        .select(now, |_| true)
        .map(|ticket| ticket.id.execution_id)
        .unwrap_or_else(|| "none".to_owned())
}

fn drain_ids(index: &mut AnyIndex, now: Instant) -> Vec<String> {
    let mut ids = Vec::new();
    for _ in 0..100 {
        let Some(next) = index.select(now, |_| true) else {
            return ids;
        };
        ids.push(next.id.execution_id.clone());
        index.remove(&next.id);
    }
    panic!("unbounded drain");
}

fn drain(index: &mut AnyIndex, now: Instant) -> String {
    drain_ids(index, now).join(",")
}

fn emit(out: &mut Vec<String>, strategy: &str, name: &str, value: String) {
    out.push(format!("{strategy}\t{name}\t{value}"));
}

fn oracle_cases(index: &mut AnyIndex, strategy: &str, base: Instant, out: &mut Vec<String>) {
    for n in 1..=3 {
        index
            .add(ticket(&format!("a{n}"), "a", 1, n, 0, base))
            .unwrap();
    }
    for n in 1..=3 {
        index
            .add(ticket(&format!("b{n}"), "b", 2, n + 3, 0, base))
            .unwrap();
    }
    emit(out, strategy, "batch-order", drain(index, base));

    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    index.add(ticket("a1", "a", 1, 1, 0, base)).unwrap();
    index.add(ticket("b1", "b", 2, 2, 0, base)).unwrap();
    let first = selected_id(index, base);
    index.defer(&ticket_id("a1"));
    index.advance_scan_window();
    let second = selected_id(index, base);
    emit(
        out,
        strategy,
        "pure-selection-and-defer",
        format!("{first},{second},size={}", index.size()),
    );
    emit(
        out,
        strategy,
        "skip-blocked",
        index
            .select(base, |generation| generation.function != "a")
            .map(|ticket| ticket.id.execution_id)
            .unwrap_or_else(|| "none".to_owned()),
    );
    index.remove(&ticket_id("absent"));
    emit(out, strategy, "absent-remove", drain(index, base));

    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    index.add(ticket("a-future", "a", 1, 1, 10, base)).unwrap();
    index.add(ticket("a-ready", "a", 1, 2, 0, base)).unwrap();
    index.add(ticket("b-ready", "b", 2, 3, 0, base)).unwrap();
    emit(
        out,
        strategy,
        "future-head",
        format!("{},left={}", drain(index, base), index.size()),
    );

    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    index.add(ticket("a-old", "a", 1, 1, 10, base)).unwrap();
    index.add(ticket("a-new", "a", 2, 2, 0, base)).unwrap();
    index.add(ticket("b-ready", "b", 3, 3, 0, base)).unwrap();
    emit(
        out,
        strategy,
        "same-name-generations",
        format!("{},left={}", drain(index, base), index.size()),
    );

    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    index.add(ticket("same", "a", 1, 1, 0, base)).unwrap();
    let duplicate = if index.add(ticket("same", "b", 2, 2, 0, base)).is_err() {
        "rejected"
    } else {
        "accepted"
    };
    emit(
        out,
        strategy,
        "duplicate-identity",
        format!(
            "{duplicate},size={},next={}",
            index.size(),
            selected_id(index, base)
        ),
    );
    index.clear();
    index
        .add(ticket("after-clear", "c", 3, 1, 0, base))
        .unwrap();
    emit(out, strategy, "clear-reuse", drain(index, base));

    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    for n in 1..=3 {
        index
            .add(ticket(&format!("a{n}"), "a", 1, n, 0, base))
            .unwrap();
    }
    index.add(ticket("b1", "b", 2, 4, 0, base)).unwrap();
    index.remove(&ticket_id("a3"));
    emit(out, strategy, "middle-remove-turn", drain(index, base));
}

fn run_oracle() -> Vec<String> {
    let base = Instant::now();
    let mut out = Vec::new();
    let mut per_function = AnyIndex::per_function();
    oracle_cases(&mut per_function, "per-function", base, &mut out);
    let mut shared = AnyIndex::shared();
    oracle_cases(&mut shared, "shared-queue", base, &mut out);
    out
}

// Test-only trace helper mirroring the Java probe constructor; the explicit arguments keep
// each oracle case readable.
#[allow(clippy::too_many_arguments)]
fn review_ticket(
    id: &str,
    attempt: i32,
    function: &str,
    generation: u64,
    sequence: i64,
    due_secs: u64,
    queue_deadline: Option<Instant>,
    base: Instant,
) -> SchedulingTicket {
    SchedulingTicket::new(
        TicketId::new(id, attempt).expect("valid review ticket id"),
        FunctionGeneration::new(function, generation).expect("valid review generation"),
        sequence,
        base,
        base + Duration::from_secs(due_secs),
        queue_deadline,
    )
    .expect("valid review ticket")
}

fn drain_review(index: &mut AnyIndex, now: Instant) -> String {
    let mut ids = Vec::new();
    for _ in 0..100 {
        let Some(next) = index.select(now, |_| true) else {
            return ids.join(",");
        };
        let display = match next.id.execution_id.as_str() {
            "\u{E000}" => "bmp",
            "\u{10000}" => "supp",
            other => other,
        };
        ids.push(format!("{display}/{}", next.id.attempt));
        index.remove(&next.id);
    }
    panic!("unbounded review drain");
}

fn review_cases(index: &mut AnyIndex, strategy: &str, base: Instant, out: &mut Vec<String>) {
    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    index
        .add(review_ticket(
            "\u{E000}",
            1,
            "a",
            1,
            0,
            0,
            Some(base + Duration::from_secs(30)),
            base,
        ))
        .unwrap();
    index
        .add(review_ticket(
            "\u{10000}",
            1,
            "b",
            2,
            0,
            0,
            Some(base + Duration::from_secs(30)),
            base,
        ))
        .unwrap();
    emit(out, strategy, "utf16-tie", drain_review(index, base));

    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    index
        .add(review_ticket(
            "same",
            2,
            "a",
            1,
            0,
            0,
            Some(base + Duration::from_secs(30)),
            base,
        ))
        .unwrap();
    index
        .add(review_ticket(
            "same",
            1,
            "b",
            2,
            0,
            0,
            Some(base + Duration::from_secs(30)),
            base,
        ))
        .unwrap();
    emit(out, strategy, "attempt-tie", drain_review(index, base));

    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    index
        .add(review_ticket(
            "expired",
            1,
            "a",
            1,
            0,
            0,
            Some(base.checked_sub(Duration::from_secs(1)).unwrap()),
            base,
        ))
        .unwrap();
    emit(
        out,
        strategy,
        "deadline-engine-owned",
        drain_review(index, base),
    );

    *index = if strategy == "per-function" {
        AnyIndex::per_function()
    } else {
        AnyIndex::shared()
    };
    index
        .add(review_ticket(
            "future",
            1,
            "a",
            1,
            0,
            1,
            Some(base + Duration::from_secs(30)),
            base,
        ))
        .unwrap();
    index
        .add(review_ticket(
            "ready",
            1,
            "b",
            2,
            1,
            0,
            Some(base + Duration::from_secs(30)),
            base,
        ))
        .unwrap();
    let mut calls = 0;
    let selected = index
        .select(base, |_| {
            calls += 1;
            true
        })
        .unwrap();
    emit(
        out,
        strategy,
        "future-predicate-skip",
        format!("{},calls={calls}", selected.id.execution_id),
    );
}

fn run_review_oracle() -> Vec<String> {
    let base = Instant::now();
    let mut out = Vec::new();
    let mut per_function = AnyIndex::per_function();
    review_cases(&mut per_function, "per-function", base, &mut out);
    let mut shared = AnyIndex::shared();
    review_cases(&mut shared, "shared-queue", base, &mut out);
    out
}

#[test]
fn oracle_matches_all_18_java_cases() {
    let expected: Vec<String> = ORACLE_TSV.lines().map(str::to_owned).collect();
    let actual = run_oracle();
    assert_eq!(actual.len(), 18, "oracle must contain 18 cases");
    assert_eq!(actual, expected);
}

#[test]
fn review_oracle_matches_all_8_java_cases() {
    let expected: Vec<String> = REVIEW_ORACLE_TSV.lines().map(str::to_owned).collect();
    let actual = run_review_oracle();
    assert_eq!(actual.len(), 8, "review oracle must contain 8 cases");
    assert_eq!(actual, expected);
}

#[test]
fn ticket_id_uses_java_is_blank_not_rust_trim() {
    use crate::scheduler::TicketIdError;

    for blank in ["", " \t\n", "\u{3000}", "\u{000B}", "\u{001C}"] {
        assert_eq!(
            TicketId::new(blank, 1).unwrap_err(),
            TicketIdError::BlankExecutionId,
            "{blank:?} must be blank by Java Character.isWhitespace"
        );
    }
    // Java's isBlank excludes non-breaking spaces and U+0085; Rust trim would reject these.
    for non_blank in ["\u{00A0}", "\u{2007}", "\u{202F}", "\u{0085}", "x"] {
        assert!(
            TicketId::new(non_blank, 1).is_ok(),
            "{non_blank:?} must not be blank by Java Character.isWhitespace"
        );
    }
    assert_eq!(
        TicketId::new("a", 0).unwrap_err(),
        TicketIdError::NonPositiveAttempt
    );
    assert_eq!(
        TicketId::new("a", -1).unwrap_err(),
        TicketIdError::NonPositiveAttempt
    );
    assert!(TicketId::new("a", 1).is_ok());
    assert!(TicketId::new("a", i32::MAX).is_ok());
}

#[test]
fn generation_validation_matches_the_java_record() {
    use crate::scheduler::GenerationError;

    assert_eq!(
        FunctionGeneration::new("", 1).unwrap_err(),
        GenerationError::BlankFunction
    );
    assert_eq!(
        FunctionGeneration::new("a", 0).unwrap_err(),
        GenerationError::NonPositiveId
    );
    assert!(FunctionGeneration::new("a", 1).is_ok());
}

#[test]
fn ticket_preserves_timing_and_rejects_negative_sequence() {
    use crate::scheduler::TicketError;

    let base = Instant::now();
    let deadline = base + Duration::from_secs(5);
    let ticket = SchedulingTicket::new(
        ticket_id("timed"),
        FunctionGeneration::new("a", 1).unwrap(),
        0,
        base,
        base,
        Some(deadline),
    )
    .unwrap();
    assert_eq!(ticket.enqueued_at, base);
    assert_eq!(ticket.not_before, base);
    assert_eq!(ticket.queue_deadline, Some(deadline));
    assert_eq!(
        SchedulingTicket::new(
            ticket_id("bad-sequence"),
            FunctionGeneration::new("a", 1).unwrap(),
            -1,
            base,
            base,
            None,
        )
        .unwrap_err(),
        TicketError::NegativeSequence
    );
}

#[test]
fn duplicate_add_is_rejected_before_mutation() {
    let base = Instant::now();
    for mut index in [AnyIndex::per_function(), AnyIndex::shared()] {
        index.add(ticket("same", "a", 1, 1, 0, base)).unwrap();
        let result = index.add(ticket("same", "b", 2, 2, 0, base));
        assert!(result.is_err());
        assert_eq!(index.size(), 1);
        assert_eq!(selected_id(&index, base), "same");
        index.remove(&ticket_id("same"));
        assert_eq!(index.size(), 0);
        assert_eq!(selected_id(&index, base), "none");
    }
}

#[test]
fn select_is_pure_and_defer_and_advance_are_noops() {
    let base = Instant::now();
    for mut index in [AnyIndex::per_function(), AnyIndex::shared()] {
        index.add(ticket("a1", "a", 1, 1, 0, base)).unwrap();
        index.add(ticket("a2", "a", 1, 2, 0, base)).unwrap();
        let first = index.select(base, |_| true).unwrap();
        let second = index.select(base, |_| true).unwrap();
        assert_eq!(first.id, second.id);
        assert_eq!(index.size(), 2);
        index.defer(&first.id);
        index.advance_scan_window();
        assert_eq!(index.select(base, |_| true).unwrap().id, first.id);
        index.remove(&first.id);
        assert_eq!(index.select(base, |_| true).unwrap().id.execution_id, "a2");
    }
}

#[test]
fn blocked_generation_is_skipped_then_selectable_without_mutation() {
    let base = Instant::now();
    for mut index in [AnyIndex::per_function(), AnyIndex::shared()] {
        index.add(ticket("a1", "a", 1, 1, 0, base)).unwrap();
        index.add(ticket("b1", "b", 2, 2, 0, base)).unwrap();
        let blocked = index
            .select(base, |generation| generation.function != "a")
            .unwrap();
        assert_eq!(blocked.id.execution_id, "b1");
        let unblocked = index.select(base, |_| true).unwrap();
        assert_eq!(unblocked.id.execution_id, "a1");
        assert_eq!(index.size(), 2);
    }
}

#[test]
fn absent_remove_is_idempotent() {
    let base = Instant::now();
    for mut index in [AnyIndex::per_function(), AnyIndex::shared()] {
        index.add(ticket("a1", "a", 1, 1, 0, base)).unwrap();
        index.add(ticket("b1", "b", 2, 2, 0, base)).unwrap();
        index.remove(&ticket_id("absent"));
        index.remove(&ticket_id("absent"));
        assert_eq!(index.size(), 2);
        assert_eq!(drain(&mut index, base), "a1,b1");
    }
}

#[test]
fn clear_resets_identity_and_turn_bookkeeping() {
    let base = Instant::now();
    for mut index in [AnyIndex::per_function(), AnyIndex::shared()] {
        index.add(ticket("a1", "a", 1, 1, 0, base)).unwrap();
        index.add(ticket("a2", "a", 1, 2, 0, base)).unwrap();
        index.add(ticket("b1", "b", 2, 3, 0, base)).unwrap();
        index.remove(&ticket_id("a1"));
        index.clear();
        assert_eq!(index.size(), 0);
        assert!(index.select(base, |_| true).is_none());
        index.add(ticket("a1", "a", 1, 1, 0, base)).unwrap();
        assert_eq!(selected_id(&index, base), "a1");
        index.remove(&ticket_id("a1"));
        assert_eq!(index.size(), 0);
    }
}

#[test]
fn per_function_middle_removal_counts_a_turn() {
    let base = Instant::now();
    let mut index = AnyIndex::per_function();
    for n in 1..=3 {
        index
            .add(ticket(&format!("a{n}"), "a", 1, n, 0, base))
            .unwrap();
    }
    index.add(ticket("b1", "b", 2, 4, 0, base)).unwrap();
    index.remove(&ticket_id("a2"));
    assert_eq!(drain(&mut index, base), "a1,b1,a3");
}

#[test]
fn per_function_cross_function_out_of_band_removal_perturbs_turn() {
    let base = Instant::now();
    let mut index = AnyIndex::per_function();
    for n in 1..=3 {
        index
            .add(ticket(&format!("a{n}"), "a", 1, n, 0, base))
            .unwrap();
    }
    for n in 1..=2 {
        index
            .add(ticket(&format!("b{n}"), "b", 2, n + 3, 0, base))
            .unwrap();
    }

    let mut trace = Vec::new();
    let first = index.select(base, |_| true).unwrap();
    trace.push(first.id.execution_id.clone());
    index.remove(&first.id);
    index.remove(&ticket_id("b2"));
    trace.extend(drain_ids(&mut index, base));
    assert_eq!(trace.join(","), "a1,a2,a3,b1");
}

#[test]
fn shared_middle_removal_leaves_head_in_place() {
    let base = Instant::now();
    let mut index = AnyIndex::shared();
    for n in 1..=3 {
        index
            .add(ticket(&format!("a{n}"), "a", 1, n, 0, base))
            .unwrap();
    }
    index.add(ticket("b1", "b", 2, 4, 0, base)).unwrap();
    index.remove(&ticket_id("a2"));
    assert_eq!(index.select(base, |_| true).unwrap().id.execution_id, "a1");
    assert_eq!(drain(&mut index, base), "a1,a3,b1");
}

#[test]
fn future_head_blocks_later_ready_in_same_group_at_index_level() {
    let base = Instant::now();

    // Per-function groups by NAME: a-future hides a-ready even across generations.
    let mut per_function = AnyIndex::per_function();
    per_function
        .add(ticket("a-future", "a", 1, 1, 10, base))
        .unwrap();
    per_function
        .add(ticket("a-ready", "a", 1, 2, 0, base))
        .unwrap();
    per_function
        .add(ticket("b-ready", "b", 2, 3, 0, base))
        .unwrap();
    assert_eq!(selected_id(&per_function, base), "b-ready");
    per_function.remove(&ticket_id("b-ready"));
    assert!(per_function.select(base, |_| true).is_none());
    assert_eq!(per_function.size(), 2);

    // Shared groups by GENERATION: a-future and a-ready share generation 1, so only
    // a-future is a head and a-ready is hidden behind it.
    let mut shared = AnyIndex::shared();
    shared.add(ticket("a-future", "a", 1, 1, 10, base)).unwrap();
    shared.add(ticket("a-ready", "a", 1, 2, 0, base)).unwrap();
    shared.add(ticket("b-ready", "b", 2, 3, 0, base)).unwrap();
    assert_eq!(selected_id(&shared, base), "b-ready");
    shared.remove(&ticket_id("b-ready"));
    assert!(shared.select(base, |_| true).is_none());
    assert_eq!(shared.size(), 2);

    // The engine separately promotes delayed tickets into the ready index when due; that
    // engine property is not asserted here because this module tests the index only.
}

#[test]
fn per_function_groups_by_name_while_shared_groups_by_generation() {
    let base = Instant::now();

    let mut per_function = AnyIndex::per_function();
    per_function
        .add(ticket("a-old", "a", 1, 1, 10, base))
        .unwrap();
    per_function
        .add(ticket("a-new", "a", 2, 2, 0, base))
        .unwrap();
    per_function
        .add(ticket("b-ready", "b", 3, 3, 0, base))
        .unwrap();
    assert_eq!(selected_id(&per_function, base), "b-ready");
    per_function.remove(&ticket_id("b-ready"));
    assert!(per_function.select(base, |_| true).is_none());
    assert_eq!(per_function.size(), 2);

    let mut shared = AnyIndex::shared();
    shared.add(ticket("a-old", "a", 1, 1, 10, base)).unwrap();
    shared.add(ticket("a-new", "a", 2, 2, 0, base)).unwrap();
    shared.add(ticket("b-ready", "b", 3, 3, 0, base)).unwrap();
    assert_eq!(selected_id(&shared, base), "a-new");
    shared.remove(&ticket_id("a-new"));
    assert_eq!(selected_id(&shared, base), "b-ready");
    shared.remove(&ticket_id("b-ready"));
    assert!(shared.select(base, |_| true).is_none());
    assert_eq!(shared.size(), 1);
}

#[test]
fn shared_runnable_predicate_runs_once_per_generation_per_scan() {
    let base = Instant::now();
    let mut index = AnyIndex::shared();
    for n in 0..100 {
        index
            .add(ticket(&format!("a-{n}"), "a", 1, n, 0, base))
            .unwrap();
    }
    index.add(ticket("b1", "b", 2, 100, 0, base)).unwrap();
    index.add(ticket("c1", "c", 3, 101, 0, base)).unwrap();

    let mut calls = 0;
    let selected = index.select(base, |generation| {
        calls += 1;
        generation.function == "b"
    });
    assert_eq!(selected.unwrap().id.execution_id, "b1");
    assert_eq!(calls, 2, "one call for head a and one for head b");

    calls = 0;
    let selected = index.select(base, |generation| {
        calls += 1;
        generation.function == "c"
    });
    assert_eq!(selected.unwrap().id.execution_id, "c1");
    assert_eq!(calls, 3, "one call per generation head, not per ticket");
    assert_eq!(index.size(), 102);
}

#[test]
fn deep_blocked_heads_do_not_hide_ready_work() {
    let base = Instant::now();

    let mut shared = AnyIndex::shared();
    for n in 0..100 {
        shared
            .add(ticket(
                &format!("blocked-{n}"),
                &format!("blocked-fn-{n}"),
                n as u64 + 1,
                n,
                0,
                base,
            ))
            .unwrap();
    }
    shared
        .add(ticket("ready", "ready-fn", 101, 100, 0, base))
        .unwrap();
    let mut calls = 0;
    let selected = shared.select(base, |generation| {
        calls += 1;
        generation.function == "ready-fn"
    });
    assert_eq!(selected.unwrap().id.execution_id, "ready");
    assert_eq!(calls, 101, "scan must pass all 100 blocked heads");

    let mut per_function = AnyIndex::per_function();
    for n in 0..100 {
        per_function
            .add(ticket(
                &format!("blocked-{n}"),
                &format!("blocked-fn-{n}"),
                n as u64 + 1,
                n,
                0,
                base,
            ))
            .unwrap();
    }
    per_function
        .add(ticket("ready", "ready-fn", 101, 100, 0, base))
        .unwrap();
    let mut calls = 0;
    let selected = per_function.select(base, |generation| {
        calls += 1;
        generation.function == "ready-fn"
    });
    assert_eq!(selected.unwrap().id.execution_id, "ready");
    assert_eq!(calls, 101, "scan must pass all 100 blocked names");
}

#[test]
fn empty_scans_do_not_reorder_the_index() {
    let base = Instant::now();
    let mut index = AnyIndex::shared();
    for n in 0..100 {
        index
            .add(ticket(&format!("a-{n}"), "a", 1, n, 0, base))
            .unwrap();
    }
    index.add(ticket("b1", "b", 2, 100, 0, base)).unwrap();

    for _ in 0..3 {
        assert!(index.select(base, |_| false).is_none());
    }
    assert_eq!(index.select(base, |_| true).unwrap().id.execution_id, "a-0");
}

#[test]
fn shared_head_order_uses_java_utf16_comparison() {
    let base = Instant::now();
    let mut index = AnyIndex::shared();
    // Java compares UTF-16 code units: U+1F600 starts with D83D, which sorts before
    // U+FFFF. Rust's UTF-8 byte order would put U+FFFF first, so this catches a
    // derived-Ord shortcut.
    index.add(ticket("\u{FFFF}", "bmp", 1, 1, 0, base)).unwrap();
    index
        .add(ticket("\u{1F600}", "supplementary", 2, 1, 0, base))
        .unwrap();

    let first = index.select(base, |_| true).unwrap();
    assert_eq!(first.id.execution_id, "\u{1F600}");
    index.remove(&first.id);
    let second = index.select(base, |_| true).unwrap();
    assert_eq!(second.id.execution_id, "\u{FFFF}");
}
