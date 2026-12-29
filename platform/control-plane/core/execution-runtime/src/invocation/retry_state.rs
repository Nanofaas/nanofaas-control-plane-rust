use super::{
    InvocationShared, RetryStart, TerminalAnswer, TerminalObservation, Waiters, lifetime_elapsed,
    publish_terminal, without_cold_start,
};
use crate::capacity::CompletionObservation;
use crate::timer::ActiveTiming;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime};

/// Java `AttemptCompletion.startsBeforeExpiry`: a retry due at or after the
/// execution's administrative expiry is never scheduled (equality loses).
pub(super) fn retry_fits_lifetime(
    due: Option<Instant>,
    admitted_at: Instant,
    lifetime: Duration,
) -> bool {
    let Some(due) = due else {
        return false;
    };
    match admitted_at.checked_add(lifetime) {
        Some(deadline) => due < deadline,
        None => true,
    }
}

impl InvocationShared {
    /// The pending retry's attempt and monotonic due time, if the invocation
    /// has not settled.
    pub(super) fn pending_retry(&self, execution_id: &str) -> Option<(i32, Instant)> {
        let inner = self.lock_inner();
        let record = inner.live.get(execution_id)?;
        if record.completed {
            return None;
        }
        record.retry_due.map(|due| (record.attempt, due))
    }

    /// Transitions a due retry into a physical attempt. Returns `Started` only
    /// when the record still expects this attempt; `Refused` when the function
    /// generation no longer matches; `Changed` when another path (callback or
    /// terminal selection) won the record.
    pub(super) fn begin_retry(&self, execution_id: &str, expected_attempt: i32) -> RetryStart {
        if self.closed.load(Ordering::SeqCst) {
            // A failed-closed catalog or shutdown must not admit a retry from
            // the old registry.
            return RetryStart::Refused;
        }
        let mut guard = self.lock_inner();
        let inner = &mut *guard;
        let Some(record) = inner.live.get_mut(execution_id) else {
            return RetryStart::Changed;
        };
        if record.completed || record.attempt != expected_attempt || record.retry_due.is_none() {
            return RetryStart::Changed;
        }
        // Preparation-time eligibility does not authorize dispatch after the
        // execution's lifetime: a late timer must not start I/O. It also must
        // not become the previous attempt's failure; maintenance owns the
        // EXECUTION_EXPIRED conclusion.
        if lifetime_elapsed(record.admitted_at, Instant::now(), self.config.max_lifetime) {
            return RetryStart::Expired;
        }
        if !self.gate.is_current(&record.name, record.generation) {
            return RetryStart::Refused;
        }
        record.retry_due = None;
        record.retry_answer = None;
        // `begin_attempt` marks the record running only after the physical
        // reader is acquired, matching Java's open-before-markRunning order.
        inner.retry_jobs = inner.retry_jobs.saturating_sub(1);
        RetryStart::Started
    }

    /// Concludes a retry that could not acquire physical capacity or whose
    /// function generation changed, with the failed answer that triggered it.
    /// This mirrors `AttemptCompletion.concludeExhaustedRetry`: the original
    /// error/status/headers are preserved, no new capacity error is invented.
    pub(super) fn refuse_retry(
        &self,
        execution_id: &str,
        expected_attempt: i32,
    ) -> Option<(Arc<TerminalAnswer>, Waiters)> {
        let (answer, waiters, wake, name, generation, timing) = {
            let mut guard = self.lock_inner();
            let inner = &mut *guard;
            let record = inner.live.get_mut(execution_id)?;
            if record.completed || record.attempt != expected_attempt {
                return None;
            }
            // An expired execution is concluded by maintenance as
            // EXECUTION_EXPIRED, never with the previous attempt's answer.
            if lifetime_elapsed(record.admitted_at, Instant::now(), self.config.max_lifetime) {
                return None;
            }
            let answer = without_cold_start(record.retry_answer.take()?);
            record.retry_due.take()?;
            record.completed = true;
            if let Some(guard) = record.retry_queued_input.take() {
                // Leaf-safe under the invocation lock.
                drop(guard);
            }
            let readable = record.readable;
            let name = record.name.clone();
            let generation = record.generation;
            let admitted_at = record.admitted_at;
            let kind = record.kind;
            let logical_released = Arc::clone(&record.logical_released);
            let input_references = Arc::clone(&record.input_references);
            let started_at = record.started_at;
            let idempotency_key = record.idempotency_key.clone();
            let waiters = std::mem::take(&mut record.waiters);
            let wake = Arc::clone(&record.retry_wake);
            inner.retry_jobs = inner.retry_jobs.saturating_sub(1);
            let settled_at = Instant::now();
            let finished_at = SystemTime::now();
            let timing = publish_terminal(
                inner,
                &self.config,
                execution_id,
                &name,
                idempotency_key.as_deref(),
                readable,
                &logical_released,
                &input_references,
                &answer,
                started_at,
                admitted_at,
                kind,
                settled_at,
                finished_at,
            );
            // Keep the completed record until the coordinator drains every
            // transport; shutdown uses its task handle to abort an undrained
            // attempt after a logical settlement.
            (answer, waiters, wake, name, generation, timing)
        };
        // A refused retry is `concludeExhaustedRetry`: error only, no attempt
        // timing/start counter; terminal e2e/completion still fire.
        self.record_terminal_observation(TerminalObservation {
            name,
            generation,
            completion: Some(CompletionObservation {
                success: false,
                start: None,
            }),
            timing,
            active: ActiveTiming::NoAttempt,
        });
        wake.notify_one();
        self.idempotency_wake.notify_waiters();
        Some((answer, waiters))
    }
}
