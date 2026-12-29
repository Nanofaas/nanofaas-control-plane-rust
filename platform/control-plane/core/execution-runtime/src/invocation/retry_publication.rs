use super::InvocationShared;
#[cfg(queue_runtime)]
use super::{TerminalAnswer, Waiters};
#[cfg(queue_runtime)]
use crate::execution_runtime_api::FunctionGeneration;
#[cfg(queue_runtime)]
use std::sync::{Arc, Weak};

impl InvocationShared {
    /// Whether the compiled admission profile owns a retry scheduler that
    /// refuses publication. The core no-feature binary has no engine and keeps
    /// its accepted direct retry scheduling.
    pub(super) fn retry_refused_by_profile(&self) -> bool {
        #[cfg(feature = "sync-queue")]
        {
            // With the sync module compiled, SYNC_QUEUE retries delegate to its
            // gateway; only DIRECT has no retry scheduler.
            self.config.admission_profile == crate::config::AdmissionProfile::Direct
        }
        #[cfg(all(not(feature = "sync-queue"), queue_runtime))]
        {
            // The async-only artifact has no sync gateway, so SYNC_QUEUE
            // retries have nowhere to go.
            self.config.admission_profile != crate::config::AdmissionProfile::FunctionQueue
        }
        #[cfg(not(queue_runtime))]
        {
            false
        }
    }

    /// Publishes one prepared queued retry with its `not_before` instant, as
    /// Java's `AttemptCompletion.publishRetry` does after releasing the record
    /// monitor. A refusal releases the queued reader and concludes with the
    /// triggering answer, never an invented capacity error.
    #[cfg(queue_runtime)]
    pub(super) fn publish_prepared_retry(
        &self,
        execution_id: &str,
    ) -> Option<(Arc<TerminalAnswer>, Waiters)> {
        let prepared = self.take_prepared_retry(execution_id)?;
        let Some(runtime) = self.queue.get().and_then(Weak::upgrade) else {
            drop(prepared.guard);
            return self.conclude_retry_refusal(execution_id, prepared.attempt, &prepared.answer);
        };
        let Some(ownership) = prepared.ownership.upgrade() else {
            drop(prepared.guard);
            return self.conclude_retry_refusal(execution_id, prepared.attempt, &prepared.answer);
        };
        let Ok(generation) = FunctionGeneration::new(&prepared.name, prepared.generation) else {
            drop(prepared.guard);
            return self.conclude_retry_refusal(execution_id, prepared.attempt, &prepared.answer);
        };
        #[cfg(test)]
        {
            let before_enqueue = self.before_retry_enqueue.lock().unwrap().take();
            if let Some(before_enqueue) = before_enqueue {
                before_enqueue();
            }
        }
        // The callback may have settled or advanced the record during preparation.
        if !self.retry_publication_is_current(execution_id, prepared.attempt) {
            return None;
        }
        let ticket = crate::queue::QueuedTicket::new(prepared.guard, ownership, prepared.grant_tx);
        let cap = prepared.queue_size.max(1) as usize;
        // SYNC_QUEUE retries delegate to the sync gateway, which applies the
        // fresh deadline, depth/estimate gate and delayed-retry TIMEOUT refusal.
        // The immutable profile is the gate; the mutable enabled flag is not
        // consulted. FUNCTION_QUEUE keeps the existing engine admission.
        #[cfg(feature = "sync-queue")]
        let (published, policy_rejection): (bool, bool) =
            if self.config.admission_profile == crate::config::AdmissionProfile::SyncQueue {
                match runtime.sync_enqueue_retry(
                    execution_id,
                    prepared.attempt,
                    &prepared.name,
                    prepared.queue_size,
                    prepared.generation,
                    prepared.due,
                    ticket,
                ) {
                    Ok(()) => (true, false),
                    // A source rejection is a policy false return; an
                    // arithmetic/identity failure is generic and counts nowhere.
                    Err(crate::queue::SyncEnqueueError::Rejected(_)) => (false, true),
                    Err(crate::queue::SyncEnqueueError::Refused) => (false, false),
                }
            } else {
                match runtime.enqueue(
                    execution_id,
                    prepared.attempt,
                    generation,
                    prepared.due,
                    ticket,
                    cap,
                ) {
                    Ok(()) => (true, false),
                    Err(_) => (false, true),
                }
            };
        #[cfg(not(feature = "sync-queue"))]
        let (published, policy_rejection): (bool, bool) = match runtime.enqueue(
            execution_id,
            prepared.attempt,
            generation,
            prepared.due,
            ticket,
            cap,
        ) {
            Ok(()) => (true, false),
            Err(_) => (false, true),
        };
        if published {
            // Java's retry publication success counts `enqueue` after the
            // prepared `retried` notification.
            self.capacity.record_application_metric(
                &prepared.name,
                crate::capacity::ApplicationMetric::Enqueue,
            );
            #[cfg(test)]
            {
                let after_enqueue = self.after_retry_enqueue.lock().unwrap().take();
                if let Some(after_enqueue) = after_enqueue {
                    after_enqueue();
                }
            }
            // The engine clock callback may have advanced or terminated the
            // record while this ticket was being admitted. A ticket for a
            // superseded attempt must not occupy a queue slot next to the
            // newer attempt's ticket.
            if !self.retry_publication_is_current(execution_id, prepared.attempt) {
                runtime.remove_ticket(execution_id, prepared.attempt);
            }
            None
        } else {
            if policy_rejection {
                self.capacity.record_application_metric(
                    &prepared.name,
                    crate::capacity::ApplicationMetric::QueueRejected,
                );
            }
            self.conclude_retry_refusal(execution_id, prepared.attempt, &prepared.answer)
        }
    }
}
