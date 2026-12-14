//! Bounded meters written by the epoch owner and copied on scrape.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use nanofaas_execution_runtime::timer::{TimerSnapshot, TimerState, wall_clock_millis};

use crate::offload_actuation::ActivationStatus;

#[derive(Clone, Copy)]
pub(super) enum Completion {
    Negotiated,
    Prepared,
    Degraded,
    Failed,
}

impl From<ActivationStatus> for Completion {
    fn from(status: ActivationStatus) -> Self {
        match status {
            ActivationStatus::Prepared => Self::Prepared,
            ActivationStatus::Degraded => Self::Degraded,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum AuctionOutcome {
    Completed,
    Deadline,
    Failed,
}

const COMPLETIONS: [&str; 4] = ["NEGOTIATED", "PREPARED", "DEGRADED", "FAILED"];
const AUCTIONS: [&str; 3] = ["FIXED_ROUNDS_COMPLETED", "DEADLINE", "FAILED"];

pub struct OneShotMetricsSnapshot {
    pub epochs: [(&'static str, u64); COMPLETIONS.len()],
    pub auctions: [(&'static str, Option<TimerSnapshot>); AUCTIONS.len()],
    pub operational: Option<TimerSnapshot>,
    pub solver: Option<TimerSnapshot>,
}

#[derive(Default)]
struct Metrics {
    epochs: [u64; COMPLETIONS.len()],
    auctions: [Option<TimerState>; AUCTIONS.len()],
    operational: Option<TimerState>,
    solver: Option<TimerState>,
}

#[derive(Clone, Default)]
pub struct OneShotMetrics(Arc<Mutex<Metrics>>);

impl OneShotMetrics {
    pub(super) fn record_preparation(&self, status: Completion, elapsed: Duration) {
        let mut metrics = self.0.lock().unwrap();
        let count = &mut metrics.epochs[status as usize];
        *count = count.saturating_add(1);
        if matches!(status, Completion::Prepared) {
            record(
                &mut metrics.operational,
                nanos(elapsed),
                wall_clock_millis(),
            );
        }
    }

    pub(super) fn record_auction(
        &self,
        status: AuctionOutcome,
        elapsed: Duration,
        solver_nanos: u64,
    ) {
        let now = wall_clock_millis();
        let mut metrics = self.0.lock().unwrap();
        record(&mut metrics.solver, solver_nanos, now);
        record(&mut metrics.auctions[status as usize], nanos(elapsed), now);
        if !matches!(status, AuctionOutcome::Completed) {
            let count = &mut metrics.epochs[Completion::Failed as usize];
            *count = count.saturating_add(1);
        }
    }

    pub fn snapshot(&self) -> OneShotMetricsSnapshot {
        let now = wall_clock_millis();
        let mut metrics = self.0.lock().unwrap();
        let snapshot =
            |timer: &mut Option<TimerState>| timer.as_mut().map(|timer| timer.snapshot(now));
        OneShotMetricsSnapshot {
            epochs: std::array::from_fn(|i| (COMPLETIONS[i], metrics.epochs[i])),
            auctions: std::array::from_fn(|i| (AUCTIONS[i], snapshot(&mut metrics.auctions[i]))),
            operational: snapshot(&mut metrics.operational),
            solver: snapshot(&mut metrics.solver),
        }
    }
}

fn nanos(elapsed: Duration) -> u64 {
    elapsed.as_nanos().min(i64::MAX as u128) as u64
}

fn record(timer: &mut Option<TimerState>, sample: u64, now: i64) {
    timer
        .get_or_insert_with(|| TimerState::new(now, false))
        .record(sample, now);
}
