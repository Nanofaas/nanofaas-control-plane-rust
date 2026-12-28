//! What a function had used at a given moment, from measurements taken around it. A backend
//! measures when it wants, the kubelet every 11 to 20 seconds, while a row says exactly from
//! when to when.

use crate::metric_history::{KEPT_SECONDS, LATE, TICK_SECONDS, at};
use nanofaas_execution_runtime::usage::ReplicaUsage;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime};

/// How long a tick waits for the measurement after it.
pub(crate) const WAIT: Duration = Duration::from_secs(30);

/// Of the whole function. The CPU counts from the first reading, whatever replicas came and
/// went.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Total {
    pub(crate) cpu_seconds: f64,
    pub(crate) memory_bytes: f64,
    pub(crate) memory_max_bytes: f64,
    pub(crate) replicas: usize,
}

#[derive(Clone, Copy)]
struct Measurement {
    at: SystemTime,
    cpu_seconds: f64,
    memory_bytes: f64,
}

struct Replica {
    /// What it had used at known moments.
    measurements: Vec<Measurement>,
    cpu_seconds: f64,
    /// What the backend last said, which goes back to zero at a restart.
    counted: f64,
    gone: bool,
}

/// A tick at which every replica was listed.
struct Moment {
    at: SystemTime,
    known: Vec<Measurement>,
    /// The replicas without a measurement on both sides of the tick.
    waiting: Vec<String>,
    cpu_seconds_of_the_gone: f64,
}

#[derive(Default)]
pub(crate) struct UsageTimeline {
    replicas: HashMap<String, Replica>,
    cpu_seconds_of_the_gone: f64,
    /// What the backend last said of a replica that is gone, and when: it may come back.
    left: HashMap<String, (u64, f64)>,
    started: bool,
    awaited: BTreeMap<u64, Moment>,
    /// The highest totals given, now and at a tick. The same numbers added in another order may
    /// give a little less, which would look like a counter that starts again.
    cpu_seconds: f64,
    cpu_seconds_at_a_tick: f64,
}

impl UsageTimeline {
    /// Adds a complete reading, taken for this tick: one replica missing from it is gone.
    pub(crate) fn add(&mut self, tick: u64, usages: &[ReplicaUsage]) {
        let now = at(tick);
        let mut gone = std::mem::take(&mut self.replicas);
        for usage in usages {
            let known = gone.remove(&usage.replica_id);
            let before = self
                .left
                .remove(&usage.replica_id)
                .map(|(_, counted)| counted);
            // The first reading is where counting starts. Adding what running replicas had used
            // before would make Prometheus see it all again after every restart of the control
            // plane.
            let start = if self.started { 0.0 } else { usage.cpu_seconds };
            let mut replica = known.unwrap_or_else(|| Replica {
                measurements: Vec::new(),
                cpu_seconds: 0.0,
                counted: before.unwrap_or(start),
                gone: false,
            });
            replica.add(usage, now + WAIT);
            replica.forget_before(now - WAIT);
            self.replicas.insert(usage.replica_id.clone(), replica);
        }
        for (id, replica) in &mut gone {
            replica.gone = true;
            self.cpu_seconds_of_the_gone += replica.cpu_seconds;
            self.left.insert(id.clone(), (tick, replica.counted));
        }
        self.left
            .retain(|_, (then, _)| tick.saturating_sub(*then) * TICK_SECONDS < KEPT_SECONDS);
        self.started = true;
        let running: f64 = self.replicas.values().map(|it| it.cpu_seconds).sum();
        self.cpu_seconds = self.cpu_seconds.max(self.cpu_seconds_of_the_gone + running);
        let moment = Moment {
            at: now,
            known: Vec::new(),
            waiting: self.replicas.keys().cloned().collect(),
            cpu_seconds_of_the_gone: self.cpu_seconds_of_the_gone,
        };
        self.awaited.insert(tick, moment);
        for moment in self.awaited.values_mut() {
            let Moment { known, waiting, .. } = moment;
            waiting.retain(|id| {
                let replica = self.replicas.get(id).or_else(|| gone.get(id));
                let then = replica.and_then(|it| it.at(moment.at));
                known.extend(then);
                then.is_none()
            });
        }
    }

    /// Takes the oldest tick if its total is known, or if at `now` it has waited enough. To be
    /// called until it gives nothing, so that a tick never becomes known before the ones it is
    /// compared with.
    pub(crate) fn next(&mut self, now: u64) -> Option<(u64, Option<Total>)> {
        let oldest = self.awaited.first_entry()?;
        let mut total = oldest.get().total();
        if let Some(total) = &mut total {
            total.cpu_seconds = total.cpu_seconds.max(self.cpu_seconds_at_a_tick);
            self.cpu_seconds_at_a_tick = total.cpu_seconds;
        }
        let waited = now.saturating_sub(*oldest.key()) * TICK_SECONDS;
        (total.is_some() || waited >= WAIT.as_secs()).then(|| (oldest.remove_entry().0, total))
    }

    /// The oldest tick still unknown.
    pub(crate) fn awaited(&self) -> Option<u64> {
        self.awaited.keys().next().copied()
    }

    /// A clock set back must not leave a tick waiting for a moment still to come.
    pub(crate) fn forget_from(&mut self, tick: u64) {
        self.awaited.split_off(&tick);
    }

    /// By the last measurement of each replica. It never goes down; absent before the first
    /// reading.
    pub(crate) fn cpu_seconds(&self) -> Option<f64> {
        self.started.then_some(self.cpu_seconds)
    }
}

impl Replica {
    /// A measurement after `latest` comes from a clock that is wrong: when that moment comes,
    /// it would say too little.
    fn add(&mut self, usage: &ReplicaUsage, latest: SystemTime) {
        let now = usage.cpu_seconds;
        let more = if now >= self.counted {
            now - self.counted
        } else {
            now
        };
        self.cpu_seconds += more;
        self.counted = now;
        // The same measurement again, or a clock set back: what it said to be later is at no
        // known moment.
        self.measurements.retain(|it| it.at < usage.at);
        if usage.at <= latest {
            self.measurements.push(Measurement {
                at: usage.at,
                cpu_seconds: self.cpu_seconds,
                memory_bytes: usage.memory_bytes as f64,
            });
        }
    }

    /// Keeps one measurement before the moment.
    fn forget_before(&mut self, moment: SystemTime) {
        let before = self.measurements.iter().take_while(|it| it.at < moment);
        let old = before.count().saturating_sub(1);
        self.measurements.drain(..old);
    }

    /// Absent while it is not known.
    fn at(&self, moment: SystemTime) -> Option<Measurement> {
        let mut before = None;
        for measurement in &self.measurements {
            if apart(measurement.at, moment) <= LATE {
                return Some(*measurement);
            }
            if measurement.at > moment {
                return before.map(|before| between(before, measurement, moment));
            }
            before = Some(measurement);
        }
        // Nobody will measure it again: its last measurement is the best there is.
        before.copied().filter(|_| self.gone)
    }
}

/// As if it had used the CPU evenly in between.
fn between(before: &Measurement, after: &Measurement, moment: SystemTime) -> Measurement {
    let part = apart(moment, before.at).as_secs_f64() / apart(after.at, before.at).as_secs_f64();
    let share = |before: f64, after: f64| before + part * (after - before);
    Measurement {
        at: moment,
        cpu_seconds: share(before.cpu_seconds, after.cpu_seconds),
        memory_bytes: share(before.memory_bytes, after.memory_bytes),
    }
}

fn apart(one: SystemTime, other: SystemTime) -> Duration {
    one.duration_since(other)
        .unwrap_or_else(|opposite| opposite.duration())
}

impl Moment {
    /// Absent while a replica is awaited.
    fn total(&self) -> Option<Total> {
        let memory = || self.known.iter().map(|it| it.memory_bytes);
        let cpu_seconds: f64 = self.known.iter().map(|it| it.cpu_seconds).sum();
        self.waiting.is_empty().then(|| Total {
            cpu_seconds: self.cpu_seconds_of_the_gone + cpu_seconds,
            memory_bytes: memory().sum(),
            memory_max_bytes: memory().fold(0.0, f64::max),
            replicas: self.known.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: u64 = 120_000;

    #[derive(Default)]
    struct Fixture(UsageTimeline);

    impl Fixture {
        /// A reading for the tick this many seconds after T.
        fn add<const N: usize>(&mut self, second: u64, usages: [ReplicaUsage; N]) -> Option<Total> {
            self.0.add(T + second / TICK_SECONDS, &usages);
            self.total(second)
        }

        fn total(&self, second: u64) -> Option<Total> {
            self.0.awaited[&(T + second / TICK_SECONDS)].total()
        }

        fn cpu<const N: usize>(&mut self, second: u64, usages: [ReplicaUsage; N]) -> f64 {
            self.add(second, usages).unwrap().cpu_seconds
        }
    }

    fn used(replica_id: &str, second: f64, cpu_seconds: f64, memory_bytes: u64) -> ReplicaUsage {
        let base = at(T - 720);
        ReplicaUsage {
            replica_id: replica_id.to_owned(),
            at: base + Duration::from_secs_f64(3600.0 + second),
            cpu_seconds,
            memory_bytes,
        }
    }

    fn total(cpu_seconds: f64, memory: f64, memory_max: f64, replicas: usize) -> Option<Total> {
        Some(Total {
            cpu_seconds,
            memory_bytes: memory,
            memory_max_bytes: memory_max,
            replicas,
        })
    }

    #[test]
    fn the_value_at_the_tick_lies_between_the_measurements_around_it() {
        let mut timeline = Fixture::default();
        let at_t = timeline.add(0, [used("a", -3.0, 10.0, 100)]);
        assert_eq!(
            at_t, None,
            "the measurement after the tick is still to come"
        );
        timeline.add(15, [used("a", 12.0, 25.0, 400)]);
        assert_eq!(timeline.total(0), total(3.0, 160.0, 160.0, 1));
    }

    #[test]
    fn a_measurement_of_the_tick_needs_no_other() {
        let mut timeline = Fixture::default();
        let first = timeline.add(0, [used("a", 0.3, 10.0, 100)]);
        assert_eq!(first, total(0.0, 100.0, 100.0, 1));
        let second = timeline.add(15, [used("a", 14.6, 12.0, 200)]);
        assert_eq!(second, total(2.0, 200.0, 200.0, 1));
    }

    #[test]
    fn a_late_measurement_needs_the_one_before() {
        let mut timeline = Fixture::default();
        assert_eq!(timeline.add(0, [used("a", 3.0, 10.0, 100)]), None);
        let second = timeline.add(15, [used("a", 18.0, 25.0, 100)]);
        assert_eq!(second, total(12.0, 100.0, 100.0, 1));
    }

    /// The kubelet gives the same measurement until it takes another.
    #[test]
    fn the_same_measurement_read_twice_is_one() {
        let mut timeline = Fixture::default();
        timeline.add(0, [used("a", -3.0, 10.0, 100)]);
        timeline.add(15, [used("a", -3.0, 10.0, 100)]);
        assert_eq!(timeline.total(0), None);
        timeline.add(30, [used("a", 27.0, 40.0, 100)]);
        assert_eq!(timeline.total(0), total(3.0, 100.0, 100.0, 1));
    }

    #[test]
    fn a_replica_that_restarted_goes_on_from_what_it_had_used() {
        let mut timeline = Fixture::default();
        assert_eq!(timeline.cpu(0, [used("a", 0.0, 100.0, 1)]), 0.0);
        assert_eq!(timeline.cpu(15, [used("a", 15.0, 2.0, 1)]), 2.0);
        assert_eq!(timeline.cpu(30, [used("a", 30.0, 5.0, 1)]), 5.0);
        assert_eq!(timeline.0.cpu_seconds(), Some(5.0));
    }

    #[test]
    fn replicas_measured_at_different_moments_are_added_up_at_the_same_one() {
        let mut timeline = Fixture::default();
        let first = [used("a", -3.0, 10.0, 100), used("b", -9.0, 20.0, 500)];
        timeline.add(0, first);
        timeline.add(15, [used("a", 12.0, 25.0, 100), used("b", 1.0, 20.0, 500)]);
        assert_eq!(timeline.total(0), total(3.0, 600.0, 500.0, 2));
    }

    #[test]
    fn one_replica_still_unknown_makes_the_total_unknown() {
        let mut timeline = Fixture::default();
        timeline.add(0, [used("a", 0.0, 10.0, 100), used("b", -9.0, 20.0, 500)]);
        timeline.add(15, [used("a", 15.0, 25.0, 100), used("b", -9.0, 20.0, 500)]);
        assert_eq!(timeline.total(0), None);
    }

    #[test]
    fn a_replica_that_is_gone_keeps_what_it_had_used() {
        let mut timeline = Fixture::default();
        timeline.add(0, [used("a", 0.0, 10.0, 100), used("b", 0.0, 10.0, 100)]);
        let second = [used("a", 15.0, 11.0, 100), used("b", 9.0, 16.0, 700)];
        assert_eq!(timeline.add(15, second), None);
        let after = timeline.add(30, [used("a", 30.0, 12.0, 100)]);

        // Nobody will measure b again: its last measurement is the best there is.
        assert_eq!(timeline.total(15), total(7.0, 800.0, 700.0, 2));
        assert_eq!(after, total(8.0, 100.0, 100.0, 1));
    }

    #[test]
    fn a_new_replica_counts_in_full() {
        let mut timeline = Fixture::default();
        timeline.add(0, [used("a", 0.0, 10.0, 100)]);
        let both = [used("a", 15.0, 11.0, 100), used("b", 15.0, 4.0, 100)];
        assert_eq!(timeline.cpu(15, both), 5.0);
        assert_eq!(timeline.cpu(30, [used("b", 30.0, 6.0, 100)]), 7.0);
        // The name comes back with another process behind it.
        let both = [used("a", 45.0, 3.0, 100), used("b", 45.0, 6.0, 100)];
        assert_eq!(timeline.cpu(45, both), 10.0);
    }

    #[test]
    fn a_function_scaled_to_zero_has_used_what_it_had() {
        let mut timeline = Fixture::default();
        timeline.add(0, [used("a", 0.0, 10.0, 100)]);
        timeline.add(15, [used("a", 15.0, 14.0, 100)]);
        assert_eq!(timeline.add(30, []), total(4.0, 0.0, 0.0, 0));
    }

    /// Nodes do not agree on the time, and a clock can be set back.
    #[test]
    fn the_total_never_goes_down_whatever_the_clocks_say() {
        let (mut timeline, mut totals) = (Fixture::default(), Vec::new());
        for second in (0..=300).step_by(15) {
            let (now, ahead) = (second as f64, if second < 150 { 20.0 } else { -20.0 });
            let reading = [
                used("a", now + ahead, 100.0 + now, 1),
                used("b", now - ahead, now, 1),
            ];
            timeline.add(second, reading);
            while let Some((_, total)) = timeline.0.next(T + second / TICK_SECONDS) {
                totals.extend(total.map(|it| it.cpu_seconds));
            }
        }
        assert!(totals.len() > 12 && totals.is_sorted(), "{totals:?}");
        assert!((timeline.0.cpu_seconds().unwrap() - 600.0).abs() < 1e-9);
    }

    /// The same numbers added in another order may give a little less.
    #[test]
    fn the_total_of_idle_replicas_stays_where_it_is() {
        let (mut timeline, mut totals) = (UsageTimeline::default(), Vec::new());
        for tick in (T..T + 720).step_by(3) {
            let second = ((tick - T) * TICK_SECONDS) as f64;
            let idle = |id: u32| {
                let seconds = if tick == T {
                    0.0
                } else {
                    f64::from(id) * 1.1 + 0.137
                };
                used(&id.to_string(), second, seconds, 1)
            };
            timeline.add(tick, &Vec::from_iter((0..10).map(idle)));
            let known = timeline.next(tick).unwrap().1.unwrap().cpu_seconds;
            totals.push((known, timeline.cpu_seconds().unwrap()));
        }
        assert!(totals.is_sorted_by(|a, b| a.0 <= b.0 && a.1 <= b.1));
    }

    #[test]
    fn a_replica_that_comes_back_is_not_counted_again() {
        let mut timeline = Fixture::default();
        timeline.add(0, [used("a", 0.0, 10.0, 1), used("b", 0.0, 10.0, 1)]);
        let both = [used("a", 15.0, 11.0, 1), used("b", 15.0, 3610.0, 1)];
        assert_eq!(timeline.cpu(15, both), 3601.0);
        assert_eq!(timeline.cpu(30, [used("a", 30.0, 11.0, 1)]), 3601.0);
        let both = [used("a", 45.0, 11.0, 1), used("b", 45.0, 3614.0, 1)];
        assert_eq!(timeline.cpu(45, both), 3605.0);
    }

    /// What it says to have used now would become the total of a moment still to come.
    #[test]
    fn a_node_whose_clock_is_minutes_ahead_leaves_its_ticks_unknown() {
        let mut timeline = Fixture::default();
        for second in (0..=1200).step_by(15) {
            timeline.add(second, [used("a", second as f64 + 300.0, second as f64, 1)]);
            while let Some((_, total)) = timeline.0.next(T + second / TICK_SECONDS) {
                assert_eq!(total, None);
            }
        }
        assert_eq!(timeline.0.cpu_seconds(), Some(1200.0), "it was used anyway");
        assert!(timeline.0.replicas["a"].measurements.is_empty());
    }

    #[test]
    fn a_clock_set_back_forgets_what_it_said_to_be_later() {
        let mut timeline = Fixture::default();
        timeline.add(0, [used("a", 0.0, 10.0, 1)]);
        assert_eq!(timeline.cpu(30, [used("a", 30.0, 40.0, 1)]), 30.0);
        assert_eq!(timeline.cpu(15, [used("a", 15.0, 55.0, 1)]), 45.0);
    }

    #[test]
    fn only_the_measurements_some_tick_may_need_are_kept() {
        let mut timeline = Fixture::default();
        for second in (0..=6000).step_by(15) {
            timeline.add(second, [used("a", second as f64 - 3.0, second as f64, 1)]);
        }
        assert!(timeline.0.replicas["a"].measurements.len() <= 5);
    }
}
