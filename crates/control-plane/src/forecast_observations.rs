//! Shared complete-window counts for a function generation's native models.
//! Times are supplied by the caller as UTC epoch nanoseconds. A query captures
//! detached inputs so it can estimate without holding the observation owner.

use crate::execution_runtime_api::FunctionGeneration;
use crate::forecast_model::{self, TrendModel};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::Duration;

#[derive(Clone, Copy)]
pub(crate) struct ForecastSettings {
    pub(crate) window: Duration,
    pub(crate) max_age: Duration,
    pub(crate) max_functions: usize,
    pub(crate) history: usize,
    pub(crate) alpha: f64,
}

#[derive(Clone, Copy)]
pub(crate) enum ForecastModel {
    Ewma,
    Trend(TrendModel),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ForecastStatus {
    Missing,
    Available,
    Stale,
}

#[cfg_attr(
    not(test),
    allow(dead_code, reason = "Consumed by the offload module when it is wired")
)]
pub(crate) struct ForecastEstimate {
    pub(crate) status: ForecastStatus,
    pub(crate) rate: Option<f64>,
    pub(crate) revision: u64,
    pub(crate) produced_at: Option<i128>,
}

enum ModelInput {
    Ewma(f64),
    Trend(TrendModel, Vec<f64>),
}

pub(crate) struct ForecastSample {
    revision: u64,
    input: Option<(i128, ModelInput)>,
    window_nanos: u64,
    max_age: Duration,
}

impl ForecastSample {
    pub(crate) fn estimate(self, start: i128, end: i128, evaluated_at: i128) -> ForecastEstimate {
        self.estimate_with(start, end, evaluated_at, forecast_model::estimate)
    }

    pub(crate) fn estimate_with(
        self,
        start: i128,
        end: i128,
        evaluated_at: i128,
        trend: impl FnOnce(&[f64], TrendModel, u64, i128, i128) -> Option<f64>,
    ) -> ForecastEstimate {
        if let Some((produced_at, input)) = self.input {
            let rate = match input {
                ModelInput::Ewma(rate) => Some(rate),
                ModelInput::Trend(model, rates) => trend(
                    &rates,
                    model,
                    self.window_nanos,
                    start - produced_at,
                    end - produced_at,
                ),
            };
            if let Some(rate) = rate {
                let age = evaluated_at.saturating_sub(produced_at);
                let status = if age > self.max_age.as_nanos() as i128 {
                    ForecastStatus::Stale
                } else {
                    ForecastStatus::Available
                };
                return ForecastEstimate {
                    status,
                    rate: Some(rate),
                    revision: self.revision,
                    produced_at: Some(produced_at),
                };
            }
        }
        ForecastEstimate {
            status: ForecastStatus::Missing,
            rate: None,
            revision: self.revision,
            produced_at: None,
        }
    }
}

pub(crate) struct ForecastObservations {
    settings: ForecastSettings,
    window_nanos: u64,
    series: HashMap<String, Series>,
}

impl ForecastObservations {
    pub(crate) fn new(settings: ForecastSettings) -> Option<Self> {
        let window_nanos = u64::try_from(settings.window.as_nanos()).ok()?;
        if window_nanos == 0
            || settings.window.subsec_nanos() != 0
            || settings.max_age.is_zero()
            || settings.max_functions == 0
            || !(4..=100_000).contains(&settings.history)
            || !(settings.alpha > 0.0 && settings.alpha <= 1.0)
        {
            return None;
        }
        Some(Self {
            settings,
            window_nanos,
            series: HashMap::new(),
        })
    }

    pub(crate) fn reconcile(
        &mut self,
        active: &[FunctionGeneration],
        unresolved: &[&str],
        now: i128,
    ) {
        let identities: HashMap<_, _> = active
            .iter()
            .map(|generation| (generation.function.as_str(), generation.id))
            .collect();
        let unresolved: HashSet<_> = unresolved.iter().copied().collect();
        self.series.retain(|name, series| {
            identities.get(name.as_str()).map_or_else(
                || unresolved.contains(name.as_str()),
                |id| *id == series.generation,
            )
        });
        let window = i128::from(self.window_nanos);
        let first = now.div_euclid(window) + i128::from(now.rem_euclid(window) != 0);
        for generation in active {
            if self.series.len() == self.settings.max_functions {
                break;
            }
            if !self.series.contains_key(&generation.function) {
                self.series.insert(
                    generation.function.clone(),
                    Series::new(generation.id, first),
                );
            }
        }
    }

    pub(crate) fn record(&mut self, name: &str, generation: u64, at: i128, now: i128) {
        let Some(series) = self
            .series
            .get_mut(name)
            .filter(|series| series.generation == generation)
        else {
            return;
        };
        let window = i128::from(self.window_nanos);
        let completed = now.div_euclid(window);
        series.finalize(completed, self.settings);
        let index = at.div_euclid(window);
        if series.next <= index && index <= completed + 1 {
            let count = series.counts.entry(index).or_default();
            *count = count.saturating_add(1);
        }
    }

    pub(crate) fn snapshot(
        &mut self,
        generation: &FunctionGeneration,
        model: ForecastModel,
        now: i128,
    ) -> ForecastSample {
        let mut sample = ForecastSample {
            revision: 0,
            input: None,
            window_nanos: self.window_nanos,
            max_age: self.settings.max_age,
        };
        if let Some(series) = self
            .series
            .get_mut(&generation.function)
            .filter(|series| series.generation == generation.id)
        {
            let window = i128::from(self.window_nanos);
            series.finalize(now.div_euclid(window), self.settings);
            sample.revision = series.revision;
            if let Some(rate) = series.ewma {
                let input = match model {
                    ForecastModel::Ewma => ModelInput::Ewma(rate),
                    ForecastModel::Trend(model) => {
                        ModelInput::Trend(model, series.history.iter().copied().collect())
                    }
                };
                sample.input = Some((series.next * window, input));
            }
        }
        sample
    }
}

struct Series {
    generation: u64,
    next: i128,
    counts: BTreeMap<i128, u64>,
    ewma: Option<f64>,
    history: VecDeque<f64>,
    revision: u64,
}

impl Series {
    fn new(generation: u64, first: i128) -> Self {
        Self {
            generation,
            next: first,
            counts: BTreeMap::new(),
            ewma: None,
            history: VecDeque::new(),
            revision: 0,
        }
    }

    fn finalize(&mut self, completed: i128, settings: ForecastSettings) {
        while let Some((&index, &count)) = self
            .counts
            .first_key_value()
            .filter(|(index, _)| **index < completed)
        {
            self.counts.pop_first();
            if index < self.next {
                continue;
            }
            self.advance_empty(index - self.next, settings);
            let rate = count as f64 / settings.window.as_secs_f64();
            self.ewma = Some(self.ewma.map_or(rate, |previous| {
                settings.alpha * rate + (1.0 - settings.alpha) * previous
            }));
            if self.history.len() == settings.history {
                self.history.pop_front();
            }
            self.history.push_back(rate);
            self.next += 1;
            self.revision = self.revision.saturating_add(1);
        }
        self.advance_empty((completed - self.next).max(0), settings);
    }

    fn advance_empty(&mut self, count: i128, settings: ForecastSettings) {
        if count == 0 {
            return;
        }
        if let Some(rate) = self.ewma.as_mut() {
            *rate *= (1.0 - settings.alpha).powf(count as f64);
            let zeros = count.min(settings.history as i128) as usize;
            let discard = self.history.len().saturating_sub(settings.history - zeros);
            self.history.drain(..discard);
            self.history.resize(self.history.len() + zeros, 0.0);
        }
        self.next += count;
        self.revision = self
            .revision
            .saturating_add(u64::try_from(count).unwrap_or(u64::MAX));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forecasting::holt::HoltWeights;

    fn seconds(value: i128) -> i128 {
        value * 1_000_000_000
    }

    fn generation(name: &str, id: u64) -> FunctionGeneration {
        FunctionGeneration::new(name, id).unwrap()
    }

    fn source(alpha: f64, max_functions: usize) -> ForecastObservations {
        ForecastObservations::new(ForecastSettings {
            window: Duration::from_secs(10),
            max_age: Duration::from_secs(2),
            max_functions,
            history: 8,
            alpha,
        })
        .unwrap()
    }

    fn ewma(
        source: &mut ForecastObservations,
        generation: &FunctionGeneration,
        now: i128,
    ) -> ForecastEstimate {
        source
            .snapshot(generation, ForecastModel::Ewma, seconds(now))
            .estimate(seconds(now), seconds(now + 20), seconds(now))
    }

    #[test]
    fn observations_match_the_java_window_and_generation_oracle() {
        let first = generation("echo", 1);
        let replacement = generation("echo", 2);
        let mut source = source(0.5, 1);
        source.reconcile(std::slice::from_ref(&first), &[], seconds(1));
        source.record(&first.function, first.id, seconds(2), seconds(2));
        source.record(&first.function, first.id, seconds(10), seconds(10));
        let mut actual = vec![
            ("first_incomplete", ewma(&mut source, &first, 10)),
            ("first_complete", ewma(&mut source, &first, 20)),
            ("aged", ewma(&mut source, &first, 23)),
            ("empty_window", ewma(&mut source, &first, 30)),
        ];
        source.reconcile(std::slice::from_ref(&replacement), &[], seconds(31));
        source.record(&first.function, first.id, seconds(41), seconds(41));
        source.record(
            &replacement.function,
            replacement.id,
            seconds(41),
            seconds(41),
        );
        actual.push(("retired", ewma(&mut source, &first, 50)));
        actual.push(("replacement", ewma(&mut source, &replacement, 50)));

        let fixtures =
            include_str!("../../../tools/java-oracles/forecasting-native-models/windows.tsv");
        assert_eq!(fixtures.lines().count(), actual.len());
        for ((name, estimate), line) in actual.into_iter().zip(fixtures.lines()) {
            let [case, status, rate, revision, produced_at] =
                line.split('\t').collect::<Vec<_>>().try_into().unwrap();
            let observed_status = match estimate.status {
                ForecastStatus::Missing => "MISSING",
                ForecastStatus::Available => "AVAILABLE",
                ForecastStatus::Stale => "STALE",
            };
            assert_eq!(name, case);
            assert_eq!(observed_status, status, "{case}");
            assert_eq!(estimate.rate, rate.parse().ok(), "{case}");
            assert_eq!(
                estimate.revision,
                revision.parse::<u64>().unwrap(),
                "{case}"
            );
            assert_eq!(
                estimate.produced_at,
                produced_at.parse().ok().map(seconds),
                "{case}"
            );
        }
    }

    #[test]
    fn ewma_distinguishes_pretraffic_windows_from_empty_windows_after_arrivals() {
        let current = generation("echo", 1);
        let mut observations = source(0.5, 1);
        observations.reconcile(std::slice::from_ref(&current), &[], 0);
        let cold = ewma(&mut observations, &current, 120);
        assert_eq!(cold.status, ForecastStatus::Missing);
        assert_eq!(cold.rate, None);
        observations.record(&current.function, current.id, seconds(120), seconds(120));
        assert_eq!(ewma(&mut observations, &current, 130).rate, Some(0.1));
        assert_eq!(ewma(&mut observations, &current, 140).rate, Some(0.05));
    }

    #[test]
    fn ewma_smooths_two_nonempty_windows_without_leaking_into_another_generation() {
        let current = generation("echo", 1);
        let replacement = generation("echo", 2);
        let mut observations = source(0.5, 1);
        assert_eq!(
            ewma(&mut observations, &current, 0).status,
            ForecastStatus::Missing
        );
        observations.reconcile(std::slice::from_ref(&current), &[], 0);
        for (arrivals, at, expected) in [(100, 1, 10.0), (200, 11, 15.0)] {
            for _ in 0..arrivals {
                observations.record(&current.function, current.id, seconds(at), seconds(at));
            }
            assert_eq!(
                ewma(&mut observations, &current, at + 9).rate,
                Some(expected)
            );
        }
        assert_eq!(
            ewma(&mut observations, &replacement, 20).status,
            ForecastStatus::Missing
        );
    }

    #[test]
    fn idle_gap_uses_the_same_closed_windows_for_ewma_and_trend() {
        let function = generation("echo", 1);
        let mut source = source(0.001, 1);
        source.reconcile(std::slice::from_ref(&function), &[], 0);
        for _ in 0..100 {
            source.record(&function.function, function.id, seconds(1), seconds(1));
        }
        let trend = ForecastModel::Trend(TrendModel::Holt(HoltWeights {
            level: 1.0,
            trend: 1.0,
            damping: 1.0,
        }));
        let held = source.snapshot(&function, trend, seconds(10));
        let now = seconds(6_010);
        let next = ewma(&mut source, &function, 6_010);
        assert!((next.rate.unwrap() - 10.0 * 0.999f64.powi(600)).abs() < 1e-9);
        assert_eq!(next.revision, 601);
        assert_eq!(
            source
                .snapshot(&function, trend, now)
                .estimate(now, now + seconds(10), now)
                .rate,
            Some(0.0)
        );
        assert_eq!(
            held.estimate(seconds(10), seconds(20), seconds(10)).rate,
            Some(10.0)
        );
    }

    #[test]
    fn reconciliation_preserves_unresolved_history_and_enforces_cardinality() {
        let first = generation("echo", 1);
        let overflow = generation("other", 2);
        let mut source = source(0.5, 1);
        source.reconcile(&[first.clone(), overflow.clone()], &[], 0);
        source.record(&first.function, first.id, seconds(1), seconds(1));
        source.record(&overflow.function, overflow.id, seconds(1), seconds(1));
        source.reconcile(&[], &["echo"], seconds(5));
        assert_eq!(ewma(&mut source, &first, 10).rate, Some(0.1));
        assert_eq!(ewma(&mut source, &overflow, 10).rate, None);
        source.reconcile(std::slice::from_ref(&overflow), &[], seconds(10));
        source.record(&overflow.function, overflow.id, seconds(11), seconds(11));
        assert_eq!(ewma(&mut source, &first, 20).rate, None);
        assert_eq!(ewma(&mut source, &overflow, 20).rate, Some(0.1));
    }
}
