//! Transaction boundary for arrival observations, source selection and Oracle
//! query snapshots. The control-plane lifecycle supplies registered generations
//! and schedules refreshes without holding a registry lock across this owner.

use std::sync::{Arc, Mutex};

use crate::execution_runtime_api::FunctionGeneration;
use crate::forecast_observations::{ForecastModel, ForecastObservations, ForecastSample};
use crate::forecast_oracle::OracleForecastStore;
#[cfg(feature = "forecasting")]
use crate::forecast_selection::ForecastSelection;

pub(crate) struct Forecasting {
    observations: Mutex<ForecastObservations>,
    oracle: Arc<OracleForecastStore>,
    epoch_nanos: fn() -> i128,
    #[cfg(feature = "forecasting-wasm")]
    wasm: Mutex<crate::forecasting_wasm::WasmHolt>,
    #[cfg(feature = "forecasting")]
    selection: Mutex<ForecastSelection>,
    #[cfg(all(feature = "forecasting", feature = "runtime-config"))]
    history: usize,
}

#[cfg(feature = "forecasting")]
impl Forecasting {
    pub(crate) fn new(config: &crate::config::ForecastingConfig) -> Result<Self, String> {
        use crate::forecast_observations::ForecastSettings;

        Self::with_clock(
            ForecastObservations::new(ForecastSettings {
                window: config.window,
                max_age: config.max_age,
                max_functions: config.max_functions,
                history: config.history,
                alpha: config.alpha,
            })
            .expect("validated forecast observations"),
            Arc::new(OracleForecastStore::new(config.max_age).expect("validated forecast max age")),
            || {
                let elapsed = std::time::SystemTime::UNIX_EPOCH.elapsed();
                match elapsed {
                    Ok(duration) => duration.as_nanos() as i128,
                    Err(error) => -(error.duration().as_nanos() as i128),
                }
            },
            config,
        )
    }

    fn selection(&self) -> ForecastSelection {
        *self
            .selection
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn selection_snapshot(&self) -> serde_json::Value {
        self.selection().snapshot()
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn validate_selection(
        &self,
        patch: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<ForecastSelection, Vec<String>> {
        self.selection().apply_patch(patch, self.history)
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn replace_selection(&self, selected: ForecastSelection) {
        *self
            .selection
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = selected;
    }

    pub(crate) fn window<'a>(
        &'a self,
        local_node: &'a str,
        node: &'a str,
        start: i128,
        end: i128,
    ) -> ForecastWindow<'a> {
        ForecastWindow {
            source: self,
            selected: self.selection(),
            local_node,
            node,
            start,
            end,
        }
    }
}

/// An epoch uses the same provider and model parameters for every query.
/// The snapshot carries no lock across storage access or model execution.
#[cfg(feature = "forecasting")]
pub(crate) struct ForecastWindow<'a> {
    source: &'a Forecasting,
    selected: ForecastSelection,
    local_node: &'a str,
    node: &'a str,
    start: i128,
    end: i128,
}

#[cfg(feature = "forecasting")]
impl ForecastWindow<'_> {
    fn oracle_query<'a>(
        &'a self,
        generation: &'a FunctionGeneration,
    ) -> Option<crate::forecast_oracle::OracleQuery<'a>> {
        crate::forecast_oracle::OracleQuery::new(
            self.node,
            &generation.function,
            generation.id,
            self.start,
            self.end,
        )
    }

    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn duration_nanos(&self) -> Option<i128> {
        self.end.checked_sub(self.start).filter(|nanos| *nanos > 0)
    }

    #[cfg(any(offload_one_shot, all(test, unix, offload_profiles)))]
    pub(crate) fn identity(&self) -> (&str, i128, i128) {
        (self.node, self.start, self.end)
    }

    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn provider(&self) -> crate::config::ForecastProvider {
        self.selected.provider
    }

    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn oracle_segments(
        &self,
        generation: &FunctionGeneration,
        visit: impl FnMut(f64, i128),
    ) -> Option<Result<(u64, i128), crate::forecast_oracle::OracleSnapshot>> {
        let query = self.oracle_query(generation)?;
        Some(
            self.source
                .oracle
                .visit_segments(&query, self.source.now(), visit),
        )
    }

    pub(crate) fn forecast(
        &self,
        generation: &FunctionGeneration,
    ) -> Option<crate::forecast_observations::ForecastEstimate> {
        use crate::config::ForecastProvider;
        use crate::forecast_model::TrendModel;
        use crate::forecast_observations::{ForecastEstimate, ForecastStatus};
        use crate::forecast_oracle::OracleStatus;

        let selected = self.selected;
        let Self {
            source,
            local_node,
            node,
            start,
            end,
            ..
        } = *self;
        let now = source.now();
        let query = self.oracle_query(generation)?;
        let model = match selected.provider {
            ForecastProvider::Oracle => {
                let value = source.oracle.forecast(&query, now);
                let status = match value.status {
                    OracleStatus::Available => ForecastStatus::Available,
                    OracleStatus::Missing => ForecastStatus::Missing,
                    OracleStatus::Stale => ForecastStatus::Stale,
                };
                return Some(ForecastEstimate {
                    status,
                    rate: value.rate,
                    revision: value.revision,
                    produced_at: value.produced_at,
                });
            }
            ForecastProvider::Ewma => ForecastModel::Ewma,
            ForecastProvider::Holt => ForecastModel::Trend(TrendModel::Holt(selected.holt)),
            #[cfg(feature = "forecasting-wasm")]
            ForecastProvider::HoltWasm => ForecastModel::Trend(TrendModel::Holt(selected.holt)),
            ForecastProvider::Ari => ForecastModel::Trend(TrendModel::Ari(selected.ari_order)),
        };
        if node != local_node {
            return Some(ForecastEstimate {
                status: ForecastStatus::Missing,
                rate: None,
                revision: 0,
                produced_at: None,
            });
        }
        let sample = source.sample(generation, model, now);
        let evaluated_at = source.now();
        #[cfg(feature = "forecasting-wasm")]
        if selected.provider == ForecastProvider::HoltWasm {
            return Some(sample.estimate_with(
                start,
                end,
                evaluated_at,
                |rates, _, window, from, until| {
                    crate::forecast_model::estimate_path(
                        rates,
                        window,
                        from,
                        until,
                        |rates, steps| {
                            source
                                .wasm
                                .lock()
                                .ok()?
                                .forecast(rates, steps, selected.holt)
                        },
                    )
                },
            ));
        }
        Some(sample.estimate(start, end, evaluated_at))
    }
}

impl Forecasting {
    pub(crate) fn with_clock(
        observations: ForecastObservations,
        oracle: Arc<OracleForecastStore>,
        epoch_nanos: fn() -> i128,
        #[cfg(feature = "forecasting")] config: &crate::config::ForecastingConfig,
    ) -> Result<Self, String> {
        Ok(Self {
            observations: Mutex::new(observations),
            oracle,
            epoch_nanos,
            #[cfg(feature = "forecasting-wasm")]
            wasm: Mutex::new(crate::forecasting_wasm::WasmHolt::new()?),
            #[cfg(feature = "forecasting")]
            selection: Mutex::new(ForecastSelection::from_config(config)),
            #[cfg(all(feature = "forecasting", feature = "runtime-config"))]
            history: config.history,
        })
    }

    pub(crate) fn oracle(&self) -> &Arc<OracleForecastStore> {
        &self.oracle
    }

    pub(crate) fn now(&self) -> i128 {
        (self.epoch_nanos)()
    }

    pub(crate) fn reconcile(&self, generations: &[FunctionGeneration], now: i128) {
        self.observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .reconcile(generations, &[], now);
    }

    pub(crate) fn record(&self, name: &str, generation: u64) {
        let now = self.now();
        self.observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .record(name, generation, now, now);
    }

    pub(crate) fn sample(
        &self,
        generation: &FunctionGeneration,
        model: ForecastModel,
        now: i128,
    ) -> ForecastSample {
        self.observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .snapshot(generation, model, now)
    }
}

#[cfg(all(test, feature = "forecasting", feature = "runtime-config"))]
mod tests {
    use super::*;
    use crate::config::ForecastingConfig;
    use crate::forecast_observations::ForecastSettings;
    use crate::forecast_oracle::{OracleEntry, OracleTrace};
    use serde_json::json;
    use std::time::Duration;

    const SECOND: i128 = 1_000_000_000;

    mod concurrent_queries {
        use super::*;
        use crate::config::ForecastProvider;
        use crate::forecast_observations::ForecastStatus;
        use std::{cell::Cell, cell::RefCell, sync::mpsc, thread};

        const WAIT: Duration = Duration::from_secs(3);

        struct ClockPause {
            reads_before_pause: usize,
            paused: mpsc::Sender<()>,
            resume: mpsc::Receiver<()>,
        }

        thread_local! {
            static NOW: Cell<i128> = const { Cell::new(4 * SECOND) };
            static PAUSE: RefCell<Option<ClockPause>> = const { RefCell::new(None) };
        }

        fn clock() -> i128 {
            let pause = PAUSE.with(|slot| {
                let mut slot = slot.borrow_mut();
                let pause = slot.as_mut()?;
                if pause.reads_before_pause == 0 {
                    slot.take()
                } else {
                    pause.reads_before_pause -= 1;
                    None
                }
            });
            if let Some(pause) = pause {
                pause.paused.send(()).unwrap();
                pause.resume.recv_timeout(WAIT).expect("forecast resumes");
            }
            NOW.get()
        }

        fn ramp(generations: &[FunctionGeneration]) -> Forecasting {
            let config = ForecastingConfig {
                enabled: true,
                node_id: "edge".into(),
                provider: ForecastProvider::Ari,
                window: Duration::from_secs(1),
                max_age: Duration::from_secs(60),
                history: 512,
                ari_order: 1,
                ..ForecastingConfig::default()
            };
            let mut observations = ForecastObservations::new(ForecastSettings {
                window: config.window,
                max_age: config.max_age,
                max_functions: config.max_functions,
                history: config.history,
                alpha: config.alpha,
            })
            .unwrap();
            observations.reconcile(generations, &[], 0);
            for index in 0..4 {
                let at = index * SECOND;
                for _ in 0..=index {
                    observations.record("f", 1, at, at);
                }
            }
            Forecasting::with_clock(
                observations,
                Arc::new(OracleForecastStore::new(config.max_age).unwrap()),
                clock,
                &config,
            )
            .unwrap()
        }

        fn change(service: &Forecasting, values: serde_json::Value) {
            let next = service
                .validate_selection(values.as_object().unwrap())
                .unwrap();
            service.replace_selection(next);
        }

        #[test]
        fn in_flight_query_keeps_ari_order_one_across_each_provider_switch() {
            let generation = FunctionGeneration::new("f", 1).unwrap();
            for (provider, id, expected) in [
                (ForecastProvider::Oracle, "oracle", None),
                (ForecastProvider::Ewma, "ewma", Some(3.125)),
                (ForecastProvider::Ari, "ari", Some(4.0)),
            ] {
                let service = ramp(std::slice::from_ref(&generation));
                let query = || service.window("edge", "edge", 4 * SECOND, 5 * SECOND);
                thread::scope(|scope| {
                    let (paused, waiting) = mpsc::channel();
                    let (release, resume) = mpsc::channel();
                    let generation = &generation;
                    let query = &query;
                    let old = scope.spawn(move || {
                        // The first clock read occurs after selection, before observation.
                        PAUSE.replace(Some(ClockPause {
                            reads_before_pause: 0,
                            paused,
                            resume,
                        }));
                        query().forecast(generation).unwrap()
                    });
                    waiting.recv_timeout(WAIT).expect("query captured ARI(1)");
                    change(&service, json!({"provider":id,"ariOrder":64}));
                    let current = query();
                    assert_eq!(current.provider(), provider);
                    assert_eq!(current.forecast(generation).unwrap().rate, expected);
                    release.send(()).unwrap();
                    let estimate = old.join().unwrap();
                    assert_eq!(estimate.status, ForecastStatus::Available);
                    let rate = estimate.rate.unwrap();
                    assert!((rate - 5.0).abs() < 1e-6, "ARI(1) projected {rate}");
                });
            }
        }

        #[test]
        fn arrivals_during_a_detached_ari_forecast_are_visible_only_to_later_queries() {
            let first = FunctionGeneration::new("f", 1).unwrap();
            let other = FunctionGeneration::new("g", 1).unwrap();
            let service = ramp(&[first.clone(), other.clone()]);
            thread::scope(|scope| {
                let (paused, waiting) = mpsc::channel();
                let (release, resume) = mpsc::channel();
                let (service, first, other) = (&service, &first, &other);
                let old = scope.spawn(move || {
                    // The second clock read occurs after detaching history, before ARI.
                    PAUSE.replace(Some(ClockPause {
                        reads_before_pause: 1,
                        paused,
                        resume,
                    }));
                    service
                        .window("edge", "edge", 4 * SECOND, 5 * SECOND)
                        .forecast(first)
                        .unwrap()
                });
                waiting
                    .recv_timeout(WAIT)
                    .expect("query detached its observations");
                let (recorded, arrival_done) = mpsc::channel();
                scope.spawn(move || {
                    NOW.set(4 * SECOND + SECOND / 2);
                    for generation in [first, other] {
                        service.record(&generation.function, generation.id);
                    }
                    recorded.send(()).unwrap();
                });
                arrival_done
                    .recv_timeout(WAIT)
                    .expect("arrivals complete while old query waits");
                NOW.set(5 * SECOND);
                let next_window = || service.window("edge", "edge", 5 * SECOND, 6 * SECOND);
                change(
                    service,
                    json!({"provider":"holt","holtLevel":1.0,"holtTrend":1.0,"holtDamping":1.0}),
                );
                let next = next_window();
                let latest = next.forecast(first).unwrap();
                assert_eq!(next.provider(), ForecastProvider::Holt);
                assert_eq!((latest.revision, latest.rate), (5, Some(0.0)));
                assert_eq!(next.forecast(other).unwrap().rate, Some(1.0));

                release.send(()).unwrap();
                let original = old.join().unwrap();
                assert_eq!(original.status, ForecastStatus::Available);
                let rate = original.rate.unwrap();
                assert!((rate - 5.0).abs() < 1e-6, "original ARI projected {rate}");
                assert_eq!(
                    (original.revision, original.produced_at),
                    (4, Some(4 * SECOND))
                );

                change(service, json!({"provider":"ari","ariOrder":64}));
                for generation in [first, other] {
                    assert_eq!(next_window().forecast(generation).unwrap().rate, Some(1.0));
                }
            });
            NOW.set(4 * SECOND);
        }
    }

    #[cfg(feature = "forecasting-wasm")]
    fn wasm_service(window: Duration, clock: fn() -> i128) -> Forecasting {
        let config = ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            provider: crate::config::ForecastProvider::HoltWasm,
            window,
            max_age: Duration::from_secs(3),
            holt_level: 1.0,
            holt_trend: 1.0,
            holt_damping: 1.0,
            ..ForecastingConfig::default()
        };
        Forecasting::with_clock(
            ForecastObservations::new(ForecastSettings {
                window,
                max_age: config.max_age,
                max_functions: config.max_functions,
                history: config.history,
                alpha: config.alpha,
            })
            .unwrap(),
            Arc::new(OracleForecastStore::new(config.max_age).unwrap()),
            clock,
            &config,
        )
        .unwrap()
    }

    #[cfg(feature = "forecasting-wasm")]
    fn record_first_arrival(service: &Forecasting, generation: &FunctionGeneration) {
        service.reconcile(std::slice::from_ref(generation), 0);
        service
            .observations
            .lock()
            .unwrap()
            .record(&generation.function, generation.id, 0, 0);
    }

    #[cfg(feature = "forecasting-wasm")]
    #[test]
    fn wasm_forecast_is_missing_for_empty_or_nonmatching_observations_and_guest_traps() {
        use crate::forecast_observations::ForecastStatus::{Available, Missing};

        let service = wasm_service(Duration::from_secs(1), || SECOND);
        let generation = FunctionGeneration::new("f", 1).unwrap();
        let other_generation = FunctionGeneration::new("f", 2).unwrap();
        let window = service.window("edge", "edge", SECOND, 3 * SECOND);
        assert_eq!(window.provider(), crate::config::ForecastProvider::HoltWasm);
        let read = || window.forecast(&generation).unwrap();
        let empty = read();
        assert_eq!(
            (empty.status, empty.rate, empty.revision, empty.produced_at),
            (Missing, None, 0, None)
        );

        record_first_arrival(&service, &generation);
        let before = read();
        assert_eq!(
            (
                &before.status,
                before.rate,
                before.revision,
                before.produced_at
            ),
            (&Available, Some(1.0), 1, Some(SECOND))
        );
        for unknown in [
            service
                .window("edge", "other", SECOND, 3 * SECOND)
                .forecast(&generation)
                .unwrap(),
            window.forecast(&other_generation).unwrap(),
        ] {
            assert_eq!(
                (unknown.status, unknown.rate, unknown.revision),
                (Missing, None, 0)
            );
        }

        let good = std::mem::replace(
            &mut *service.wasm.lock().unwrap(),
            crate::forecasting_wasm::trapping_guest(),
        );
        let failed = read();
        assert_eq!(
            (
                failed.status,
                failed.rate,
                failed.revision,
                failed.produced_at
            ),
            (Missing, None, before.revision, None)
        );
        {
            let mut guest = service.wasm.lock().unwrap();
            assert!(crate::forecasting_wasm::trap_marker_written(&guest));
            *guest = good;
        }
        let recovered = read();
        assert_eq!(
            (
                &recovered.status,
                recovered.rate,
                recovered.revision,
                recovered.produced_at
            ),
            (
                &before.status,
                before.rate,
                before.revision,
                before.produced_at
            )
        );

        service.reconcile(std::slice::from_ref(&other_generation), SECOND);
        assert_eq!(read().status, Missing);
        assert_eq!(window.forecast(&other_generation).unwrap().status, Missing);
    }

    #[cfg(feature = "forecasting-wasm")]
    #[test]
    fn wasm_preserves_stale_zero_as_a_forecast_value() {
        use crate::forecast_observations::ForecastStatus::Stale;
        let service = wasm_service(Duration::from_secs(10), || 24 * SECOND);
        let generation = FunctionGeneration::new("f", 1).unwrap();
        record_first_arrival(&service, &generation);
        let result = service
            .window("edge", "edge", 20 * SECOND, 30 * SECOND)
            .forecast(&generation)
            .unwrap();
        assert_eq!(
            (
                result.status,
                result.rate,
                result.revision,
                result.produced_at
            ),
            (Stale, Some(0.0), 2, Some(20 * SECOND))
        );
    }

    #[cfg(feature = "forecasting-wasm")]
    #[test]
    fn wasm_forecast_weights_partial_windows_and_holds_the_capped_tail() {
        use crate::forecast_observations::ForecastStatus::Available;

        let service = wasm_service(Duration::from_secs(1), || 2 * SECOND);
        let generation = FunctionGeneration::new("f", 1).unwrap();
        record_first_arrival(&service, &generation);
        for _ in 0..2 {
            service
                .observations
                .lock()
                .unwrap()
                .record("f", 1, SECOND, SECOND);
        }
        let start = 2 * SECOND + SECOND / 2;
        // Holt with unit weights on [1, 2] predicts the arithmetic progression
        // [3, 4, ...]. Each half-open window carries its step's constant rate.
        for (end, expected) in [
            (3 * SECOND + SECOND / 4, (0.5 * 3.0 + 0.25 * 4.0) / 0.75),
            (
                9_002 * SECOND,
                (0.5 * 3.0 + (4.0 + 4097.0) * 4094.0 / 2.0 + 4098.0 * 4905.0) / 8999.5,
            ),
        ] {
            let estimate = service
                .window("edge", "edge", start, end)
                .forecast(&generation)
                .unwrap();
            assert_eq!(estimate.status, Available);
            assert_eq!(
                (estimate.revision, estimate.produced_at),
                (2, Some(2 * SECOND))
            );
            let actual = estimate.rate.unwrap();
            assert!(
                (actual - expected).abs() <= 1e-9,
                "guest {actual}, expected {expected}"
            );
        }
    }

    #[cfg(feature = "forecasting-wasm")]
    #[test]
    fn waiting_for_the_wasm_guest_does_not_block_recording_arrivals() {
        use std::{cell::RefCell, sync::mpsc, thread};

        thread_local! {
            static SNAPSHOT_SIGNAL: RefCell<Option<(bool, mpsc::Sender<()>)>> =
                const { RefCell::new(None) };
        }
        fn clock() -> i128 {
            SNAPSHOT_SIGNAL.with(|signal| {
                let mut signal = signal.borrow_mut();
                match signal.as_mut() {
                    Some((skip_first, _)) if *skip_first => *skip_first = false,
                    Some(_) => signal.take().unwrap().1.send(()).unwrap(),
                    None => {}
                }
            });
            SECOND
        }
        let service = wasm_service(Duration::from_secs(1), clock);
        let generation = FunctionGeneration::new("f", 1).unwrap();
        record_first_arrival(&service, &generation);
        let window = service.window("edge", "edge", SECOND, 2 * SECOND);
        let wait = Duration::from_secs(3);
        thread::scope(|scope| {
            let guest = service.wasm.lock().unwrap();
            let (after_snapshot, snapshot_ready) = mpsc::channel();
            let (forecast_done, result) = mpsc::channel();
            let (window, generation) = (&window, &generation);
            scope.spawn(move || {
                // ForecastWindow reads the clock once before the owned snapshot
                // and once after it, before attempting to lock the guest.
                SNAPSHOT_SIGNAL.with(|signal| *signal.borrow_mut() = Some((true, after_snapshot)));
                forecast_done
                    .send(window.forecast(generation).unwrap())
                    .unwrap();
            });
            let snapshot_ready = snapshot_ready.recv_timeout(wait);
            let (recorded, arrival_done) = mpsc::channel();
            let service = &service;
            scope.spawn(move || {
                service.record(&generation.function, generation.id);
                recorded.send(()).unwrap();
            });
            let arrival_done = arrival_done.recv_timeout(wait);
            let before_release = result.try_recv();
            drop(guest);

            snapshot_ready.expect("forecast obtained its owned observation snapshot");
            arrival_done.expect("arrival completed while the guest was locked");
            assert!(matches!(before_release, Err(mpsc::TryRecvError::Empty)));
            let estimate = result.recv_timeout(wait).unwrap();
            assert_eq!((estimate.revision, estimate.rate), (1, Some(1.0)));
        });
        let latest = service
            .sample(&generation, ForecastModel::Ewma, 2 * SECOND)
            .estimate(2 * SECOND, 3 * SECOND, 2 * SECOND);
        assert_eq!((latest.revision, latest.rate), (2, Some(1.0)));
    }

    #[cfg(feature = "forecasting-wasm")]
    #[test]
    fn concurrent_wasm_forecasts_on_one_service_keep_each_functions_result() {
        use crate::config::ForecastProvider;
        use crate::forecast_observations::ForecastStatus;
        use std::{sync::Barrier, thread};

        const WINDOW: i128 = 1_000_000_000;
        const WORKERS: usize = 4;
        let config = ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            provider: ForecastProvider::HoltWasm,
            window: Duration::from_secs(1),
            max_age: Duration::from_secs(30),
            max_functions: 40,
            ..ForecastingConfig::default()
        };
        let service = Forecasting::with_clock(
            ForecastObservations::new(ForecastSettings {
                window: config.window,
                max_age: config.max_age,
                max_functions: config.max_functions,
                history: config.history,
                alpha: config.alpha,
            })
            .unwrap(),
            Arc::new(OracleForecastStore::new(config.max_age).unwrap()),
            || WINDOW,
            &config,
        )
        .unwrap();
        let generations: Vec<_> = (1..=40)
            .map(|rate| FunctionGeneration::new(format!("f-{rate}"), 1).unwrap())
            .collect();
        service.reconcile(&generations, 0);
        {
            let mut observations = service.observations.lock().unwrap();
            for (index, generation) in generations.iter().enumerate() {
                for _ in 0..=index {
                    observations.record(&generation.function, generation.id, 0, 0);
                }
            }
        }

        let barrier = Barrier::new(WORKERS);
        let window = service.window("edge", "edge", WINDOW, 61 * WINDOW);
        assert_eq!(window.provider(), ForecastProvider::HoltWasm);
        thread::scope(|scope| {
            for worker in 0..WORKERS {
                let (barrier, window, generations) = (&barrier, &window, &generations);
                scope.spawn(move || {
                    barrier.wait();
                    for (index, generation) in
                        generations.iter().enumerate().skip(worker).step_by(WORKERS)
                    {
                        let result = window.forecast(generation).unwrap();
                        assert_eq!(result.status, ForecastStatus::Available);
                        assert_eq!(result.rate, Some((index + 1) as f64));
                    }
                });
            }
        });
    }

    #[tokio::test]
    async fn runtime_config_switches_native_forecasts_and_restores_the_original_selection() {
        use crate::config::{Config, ForecastProvider};
        use crate::forecast_observations::ForecastStatus;
        use crate::runtime_config::{RuntimeConfig, routes};
        use axum::body::Body;
        use axum::http::{Request, StatusCode, header::CONTENT_TYPE};
        use http_body_util::BodyExt;
        use serde_json::Value;
        use tower::ServiceExt;

        const WINDOW: i128 = 10_000_000_000;
        const START: i128 = 8 * WINDOW;
        const NAMESPACE: &str = "/v1/admin/runtime-config/forecasting";

        let config = ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            provider: ForecastProvider::Holt,
            window: Duration::from_secs(10),
            max_age: Duration::from_secs(60),
            history: 16,
            holt_trend: 0.2,
            ari_order: 3,
            ..ForecastingConfig::default()
        };
        let mut observations = ForecastObservations::new(ForecastSettings {
            window: config.window,
            max_age: config.max_age,
            max_functions: config.max_functions,
            history: config.history,
            alpha: config.alpha,
        })
        .unwrap();
        let generation = FunctionGeneration::new("f", 1).unwrap();
        observations.reconcile(std::slice::from_ref(&generation), &[], 0);
        for (index, rate) in [1, 2, 4, 3, 5, 6, 8, 7].into_iter().enumerate() {
            let arrival = index as i128 * WINDOW;
            for _ in 0..rate * 10 {
                observations.record("f", generation.id, arrival, arrival);
            }
        }
        let service = Arc::new(
            Forecasting::with_clock(
                observations,
                Arc::new(OracleForecastStore::new(config.max_age).unwrap()),
                || START,
                &config,
            )
            .unwrap(),
        );
        let state = crate::AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let runtime = RuntimeConfig::start(
            Arc::clone(state.invocation()),
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            Arc::clone(state.queue()),
            Some(Arc::clone(&service)),
        );
        let admin = routes::<()>(Arc::clone(&runtime), 4096);
        let request = |method, body: Value| {
            let admin = admin.clone();
            async move {
                let response = admin
                    .oneshot(
                        Request::builder()
                            .method(method)
                            .uri(NAMESPACE)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Body::from(body.to_string()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                serde_json::from_slice::<Value>(&bytes).unwrap()
            }
        };
        let original = request("GET", Value::Null).await;
        assert_eq!(original["provider"], "holt");
        assert_eq!(original["holtTrend"], 0.2);
        assert_eq!(original["ariOrder"], 3);

        let window = || service.window("edge", "edge", START, START + 2 * WINDOW);
        let expected =
            include_str!("../../../tools/java-oracles/forecasting-native-models/selection.tsv");
        let assert_rate = |window: &ForecastWindow<'_>, provider, case| {
            let oracle = expected
                .lines()
                .filter_map(|line| line.split_once('\t'))
                .find_map(|(name, rate)| (name == case).then_some(rate))
                .unwrap_or_else(|| panic!("missing Java oracle {case}"));
            let estimate = window.forecast(&generation).unwrap();
            assert_eq!(window.provider(), provider);
            assert_eq!(estimate.status, ForecastStatus::Available);
            assert_eq!(estimate.rate, Some(oracle.parse().unwrap()), "{case}");
        };
        let held = window();
        assert_rate(&held, ForecastProvider::Holt, "holt_0.2");

        let mut restore = original.clone();
        let restore = restore.as_object_mut().unwrap();
        restore.remove("available");
        restore.remove("persistence");
        for (index, (values, provider, case)) in [
            (json!({"provider":"ari"}), ForecastProvider::Ari, "ari_3"),
            (json!({"provider":"ewma"}), ForecastProvider::Ewma, "ewma"),
            (
                json!({"provider":"ari","ariOrder":3}),
                ForecastProvider::Ari,
                "ari_3",
            ),
            (
                json!({"provider":"holt","holtTrend":0.1}),
                ForecastProvider::Holt,
                "holt_0.1",
            ),
            (
                Value::Object(std::mem::take(restore)),
                ForecastProvider::Holt,
                "holt_0.2",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let updated = request("PATCH", json!({"expectedRevision":index,"values":values})).await;
            assert_eq!(updated["revision"], index + 1);
            assert_rate(&window(), provider, case);
            assert_rate(&held, ForecastProvider::Holt, "holt_0.2");
        }
        assert_eq!(request("GET", Value::Null).await, original);
        runtime.join_shutdown().await.unwrap();
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }

    #[test]
    fn switching_from_holt_to_ari_reuses_the_same_closed_windows() {
        use crate::config::ForecastProvider;
        use crate::forecast_observations::ForecastStatus;
        use std::cell::Cell;

        thread_local! {
            static NOW: Cell<i128> = const { Cell::new(0) };
        }
        let config = ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            provider: ForecastProvider::Holt,
            window: Duration::from_secs(10),
            max_age: Duration::from_secs(30),
            holt_level: 1.0,
            holt_trend: 1.0,
            holt_damping: 1.0,
            ari_order: 1,
            ..ForecastingConfig::default()
        };
        let forecast = Forecasting::with_clock(
            ForecastObservations::new(ForecastSettings {
                window: config.window,
                max_age: config.max_age,
                max_functions: config.max_functions,
                history: config.history,
                alpha: config.alpha,
            })
            .unwrap(),
            Arc::new(OracleForecastStore::new(config.max_age).unwrap()),
            || NOW.get(),
            &config,
        )
        .unwrap();
        let generation = FunctionGeneration::new("f", 1).unwrap();
        forecast.reconcile(std::slice::from_ref(&generation), 0);
        for i in 0..4 {
            NOW.set(i * 10 * SECOND);
            for _ in 0..(i + 1) * 10 {
                forecast.record("f", 1);
            }
        }
        NOW.set(40 * SECOND);

        let query = || forecast.window("edge", "edge", 40 * SECOND, 50 * SECOND);
        let holt = query();
        assert_eq!(holt.provider(), ForecastProvider::Holt);
        assert_eq!(
            holt.forecast(&generation).unwrap().status,
            ForecastStatus::Available
        );
        let patch = json!({"provider":"ari"});
        let selection = forecast
            .validate_selection(patch.as_object().unwrap())
            .unwrap();
        forecast.replace_selection(selection);

        let ari = query();
        assert_eq!(ari.provider(), ForecastProvider::Ari);
        assert_eq!(holt.provider(), ForecastProvider::Holt);
        let prediction = ari.forecast(&generation).unwrap();
        assert_eq!(prediction.status, ForecastStatus::Available);
        assert!((prediction.rate.unwrap() - 5.0).abs() < 1e-6);
    }

    #[test]
    fn switching_between_oracle_and_native_sources_retains_observed_arrivals() {
        let config = ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            window: Duration::from_secs(10),
            max_age: Duration::from_secs(30),
            ..ForecastingConfig::default()
        };
        let observed_start = 10_000_000_000;
        let observed_end = 20_000_000_000;
        let forecast_end = 30_000_000_000;
        let oracle = Arc::new(OracleForecastStore::new(config.max_age).unwrap());
        let forecast = Forecasting::with_clock(
            ForecastObservations::new(ForecastSettings {
                window: config.window,
                max_age: config.max_age,
                max_functions: config.max_functions,
                history: config.history,
                alpha: config.alpha,
            })
            .unwrap(),
            Arc::clone(&oracle),
            || 20_000_000_000,
            &config,
        )
        .unwrap();
        let generation = FunctionGeneration::new("f", 1).unwrap();
        forecast.reconcile(std::slice::from_ref(&generation), observed_start);
        forecast
            .observations
            .lock()
            .unwrap()
            .record("f", 1, observed_start, observed_start);
        oracle
            .replace(
                0,
                OracleTrace {
                    schema_version: 1,
                    node_id: "edge".into(),
                    revision: 1,
                    provider: "oracle".into(),
                    produced_at: observed_end,
                    entries: vec![OracleEntry {
                        function: "f".into(),
                        generation: 1,
                        start: observed_end,
                        end: forecast_end,
                        rate: 9.0,
                        unit: "requests/s".into(),
                    }],
                },
            )
            .unwrap();
        let query = || {
            forecast
                .window("edge", "edge", observed_end, forecast_end)
                .forecast(&generation)
                .unwrap()
        };
        let switch = |provider| {
            let patch = json!({"provider":provider});
            let next = forecast
                .validate_selection(patch.as_object().unwrap())
                .unwrap();
            forecast.replace_selection(next);
        };

        let saved = forecast.window("edge", "edge", observed_end, forecast_end);
        let earlier = query();
        assert_eq!(earlier.rate, Some(0.1));
        switch("oracle");
        assert_eq!(query().rate, Some(9.0));
        assert_eq!(saved.forecast(&generation).unwrap().rate, Some(0.1));
        switch("ewma");
        assert_eq!(query().rate, Some(0.1));
        assert_eq!(earlier.rate, Some(0.1));
        #[cfg(feature = "forecasting-wasm")]
        {
            switch("holt");
            let native = query();
            switch("holt_wasm");
            let wasm = query();
            assert_eq!(wasm.rate, Some(0.1));
            assert_eq!(wasm.rate, native.rate);
            assert_eq!(wasm.status, native.status);
            assert_eq!(wasm.revision, native.revision);
            assert_eq!(wasm.produced_at, native.produced_at);
            assert_eq!(
                forecast
                    .window("edge", "edge", observed_end, forecast_end)
                    .provider(),
                crate::config::ForecastProvider::HoltWasm
            );
        }
    }
}
