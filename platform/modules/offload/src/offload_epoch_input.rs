//! Freeze validated calibration, registrations and forecast inputs for one solve.
//! The caller supplies detached catalog responses and provider capabilities.

use std::collections::BTreeMap;

use nanofaas_protocol::{ConcurrencyControlMode, ExecutionMode, FunctionResponse, RuntimeMode};

use crate::flow_units::{FlowUnits, Quantity};
use crate::offload_settings::{OneShotFunction, OneShotSettings, Snapshot};
use crate::offload_solver::{Function, LocalProblem, Model};
use crate::service_profiles::{
    CalibratedFunction, ProfileError, ServiceProfileStore, StoredProfile,
};
use nanofaas_core_api::scheduling::FunctionGeneration;
use std::sync::Arc;

/// Identity of the model selected when the caller captures the query window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForecastProvider {
    Ewma,
    Oracle,
    Holt,
    Ari,
    HoltWasm,
}

/// The caller distinguishes a known but unavailable estimate from missing input.
pub enum ForecastValue {
    Rate(f64),
    Fallback,
    Unavailable,
}

/// An already captured forecasting window. The caller owns model selection and
/// observations. Offload consumes exact Oracle segments and fences mixed revisions.
pub trait ForecastRead {
    fn duration_nanos(&self) -> Option<i128>;

    fn identity(&self) -> (&str, i128, i128);

    fn provider(&self) -> ForecastProvider;

    fn forecast(&self, generation: &FunctionGeneration) -> ForecastValue;

    /// Streams the segments of one complete observation; returns its publication revision.
    fn oracle_segments(
        &self,
        generation: &FunctionGeneration,
        visit: impl FnMut(f64, i128),
    ) -> Option<u64>;
}

pub struct ReplicaRegistration {
    pub function: FunctionResponse,
    pub generation: u64,
    pub physical_control: bool,
}

#[derive(Debug)]
pub struct PreparedEpoch {
    pub configuration_revision: i64,
    pub forecast_node: String,
    pub forecast_labels: (i128, i128),
    pub profile_revision: i64,
    pub profile_hash: String,
    pub forecast_provider: ForecastProvider,
    pub oracle_revision: Option<u64>,
    pub local_fallback: bool,
    /// Same deterministic function order as `problem.functions`.
    pub identities: Vec<PreparedFunctionIdentity>,
    pub problem: LocalProblem,
}

#[derive(Debug)]
pub struct PreparedFunctionIdentity {
    pub generation: FunctionGeneration,
    pub image_digest: String,
    pub forecast_rate: f64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum InputError {
    PeriodMismatch,
    Profile(ProfileError),
    MissingFunction(String),
    IncompatibleFunction(String),
    UnavailableForecast(String),
    OracleRevisionChanged,
    ForecastSourceUnavailable,
    Settings(crate::offload_settings::SettingsError),
    Grid(&'static str),
}

pub fn validate_calibration(
    settings: &OneShotSettings,
    profiles: &ServiceProfileStore,
    registered: &BTreeMap<&str, ReplicaRegistration>,
) -> Result<Arc<StoredProfile>, InputError> {
    let profile = profiles
        .compatible(
            &settings.profile_id,
            &settings.environment_fingerprint,
            settings.purpose,
            settings.allow_synthetic,
            settings.functions.keys().map(String::as_str),
        )
        .map_err(InputError::Profile)?;
    for measured in &profile.profile.functions {
        let name = &measured.function;
        let registration = registered
            .get(name.as_str())
            .ok_or_else(|| InputError::MissingFunction(name.clone()))?;
        if !matches_calibration(
            measured,
            settings,
            &settings.functions[name.as_str()],
            registration,
        ) {
            return Err(InputError::IncompatibleFunction(name.clone()));
        }
    }
    Ok(profile)
}

pub fn prepare(
    snapshot: &Snapshot,
    profiles: &ServiceProfileStore,
    forecasts: &impl ForecastRead,
    registered: &BTreeMap<&str, ReplicaRegistration>,
) -> Result<PreparedEpoch, InputError> {
    let settings = &snapshot.settings;
    if forecasts.duration_nanos() != Some(settings.period.as_nanos()) {
        return Err(InputError::PeriodMismatch);
    }
    let profile = validate_calibration(settings, profiles, registered)?;
    let grid = FlowUnits::new(settings.flow_quantum).map_err(InputError::Grid)?;
    let mut measurements: Vec<_> = profile.profile.functions.iter().collect();
    measurements.sort_unstable_by(|left, right| {
        left.function
            .encode_utf16()
            .cmp(right.function.encode_utf16())
    });
    let mut identities = Vec::with_capacity(measurements.len());
    let mut functions = Vec::with_capacity(measurements.len());
    let mut oracle_revision = None;
    let mut local_fallback = false;

    for measured in measurements {
        let name = &measured.function;
        let policy = &settings.functions[name.as_str()];
        let registration = &registered[name.as_str()];
        let generation = FunctionGeneration {
            function: name.clone(),
            id: registration.generation,
        };
        let prediction = predict(
            forecasts,
            &grid,
            &generation,
            measured.service_seconds,
            &mut oracle_revision,
        )?;
        let (quantity, forecast_rate) = match prediction {
            Some(prediction) => prediction,
            None => {
                local_fallback = true;
                (
                    grid.convert(0.0, measured.service_seconds, false)
                        .map_err(InputError::Grid)?,
                    0.0,
                )
            }
        };
        functions.push(Function {
            id: name.clone(),
            // FlowUnits fences this cast to the exactly representable integer range.
            load: quantity.units as f64,
            demand_seconds: quantity.solver_demand_seconds,
            utilization: policy.utilization,
            memory_mib: measured.memory_mib,
            alpha: policy.alpha,
            delta: policy.delta,
            gamma: policy.gamma,
            price: 0.0,
            fixed_local: 0.0,
            fixed_offload: 0.0,
            inbound: 0.0,
        });
        identities.push(PreparedFunctionIdentity {
            generation,
            image_digest: policy.image_digest.clone(),
            forecast_rate,
        });
    }
    let (forecast_node, start, end) = forecasts.identity();
    Ok(PreparedEpoch {
        configuration_revision: snapshot.revision,
        forecast_node: forecast_node.into(),
        forecast_labels: (start, end),
        profile_revision: profile.revision,
        profile_hash: profile.content_hash.clone(),
        forecast_provider: forecasts.provider(),
        oracle_revision,
        local_fallback,
        identities,
        problem: LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: settings.memory_capacity_mib,
            functions,
        },
    })
}

fn matches_calibration(
    profile: &CalibratedFunction,
    settings: &OneShotSettings,
    policy: &OneShotFunction,
    registered: &ReplicaRegistration,
) -> bool {
    let function = &registered.function;
    let Some(limits) = function
        .resources
        .as_ref()
        .and_then(|resources| resources.limits.as_ref())
    else {
        return false;
    };
    let Some(control) = function
        .scaling_config
        .as_ref()
        .and_then(|scaling| scaling.concurrency_control.as_ref())
    else {
        return false;
    };
    let runtime = match function.runtime_mode {
        Some(RuntimeMode::Http) => "HTTP",
        Some(RuntimeMode::Stdio) => "STDIO",
        Some(RuntimeMode::File) => "FILE",
        None => return false,
    };
    let max = settings.memory_capacity_mib / profile.memory_mib;
    i64::try_from(registered.generation) == Ok(policy.generation)
        && registered.generation > 0
        && function.name == profile.function
        && registered.physical_control
        && function.effective_execution_mode == ExecutionMode::Deployment
        && function.deployment_backend.as_deref() == Some(profile.backend.as_str())
        && profile.image_digest == policy.image_digest
        && (function.image == policy.image_digest
            || function
                .image
                .strip_suffix(policy.image_digest.as_str())
                .is_some_and(|repository| repository.ends_with('@')))
        && profile.input_hash == policy.input_hash
        && profile.runtime.eq_ignore_ascii_case(runtime)
        && limits.memory_mib.map(i64::from) == Some(profile.memory_mib)
        && limits.cpu.as_ref().and_then(serde_json::Number::as_f64) == Some(profile.cpu_quota)
        && profile.co_location.len() + 1 == settings.functions.len()
        && profile.co_location.iter().all(|other| {
            other != &profile.function && settings.functions.contains_key(other.as_str())
        })
        && max >= 1
        && profile.validity.min_replicas <= 1
        && i64::from(profile.validity.max_replicas) >= max
        && i64::from(function.concurrency) >= max
        && control.mode == Some(ConcurrencyControlMode::StaticPerPod)
        && control.target_in_flight_per_pod == Some(1)
        && function
            .env
            .get("NANOFAAS_MAX_CONCURRENT_HANDLERS")
            .map(String::as_str)
            == Some("1")
        && function
            .env
            .get("NANOFAAS_ONE_SHOT_PROFILE")
            .map(String::as_str)
            == Some("true")
}

fn predict(
    forecasts: &impl ForecastRead,
    grid: &FlowUnits,
    generation: &FunctionGeneration,
    demand_seconds: f64,
    oracle_revision: &mut Option<u64>,
) -> Result<Option<(Quantity, f64)>, InputError> {
    let unavailable = || InputError::UnavailableForecast(generation.function.clone());
    if forecasts.provider() != ForecastProvider::Oracle {
        let rate = match forecasts.forecast(generation) {
            ForecastValue::Rate(rate) => rate,
            ForecastValue::Fallback => return Ok(None),
            ForecastValue::Unavailable => return Err(unavailable()),
        };
        let quantity = grid
            .convert(rate, demand_seconds, false)
            .map_err(InputError::Grid)?;
        return Ok(Some((quantity, rate)));
    }
    let mut weighted = grid.oracle_grid();
    let revision = forecasts
        .oracle_segments(generation, |rate, nanos| weighted.record(rate, nanos))
        .ok_or_else(unavailable)?;
    if oracle_revision
        .replace(revision)
        .is_some_and(|previous| previous != revision)
    {
        return Err(InputError::OracleRevisionChanged);
    }
    let quantity = weighted.finish(demand_seconds).map_err(InputError::Grid)?;
    let rate = grid.grid_rate(quantity.units);
    if !rate.is_finite() {
        return Err(InputError::Grid(
            "oracle forecast is outside the rate range",
        ));
    }
    Ok(Some((quantity, rate)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offload_solver::{LocalReplicaSolver, SolveLimits, SolveStatus};

    #[test]
    fn flow_grid_preserves_normalized_welfare_and_physical_replicas() {
        let solver = LocalReplicaSolver::new(|| 0);
        let limits = SolveLimits::new(2_000_000, 64 * 1024 * 1024, i64::MAX).unwrap();
        let mut problem = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 1,
            functions: vec![Function {
                id: "f".into(),
                load: 3.0,
                demand_seconds: 0.1,
                utilization: 1.0,
                memory_mib: 1,
                alpha: 2.0,
                delta: 1.0,
                gamma: 0.1,
                price: 0.0,
                fixed_local: 0.0,
                fixed_offload: 0.0,
                inbound: 0.0,
            }],
        };
        let original = solver.solve(&problem, &limits);
        let grid = FlowUnits::new(0.5).unwrap();
        let quantity = grid.convert(3.0, 0.1, true).unwrap();
        problem.functions[0].load = quantity.units as f64;
        problem.functions[0].demand_seconds = quantity.solver_demand_seconds;
        let scaled = solver.solve(&problem, &limits);

        assert_eq!(original.status(), SolveStatus::Optimal);
        assert_eq!(scaled.status(), SolveStatus::Optimal);
        assert_eq!(original.replicas(), [1]);
        assert_eq!(scaled.replicas(), original.replicas());
        assert_eq!(scaled.objective(), original.objective());
        assert_eq!(scaled.local()[0] * 0.5, original.local()[0]);
    }

    #[test]
    fn an_oracle_update_between_queries_rejects_the_mixed_epoch() {
        use std::cell::Cell;

        struct OracleWindow(Cell<u64>);

        impl ForecastRead for OracleWindow {
            fn duration_nanos(&self) -> Option<i128> {
                Some(1_000_000_000)
            }

            fn identity(&self) -> (&str, i128, i128) {
                ("edge", 0, 1_000_000_000)
            }

            fn provider(&self) -> ForecastProvider {
                ForecastProvider::Oracle
            }

            fn forecast(&self, _: &FunctionGeneration) -> ForecastValue {
                panic!("Oracle forecasts are read as exact segments")
            }

            fn oracle_segments(
                &self,
                _: &FunctionGeneration,
                mut visit: impl FnMut(f64, i128),
            ) -> Option<u64> {
                visit(0.1, 1_000_000_000);
                Some(self.0.get())
            }
        }

        let window = OracleWindow(Cell::new(1));
        let grid = FlowUnits::new(0.1).unwrap();
        let function = FunctionGeneration::new("f", 1).unwrap();
        let mut revision = None;
        assert_eq!(
            predict(&window, &grid, &function, 1.0, &mut revision)
                .unwrap()
                .unwrap()
                .0
                .units,
            1
        );
        window.0.set(2);
        assert!(matches!(
            predict(&window, &grid, &function, 1.0, &mut revision),
            Err(InputError::OracleRevisionChanged)
        ));
    }
}
