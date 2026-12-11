//! Freeze validated calibration, registrations and forecast inputs for one solve.
//! The caller supplies detached catalog responses and provider capabilities.

use std::collections::BTreeMap;

use nanofaas_protocol::{ConcurrencyControlMode, ExecutionMode, FunctionResponse, RuntimeMode};

use crate::config::ForecastProvider;
use crate::execution_runtime_api::FunctionGeneration;
use crate::flow_units::{FlowUnits, Quantity};
use crate::forecast_observations::ForecastStatus;
use crate::forecasting::ForecastWindow;
use crate::offload_settings::{OneShotFunction, OneShotSettings, Snapshot};
use crate::offload_solver::{Function, LocalProblem, Model};
use crate::service_profiles::{
    CalibratedFunction, ProfileError, ServiceProfileStore, StoredProfile,
};
use std::sync::Arc;

pub(crate) struct ReplicaRegistration {
    pub(crate) function: FunctionResponse,
    pub(crate) generation: u64,
    pub(crate) physical_control: bool,
}

#[derive(Debug)]
pub(crate) struct PreparedEpoch {
    pub(crate) configuration_revision: i64,
    #[cfg(all(unix, offload_profiles))]
    pub(crate) forecast_node: String,
    #[cfg(all(unix, offload_profiles))]
    pub(crate) forecast_labels: (i128, i128),
    pub(crate) profile_revision: i64,
    pub(crate) profile_hash: String,
    pub(crate) forecast_provider: ForecastProvider,
    pub(crate) oracle_revision: Option<u64>,
    pub(crate) local_fallback: bool,
    /// Same deterministic function order as `problem.functions`.
    pub(crate) identities: Vec<PreparedFunctionIdentity>,
    pub(crate) problem: LocalProblem,
}

#[derive(Debug)]
pub(crate) struct PreparedFunctionIdentity {
    pub(crate) generation: FunctionGeneration,
    pub(crate) image_digest: String,
    pub(crate) forecast_rate: f64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InputError {
    PeriodMismatch,
    Profile(ProfileError),
    MissingFunction(String),
    IncompatibleFunction(String),
    UnavailableForecast(String),
    OracleRevisionChanged,
    #[cfg(all(unix, offload_profiles))]
    ForecastSourceUnavailable,
    #[cfg(all(unix, offload_profiles))]
    Settings(crate::offload_settings::SettingsError),
    Grid(&'static str),
}

pub(crate) fn validate_calibration(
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

pub(crate) fn prepare(
    snapshot: &Snapshot,
    profiles: &ServiceProfileStore,
    forecasts: &ForecastWindow<'_>,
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
    #[cfg(all(unix, offload_profiles))]
    let (forecast_node, start, end) = forecasts.identity();
    Ok(PreparedEpoch {
        configuration_revision: snapshot.revision,
        #[cfg(all(unix, offload_profiles))]
        forecast_node: forecast_node.into(),
        #[cfg(all(unix, offload_profiles))]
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
    forecasts: &ForecastWindow<'_>,
    grid: &FlowUnits,
    generation: &FunctionGeneration,
    demand_seconds: f64,
    oracle_revision: &mut Option<u64>,
) -> Result<Option<(Quantity, f64)>, InputError> {
    let unavailable = || InputError::UnavailableForecast(generation.function.clone());
    if forecasts.provider() != ForecastProvider::Oracle {
        let snapshot = forecasts.forecast(generation).ok_or_else(unavailable)?;
        if snapshot.status != ForecastStatus::Available {
            return Ok(None);
        }
        let rate = snapshot.rate.ok_or_else(unavailable)?;
        let quantity = grid
            .convert(rate, demand_seconds, false)
            .map_err(InputError::Grid)?;
        return Ok(Some((quantity, rate)));
    }
    let mut weighted = grid.oracle_grid();
    let (revision, _) = forecasts
        .oracle_segments(generation, |rate, nanos| weighted.record(rate, nanos))
        .ok_or_else(unavailable)?
        .map_err(|_| unavailable())?;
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
    use crate::config::ForecastingConfig;
    use crate::forecast_oracle::{OracleEntry, OracleTrace};
    use crate::forecasting::Forecasting;
    use crate::offload_solver::{LocalReplicaSolver, SolveLimits, SolveStatus};
    use crate::resolve::resolve;
    use nanofaas_protocol::FunctionSpec;
    use std::time::Duration;

    const SECOND: i128 = 1_000_000_000;
    const IMAGE: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const PROFILE: &str =
        include_str!("../../../tools/java-oracles/one-shot-service-profiles/profile.json");
    const PROFILE_HASH: &str =
        "sha256:1e312b4da225159a647c6d47705a492480f016c6e8018dc19a503018e6ac4003";

    fn deployed() -> (FunctionResponse, u64) {
        let spec: FunctionSpec = serde_json::from_value(serde_json::json!({
            "name": "f", "image": format!("runner@{IMAGE}"), "executionMode": "DEPLOYMENT",
            "runtimeMode": "HTTP", "concurrency": 8, "timeoutMs": 1000,
            "env": {"NANOFAAS_MAX_CONCURRENT_HANDLERS": "1", "NANOFAAS_ONE_SHOT_PROFILE": "true"},
            "resources": {"limits": {"cpu": 1, "memoryMiB": 1}},
            "scalingConfig": {"concurrencyControl": {"mode": "STATIC_PER_POD", "targetInFlightPerPod": 1}}
        })).unwrap();
        let spec = resolve(
            spec,
            crate::config::FunctionDefaults::default(),
            Duration::from_secs(60),
        )
        .unwrap();
        let mut metadata =
            crate::catalog::DeploymentMetadata::non_managed(Some(ExecutionMode::Deployment), None);
        metadata.deployment_backend = Some("local".into());
        let mut registry = crate::registry::Registry::default();
        let response = registry
            .register_entry(
                crate::catalog::CatalogEntry::new(spec.to_function_spec(), Some(metadata)),
                10,
                64 * 1024,
            )
            .unwrap();
        (response, registry.generation("f").unwrap())
    }

    fn calibrated_settings(generation: u64) -> OneShotSettings {
        let mut body: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap();
        body["period"] = "PT2S".into();
        body["leadTime"] = "PT1S".into();
        body["preparationBudget"] = "PT0.5S".into();
        body["memoryCapacityMiB"] = 8.into();
        body["flowQuantum"] = 0.1.into();
        body["functions"]["f"]["generation"] = generation.into();
        body["functions"]["f"]["utilization"] = 1.0.into();
        body["functions"]["f"]["alpha"] = 2.0.into();
        body["functions"]["f"]["delta"] = 1.0.into();
        OneShotSettings::decode(&serde_json::to_vec(&body).unwrap()).unwrap()
    }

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
    fn complete_epoch_uses_exact_oracle_weights_and_reaches_the_solver() {
        let (registered, generation) = deployed();
        let configurations = crate::offload_settings::OneShotConfigurationStore::default();
        let settings = configurations
            .replace(0, calibrated_settings(generation), true, true)
            .unwrap();
        let profile = ServiceProfileStore::default();
        profile
            .replace("profile", 0, PROFILE_HASH, PROFILE.as_bytes())
            .unwrap();
        let forecast = Forecasting::new(&ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            provider: ForecastProvider::Oracle,
            max_age: Duration::from_secs(60),
            window: Duration::from_secs(1),
            ..Default::default()
        })
        .unwrap();
        let start = forecast.now();
        let row = |from, until, rate| OracleEntry {
            function: "f".into(),
            generation,
            start: from,
            end: until,
            rate,
            unit: "requests/s".into(),
        };
        forecast
            .oracle()
            .replace(
                0,
                OracleTrace {
                    schema_version: 1,
                    node_id: "edge".into(),
                    revision: 2,
                    provider: "oracle".into(),
                    produced_at: start,
                    entries: vec![
                        row(start, start + SECOND, 0.1),
                        row(start + SECOND, start + 2 * SECOND, 0.7),
                    ],
                },
            )
            .unwrap();
        let window = forecast.window("edge", "edge", start, start + 2 * SECOND);
        let mut catalog = BTreeMap::from([(
            "f",
            ReplicaRegistration {
                function: registered,
                generation,
                physical_control: true,
            },
        )]);
        let prepared = prepare(&settings, &profile, &window, &catalog).unwrap();
        assert!(!prepared.local_fallback);
        assert_eq!(prepared.identities[0].forecast_rate, 0.4);
        assert_eq!(prepared.configuration_revision, 1);
        assert_eq!(prepared.profile_revision, 1);
        assert_eq!(prepared.profile_hash, PROFILE_HASH);
        assert_eq!(prepared.oracle_revision, Some(2));
        assert_eq!(prepared.forecast_provider, ForecastProvider::Oracle);
        assert_eq!(prepared.identities[0].generation.id, generation);
        assert_eq!(prepared.identities[0].image_digest, IMAGE);
        assert_eq!(prepared.problem.functions[0].load, 4.0);
        let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
        let result = LocalReplicaSolver::new(|| 0).solve(&prepared.problem, &limits);
        assert_eq!(result.status(), SolveStatus::Optimal);
        assert_eq!(result.local(), &[4.0]);
        assert_eq!(result.replicas(), &[1]);

        catalog.get_mut("f").unwrap().generation = generation + 1;
        assert_eq!(
            prepare(&settings, &profile, &window, &catalog).unwrap_err(),
            InputError::IncompatibleFunction("f".into())
        );
        catalog.get_mut("f").unwrap().generation = generation;
        catalog.get_mut("f").unwrap().physical_control = false;
        assert_eq!(
            prepare(&settings, &profile, &window, &catalog).unwrap_err(),
            InputError::IncompatibleFunction("f".into())
        );
        catalog.get_mut("f").unwrap().physical_control = true;
        let wrong_node = forecast.window("edge", "other", start, start + 2 * SECOND);
        assert_eq!(
            prepare(&settings, &profile, &wrong_node, &catalog).unwrap_err(),
            InputError::UnavailableForecast("f".into())
        );

        let mut narrower = calibrated_settings(generation);
        narrower.memory_capacity_mib = 2;
        let reconfigured = configurations.replace(1, narrower, true, true).unwrap();
        assert_eq!(
            prepare(&settings, &profile, &window, &catalog)
                .unwrap()
                .configuration_revision,
            1
        );
        assert_eq!(
            prepare(&reconfigured, &profile, &window, &catalog)
                .unwrap()
                .configuration_revision,
            2
        );

        let mut profile_body: serde_json::Value = serde_json::from_str(PROFILE).unwrap();
        assert_eq!(profile_body["functions"][0]["validity"]["maxReplicas"], 8);
        profile_body["functions"][0]["validity"]["maxReplicas"] = 2.into();
        let bytes = serde_json::to_vec(&profile_body).unwrap();
        let hash = crate::service_profiles::content_hash(&bytes);
        profile.replace("profile", 1, &hash, &bytes).unwrap();
        assert_eq!(
            prepare(&settings, &profile, &window, &catalog).unwrap_err(),
            InputError::IncompatibleFunction("f".into())
        );
        let current = prepare(&reconfigured, &profile, &window, &catalog).unwrap();
        assert_eq!(
            (current.configuration_revision, current.profile_revision),
            (2, 2)
        );
        assert_eq!(current.problem.memory_capacity_mib, 2);
        assert_eq!(current.profile_hash, hash);
        assert_eq!(
            (prepared.configuration_revision, prepared.profile_revision),
            (1, 1)
        );
        assert_eq!(prepared.problem.memory_capacity_mib, 8);
        assert_eq!(prepared.profile_hash, PROFILE_HASH);
    }

    #[test]
    fn nodes_freeze_distinct_local_profiles_with_the_same_function_identity() {
        let (function, generation) = deployed();
        let catalog = BTreeMap::from([(
            "f",
            ReplicaRegistration {
                function,
                generation,
                physical_control: true,
            },
        )]);
        let capture = |node: &str, fingerprint: char, service_seconds: f64| {
            let fingerprint = format!("sha256:{}", fingerprint.to_string().repeat(64));
            let mut profile_body: serde_json::Value = serde_json::from_str(PROFILE).unwrap();
            profile_body["profileId"] = node.into();
            profile_body["environmentFingerprint"] = fingerprint.clone().into();
            profile_body["functions"][0]["serviceSeconds"] = service_seconds.into();
            profile_body["functions"][0]["statistics"]["meanSeconds"] = service_seconds.into();
            let bytes = serde_json::to_vec(&profile_body).unwrap();
            let hash = crate::service_profiles::content_hash(&bytes);
            let profiles = ServiceProfileStore::default();
            profiles.replace(node, 0, &hash, &bytes).unwrap();
            let mut settings = calibrated_settings(generation);
            settings.profile_id = node.into();
            settings.environment_fingerprint = fingerprint;
            let selected = crate::offload_settings::OneShotConfigurationStore::default()
                .replace(0, settings, true, true)
                .unwrap();
            let forecasts = Forecasting::new(&ForecastingConfig {
                enabled: true,
                node_id: node.into(),
                provider: ForecastProvider::Oracle,
                window: Duration::from_secs(1),
                max_age: Duration::from_secs(60),
                ..Default::default()
            })
            .unwrap();
            let start = forecasts.now();
            forecasts
                .oracle()
                .replace(
                    0,
                    OracleTrace {
                        schema_version: 1,
                        node_id: node.into(),
                        revision: 1,
                        provider: "oracle".into(),
                        produced_at: start,
                        entries: vec![OracleEntry {
                            function: "f".into(),
                            generation,
                            start,
                            end: start + 2 * SECOND,
                            rate: 3.0,
                            unit: "requests/s".into(),
                        }],
                    },
                )
                .unwrap();
            let window = forecasts.window(node, node, start, start + 2 * SECOND);
            let prepared = prepare(&selected, &profiles, &window, &catalog).unwrap();
            assert_eq!(prepared.profile_hash, hash);
            prepared
        };
        let slow = capture("slow", 'd', 0.30);
        let fast = capture("fast", 'e', 0.10);
        assert!((slow.problem.functions[0].demand_seconds - 0.030).abs() < 1e-12);
        assert!((fast.problem.functions[0].demand_seconds - 0.010).abs() < 1e-12);
        assert_ne!(slow.profile_hash, fast.profile_hash);
        let [slow] = slow.identities.as_slice() else {
            panic!("expected one slow-node function")
        };
        let [fast] = fast.identities.as_slice() else {
            panic!("expected one fast-node function")
        };
        assert_eq!(slow.generation, fast.generation);
        assert_eq!(slow.image_digest, fast.image_digest);
        assert_eq!(slow.forecast_rate, fast.forecast_rate);
    }

    #[test]
    fn an_oracle_update_between_queries_rejects_the_mixed_epoch() {
        let forecast = Forecasting::new(&ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            provider: ForecastProvider::Oracle,
            max_age: Duration::from_secs(60),
            window: Duration::from_secs(1),
            ..Default::default()
        })
        .unwrap();
        let start = forecast.now();
        let install = |before, revision, rate| {
            forecast
                .oracle()
                .replace(
                    before,
                    OracleTrace {
                        schema_version: 1,
                        node_id: "edge".into(),
                        revision,
                        provider: "oracle".into(),
                        produced_at: start,
                        entries: vec![OracleEntry {
                            function: "f".into(),
                            generation: 1,
                            start,
                            end: start + SECOND,
                            rate,
                            unit: "requests/s".into(),
                        }],
                    },
                )
                .unwrap()
        };
        install(0, 1, 0.1);
        let pressure = FlowUnits::new(0.1).unwrap();
        let window = forecast.window("edge", "edge", start, start + SECOND);
        let function = FunctionGeneration::new("f", 1).unwrap();
        let mut revision = None;
        assert_eq!(
            predict(&window, &pressure, &function, 1.0, &mut revision)
                .unwrap()
                .unwrap()
                .0
                .units,
            1
        );
        install(1, 2, 0.2);
        assert!(matches!(
            predict(&window, &pressure, &function, 1.0, &mut revision),
            Err(InputError::OracleRevisionChanged)
        ));
    }
}
