use super::ForecastAdapter;
use crate::config::{ForecastProvider as HostForecastProvider, ForecastingConfig};
use crate::forecast_oracle::{OracleEntry, OracleTrace};
use crate::forecasting::Forecasting;
use crate::offload_epoch_input::{ForecastProvider, InputError, ReplicaRegistration, prepare};
use crate::offload_settings::OneShotSettings;
use crate::offload_solver::{LocalReplicaSolver, SolveLimits, SolveStatus};
use crate::resolve::resolve;
use crate::service_profiles::ServiceProfileStore;
use nanofaas_protocol::FunctionSpec;
use nanofaas_protocol::{ExecutionMode, FunctionResponse};
use std::collections::BTreeMap;
use std::time::Duration;

const SECOND: i128 = 1_000_000_000;
const IMAGE: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const PROFILE: &str =
    include_str!("../../../../../tools/java-oracles/one-shot-service-profiles/profile.json");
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
        "../../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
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
        provider: HostForecastProvider::Oracle,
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
    let prepared = prepare(&settings, &profile, &ForecastAdapter(&window), &catalog).unwrap();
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
        prepare(&settings, &profile, &ForecastAdapter(&window), &catalog).unwrap_err(),
        InputError::IncompatibleFunction("f".into())
    );
    catalog.get_mut("f").unwrap().generation = generation;
    catalog.get_mut("f").unwrap().physical_control = false;
    assert_eq!(
        prepare(&settings, &profile, &ForecastAdapter(&window), &catalog).unwrap_err(),
        InputError::IncompatibleFunction("f".into())
    );
    catalog.get_mut("f").unwrap().physical_control = true;
    let wrong_node = forecast.window("edge", "other", start, start + 2 * SECOND);
    assert_eq!(
        prepare(&settings, &profile, &ForecastAdapter(&wrong_node), &catalog).unwrap_err(),
        InputError::UnavailableForecast("f".into())
    );

    let mut narrower = calibrated_settings(generation);
    narrower.memory_capacity_mib = 2;
    let reconfigured = configurations.replace(1, narrower, true, true).unwrap();
    assert_eq!(
        prepare(&settings, &profile, &ForecastAdapter(&window), &catalog)
            .unwrap()
            .configuration_revision,
        1
    );
    assert_eq!(
        prepare(&reconfigured, &profile, &ForecastAdapter(&window), &catalog)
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
        prepare(&settings, &profile, &ForecastAdapter(&window), &catalog).unwrap_err(),
        InputError::IncompatibleFunction("f".into())
    );
    let current = prepare(&reconfigured, &profile, &ForecastAdapter(&window), &catalog).unwrap();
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
            provider: HostForecastProvider::Oracle,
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
        let prepared = prepare(&selected, &profiles, &ForecastAdapter(&window), &catalog).unwrap();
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
