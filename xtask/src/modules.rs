//! Exact module selection, independent of Cargo dependency features.
use std::collections::{BTreeMap, BTreeSet};

const DESCRIPTORS: &[&str] = &[
    include_str!("../../crates/control-plane/src/modules/async_queue/module.properties"),
    include_str!("../../crates/control-plane/src/modules/autoscaler/module.properties"),
    include_str!("../../crates/control-plane/src/modules/build_metadata/module.properties"),
    include_str!("../../crates/control-plane/src/modules/concurrency_control/module.properties"),
    include_str!(
        "../../crates/control-plane/src/modules/deployment_provider/container/module.properties"
    ),
    include_str!(
        "../../crates/control-plane/src/modules/deployment_provider/containerd/module.properties"
    ),
    include_str!("../../crates/control-plane/src/modules/forecasting/module.properties"),
    include_str!("../../crates/control-plane/src/modules/forecasting_wasm/module.properties"),
    include_str!(
        "../../crates/control-plane/src/modules/deployment_provider/k8s/module.properties"
    ),
    include_str!("../../crates/control-plane/src/modules/offload/module.properties"),
    include_str!("../../crates/control-plane/src/modules/p2p_discovery/module.properties"),
    include_str!("../../crates/control-plane/src/modules/runtime_config/module.properties"),
    include_str!("../../crates/control-plane/src/modules/sync_queue/module.properties"),
];

/// Implemented modules shared by the composition tool and build script.
/// Callers apply their own platform constraints because a build script's
/// host may differ from the target it validates.
pub const IMPLEMENTED_MODULES: &[&str] = &[
    "async-queue",
    "autoscaler",
    "build-metadata",
    "concurrency-control",
    "container-deployment-provider",
    "containerd-deployment-provider",
    "forecasting",
    "forecasting-wasm",
    "k8s-deployment-provider",
    "offload",
    "p2p-discovery",
    "runtime-config",
    "sync-queue",
];

struct Module {
    cli: bool,
    default_enabled: bool,
    strong: Vec<String>,
    one_of: Vec<String>,
    weak: Vec<String>,
    conflicts: Vec<String>,
}

fn catalog() -> Result<BTreeMap<String, Module>, String> {
    let mut modules = BTreeMap::new();
    let fields = [
        "schemaVersion",
        "id",
        "defaultEnabled",
        "cli",
        "requires.strong",
        "requires.oneOf",
        "requires.weak",
        "conflicts",
    ];
    for descriptor in DESCRIPTORS {
        let mut properties = BTreeMap::new();
        for line in descriptor
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let (key, value) = line.split_once('=').ok_or("Malformed module descriptor")?;
            if !fields.contains(&key) || properties.insert(key, value).is_some() {
                return Err(format!("Unknown or duplicate descriptor property: {key}"));
            }
        }
        if properties.len() != fields.len() || properties.get("schemaVersion") != Some(&"1") {
            return Err("Incomplete or unsupported module descriptor".into());
        }
        let csv = |key| {
            properties[key]
                .split(',')
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .collect()
        };
        let module = Module {
            cli: properties["cli"].parse().map_err(|_| "Invalid cli flag")?,
            default_enabled: properties["defaultEnabled"]
                .parse()
                .map_err(|_| "Invalid defaultEnabled")?,
            strong: csv("requires.strong"),
            one_of: csv("requires.oneOf"),
            weak: csv("requires.weak"),
            conflicts: csv("conflicts"),
        };
        let id = properties["id"];
        if id.is_empty() || modules.insert(id.to_owned(), module).is_some() {
            return Err(format!("Empty or duplicate module id: {id}"));
        }
    }
    for (id, module) in &modules {
        for dependency in module
            .strong
            .iter()
            .chain(&module.one_of)
            .chain(&module.weak)
            .chain(&module.conflicts)
        {
            if !modules.contains_key(dependency) {
                return Err(format!(
                    "Descriptor {id} references unknown module {dependency}"
                ));
            }
        }
    }
    Ok(modules)
}

/// Resolve CLI features from the same exact selection used for the server.
pub fn cli_features(requested: &[String]) -> Result<Vec<String>, String> {
    let modules = catalog()?;
    let mut features = vec!["recipe".to_owned()];
    for id in requested {
        let module = modules
            .get(id)
            .ok_or_else(|| format!("Unknown module: {id}"))?;
        if module.cli {
            features.push(id.clone());
        }
    }
    Ok(features)
}

/// All module ids present in the module descriptors. This is the set used
/// to map Cargo features back to modules; it is not an implementation claim.
pub fn known_ids() -> Result<Vec<String>, String> {
    Ok(catalog()?.into_keys().collect())
}

pub fn validate(requested: &[&str]) -> Result<Vec<String>, String> {
    validate_selection(&catalog()?, requested)
}

fn validate_selection(
    modules: &BTreeMap<String, Module>,
    requested: &[&str],
) -> Result<Vec<String>, String> {
    let selected: BTreeSet<&str> = requested.iter().copied().collect();
    if selected.len() != requested.len() {
        return Err("Duplicate requested module".into());
    }
    for name in &selected {
        let module = modules
            .get(*name)
            .ok_or_else(|| format!("Unknown module: {name}"))?;
        for dependency in &module.strong {
            if !selected.contains(dependency.as_str()) {
                return Err(format!(
                    "{name} requires {dependency}; dependencies are not enabled automatically"
                ));
            }
        }
        if !module.one_of.is_empty()
            && !module
                .one_of
                .iter()
                .any(|name| selected.contains(name.as_str()))
        {
            return Err(format!(
                "{name} requires at least one of {}",
                module.one_of.join(", ")
            ));
        }
        for conflict in &module.conflicts {
            if selected.contains(conflict.as_str()) {
                return Err(format!("{name} conflicts with {conflict}"));
            }
        }
    }
    Ok(selected.into_iter().map(str::to_owned).collect())
}

pub fn java_default() -> Result<Vec<String>, String> {
    let modules = catalog()?;
    let mut pending: Vec<_> = modules
        .iter()
        .filter(|(_, module)| module.default_enabled)
        .map(|(name, _)| name.as_str())
        .collect();
    // The Rust preset starts with Java's defaults and includes their Rust requirements.
    let mut selected = BTreeSet::new();
    while let Some(name) = pending.pop() {
        if selected.insert(name) {
            pending.extend(modules[name].strong.iter().map(String::as_str));
        }
    }
    validate_selection(&modules, &selected.into_iter().collect::<Vec<_>>())
}

pub fn ensure_buildable(requested: &[String], implemented: &[&str]) -> Result<(), String> {
    let missing: Vec<_> = requested
        .iter()
        .filter(|name| !implemented.contains(&name.as_str()))
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Err(format!("Modules not implemented: {}", missing.join(", ")));
    }
    Ok(())
}

pub fn verify_effective(requested: &[String], effective: &[String]) -> Result<(), String> {
    let wanted: BTreeSet<_> = requested.iter().collect();
    let actual: BTreeSet<_> = effective.iter().collect();
    if wanted != actual || wanted.len() != requested.len() || actual.len() != effective.len() {
        return Err(format!(
            "Effective modules {effective:?} differ from exact selection {requested:?}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_has_no_optional_modules() {
        assert_eq!(validate(&[]).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn java_default_includes_the_reference_modules_and_their_rust_requirements() {
        assert_eq!(
            java_default().unwrap(),
            [
                "async-queue",
                "autoscaler",
                "build-metadata",
                "concurrency-control",
                "forecasting",
                "k8s-deployment-provider",
                "offload",
                "runtime-config",
                "sync-queue"
            ]
        );
    }

    #[test]
    fn strong_and_one_of_requirements_never_enable_modules_implicitly() {
        for names in [
            &["autoscaler"][..],
            &["concurrency-control"],
            &["async-queue", "concurrency-control"],
            &["concurrency-control", "forecasting"],
            &["forecasting-wasm"],
        ] {
            assert!(validate(names).is_err(), "must reject {names:?}");
        }
        assert_eq!(
            validate(&["autoscaler", "async-queue"]).unwrap(),
            ["async-queue", "autoscaler"]
        );
        assert!(validate(&["forecasting-wasm", "forecasting"]).is_ok());
        assert!(
            validate(&["forecasting"]).is_ok(),
            "weak runtime-config dependency is optional"
        );
    }

    #[test]
    fn descriptors_match_the_java_module_requirements() {
        let catalog = catalog().unwrap();
        assert!(catalog["forecasting"].default_enabled);
        assert_eq!(catalog["offload"].weak, ["forecasting", "p2p-discovery"]);
        assert_eq!(catalog["sync-queue"].weak, ["runtime-config"]);
        assert_eq!(catalog["concurrency-control"].strong, ["forecasting"]);

        for module in ["offload", "sync-queue"] {
            assert_eq!(validate(&[module]).unwrap(), [module]);
        }
    }

    #[test]
    fn providers_are_mutually_exclusive_but_zero_or_one_is_valid() {
        let providers = [
            "k8s-deployment-provider",
            "container-deployment-provider",
            "containerd-deployment-provider",
        ];
        for (index, provider) in providers.iter().enumerate() {
            assert!(validate(&[provider]).is_ok());
            for other in &providers[index + 1..] {
                assert!(validate(&[provider, other]).is_err());
            }
        }
    }

    #[test]
    fn unknown_and_duplicate_module_requests_are_rejected() {
        assert!(validate(&["invented"]).is_err());
        assert!(validate(&["offload", "offload"]).is_err());
    }

    #[test]
    fn architectural_validity_does_not_claim_implementation() {
        let wanted = validate(&["async-queue"]).unwrap();
        assert!(ensure_buildable(&wanted, &[]).is_err());
        assert!(ensure_buildable(&[], &[]).is_ok());
        let metadata = validate(&["build-metadata"]).unwrap();
        assert!(ensure_buildable(&metadata, &["build-metadata"]).is_ok());
    }

    #[test]
    fn effective_modules_must_match_exact_selection() {
        let wanted = validate(&["build-metadata"]).unwrap();
        assert!(verify_effective(&wanted, &[]).is_err());
        assert!(verify_effective(&[], &wanted).is_err());
        assert!(verify_effective(&wanted, &wanted).is_ok());
        assert!(verify_effective(&[], &["tokio/rt".into()]).is_err());
    }
}
