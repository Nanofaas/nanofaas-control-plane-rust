//! Resolve startup policy before the service starts handling membership events.

use std::collections::HashSet;

use crate::{
    p2p_file_format::{FileConfig, P2pFile},
    p2p_settings::Sharing,
};

#[cfg(test)]
use crate::{
    p2p_neighbors::NeighborSettings,
    p2p_settings::{P2pSettings, SettingsError},
};

#[cfg(test)]
pub(crate) struct StartupInput<'a> {
    pub(crate) node_id: Option<&'a str>,
    pub(crate) seeds: &'a [String],
    pub(crate) limits: NeighborSettings,
    pub(crate) sharing: Sharing,
}

#[cfg(test)]
pub(crate) struct ResolvedP2p {
    pub(crate) node_id: String,
    pub(crate) generated_id: bool,
    pub(crate) seeds: Vec<String>,
    pub(crate) settings: P2pSettings,
    pub(crate) file_limits_error: Option<SettingsError>,
    pub(crate) overrides_error: Option<SettingsError>,
}

#[cfg(test)]
pub(crate) fn resolve(
    input: StartupInput<'_>,
    file: &P2pFile,
    generate_id: impl FnOnce() -> String,
) -> Result<ResolvedP2p, SettingsError> {
    let config = &file.config;
    let sharing = file_sharing(config, input.sharing);
    let fallback = P2pSettings::new(input.limits, sharing)?;
    let file_limits = config
        .max_neighbors
        .map(usize::try_from)
        .transpose()
        .map_err(|_| SettingsError::MaxNeighbors)
        .and_then(|max_neighbors| {
            P2pSettings::new(
                NeighborSettings {
                    max_neighbors: max_neighbors.or(input.limits.max_neighbors),
                    max_latency_ms: config.max_latency_ms.or(input.limits.max_latency_ms),
                },
                sharing,
            )
        });
    let (mut settings, file_limits_error) = match file_limits {
        Ok(settings) => (settings, None),
        Err(error) => (fallback, Some(error)),
    };
    let overrides_error = settings.load_overrides(&file.state.overrides).err();

    let (node_id, seeds, generated_id) =
        identity_and_seeds(input.node_id, input.seeds, file, generate_id);

    Ok(ResolvedP2p {
        node_id,
        generated_id,
        seeds,
        settings,
        file_limits_error,
        overrides_error,
    })
}

pub(crate) fn file_sharing(config: &FileConfig, defaults: Sharing) -> Sharing {
    Sharing {
        functions: config.share_functions.unwrap_or(defaults.functions),
        images: config.share_images.unwrap_or(defaults.images),
        resources: config.share_resources.unwrap_or(defaults.resources),
    }
}

pub(crate) fn identity_and_seeds(
    node_id: Option<&str>,
    configured_seeds: &[String],
    file: &P2pFile,
    generate_id: impl FnOnce() -> String,
) -> (String, Vec<String>, bool) {
    let known_id = node_id.or(file.state.node_id.as_deref());
    let generated = known_id.is_none();
    let node_id = known_id.map_or_else(generate_id, str::to_owned);
    let mut seen = HashSet::new();
    let seeds = configured_seeds
        .iter()
        .chain(&file.config.seeds)
        .chain(file.state.peers.iter().map(|peer| &peer.address))
        .filter(|address| seen.insert(address.as_str()))
        .cloned()
        .collect();
    (node_id, seeds, generated)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn configured(seeds: &[String]) -> StartupInput<'_> {
        StartupInput {
            node_id: Some("configured"),
            seeds,
            limits: NeighborSettings {
                max_neighbors: Some(5),
                max_latency_ms: Some(40.0),
            },
            sharing: Sharing {
                images: true,
                ..Sharing::default()
            },
        }
    }

    #[test]
    fn p2p_bootstrap_merges_settings_and_seeds_in_the_pinned_java_order() {
        let file = P2pFile::decode(
            "\
config:
  seeds: [app:7946, file:7946, file:7946]
  maxNeighbors: 2
  maxLatencyMs: 80
  shareFunctions: true
state:
  nodeId: saved
  overrides: {maxLatencyMs: null, shareImages: false}
  peers:
    - {id: first, address: file:7946}
    - {id: second, address: remembered:7946}",
        )
        .unwrap();
        let out = resolve(configured(&["app:7946".into()]), &file, || unreachable!()).unwrap();
        assert_eq!(out.node_id, "configured");
        assert!(!out.generated_id);
        assert_eq!(out.seeds, ["app:7946", "file:7946", "remembered:7946"]);
        assert_eq!(out.file_limits_error, None);
        assert_eq!(out.overrides_error, None);
        let (limits, sharing) = out.settings.effective();
        assert_eq!(limits.max_neighbors, Some(2));
        assert_eq!(limits.max_latency_ms, None);
        assert_eq!(
            sharing,
            Sharing {
                functions: true,
                ..Sharing::default()
            }
        );
    }

    #[test]
    fn p2p_bootstrap_reports_rejected_file_limits_and_overrides_separately() {
        let file = P2pFile::decode(
            "\
config: {maxNeighbors: 3, maxLatencyMs: 0, shareResources: true}
state: {nodeId: saved, overrides: {maxNeighbors: 4, shareImages: string}}",
        )
        .unwrap();
        let mut input = configured(&[]);
        input.node_id = None;
        let out = resolve(input, &file, || unreachable!()).unwrap();
        assert_eq!(out.node_id, "saved");
        assert!(!out.generated_id);
        assert_eq!(out.file_limits_error, Some(SettingsError::MaxLatency));
        assert_eq!(
            out.overrides_error,
            Some(SettingsError::Sharing("shareImages"))
        );
        let (limits, sharing) = out.settings.effective();
        assert_eq!(limits.max_neighbors, Some(5));
        assert_eq!(limits.max_latency_ms, Some(40.0));
        assert_eq!(
            sharing,
            Sharing {
                images: true,
                resources: true,
                ..Sharing::default()
            }
        );
    }

    #[test]
    fn p2p_bootstrap_generates_only_when_needed_and_rejects_bad_base_inputs() {
        let mut input = configured(&[]);
        input.node_id = None;
        let out = resolve(input, &P2pFile::default(), || "generated".into()).unwrap();
        assert_eq!(out.node_id, "generated");
        assert!(out.generated_id);

        let mut bad = configured(&[]);
        bad.limits.max_latency_ms = Some(0.0);
        let file = P2pFile::decode("config: {maxLatencyMs: 40}").unwrap();
        assert!(matches!(
            resolve(bad, &file, || unreachable!()),
            Err(SettingsError::MaxLatency)
        ));
    }
}
