//! Layer operator P2P settings with validated runtime overrides.

use serde::Serialize;
use serde_json::{Map, Value};

use crate::p2p_neighbors::NeighborSettings;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Sharing {
    pub(crate) functions: bool,
    pub(crate) images: bool,
    pub(crate) resources: bool,
}

#[derive(Clone, Copy, Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Overrides {
    #[serde(skip_serializing_if = "Option::is_none")]
    max_neighbors: Option<Option<usize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_latency_ms: Option<Option<f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    share_functions: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    share_images: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    share_resources: Option<bool>,
}

#[cfg(feature = "p2p-membership-preview")]
#[derive(Serialize)]
pub(crate) struct ConfigView {
    effective: EffectiveConfig,
    overrides: Overrides,
}

#[cfg(feature = "p2p-membership-preview")]
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EffectiveConfig {
    max_neighbors: Option<usize>,
    max_latency_ms: Option<f64>,
    share_functions: bool,
    share_images: bool,
    share_resources: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SettingsError {
    MaxNeighbors,
    MaxLatency,
    Sharing(&'static str),
    Unknown(String),
}

impl SettingsError {
    /// Match the messages of the pinned Java validator; the API returns them
    /// unchanged so callers see the same rejection contract.
    pub(crate) fn message(&self) -> String {
        match self {
            Self::MaxNeighbors => "maxNeighbors must be an integer >= 0 or null".into(),
            Self::MaxLatency => "maxLatencyMs must be a number > 0 or null".into(),
            Self::Sharing(key) => format!("{key} must be a boolean"),
            Self::Unknown(key) => format!("unknown setting: {key}"),
        }
    }
}

#[derive(Clone)]
pub(crate) struct P2pSettings {
    base: NeighborSettings,
    sharing: Sharing,
    overrides: Overrides,
}

impl P2pSettings {
    pub(crate) fn new(base: NeighborSettings, sharing: Sharing) -> Result<Self, SettingsError> {
        if base
            .max_neighbors
            .is_some_and(|count| count > i32::MAX as usize)
        {
            return Err(SettingsError::MaxNeighbors);
        }
        if base.max_latency_ms.is_some_and(|ms| !positive_latency(ms)) {
            return Err(SettingsError::MaxLatency);
        }
        Ok(Self {
            base,
            sharing,
            overrides: Overrides::default(),
        })
    }

    pub(crate) fn effective(&self) -> (NeighborSettings, Sharing) {
        (
            NeighborSettings {
                max_neighbors: self
                    .overrides
                    .max_neighbors
                    .unwrap_or(self.base.max_neighbors),
                max_latency_ms: self
                    .overrides
                    .max_latency_ms
                    .unwrap_or(self.base.max_latency_ms),
            },
            self.overrides.apply_sharing(self.sharing),
        )
    }

    #[cfg(feature = "p2p-membership-preview")]
    pub(crate) fn config_view(&self) -> ConfigView {
        let (limits, sharing) = self.effective();
        ConfigView {
            effective: EffectiveConfig {
                max_neighbors: limits.max_neighbors,
                max_latency_ms: limits.max_latency_ms,
                share_functions: sharing.functions,
                share_images: sharing.images,
                share_resources: sharing.resources,
            },
            overrides: self.overrides,
        }
    }

    /// Serialize the same validated overrides used by the configuration view.
    pub(crate) fn overrides(&self) -> Map<String, Value> {
        let Value::Object(overrides) =
            serde_json::to_value(self.overrides).expect("validated P2P overrides are serializable")
        else {
            unreachable!("P2P overrides serialize as a record");
        };
        overrides
    }

    /// Validate and apply a whole patch atomically. The previous overrides are
    /// preserved when any entry is rejected.
    pub(crate) fn patch(&mut self, patch: &Map<String, Value>) -> Result<(), SettingsError> {
        self.overrides = self.overrides.patched(patch)?;
        Ok(())
    }

    pub(crate) fn load_overrides(
        &mut self,
        loaded: &Map<String, Value>,
    ) -> Result<(), SettingsError> {
        let loaded = Overrides::default().patched(loaded);
        self.overrides = loaded.as_ref().copied().unwrap_or_default();
        loaded.map(|_| ())
    }

    /// Drop every runtime override, restoring the operator configuration.
    pub(crate) fn clear_overrides(&mut self) {
        self.overrides = Overrides::default();
    }
}

impl Overrides {
    fn apply_sharing(self, base: Sharing) -> Sharing {
        Sharing {
            functions: self.share_functions.unwrap_or(base.functions),
            images: self.share_images.unwrap_or(base.images),
            resources: self.share_resources.unwrap_or(base.resources),
        }
    }

    fn patched(mut self, patch: &Map<String, Value>) -> Result<Self, SettingsError> {
        for (key, value) in patch {
            match key.as_str() {
                "maxNeighbors" => {
                    self.max_neighbors = Some(if value.is_null() {
                        None
                    } else {
                        let count = value
                            .as_f64()
                            .filter(|count| {
                                (0.0..=f64::from(i32::MAX)).contains(count) && count.fract() == 0.0
                            })
                            .ok_or(SettingsError::MaxNeighbors)?;
                        Some(count as usize)
                    });
                }
                "maxLatencyMs" => {
                    self.max_latency_ms = Some(if value.is_null() {
                        None
                    } else {
                        Some(
                            value
                                .as_f64()
                                .filter(|ms| positive_latency(*ms))
                                .ok_or(SettingsError::MaxLatency)?,
                        )
                    });
                }
                "shareFunctions" => self.share_functions = Some(sharing(value, "shareFunctions")?),
                "shareImages" => self.share_images = Some(sharing(value, "shareImages")?),
                "shareResources" => self.share_resources = Some(sharing(value, "shareResources")?),
                _ => return Err(SettingsError::Unknown(key.clone())),
            }
        }
        Ok(self)
    }
}

pub(crate) fn positive_latency(value: f64) -> bool {
    value.is_finite() && value > 0.0
}

fn sharing(value: &Value, key: &'static str) -> Result<bool, SettingsError> {
    value.as_bool().ok_or(SettingsError::Sharing(key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn settings() -> P2pSettings {
        P2pSettings::new(
            NeighborSettings {
                max_neighbors: Some(4),
                max_latency_ms: Some(15.0),
            },
            Sharing {
                functions: true,
                ..Sharing::default()
            },
        )
        .unwrap()
    }

    fn patch(input: &str) -> Map<String, Value> {
        serde_json::from_str(input).unwrap()
    }

    #[test]
    fn p2p_sharing_switches_are_independent_atomic_and_resettable() {
        let (_, base) = settings().effective();
        let mut settings = settings();
        for mask in 0..8 {
            let expected = Sharing {
                functions: mask & 1 != 0,
                images: mask & 2 != 0,
                resources: mask & 4 != 0,
            };
            let changes = Map::from_iter([
                ("shareFunctions".into(), json!(expected.functions)),
                ("shareImages".into(), json!(expected.images)),
                ("shareResources".into(), json!(expected.resources)),
            ]);
            settings.patch(&changes).unwrap();
            assert_eq!(settings.effective().1, expected);
        }
        let saved = settings.overrides();
        assert_eq!(
            settings.patch(&patch(r#"{"shareFunctions":false,"shareImages":"yes"}"#)),
            Err(SettingsError::Sharing("shareImages"))
        );
        assert_eq!(settings.overrides(), saved);
        settings.clear_overrides();
        assert_eq!(settings.effective().1, base);
    }

    #[test]
    fn p2p_base_and_patch_validate_neighbor_limits() {
        for (neighbors, latency, error) in [
            (
                Some(i32::MAX as usize + 1),
                None,
                SettingsError::MaxNeighbors,
            ),
            (None, Some(0.0), SettingsError::MaxLatency),
        ] {
            let base = NeighborSettings {
                max_neighbors: neighbors,
                max_latency_ms: latency,
            };
            assert!(
                matches!(P2pSettings::new(base, Sharing::default()), Err(actual) if actual == error)
            );
        }
        let mut settings = settings();
        settings.patch(&patch(r#"{"maxNeighbors":0}"#)).unwrap();
        assert_eq!(settings.effective().0.max_neighbors, Some(0));
    }

    #[test]
    fn p2p_overrides_keep_nulls_explicit_and_restore_base() {
        let mut settings = settings();
        settings.patch(&patch(
            r#"{"maxNeighbors":null,"maxLatencyMs":null,"shareImages":true,"shareFunctions":false}"#,
        )).unwrap();
        let (policy, sharing) = settings.effective();
        assert_eq!(policy.max_neighbors, None);
        assert_eq!(policy.max_latency_ms, None);
        assert_eq!(
            sharing,
            Sharing {
                images: true,
                ..Sharing::default()
            }
        );
        let saved = settings.overrides();
        assert_eq!(saved["maxNeighbors"], Value::Null);
        assert_eq!(saved["maxLatencyMs"], Value::Null);
        settings.clear_overrides();
        assert_eq!(settings.effective().0.max_latency_ms, Some(15.0));
        assert!(settings.effective().1.functions);
        settings.load_overrides(&saved).unwrap();
        assert_eq!(settings.effective().0.max_neighbors, None);
        assert!(!settings.effective().1.functions);
    }

    #[test]
    fn p2p_rejects_a_nonfinite_latency_before_applying_any_field() {
        let mut settings = settings();
        settings
            .patch(&patch(r#"{"maxNeighbors":2.0,"shareResources":true}"#))
            .unwrap();
        let previous = settings.overrides();
        assert_eq!(settings.effective().0.max_neighbors, Some(2));
        for (input, failure) in [
            (
                r#"{"maxLatencyMs":1e309,"maxNeighbors":3}"#,
                SettingsError::MaxLatency,
            ),
            (r#"{"maxLatencyMs":0}"#, SettingsError::MaxLatency),
            (r#"{"maxLatencyMs":"Infinity"}"#, SettingsError::MaxLatency),
            (
                r#"{"maxNeighbors":2147483648}"#,
                SettingsError::MaxNeighbors,
            ),
            (r#"{"maxNeighbors":3.5}"#, SettingsError::MaxNeighbors),
            (r#"{"maxNeighbors":-1}"#, SettingsError::MaxNeighbors),
            (
                r#"{"maxNeighbors":3,"shareResources":null}"#,
                SettingsError::Sharing("shareResources"),
            ),
            (r#"{"other":true}"#, SettingsError::Unknown("other".into())),
        ] {
            assert_eq!(settings.patch(&patch(input)), Err(failure));
            assert_eq!(settings.overrides(), previous);
        }
        let mut invalid = previous;
        invalid.insert("maxLatencyMs".into(), json!("Infinity"));
        assert_eq!(
            settings.load_overrides(&invalid),
            Err(SettingsError::MaxLatency)
        );
        assert!(settings.overrides().is_empty());
        assert_eq!(settings.effective().0.max_neighbors, Some(4));
    }
}
