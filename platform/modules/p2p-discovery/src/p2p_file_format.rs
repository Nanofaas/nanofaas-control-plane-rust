//! Typed YAML document model for the P2P state file.
//!
//! Filesystem access, input bounds and runtime policy belong to the caller.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::p2p_peer_mode::PeerMode;

/// On-disk document: `config` belongs to the operator, `state` to the node.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct P2pFile {
    #[serde(default, deserialize_with = "default_if_null")]
    pub config: FileConfig,
    #[serde(default, deserialize_with = "default_if_null")]
    pub state: FileState,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FileConfig {
    #[serde(default, deserialize_with = "default_if_null")]
    pub(crate) seeds: Vec<String>,
    pub(crate) max_neighbors: Option<i32>,
    pub(crate) max_latency_ms: Option<f64>,
    #[serde(default, deserialize_with = "default_if_null")]
    pub peers: Vec<PeerEntry>,
    pub(crate) share_functions: Option<bool>,
    pub(crate) share_images: Option<bool>,
    pub(crate) share_resources: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PeerEntry {
    pub id: String,
    /// Missing or null here; the caller supplies the effective default.
    pub mode: Option<PeerMode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct KnownPeer {
    pub id: String,
    pub address: String,
    pub rtt_ms: Option<f64>,
    pub coord: Option<Vec<f64>>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FileState {
    pub node_id: Option<String>,
    pub coord: Option<Vec<f64>>,
    pub coord_error: Option<f64>,
    /// `serde_json::Map` keeps explicit null entries: a null override means
    /// "removed" and must survive the round trip.
    #[serde(default, deserialize_with = "default_if_null")]
    #[serde(serialize_with = "serialize_overrides")]
    pub(crate) overrides: Map<String, Value>,
    #[serde(default, deserialize_with = "default_if_null")]
    pub peer_modes: BTreeMap<String, PeerMode>,
    #[serde(default, deserialize_with = "default_if_null")]
    pub(crate) peers: Vec<KnownPeer>,
}

// serde_json's arbitrary_precision numbers otherwise become private wrapper objects in YAML.
fn serialize_overrides<S: serde::Serializer>(
    overrides: &Map<String, Value>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    use serde::ser::SerializeMap;
    let mut map = serializer.serialize_map(Some(overrides.len()))?;
    for (key, value) in overrides {
        match value {
            Value::Number(n) if n.is_u64() => map.serialize_entry(key, &n.as_u64())?,
            Value::Number(n) if n.is_i64() => map.serialize_entry(key, &n.as_i64())?,
            Value::Number(n) => {
                let ms = n
                    .as_f64()
                    .ok_or_else(|| serde::ser::Error::custom("invalid numeric P2P override"))?;
                map.serialize_entry(key, &ms)?;
            }
            _ => map.serialize_entry(key, value)?,
        }
    }
    map.end()
}

/// Java's compact constructors turn a null list, map or record into its empty
/// form; an explicit `null` in the document behaves the same as a missing one.
fn default_if_null<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Option::<T>::deserialize(deserializer).map(Option::unwrap_or_default)
}

impl P2pFile {
    pub(crate) fn decode(text: &str) -> Result<Self, serde_saphyr::Error> {
        if text.trim().is_empty() {
            return Ok(Self::default());
        }
        serde_saphyr::from_str::<Option<Self>>(text).map(Option::unwrap_or_default)
    }

    pub(crate) fn encode(&self) -> Result<String, serde_saphyr::SerializeError> {
        serde_saphyr::to_string(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const JAVA_STYLE: &str = "\
config:
  seeds: [\"10.0.0.5:7946\"]
  maxNeighbors: 4
  maxLatencyMs: 80
  peers:
    - {id: edge-3, mode: EXCLUDED}
state:
  nodeId: node-1
  coord: [0.3, 1.1, 0.02]
  coordError: 0.4
  overrides:
    maxNeighbors: 6
    maxLatencyMs: null
  peerModes:
    edge-7: FORCE_ACTIVE
  peers:
    - {id: edge-2, address: \"10.0.0.7:7946\", rttMs: 12.4, coord: [0.1, 0.2, 0.3]}
";

    #[test]
    fn p2p_java_document_round_trips_with_an_explicit_null_override() {
        let file = P2pFile::decode(JAVA_STYLE).unwrap();
        assert_eq!(file.config.seeds, vec!["10.0.0.5:7946".to_string()]);
        assert_eq!(file.config.max_neighbors, Some(4));
        assert_eq!(file.config.max_latency_ms, Some(80.0));
        assert_eq!(file.config.peers.len(), 1);
        assert_eq!(file.config.peers[0].id, "edge-3");
        assert_eq!(file.config.peers[0].mode, Some(PeerMode::Excluded));
        assert_eq!(file.config.share_functions, None);

        assert_eq!(file.state.node_id.as_deref(), Some("node-1"));
        assert_eq!(file.state.coord.as_deref(), Some(&[0.3, 1.1, 0.02][..]));
        assert_eq!(file.state.coord_error, Some(0.4));
        assert_eq!(
            file.state.overrides.get("maxNeighbors"),
            Some(&Value::from(6))
        );
        assert_eq!(file.state.overrides.get("maxLatencyMs"), Some(&Value::Null));
        assert_eq!(
            file.state.peer_modes.get("edge-7"),
            Some(&PeerMode::ForceActive)
        );
        assert_eq!(file.state.peers.len(), 1);
        assert_eq!(file.state.peers[0].id, "edge-2");
        assert_eq!(file.state.peers[0].address, "10.0.0.7:7946");
        assert_eq!(file.state.peers[0].rtt_ms, Some(12.4));
        assert_eq!(
            file.state.peers[0].coord.as_deref(),
            Some(&[0.1, 0.2, 0.3][..])
        );

        let back = P2pFile::decode(&file.encode().unwrap()).unwrap();
        assert_eq!(back.state.overrides.get("maxLatencyMs"), Some(&Value::Null));
    }

    #[test]
    fn numeric_overrides_are_yaml_scalars_for_java_in_both_formats() {
        let mut file = P2pFile::decode(JAVA_STYLE).unwrap();
        file.state
            .overrides
            .insert("maxLatencyMs".into(), Value::from(2.5));
        for yaml in [
            file.encode().unwrap(),
            serde_saphyr::to_string(&file.state).unwrap(),
        ] {
            assert!(yaml.contains("maxNeighbors: 6"), "{yaml}");
            assert!(yaml.contains("maxLatencyMs: 2.5"), "{yaml}");
            assert!(!yaml.contains("$serde_json"));
        }
    }

    #[test]
    fn p2p_yaml_applies_defaults_to_null_documents_and_records() {
        for input in [
            "",
            "null",
            "config: null\nstate: {peers: null, overrides: null}",
        ] {
            let empty = P2pFile::decode(input).unwrap();
            assert!(empty.config.seeds.is_empty());
            assert!(empty.state.peers.is_empty());
            assert!(empty.state.overrides.is_empty());
        }
    }
}
