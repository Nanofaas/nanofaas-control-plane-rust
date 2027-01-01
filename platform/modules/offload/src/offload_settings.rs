//! Validate one-shot configuration before publishing an immutable revision.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use jiff::{SignedDuration, Timestamp};
use nanofaas_protocol::java_duration::parse_nanos;
use serde::de::{Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use url::Url;

use crate::java_json::{JsonObject, decimal_seconds_nanos, finite_number, object};
use crate::service_profiles::Purpose;
use nanofaas_core_api::java_text::java_is_blank;

pub const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_TEXT_UNITS: usize = 256;
const MAX_FUNCTIONS: usize = 128;
const MAX_SOLVER_STATES: i64 = 10_000_000;
const MAX_SOLVER_BYTES: i64 = 256 * 1024 * 1024;
const DAY_NANOS: i128 = 86_400 * 1_000_000_000;
const HOUR_NANOS: i128 = 3_600 * 1_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingsError {
    Invalid,
    RevisionConflict,
}

#[derive(Debug, PartialEq, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OneShotSettings {
    pub schema_version: i32,
    pub profile_id: String,
    pub environment_fingerprint: String,
    pub purpose: Purpose,
    pub allow_synthetic: bool,
    pub cloud_uri: String,
    #[serde(rename = "memoryCapacityMiB")]
    pub memory_capacity_mib: i64,
    #[serde(deserialize_with = "finite_number")]
    pub flow_quantum: f64,
    #[serde(deserialize_with = "duration", serialize_with = "serialize_text")]
    pub period: SignedDuration,
    #[serde(deserialize_with = "duration", serialize_with = "serialize_text")]
    pub lead_time: SignedDuration,
    pub scheduled: bool,
    #[serde(deserialize_with = "instant", serialize_with = "serialize_text")]
    pub anchor: Timestamp,
    #[serde(deserialize_with = "duration", serialize_with = "serialize_text")]
    pub preparation_budget: SignedDuration,
    #[serde(deserialize_with = "finite_number")]
    pub max_operational_fraction: f64,
    pub burst: i32,
    #[serde(deserialize_with = "functions")]
    pub functions: BTreeMap<String, OneShotFunction>,
    #[serde(deserialize_with = "object")]
    pub negotiation: EpochSettings,
    pub max_solver_states: i64,
    pub max_solver_bytes: i64,
    pub session_id: Option<String>,
}

#[derive(Debug, PartialEq, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OneShotFunction {
    pub generation: i64,
    pub image_digest: String,
    pub input_hash: String,
    #[serde(deserialize_with = "finite_number")]
    pub utilization: f64,
    #[serde(deserialize_with = "finite_number")]
    pub alpha: f64,
    #[serde(deserialize_with = "finite_number")]
    pub delta: f64,
    #[serde(deserialize_with = "finite_number")]
    pub gamma: f64,
}

impl OneShotFunction {
    pub fn matches_calibrated_input(
        &self,
        input: &RawValue,
    ) -> Result<bool, crate::offload_workload_hash::WorkloadHashError> {
        Ok(crate::offload_workload_hash::workload_hash(input)? == self.input_hash)
    }
}

#[derive(Debug, PartialEq, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EpochSettings {
    #[serde(deserialize_with = "duration", serialize_with = "serialize_text")]
    pub auction_budget: SignedDuration,
    #[serde(deserialize_with = "duration", serialize_with = "serialize_text")]
    pub peer_timeout: SignedDuration,
    #[serde(deserialize_with = "duration", serialize_with = "serialize_text")]
    pub solver_budget: SignedDuration,
    pub max_rounds: i32,
    pub parallelism: i32,
    pub queue_capacity: i32,
    pub max_peers: i32,
    #[serde(deserialize_with = "finite_number")]
    pub max_auction_fraction: f64,
}

#[derive(Debug, PartialEq, serde::Serialize)]
pub struct Snapshot {
    pub revision: i64,
    pub settings: OneShotSettings,
}

#[cfg(unix)]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LegacyUtcWindow {
    #[serde(deserialize_with = "instant")]
    pub starts_at: Timestamp,
    #[serde(deserialize_with = "instant")]
    pub ends_at: Timestamp,
}

#[cfg(unix)]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LogicalWindow {
    #[serde(deserialize_with = "instant")]
    pub starts_at: Timestamp,
    #[serde(deserialize_with = "instant")]
    pub ends_at: Timestamp,
    #[serde(deserialize_with = "duration")]
    pub activation_delay: SignedDuration,
}

#[derive(Default)]
pub struct OneShotConfigurationStore {
    current: Mutex<Option<Arc<Snapshot>>>,
}

impl OneShotConfigurationStore {
    #[cfg(unix)]
    pub fn with_revision(&self, revision: i64, run: impl FnOnce() -> bool) -> bool {
        let current = self
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        current
            .as_ref()
            .is_some_and(|snapshot| snapshot.revision == revision)
            && run()
    }

    pub fn snapshot(&self) -> Option<Arc<Snapshot>> {
        self.current
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub fn replace(
        &self,
        expected: i64,
        settings: OneShotSettings,
        peers_available: bool,
        forecasts_available: bool,
    ) -> Result<Arc<Snapshot>, SettingsError> {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if expected != current.as_ref().map_or(0, |snapshot| snapshot.revision) {
            return Err(SettingsError::RevisionConflict);
        }
        if !peers_available || !forecasts_available {
            return Err(SettingsError::Invalid);
        }
        let revision = expected.checked_add(1).ok_or(SettingsError::Invalid)?;
        let replacement = Arc::new(Snapshot { revision, settings });
        let previous = current.replace(Arc::clone(&replacement));
        drop(current);
        drop(previous);
        Ok(replacement)
    }
}

impl OneShotSettings {
    #[cfg(unix)]
    pub fn logical_labels(&self, epoch: i64) -> Option<(i128, i128)> {
        let period = self.period.as_nanos();
        let start = self
            .anchor
            .as_nanosecond()
            .checked_add(period.checked_mul(i128::from(epoch))?)?;
        let end = start.checked_add(period)?;
        Timestamp::from_nanosecond(end).ok()?;
        Some((start, end))
    }

    #[cfg(unix)]
    pub fn fits_operational_budget(&self) -> bool {
        let auction = self.negotiation.auction_budget.as_nanos();
        let full = auction + self.preparation_budget.as_nanos();
        let before_activation = if self.schema_version == 2 {
            auction
        } else {
            full
        };
        before_activation <= self.lead_time.as_nanos()
            && full as f64 <= self.period.as_nanos() as f64 * self.max_operational_fraction
    }

    pub fn decode(body: &[u8]) -> Result<Self, SettingsError> {
        if body.is_empty() || body.len() > MAX_BYTES {
            return Err(SettingsError::Invalid);
        }
        let JsonObject(config): JsonObject<Self> =
            serde_json::from_slice(body).map_err(|_| SettingsError::Invalid)?;
        if !config.is_valid() {
            return Err(SettingsError::Invalid);
        }
        Ok(config)
    }

    fn is_valid(&self) -> bool {
        let session_valid = match self.schema_version {
            1 => self.session_id.is_none(),
            2 => self.session_id.as_deref().is_some_and(bounded_identity),
            _ => false,
        };
        let period = self.period.as_nanos();
        let lead = self.lead_time.as_nanos();
        let preparation = self.preparation_budget.as_nanos();
        session_valid
            && bounded_identity(&self.profile_id)
            && valid_digest(&self.environment_fingerprint)
            && valid_cloud_uri(&self.cloud_uri)
            && (1..=i64::from(i32::MAX)).contains(&self.memory_capacity_mib)
            && self.flow_quantum > 0.0
            && period <= DAY_NANOS
            && 0 < preparation
            && preparation < lead
            && lead < period
            && unit_fraction(self.max_operational_fraction)
            && (1..=1000).contains(&self.burst)
            && (1..=MAX_SOLVER_STATES).contains(&self.max_solver_states)
            && (1..=MAX_SOLVER_BYTES).contains(&self.max_solver_bytes)
            && self.negotiation.is_valid()
    }
}

impl OneShotFunction {
    fn is_valid(&self) -> bool {
        self.generation > 0
            && valid_digest(&self.image_digest)
            && valid_digest(&self.input_hash)
            && unit_fraction(self.utilization)
            && [self.alpha, self.delta, self.gamma]
                .into_iter()
                .all(|value| value >= 0.0)
    }
}

impl EpochSettings {
    fn is_valid(&self) -> bool {
        [self.auction_budget, self.peer_timeout, self.solver_budget]
            .into_iter()
            .all(|duration| (1..=HOUR_NANOS).contains(&duration.as_nanos()))
            && (1..=1000).contains(&self.max_rounds)
            && (1..=64).contains(&self.parallelism)
            && (1..=64).contains(&self.max_peers)
            && (1..=256).contains(&self.queue_capacity)
            && self.queue_capacity >= self.max_peers * 4
            && unit_fraction(self.max_auction_fraction)
    }
}

fn functions<'de, D: Deserializer<'de>>(
    decoder: D,
) -> Result<BTreeMap<String, OneShotFunction>, D::Error> {
    struct Functions;
    impl<'de> Visitor<'de> for Functions {
        type Value = BTreeMap<String, OneShotFunction>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "an object with one to {MAX_FUNCTIONS} functions")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Self::Value, A::Error> {
            let mut result = BTreeMap::new();
            while let Some(name) = entries.next_key::<String>()? {
                if result.len() >= MAX_FUNCTIONS
                    || !bounded_identity(&name)
                    || result.contains_key(&name)
                {
                    return Err(A::Error::custom("invalid function scope"));
                }
                let JsonObject(function) = entries.next_value::<JsonObject<OneShotFunction>>()?;
                if !function.is_valid() {
                    return Err(A::Error::custom("invalid one-shot function"));
                }
                result.insert(name, function);
            }
            if result.is_empty() {
                return Err(A::Error::custom("function scope is empty"));
            }
            Ok(result)
        }
    }
    decoder.deserialize_map(Functions)
}

fn bounded_identity(value: &str) -> bool {
    value.encode_utf16().take(MAX_TEXT_UNITS + 1).count() <= MAX_TEXT_UNITS && !java_is_blank(value)
}

fn unit_fraction(value: f64) -> bool {
    value > 0.0 && value <= 1.0
}

fn valid_digest(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

fn serialize_text<S: serde::Serializer>(
    value: &impl fmt::Display,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

fn duration<'de, D: Deserializer<'de>>(decoder: D) -> Result<SignedDuration, D::Error> {
    i64::try_from(duration_nanos(decoder)?)
        .map(SignedDuration::from_nanos)
        .map_err(|_| D::Error::custom("invalid duration"))
}

pub fn duration_nanos<'de, D: Deserializer<'de>>(decoder: D) -> Result<i128, D::Error> {
    let raw = <&RawValue>::deserialize(decoder)?.get();
    let result = if raw.starts_with('"') {
        serde_json::from_str::<String>(raw)
            .ok()
            .and_then(|text| parse_nanos(text.trim_matches(|c| c <= '\u{20}')))
    } else {
        decimal_seconds_nanos(raw)
    };
    result
        .filter(|nanos| i64::try_from(nanos.div_euclid(1_000_000_000)).is_ok())
        .ok_or_else(|| D::Error::custom("invalid duration"))
}

pub fn instant<'de, D: Deserializer<'de>>(decoder: D) -> Result<Timestamp, D::Error> {
    let raw = <&RawValue>::deserialize(decoder)?.get();
    let result = if raw.starts_with('"') {
        serde_json::from_str::<String>(raw)
            .ok()
            .and_then(|text| parse_instant(text.trim_matches(|c| c <= '\u{20}')))
    } else {
        decimal_seconds_nanos(raw).and_then(|nanos| Timestamp::from_nanosecond(nanos).ok())
    };
    result.ok_or_else(|| D::Error::custom("invalid epoch anchor"))
}

fn valid_cloud_uri(text: &str) -> bool {
    if text.encode_utf16().take(MAX_TEXT_UNITS + 1).count() > MAX_TEXT_UNITS
        || text.chars().any(|character| {
            character.is_whitespace()
                || character.is_control()
                || matches!(character, '\\' | '?' | '#')
        })
    {
        return false;
    }
    let Some(rest) = text
        .strip_prefix("http://")
        .or_else(|| text.strip_prefix("https://"))
    else {
        return false;
    };
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    if authority.is_empty() || !authority.is_ascii() || authority.contains(['@', '%']) {
        return false;
    }
    let Ok(url) = Url::parse(text) else {
        return false;
    };
    url.host().is_some() && url.domain().is_none_or(valid_domain) && valid_uri_path(path)
}

fn valid_domain(domain: &str) -> bool {
    let domain = domain.strip_suffix('.').unwrap_or(domain);
    domain.split('.').all(|label| {
        let bytes = label.as_bytes();
        bytes.first().is_some_and(u8::is_ascii_alphanumeric)
            && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
            && bytes
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || *b == b'-')
    })
}

// URL parsing normalizes raw paths that the Java URI contract rejects.
fn valid_uri_path(path: &str) -> bool {
    !path.contains(['"', '<', '>', '[', ']', '^', '`', '{', '|', '}'])
        && path.split('%').skip(1).all(|escape| {
            escape
                .as_bytes()
                .get(..2)
                .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
        })
}

/// Java `Instant.parse`/`ISO_INSTANT` shape: four-digit year, seconds,
/// 0..=9 fractional digits, and `Z` or `±HH:MM`. Jiff supplies the calendar
/// and offset arithmetic. Numeric timestamps are handled by `instant`.
fn parse_instant(text: &str) -> Option<Timestamp> {
    let bytes = text.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let tail = &bytes[19..];
    let zone_at = tail
        .iter()
        .position(|byte| matches!(*byte, b'Z' | b'z' | b'+' | b'-'))?;
    let (fraction, zone) = tail.split_at(zone_at);
    let valid_fraction = fraction.is_empty()
        || (fraction.len() >= 2
            && fraction.len() <= 10
            && fraction[0] == b'.'
            && fraction[1..].iter().all(u8::is_ascii_digit));
    let valid_zone = if zone.len() == 1 {
        matches!(zone[0], b'Z' | b'z')
    } else {
        zone.len() == 6
            && matches!(zone[0], b'+' | b'-')
            && zone[3] == b':'
            && zone[1].is_ascii_digit()
            && zone[2].is_ascii_digit()
            && zone[4].is_ascii_digit()
            && zone[5].is_ascii_digit()
    };
    if !valid_fraction || !valid_zone {
        return None;
    }
    text.parse::<Timestamp>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str =
        include_str!("../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json");
    const JAVA: &str = include_str!("../../../../tools/java-oracles/one-shot-settings/results.tsv");

    #[test]
    fn settings_match_the_java_controller_and_preserve_exact_numeric_anchor() {
        let v2 = EXAMPLE.replace("\"schemaVersion\": 1,", "\"schemaVersion\": 2,");
        let check = |label: &str, body: String| {
            let reference = JAVA
                .lines()
                .find(|line| line.split_once('\t').unwrap().0 == label)
                .unwrap();
            let expected: Vec<_> = reference.split('\t').collect();
            let actual = OneShotSettings::decode(body.as_bytes());
            if expected[1] == "invalid" {
                assert_eq!(actual, Err(SettingsError::Invalid), "{label}");
                return;
            }
            let settings = actual.unwrap_or_else(|error| panic!("{label}: {error:?}"));
            assert_eq!(
                settings.schema_version,
                expected[2].parse::<i32>().unwrap(),
                "{label}"
            );
            assert_eq!(
                settings.session_id.as_deref().unwrap_or("null"),
                expected[3],
                "{label}"
            );
            assert_eq!(
                settings.period.as_nanos(),
                expected[4].parse::<i128>().unwrap(),
                "{label}"
            );
            assert_eq!(
                settings.anchor,
                expected[5].parse::<Timestamp>().unwrap(),
                "{label}"
            );
            assert_eq!(settings.cloud_uri, expected[6], "{label}");
        };
        check("v1", EXAMPLE.into());
        check(
            "v1_null",
            EXAMPLE.replace(
                "\"schemaVersion\": 1,",
                "\"schemaVersion\": 1, \"sessionId\": null,",
            ),
        );
        check(
            "v2",
            v2.replace(
                "\"schemaVersion\": 2,",
                "\"schemaVersion\": 2, \"sessionId\": \"s1\",",
            ),
        );
        check("v2_missing", v2.clone());
        check(
            "v2_blank",
            v2.replace(
                "\"schemaVersion\": 2,",
                "\"schemaVersion\": 2, \"sessionId\": \" \",",
            ),
        );
        check("duration_numeric", EXAMPLE.replace("\"PT5M\"", "300"));
        check(
            "duration_fractional",
            EXAMPLE.replace("\"PT5M\"", "300.000000001"),
        );
        check(
            "duration_signed_component",
            EXAMPLE.replace("PT5M", "PT1M-0.1S"),
        );
        check("duration_trailing_t", EXAMPLE.replace("PT5M", "P1DT"));
        check("duration_spaces", EXAMPLE.replace("PT5M", " PT5M "));
        check(
            "anchor_numeric_direct",
            EXAMPLE.replace("\"2026-10-04T10:00:00Z\"", "1791108000.123456789"),
        );
        check(
            "anchor_negative",
            EXAMPLE.replace("\"2026-10-04T10:00:00Z\"", "-0.5"),
        );
        check(
            "cloud_preserve",
            EXAMPLE.replace("http://cloud:8080", "http://CLOUD:80/fn/../cloud"),
        );
        check(
            "cloud_malformed_authority",
            EXAMPLE.replace("http://cloud:8080", "http://cloud_host:8080"),
        );
        check(
            "cloud_query",
            EXAMPLE.replace("http://cloud:8080", "http://cloud:8080?mode=x"),
        );
        check(
            "too_many_peers_for_queue",
            EXAMPLE.replace("\"maxPeers\": 16", "\"maxPeers\": 17"),
        );
    }

    #[test]
    fn cloud_uri_requires_a_well_formed_host_and_path_before_url_normalization() {
        let mut settings: serde_json::Value = serde_json::from_str(EXAMPLE).unwrap();
        for uri in [
            "https://cloud.example/%",
            "https://cloud.example/%2",
            "https://cloud.example/%2x",
            "https://cloud.example../run",
            "https://cloud.example/[bad]",
        ] {
            settings["cloudUri"] = uri.into();
            assert_eq!(
                OneShotSettings::decode(settings.to_string().as_bytes()),
                Err(SettingsError::Invalid),
                "{uri}"
            );
        }
        for uri in ["https://cloud.example./ok%2F%ab", "http://[::1]:8080/run"] {
            settings["cloudUri"] = uri.into();
            assert!(
                OneShotSettings::decode(settings.to_string().as_bytes()).is_ok(),
                "{uri}"
            );
        }
    }

    #[test]
    fn settings_validation_rejects_oversized_and_ambiguous_values() {
        let invalid = |body: &str| {
            assert_eq!(
                OneShotSettings::decode(body.as_bytes()),
                Err(SettingsError::Invalid)
            )
        };
        invalid(&EXAMPLE.replace(
            "\"schemaVersion\": 1",
            "\"schemaVersion\": 1, \"schemaVersion\": 2",
        ));
        invalid(&EXAMPLE.replace("\"schemaVersion\": 1", "\"schemaVersion\": 1, \"extra\": 2"));
        invalid(&EXAMPLE.replace(
            "\"memoryCapacityMiB\": 1024",
            "\"memoryCapacityMiB\": 2147483648",
        ));
        invalid(&EXAMPLE.replace("\"flowQuantum\": 1", "\"flowQuantum\": 1e500"));
        invalid(&EXAMPLE.replace("\"allowSynthetic\": true", "\"allowSynthetic\": null"));
        let template: serde_json::Value = serde_json::from_str(EXAMPLE).unwrap();
        let mut large = template.clone();
        large["functions"] = (0..129)
            .map(|id| (format!("f{id}"), template["functions"]["f"].clone()))
            .collect::<serde_json::Map<_, _>>()
            .into();
        invalid(&large.to_string());
        assert_eq!(
            OneShotSettings::decode(&vec![b' '; MAX_BYTES + 1]),
            Err(SettingsError::Invalid)
        );
    }

    #[cfg(unix)]
    #[test]
    fn observation_budgets_preserve_resources_and_round_count() {
        let baseline = OneShotSettings::decode(EXAMPLE.as_bytes()).unwrap();
        let mut body: serde_json::Value = serde_json::from_str(EXAMPLE).unwrap();
        body["period"] = "PT6M".into();
        body["leadTime"] = "PT90S".into();
        body["preparationBudget"] = "PT10S".into();
        body["maxOperationalFraction"] = 1.0.into();
        body["negotiation"]["auctionBudget"] = "PT60S".into();
        body["negotiation"]["peerTimeout"] = "PT5S".into();
        body["negotiation"]["solverBudget"] = "PT5S".into();
        body["negotiation"]["maxAuctionFraction"] = 1.0.into();
        body["negotiation"]["maxRounds"] = 8.into();
        let mut configured = OneShotSettings::decode(&serde_json::to_vec(&body).unwrap()).unwrap();
        assert!(configured.fits_operational_budget());
        assert_eq!(configured.negotiation.max_rounds, 8);
        assert_eq!(configured.memory_capacity_mib, baseline.memory_capacity_mib);
        assert_eq!(configured.max_solver_states, baseline.max_solver_states);
        assert_eq!(configured.max_solver_bytes, baseline.max_solver_bytes);
        assert_eq!(configured.functions, baseline.functions);

        for invalid in [0.0, -1.0, 1.01, f64::NAN, f64::INFINITY] {
            configured.negotiation.max_auction_fraction = invalid;
            assert!(!configured.negotiation.is_valid(), "{invalid}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn logical_lead_covers_the_auction_and_legacy_lead_covers_both_budgets() {
        let legacy = OneShotSettings::decode(EXAMPLE.as_bytes()).unwrap();
        let mut logical = OneShotSettings::decode(
            EXAMPLE
                .replace(
                    "\"schemaVersion\": 1,",
                    "\"schemaVersion\": 2, \"sessionId\": \"session\",",
                )
                .as_bytes(),
        )
        .unwrap();
        logical.lead_time = "PT5S".parse().unwrap();
        assert!(logical.fits_operational_budget());
        logical.lead_time = "PT4.999S".parse().unwrap();
        assert!(!logical.fits_operational_budget());

        let mut legacy = legacy;
        legacy.lead_time = "PT6S".parse().unwrap();
        assert!(!legacy.fits_operational_budget());
        legacy.lead_time = "PT7S".parse().unwrap();
        assert!(legacy.fits_operational_budget());
    }

    #[test]
    fn publication_checks_live_capabilities_and_keeps_acquired_revisions() {
        let store = OneShotConfigurationStore::default();
        let settings = || OneShotSettings::decode(EXAMPLE.as_bytes()).unwrap();
        assert!(settings().allow_synthetic);
        assert!(!settings().scheduled);
        assert_eq!(
            store.replace(1, settings(), false, false),
            Err(SettingsError::RevisionConflict)
        );
        assert_eq!(
            store.replace(0, settings(), true, false),
            Err(SettingsError::Invalid)
        );
        assert!(store.snapshot().is_none());
        let initial = store.replace(0, settings(), true, true).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let attempt = || {
                barrier.wait();
                store.replace(1, settings(), true, true)
            };
            let first = scope.spawn(attempt);
            let second = scope.spawn(attempt);
            [first.join().unwrap(), second.join().unwrap()]
        });
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(SettingsError::RevisionConflict)))
                .count(),
            1
        );
        assert_eq!(initial.revision, 1);
        assert_eq!(store.snapshot().unwrap().revision, 2);
    }
}
