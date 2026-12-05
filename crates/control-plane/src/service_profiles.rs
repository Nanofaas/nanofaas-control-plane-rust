//! Content-addressed calibration evidence for one-shot epochs. Uploads are
//! decoded outside the lock. Epochs retain immutable revisions by reference.

use std::collections::{HashMap, HashSet};
use std::fmt::{self, Write};
use std::sync::{Arc, Mutex};

use aws_lc_rs::digest::{SHA256, digest};
use serde::de::{
    Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use crate::java_text::java_is_blank;

const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_RETAINED_BYTES: usize = 32 * 1024 * 1024;
const MAX_PROFILES: usize = 128;
const MAX_FUNCTIONS: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Purpose {
    WorkflowValidation,
    ScientificExperiment,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Profile {
    schema_version: i32,
    profile_id: String,
    provider: String,
    purpose: Purpose,
    synthetic: bool,
    source_commit: String,
    environment_fingerprint: String,
    #[serde(deserialize_with = "bounded_objects")]
    pub(crate) functions: Vec<CalibratedFunction>,
    #[serde(deserialize_with = "object")]
    environment: Environment,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Environment {
    host: String,
    vm: String,
    os: String,
    architecture: String,
    cpu: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CalibratedFunction {
    pub(crate) function: String,
    pub(crate) image_digest: String,
    pub(crate) runtime: String,
    pub(crate) backend: String,
    pub(crate) input_hash: String,
    #[serde(deserialize_with = "decimal")]
    pub(crate) cpu_quota: f64,
    #[serde(rename = "memoryMiB")]
    pub(crate) memory_mib: i64,
    replicas: i32,
    #[serde(deserialize_with = "bounded_list")]
    pub(crate) co_location: Vec<String>,
    #[serde(deserialize_with = "decimal")]
    pub(crate) service_seconds: f64,
    #[serde(deserialize_with = "object")]
    statistics: Statistics,
    #[serde(deserialize_with = "object")]
    pub(crate) validity: Validity,
    #[serde(deserialize_with = "object")]
    measurement: Measurement,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Statistics {
    sample_count: i64,
    #[serde(deserialize_with = "decimal")]
    mean_seconds: f64,
    #[serde(deserialize_with = "decimal")]
    stddev_seconds: f64,
    #[serde(deserialize_with = "decimal")]
    p95_seconds: f64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Validity {
    pub(crate) min_replicas: i32,
    pub(crate) max_replicas: i32,
    #[serde(deserialize_with = "decimal")]
    max_relative_capacity_error: f64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Measurement {
    warmup_invocations: i64,
    includes_cold_starts: bool,
    occupancy: String,
    raw_samples_hash: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredProfile {
    pub(crate) revision: i64,
    pub(crate) content_hash: String,
    pub(crate) profile: Profile,
    pub(crate) bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProfileError {
    RevisionConflict,
    BadHashOrSize,
    Invalid,
    RetentionExhausted,
    Missing,
    Incompatible,
}

#[derive(Default)]
pub(crate) struct ServiceProfileStore {
    entries: Mutex<HashMap<String, Arc<StoredProfile>>>,
}

impl ServiceProfileStore {
    pub(crate) fn get(&self, id: &str) -> Option<Arc<StoredProfile>> {
        self.entries
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(id)
            .cloned()
    }

    pub(crate) fn replace(
        &self,
        id: &str,
        expected: i64,
        hash: &str,
        body: &[u8],
    ) -> Result<Arc<StoredProfile>, ProfileError> {
        if !valid_text(id) {
            return Err(ProfileError::Invalid);
        }
        if expected != self.get(id).map_or(0, |entry| entry.revision) {
            return Err(ProfileError::RevisionConflict);
        }
        if body.is_empty() || body.len() > MAX_BYTES || content_hash(body) != hash {
            return Err(ProfileError::BadHashOrSize);
        }
        let JsonObject(profile) = serde_json::from_slice::<JsonObject<Profile>>(body)
            .map_err(|_| ProfileError::Invalid)?;
        if profile.profile_id != id || !profile.is_valid() {
            return Err(ProfileError::Invalid);
        }
        let revision = expected
            .checked_add(1)
            .ok_or(ProfileError::RetentionExhausted)?;
        let replacement = Arc::new(StoredProfile {
            revision,
            content_hash: hash.into(),
            profile,
            bytes: body.len(),
        });
        let previous = {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let old = entries.get(id);
            if expected != old.map_or(0, |entry| entry.revision) {
                return Err(ProfileError::RevisionConflict);
            }
            let bytes = entries.values().map(|entry| entry.bytes).sum::<usize>()
                - old.map_or(0, |entry| entry.bytes)
                + replacement.bytes;
            if bytes > MAX_RETAINED_BYTES || (old.is_none() && entries.len() >= MAX_PROFILES) {
                return Err(ProfileError::RetentionExhausted);
            }
            entries.insert(id.into(), Arc::clone(&replacement))
        };
        drop(previous);
        Ok(replacement)
    }

    pub(crate) fn compatible<'a>(
        &self,
        id: &str,
        fingerprint: &str,
        purpose: Purpose,
        allow_synthetic: bool,
        function_names: impl IntoIterator<Item = &'a str>,
    ) -> Result<Arc<StoredProfile>, ProfileError> {
        let stored = self.get(id).ok_or(ProfileError::Missing)?;
        let profile = &stored.profile;
        if profile.environment_fingerprint != fingerprint
            || profile.purpose != purpose
            || (profile.synthetic && (!allow_synthetic || purpose != Purpose::WorkflowValidation))
            || profile
                .functions
                .iter()
                .map(|function| function.function.as_str())
                .collect::<HashSet<_>>()
                != function_names.into_iter().collect()
        {
            return Err(ProfileError::Incompatible);
        }
        Ok(stored)
    }
}

impl Profile {
    fn is_valid(&self) -> bool {
        let env = &self.environment;
        let mut names = HashSet::with_capacity(self.functions.len());
        self.schema_version == 1
            && [
                &self.profile_id,
                &self.provider,
                &env.host,
                &env.vm,
                &env.os,
                &env.architecture,
                &env.cpu,
            ]
            .into_iter()
            .all(|text| valid_text(text))
            && lowercase_hex(&self.source_commit, 40)
            && valid_digest(&self.environment_fingerprint)
            && !self.functions.is_empty()
            && self
                .functions
                .iter()
                .all(|function| function.is_valid() && names.insert(&function.function))
    }
}

impl CalibratedFunction {
    fn is_valid(&self) -> bool {
        let mut colocated = HashSet::with_capacity(self.co_location.len());
        valid_text(&self.function)
            && valid_text(&self.runtime)
            && valid_text(&self.backend)
            && valid_digest(&self.image_digest)
            && valid_digest(&self.input_hash)
            && self.cpu_quota > 0.0
            && self.memory_mib > 0
            && self.replicas > 0
            && self.service_seconds > 0.0
            && self
                .co_location
                .iter()
                .all(|name| valid_text(name) && colocated.insert(name))
            && self.statistics.sample_count > 0
            && self.statistics.mean_seconds > 0.0
            && self.statistics.p95_seconds > 0.0
            && self.statistics.stddev_seconds >= 0.0
            && self.validity.min_replicas >= 0
            && self.validity.min_replicas <= self.replicas
            && self.replicas <= self.validity.max_replicas
            && self.validity.max_relative_capacity_error >= 0.0
            && self.measurement.warmup_invocations >= 0
            && !self.measurement.includes_cold_starts
            && self.measurement.occupancy == "physical-handler"
            && valid_digest(&self.measurement.raw_samples_hash)
    }
}

// A named Serde struct also accepts a positional array by default. These
// profiles use named JSON objects, including inside the function list.
struct JsonObject<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for JsonObject<T> {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        object(decoder).map(Self)
    }
}

fn object<'de, D, T>(decoder: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Object<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a profile object with named fields")
        }

        fn visit_map<A: MapAccess<'de>>(self, entries: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(entries))
        }
    }
    decoder.deserialize_map(Object(std::marker::PhantomData))
}

fn bounded_objects<'de, D, T>(decoder: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    let items = bounded_list::<D, JsonObject<T>>(decoder)?;
    Ok(items.into_iter().map(|item| item.0).collect())
}

fn bounded_list<'de, D, T>(decoder: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct List<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for List<T> {
        type Value = Vec<T>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "an array of at most {MAX_FUNCTIONS} items")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut values: A) -> Result<Self::Value, A::Error> {
            let mut items = Vec::new();
            while items.len() < MAX_FUNCTIONS {
                match values.next_element()? {
                    Some(item) => items.push(item),
                    None => return Ok(items),
                }
            }
            if values.next_element::<IgnoredAny>()?.is_some() {
                return Err(A::Error::custom("too many profile items"));
            }
            Ok(items)
        }
    }
    decoder.deserialize_seq(List(std::marker::PhantomData))
}

fn decimal<'de, D: Deserializer<'de>>(decoder: D) -> Result<f64, D::Error> {
    let raw = <&RawValue>::deserialize(decoder)?.get();
    if raw.bytes().filter(u8::is_ascii_digit).take(65).count() > 64 {
        return Err(D::Error::custom("profile number exceeds 64 digits"));
    }
    raw.parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| D::Error::custom("expected a finite profile number"))
}

fn valid_text(value: &str) -> bool {
    value.encode_utf16().take(257).count() <= 256 && !java_is_blank(value)
}

fn lowercase_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn valid_digest(value: &str) -> bool {
    value
        .strip_prefix("sha256:")
        .is_some_and(|hex| lowercase_hex(hex, 64))
}

fn content_hash(body: &[u8]) -> String {
    let mut hash = String::with_capacity(71);
    hash.push_str("sha256:");
    for value in digest(&SHA256, body).as_ref() {
        write!(hash, "{value:02x}").expect("writing to String cannot fail");
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str =
        include_str!("../../../tools/java-oracles/one-shot-service-profiles/profile.json");

    #[test]
    fn matches_pinned_java_profile_uploads() {
        let store = ServiceProfileStore::default();
        let cases = [
            ("initial", "profile", 0, EXAMPLE.into(), true),
            ("revision_before_hash", "profile", 0, "{}".into(), false),
            ("wrong_hash", "profile", 1, EXAMPLE.into(), false),
            ("profile_id_mismatch", "other", 0, EXAMPLE.into(), true),
            (
                "sample_count_missing",
                "profile",
                1,
                EXAMPLE.replace("\"sampleCount\": 100,", ""),
                true,
            ),
            (
                "unknown_key",
                "profile",
                1,
                EXAMPLE.replace(
                    "\"sampleCount\": 100",
                    "\"sampleCount\": 100, \"unknown\": 0",
                ),
                true,
            ),
            (
                "sample_count_coercion",
                "profile",
                1,
                EXAMPLE.replace("\"sampleCount\": 100", "\"sampleCount\": 100.0"),
                true,
            ),
            (
                "occupancy",
                "profile",
                1,
                EXAMPLE.replace("physical-handler", "logical-request"),
                true,
            ),
            (
                "duplicate_colocation",
                "profile",
                1,
                EXAMPLE.replace("\"coLocation\": []", "\"coLocation\": [\"g\", \"g\"]"),
                true,
            ),
            (
                "colocation_limit",
                "profile",
                1,
                EXAMPLE.replace(
                    "\"coLocation\": []",
                    &format!("\"coLocation\": [{}\"y\"]", "\"x\",".repeat(128)),
                ),
                true,
            ),
            (
                "java_blank",
                "profile",
                1,
                EXAMPLE.replace("\"test-cpu\"", "\"\\u001c\""),
                true,
            ),
            (
                "nonbreaking_space",
                "profile",
                1,
                EXAMPLE.replace("\"test-cpu\"", "\"\\u00a0\""),
                true,
            ),
            (
                "overflow_double",
                "profile",
                2,
                EXAMPLE.replace("\"serviceSeconds\": 1", "\"serviceSeconds\": 1e500"),
                true,
            ),
            (
                "number_length",
                "profile",
                2,
                EXAMPLE.replace(
                    "\"serviceSeconds\": 1",
                    &format!("\"serviceSeconds\": 1.{}", "0".repeat(64)),
                ),
                true,
            ),
            (
                "environment_array",
                "profile",
                2,
                replace_environment_with_array(),
                true,
            ),
            ("replace_after_invalid", "profile", 2, EXAMPLE.into(), true),
            (
                "number_length_boundary",
                "profile",
                3,
                EXAMPLE.replace(
                    "\"serviceSeconds\": 1",
                    &format!("\"serviceSeconds\": 1e+{}", "0".repeat(63)),
                ),
                true,
            ),
        ];
        let expected =
            include_str!("../../../tools/java-oracles/one-shot-service-profiles/results.tsv");
        assert_eq!(cases.len(), expected.lines().count());
        for ((key, id, revision, profile, correct_hash), expected) in
            cases.into_iter().zip(expected.lines())
        {
            let hash = if correct_hash {
                content_hash(profile.as_bytes())
            } else {
                format!("sha256:{}", "0".repeat(64))
            };
            let actual = match store.replace(id, revision, &hash, profile.as_bytes()) {
                Ok(stored) => format!(
                    "{key}\tok\t{}\t{}\t{}",
                    stored.revision, stored.content_hash, stored.bytes
                ),
                Err(ProfileError::RevisionConflict) => format!("{key}\tconflict"),
                Err(_) => format!("{key}\tinvalid"),
            };
            assert_eq!(actual, expected);
        }
    }

    fn replace_environment_with_array() -> String {
        let (prefix, rest) = EXAMPLE.split_once("\"environment\": {").unwrap();
        let (_, suffix) = rest.split_once("},").unwrap();
        format!(
            "{prefix}\"environment\": [\"local\",\"multipass\",\"linux\",\"aarch64\",\"test-cpu\"],{suffix}"
        )
    }

    #[test]
    fn concurrent_replacements_preserve_immutable_revision_and_validate_scope() {
        let store = ServiceProfileStore::default();
        let body = EXAMPLE.replace("\"synthetic\": false", "\"synthetic\": true");
        let hash = content_hash(body.as_bytes());
        let initial = store.replace("profile", 0, &hash, body.as_bytes()).unwrap();
        let fingerprint = initial.profile.environment_fingerprint.as_str();
        assert!(
            store
                .compatible(
                    "profile",
                    fingerprint,
                    Purpose::WorkflowValidation,
                    true,
                    ["f"]
                )
                .is_ok()
        );
        assert!(matches!(
            store.compatible(
                "profile",
                fingerprint,
                Purpose::WorkflowValidation,
                false,
                ["f"]
            ),
            Err(ProfileError::Incompatible)
        ));
        assert!(matches!(
            store.compatible(
                "profile",
                fingerprint,
                Purpose::WorkflowValidation,
                true,
                ["g"]
            ),
            Err(ProfileError::Incompatible)
        ));

        let gate = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let attempt = || {
                gate.wait();
                store.replace("profile", 1, &hash, body.as_bytes())
            };
            let a = scope.spawn(attempt);
            let b = scope.spawn(attempt);
            [a.join().unwrap(), b.join().unwrap()]
        });
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(ProfileError::RevisionConflict)))
                .count(),
            1
        );
        assert_eq!(initial.revision, 1);
        assert_eq!(store.get("profile").unwrap().revision, 2);
    }

    #[test]
    fn retention_bounds_allow_in_place_replacement() {
        let profiles = ServiceProfileStore::default();
        for number in 0..MAX_PROFILES {
            let id = format!("p{number}");
            let body = EXAMPLE.replace("\"profile\"", &format!("\"{id}\""));
            profiles
                .replace(&id, 0, &content_hash(body.as_bytes()), body.as_bytes())
                .unwrap();
        }
        let hash = content_hash(EXAMPLE.as_bytes());
        assert!(matches!(
            profiles.replace("profile", 0, &hash, EXAMPLE.as_bytes()),
            Err(ProfileError::RetentionExhausted)
        ));
        assert!(profiles.get("profile").is_none());
        let body = EXAMPLE.replace("\"profile\"", "\"p0\"");
        let replacement = profiles
            .replace("p0", 1, &content_hash(body.as_bytes()), body.as_bytes())
            .unwrap();
        assert_eq!(replacement.revision, 2);
        let wire = serde_json::to_value(replacement.as_ref()).unwrap();
        assert_eq!(wire["contentHash"], replacement.content_hash.as_str());
        assert_eq!(wire["profile"]["functions"][0]["memoryMiB"], 1);

        let bytes = ServiceProfileStore::default();
        let mut payload = Vec::new();
        for number in 0..(MAX_RETAINED_BYTES / MAX_BYTES) {
            let id = format!("b{number}");
            payload.clear();
            payload.extend(EXAMPLE.replace("\"profile\"", &format!("\"{id}\"")).bytes());
            payload.resize(MAX_BYTES, b' ');
            bytes
                .replace(&id, 0, &content_hash(&payload), &payload)
                .unwrap();
        }
        assert!(matches!(
            bytes.replace("profile", 0, &hash, EXAMPLE.as_bytes()),
            Err(ProfileError::RetentionExhausted)
        ));
        payload.push(b' ');
        assert!(matches!(
            bytes.replace("profile", 0, &content_hash(&payload), &payload),
            Err(ProfileError::BadHashOrSize)
        ));
        let smaller = EXAMPLE.replace("\"profile\"", "\"b0\"");
        bytes
            .replace(
                "b0",
                1,
                &content_hash(smaller.as_bytes()),
                smaller.as_bytes(),
            )
            .unwrap();
        assert!(
            bytes
                .replace("profile", 0, &hash, EXAMPLE.as_bytes())
                .is_ok()
        );
    }

    #[test]
    fn published_schema_matches_both_calibration_array_bounds() {
        let schema: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docs/contracts/one-shot/service-profile.schema.json"
        ))
        .unwrap();
        let functions = &schema["properties"]["functions"];
        let colocated = &functions["items"]["properties"]["coLocation"];
        assert_eq!(functions["maxItems"], MAX_FUNCTIONS);
        assert_eq!(colocated["maxItems"], MAX_FUNCTIONS);

        let fixture: serde_json::Value = serde_json::from_str(EXAMPLE).unwrap();
        for count in [MAX_FUNCTIONS, MAX_FUNCTIONS + 1] {
            let mut many_functions = fixture.clone();
            many_functions["functions"] = (0..count)
                .map(|index| {
                    let mut function = fixture["functions"][0].clone();
                    function["function"] = format!("f{index}").into();
                    function
                })
                .collect::<Vec<_>>()
                .into();
            let mut many_neighbors = fixture.clone();
            many_neighbors["functions"][0]["coLocation"] = (0..count)
                .map(|index| format!("peer-{index}"))
                .collect::<Vec<_>>()
                .into();
            for profile in [many_functions, many_neighbors] {
                let body = serde_json::to_vec(&profile).unwrap();
                let result = ServiceProfileStore::default().replace(
                    "profile",
                    0,
                    &content_hash(&body),
                    &body,
                );
                assert_eq!(result.is_ok(), count == MAX_FUNCTIONS);
            }
        }
    }
}
