//! Workload fingerprints for the payloads in the one-shot recipes.

use aws_lc_rs::digest::{SHA256, digest};
use serde_json::value::RawValue;
use std::{collections::BTreeMap, fmt::Write as _};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WorkloadHashError {
    Json,
    UnsupportedShape,
    NonFinite,
}

pub(crate) fn workload_hash(input: &RawValue) -> Result<String, WorkloadHashError> {
    // All current recipes calibrate flat objects. Borrow the original leaf
    // lexemes, avoiding a second JSON tree or a synthetic number-map marker.
    let fields: BTreeMap<String, &RawValue> =
        serde_json::from_str(input.get()).map_err(|_| WorkloadHashError::Json)?;
    for value in fields.values() {
        let raw = value.get();
        match raw.as_bytes().first() {
            Some(b'{' | b'[') => return Err(WorkloadHashError::UnsupportedShape),
            Some(b'-' | b'0'..=b'9')
                if raw.contains(['.', 'e', 'E'])
                    && !raw.parse::<f64>().is_ok_and(f64::is_finite) =>
            {
                return Err(WorkloadHashError::NonFinite);
            }
            _ => {}
        }
    }
    let canonical = serde_json::to_vec(&fields).map_err(|_| WorkloadHashError::Json)?;
    let mut hash = String::from("sha256:");
    for byte in digest(&SHA256, &canonical).as_ref() {
        write!(hash, "{byte:02x}").expect("writing to a string");
    }
    Ok(hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_shot_recipe_workloads_match_the_java_hashes() {
        let cases =
            include_str!("../../../../../tools/java-oracles/one-shot-workload-hash/recipes.tsv");
        let java =
            include_str!("../../../../../tools/java-oracles/one-shot-workload-hash/results.tsv");
        assert_eq!(cases.lines().count(), java.lines().count());
        for (case, expected) in cases.lines().zip(java.lines()) {
            let (recipe, payload) = case.split_once('\t').unwrap();
            let (hash, _) = expected.split_once('\t').unwrap();
            assert_eq!(
                workload_hash(serde_json::from_str(payload).unwrap()).unwrap(),
                hash,
                "{recipe}"
            );
        }
    }

    #[test]
    fn offload_delayed_neighbor_nested_calibration_is_outside_recipe_scope() {
        for input in [
            r#"{"payload":"value","nested":[1,2]}"#,
            r#"{"nested":[1,2],"payload":"value"}"#,
            r#"{"payload":"value","nested":{"value":1}}"#,
        ] {
            assert_eq!(
                workload_hash(serde_json::from_str(input).unwrap()),
                Err(WorkloadHashError::UnsupportedShape),
                "{input}"
            );
        }
    }

    #[test]
    fn overflow_cannot_match_an_infinity_string() {
        for input in [r#"{"v":1e1000}"#, r#"{"v":-1e1000}"#] {
            assert_eq!(
                workload_hash(serde_json::from_str(input).unwrap()),
                Err(WorkloadHashError::NonFinite)
            );
        }
        assert!(workload_hash(serde_json::from_str(r#"{"v":"Infinity"}"#).unwrap()).is_ok());
    }
}
