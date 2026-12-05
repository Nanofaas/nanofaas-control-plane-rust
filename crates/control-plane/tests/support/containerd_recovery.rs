use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use nanofaas_protocol::{ExecutionMode, FunctionSpec};
use serde_json::json;

use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata};
use crate::containerd_recovery::{
    AttemptIdentity, AttemptPhase, AttemptRecord, RecordError, RecoveryLocation, read, store,
    validate_unique,
};
use crate::deployment_result::{CONTAINERD_ATTEMPT_RECORD_KEY, CONTAINERD_BACKEND_ID};
use crate::registry::{Registry, response_for, retained_bytes};

const BUDGET: usize = 16 * 1024;

fn pending_record() -> AttemptRecord {
    AttemptRecord::pending(
        RecoveryLocation {
            socket_path: "/run/containerd/containerd.sock".to_owned(),
            namespace: "nanofaas".to_owned(),
            state_directory: "/run/nanofaas/attempts".to_owned(),
            receipt_directory: "/var/lib/nanofaas/cni".to_owned(),
        },
        AttemptIdentity {
            container_id: "example-1".to_owned(),
            token: [0xab; 16],
            snapshot_key: "example-snapshot".to_owned(),
            parent_chain_id: format!("sha256:{}", "a".repeat(64)),
            lease_id: "example-lease".to_owned(),
        },
    )
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let parent = std::env::temp_dir();
        for _ in 0..32 {
            let path = parent.join(format!(
                "nanofaas-containerd-recovery-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create test scratch: {error}"),
            }
        }
        panic!("could not create unique scratch directory");
    }

    fn catalog_path(&self) -> PathBuf {
        self.0.join("functions.json")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn limits() -> CatalogLimits {
    CatalogLimits {
        max_functions: 8,
        max_bytes: BUDGET,
    }
}

fn function_spec() -> FunctionSpec {
    serde_json::from_value(json!({
        "name": "containerd-fn",
        "image": "example:latest",
        "executionMode": "DEPLOYMENT",
        "scalingConfig": {"minReplicas": 1}
    }))
    .expect("valid function spec")
}

fn deployment_metadata(objects: BTreeMap<String, String>) -> DeploymentMetadata {
    DeploymentMetadata::new(
        Some(ExecutionMode::Deployment),
        Some(ExecutionMode::Deployment),
        Some(CONTAINERD_BACKEND_ID.to_owned()),
        None,
        None,
        Some(objects),
        Some(1),
    )
    .expect("valid deployment metadata")
}

fn catalog_entry(record: &AttemptRecord) -> CatalogEntry {
    let mut objects = BTreeMap::from([
        (
            "containerNamePrefix".to_string(),
            "containerd-fn".to_string(),
        ),
        ("operatorNote".to_string(), "preserved sibling".to_string()),
    ]);
    store(&mut objects, record, BUDGET).expect("store attempt record");
    CatalogEntry::new(function_spec(), Some(deployment_metadata(objects)))
}

#[test]
fn catalog_round_trip_preserves_private_record_and_phase() {
    let scratch = Scratch::new();
    let path = scratch.catalog_path();
    let mut record = pending_record();
    for phase in [
        AttemptPhase::Pending,
        AttemptPhase::Replacing,
        AttemptPhase::Published,
    ] {
        record.phase = phase;
        Catalog::new(&path)
            .save(&[catalog_entry(&record)], limits())
            .expect("save");
        let loaded = Catalog::new(&path).load(limits()).expect("load");
        let objects = &loaded[0].deployment_metadata.deployment_objects;
        assert_eq!(read(objects, BUDGET).unwrap().as_ref(), Some(&record));
        assert_eq!(objects["operatorNote"], "preserved sibling");
        assert!(
            objects[CONTAINERD_ATTEMPT_RECORD_KEY].contains(&"ab".repeat(16)),
            "token should be stored in canonical form"
        );
    }
}

#[test]
fn registry_projection_hides_only_the_private_containerd_key_and_counts_it() {
    let mut entry = catalog_entry(&pending_record());
    let response = response_for(&entry);
    assert!(
        !response
            .deployment_objects
            .contains_key(CONTAINERD_ATTEMPT_RECORD_KEY)
    );
    assert_eq!(
        response.deployment_objects["operatorNote"],
        "preserved sibling"
    );
    let objects = &entry.deployment_metadata.deployment_objects;
    let private_bytes =
        CONTAINERD_ATTEMPT_RECORD_KEY.len() + objects[CONTAINERD_ATTEMPT_RECORD_KEY].len();
    let minimum = retained_bytes(&response) + private_bytes;
    assert!(Registry::restore(vec![entry.clone()], 1, minimum - 1).is_err());
    let restored = Registry::restore(vec![entry.clone()], 1, minimum).unwrap();
    assert_eq!(restored.catalog_entries(), [entry.clone()]);

    entry.deployment_metadata.deployment_backend = Some("docker".to_owned());
    assert!(
        response_for(&entry)
            .deployment_objects
            .contains_key(CONTAINERD_ATTEMPT_RECORD_KEY)
    );
}

#[test]
fn missing_legacy_record_differs_from_malformed_or_unsupported_record() {
    let mut objects = BTreeMap::new();
    assert_eq!(read(&objects, BUDGET), Ok(None));
    let record = pending_record();
    let mut encoded = serde_json::to_value(&record).unwrap();
    encoded["version"] = json!(2);
    objects.insert(
        CONTAINERD_ATTEMPT_RECORD_KEY.to_owned(),
        encoded.to_string(),
    );
    assert_eq!(
        read(&objects, BUDGET),
        Err(RecordError::UnsupportedVersion(2))
    );
    encoded["version"] = json!(1);
    for invalid_token in ["AB".repeat(16), format!("+{}", "a".repeat(31))] {
        encoded["identity"]["token"] = json!(invalid_token);
        objects.insert(
            CONTAINERD_ATTEMPT_RECORD_KEY.to_owned(),
            encoded.to_string(),
        );
        assert_eq!(read(&objects, BUDGET), Err(RecordError::InvalidJson));
    }
}

#[test]
fn runtime_recovery_rejects_each_location_change() {
    let record = pending_record();
    assert_eq!(record.verify_location(&record.location), Ok(()));
    for config in [
        RecoveryLocation {
            socket_path: "/other.sock".to_owned(),
            ..record.location.clone()
        },
        RecoveryLocation {
            namespace: "other".to_owned(),
            ..record.location.clone()
        },
        RecoveryLocation {
            state_directory: "/elsewhere".to_owned(),
            ..record.location.clone()
        },
        RecoveryLocation {
            receipt_directory: "/other-cache".to_owned(),
            ..record.location.clone()
        },
    ] {
        assert_eq!(
            record.verify_location(&config),
            Err(RecordError::LocationMismatch)
        );
    }
}

#[test]
fn duplicate_runtime_handles_are_rejected_even_with_different_tokens() {
    let record = pending_record();
    let base = AttemptIdentity {
        container_id: "other".to_owned(),
        token: [0xcd; 16],
        snapshot_key: "other-snapshot".to_owned(),
        lease_id: "other-lease".to_owned(),
        ..record.identity.clone()
    };
    for (field, identity) in [
        (
            "token",
            AttemptIdentity {
                token: record.identity.token,
                ..base.clone()
            },
        ),
        (
            "container ID",
            AttemptIdentity {
                container_id: record.identity.container_id.clone(),
                ..base.clone()
            },
        ),
        (
            "snapshot key",
            AttemptIdentity {
                snapshot_key: record.identity.snapshot_key.clone(),
                ..base.clone()
            },
        ),
        (
            "lease ID",
            AttemptIdentity {
                lease_id: record.identity.lease_id.clone(),
                ..base.clone()
            },
        ),
    ] {
        let other = AttemptRecord::pending(record.location.clone(), identity);
        assert_eq!(
            validate_unique([&record, &other]),
            Err(RecordError::Duplicate(field))
        );
    }
    let other = AttemptRecord::pending(record.location.clone(), base);
    assert_eq!(validate_unique([&record, &other]), Ok(()));
}

#[test]
fn record_write_checks_size_and_structural_identity_before_mutating_map() {
    let mut objects = BTreeMap::new();
    let mut record = pending_record();
    assert_eq!(store(&mut objects, &record, 1), Err(RecordError::TooLarge));
    assert!(objects.is_empty());
    assert_eq!(store(&mut objects, &record, BUDGET), Ok(()));
    assert_eq!(read(&objects, 1), Err(RecordError::TooLarge));
    record.location.receipt_directory = "relative".to_owned();
    assert_eq!(
        store(&mut objects, &record, BUDGET),
        Err(RecordError::InvalidIdentity)
    );
    assert_eq!(read(&objects, BUDGET), Ok(Some(pending_record())));
}
