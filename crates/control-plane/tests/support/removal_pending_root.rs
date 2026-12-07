//! Independent D23 state checks. No provider or completed DELETE is implied.
use crate::catalog::{Catalog, CatalogEntry, CatalogLimits, DeploymentMetadata};
use crate::registry::{DispatchLookup, Registry, RegistryError};
use nanofaas_protocol::{ExecutionMode, FunctionSpec};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-root-removal-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn managed_entry() -> CatalogEntry {
    let spec: FunctionSpec = serde_json::from_value(json!({
        "name":"pending-root", "image":"unused", "executionMode":"DEPLOYMENT",
        "timeoutMs":1000, "maxRetries":0, "concurrency":1, "queueSize":10
    }))
    .unwrap();
    let mut metadata = DeploymentMetadata::non_managed(Some(ExecutionMode::Deployment), None);
    metadata.deployment_backend = Some("k8s".into());
    metadata.desired_replicas = Some(3);
    metadata.deployment_objects = BTreeMap::from([
        ("deployment".into(), "complete-recovery-id-".repeat(100)),
        ("service".into(), "fn-pending-root".into()),
    ]);
    CatalogEntry::new(spec, Some(metadata))
}

#[test]
fn removal_pending_root_real_catalog_retains_full_identifiers_and_volatile_marker() {
    let scratch = Scratch::new();
    let path = scratch.0.join("catalog.json");
    let catalog = Catalog::new(path.clone());
    let limits = CatalogLimits {
        max_functions: 4,
        max_bytes: 64 * 1024,
    };
    let entry = managed_entry();
    catalog.save(std::slice::from_ref(&entry), limits).unwrap();
    let before = std::fs::read(&path).unwrap();
    let mut registry = Registry::restore(catalog.load(limits).unwrap(), 4, 64 * 1024).unwrap();
    let generation = registry.generation("pending-root");
    assert!(registry.mark_removal_pending("pending-root", vec!["Service/fn-pending-root".into()]));
    assert!(matches!(
        registry.remove("pending-root"),
        Err(RegistryError::RemovalPending { .. })
    ));
    assert!(registry.list().is_empty());
    assert_eq!(registry.generation("pending-root"), generation);
    assert_eq!(registry.catalog_entries(), vec![entry.clone()]);
    catalog.save(&registry.catalog_entries(), limits).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), before);

    let restored = Registry::restore(catalog.load(limits).unwrap(), 4, 64 * 1024).unwrap();
    assert_eq!(restored.catalog_entries(), vec![entry]);
    assert!(matches!(
        restored.dispatch_lookup("pending-root"),
        DispatchLookup::Unavailable { .. }
    ));
    assert!(restored.list().is_empty());
}

#[test]
fn removal_pending_root_replacement_is_bounded_and_does_not_accumulate() {
    let entry = managed_entry();
    let mut registry = Registry::restore(vec![entry.clone()], 4, 64 * 1024).unwrap();
    let base = registry.stats().bytes;
    let resource = "🦀".repeat(700);
    assert!(registry.mark_removal_pending("pending-root", vec![resource.clone(); 90]));
    let large = registry.stats().bytes;
    assert!(large > base);
    let DispatchLookup::RemovalPending {
        remaining_resources,
        ..
    } = registry.dispatch_lookup("pending-root")
    else {
        panic!("expected removal-pending outcome");
    };
    assert_eq!(remaining_resources.len(), 64);
    assert!(remaining_resources.iter().all(|s| s.chars().count() == 512));
    for _ in 0..5 {
        assert!(registry.mark_removal_pending("pending-root", vec![resource.clone(); 90]));
        assert_eq!(registry.stats().bytes, large);
    }
    assert!(registry.mark_removal_pending("pending-root", vec!["Service/small".into()]));
    let small = registry.stats().bytes;
    assert!(small > base && small < large);
    assert!(!registry.mark_removal_pending("missing", vec!["ignored".into()]));
    assert_eq!(registry.stats().bytes, small);
    assert_eq!(registry.stats().functions, 1);
    assert_eq!(registry.catalog_entries(), vec![entry]);
}

#[test]
fn removal_diagnostics_preserve_nonbreaking_text_and_replace_java_blank_text() {
    let mut registry = Registry::restore(vec![managed_entry()], 4, 64 * 1024).unwrap();
    assert!(
        registry.mark_removal_pending("pending-root", vec!["\u{00a0}".into(), "\u{001c}".into()])
    );
    let DispatchLookup::RemovalPending {
        remaining_resources,
        ..
    } = registry.dispatch_lookup("pending-root")
    else {
        panic!("expected removal-pending outcome");
    };
    assert_eq!(
        remaining_resources,
        ["\u{00a0}", "provider state could not be verified"]
    );
}

#[test]
fn restoration_rebuilds_public_metadata_and_charges_the_restored_record() {
    let entry = managed_entry();
    let mut registry = Registry::restore(vec![entry], 4, 64 * 1024).unwrap();
    let mut detached = registry.detach("pending-root").unwrap();
    let old_generation = detached.generation;
    detached
        .entry
        .deployment_metadata
        .deployment_objects
        .insert("service".into(), "longer-\"reconciled\"-service-é\n".into());
    let expected = crate::registry::response_for(&detached.entry);
    let restored = registry.restore_detached(detached, None).unwrap();
    assert_ne!(restored, old_generation);
    assert_eq!(registry.get("pending-root"), Some(expected.clone()));
    assert_eq!(
        registry.stats().bytes,
        serde_json::to_vec(&expected).unwrap().len() + crate::registry::ENTRY_OVERHEAD_BYTES
    );
}
