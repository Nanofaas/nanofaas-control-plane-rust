//! Independent coverage for startup restore identity allocation.
#[test]
fn separate_catalog_restores_and_capacity_do_not_reuse_an_identity() {
    let spec = serde_json::from_value(serde_json::json!({
        "name": "restored", "image": "unused", "executionMode": "LOCAL"
    }))
    .unwrap();
    let entries = vec![crate::catalog::CatalogEntry::new(spec, None)];
    let first = crate::registry::Registry::restore(entries.clone(), 10, 1_000_000).unwrap();
    let second = crate::registry::Registry::restore(entries, 10, 1_000_000).unwrap();
    let first_id = first.generation("restored").unwrap();
    let second_id = second.generation("restored").unwrap();
    assert_ne!(
        first_id, second_id,
        "restore must use the shared allocator too"
    );
    let capacity = crate::capacity::CapacityRegistry::new();
    let third_id = capacity.register("restored", 1).unwrap().id;
    assert_ne!(first_id, third_id);
    assert_ne!(second_id, third_id);
    assert!(first_id > 0 && second_id > 0 && third_id > 0);
    assert_eq!(
        first.clone().generation("restored"),
        Some(first_id),
        "cloning existing records must preserve their identities"
    );
}
