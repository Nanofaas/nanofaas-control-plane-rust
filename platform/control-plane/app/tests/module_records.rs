use nanofaas_control_plane::{AppState, Config, persistence::RecordStoreError};
use nanofaas_core_api::persistence::{MAX_RECORD_BYTES, MAX_RECORDS, ModuleRecordStore};
use nanofaas_core_services::atomic_file::test_hooks::{self, FaultPoint};
use std::{fs, path::PathBuf, sync::Arc};

struct Fixture(PathBuf);

impl Fixture {
    fn new(name: &str) -> Self {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("records-{name}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    async fn records(&self) -> Arc<dyn ModuleRecordStore> {
        let state = AppState::new(Config {
            catalog_path: self.0.join("functions.json"),
            ..Config::default()
        })
        .await
        .unwrap();
        let store = state.module_records().unwrap();
        assert!(Arc::ptr_eq(
            &store,
            &state.clone().module_records().unwrap()
        ));
        store
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn pinned_json_directory_is_limited_to_its_namespace_and_size() {
    use nanofaas_core_services::module_records::FileModuleRecordStore;
    let dir = Fixture::new("pinned");
    let store = FileModuleRecordStore::json_directory(dir.0.clone(), "cni", 2);
    fs::write(dir.0.join("old.json"), b"{}").unwrap();
    fs::write(dir.0.join("other.record"), b"{}").unwrap();
    assert_eq!(store.list("cni").unwrap(), ["old"]);
    assert!(store.get("other", "old").is_err());
    assert!(store.delete("other", "old").is_err());
    assert!(store.put("cni", "old", b"123").is_err());
    assert_eq!(store.get("cni", "old").unwrap().unwrap(), b"{}");
    store.put("cni", "old", b"[]").unwrap();
    assert_eq!(fs::read(dir.0.join("old.json")).unwrap(), b"[]");
    assert!(store.delete("cni", "old").unwrap());
    assert!(!dir.0.join("old.json").exists());
}

#[tokio::test]
async fn control_plane_exposes_one_store_with_java_layout_and_restart_semantics() {
    let dir = Fixture::new("restart");
    let store = dir.records().await;
    let root = dir.0.join("functions.json.records");
    assert_eq!(store.get("chain", "first").unwrap(), None);
    assert!(store.list("chain").unwrap().is_empty());
    assert!(!store.delete("chain", "first").unwrap());
    assert!(!root.exists());
    store.put("chain", "second", &[]).unwrap();
    store.put("chain", "first", b"old").unwrap();
    store.put("other", "first", &[]).unwrap();
    store.put("chain", "first", &[0, 1, 255]).unwrap();
    drop(store);
    assert_eq!(
        fs::read(root.join("chain/first.record")).unwrap(),
        [0, 1, 255]
    );
    fs::write(root.join("chain/from.java.record"), b"external").unwrap();
    fs::write(root.join("chain/second.record.~12.tmp"), b"ignored").unwrap();
    let store = dir.records().await;
    assert_eq!(
        store.list("chain").unwrap(),
        ["first", "from.java", "second"]
    );
    assert_eq!(
        store.get("chain", "from.java").unwrap().unwrap(),
        b"external"
    );
    assert!(store.delete("chain", "first").unwrap());
    assert_eq!(store.get("other", "first").unwrap(), Some(vec![]));
    assert_eq!(dir.records().await.get("chain", "first").unwrap(), None);
    let memory = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    assert!(memory.module_records().is_none());
}

#[tokio::test]
async fn quota_survives_restart_and_allows_replacement() {
    let dir = Fixture::new("quota");
    let store = dir.records().await;
    assert_eq!((MAX_RECORDS, MAX_RECORD_BYTES), (1024, 1 << 20));
    let large = vec![1; MAX_RECORD_BYTES + 1];
    store
        .put("chain", "first", &large[..MAX_RECORD_BYTES])
        .unwrap();
    assert!(store.put("chain", "first", &large).is_err());
    assert_eq!(
        store.get("chain", "first").unwrap().unwrap().len(),
        MAX_RECORD_BYTES
    );
    let space = dir.0.join("functions.json.records/chain");
    for i in 1..MAX_RECORDS {
        fs::File::create(space.join(format!("{i}.record"))).unwrap();
    }
    drop(store);
    let store = dir.records().await;
    assert!(store.put("chain", "extra", &[]).is_err());
    store.put("chain", "first", &[]).unwrap();
    store.put("other", "extra", &[]).unwrap();
    assert!(store.delete("chain", "first").unwrap());
    store.put("chain", "extra", &[]).unwrap();
    fs::write(space.join("extra.record"), large).unwrap();
    assert!(store.get("chain", "extra").is_err());
}

#[tokio::test]
async fn rejects_invalid_names_and_unsafe_paths() {
    let dir = Fixture::new("paths");
    let store = dir.records().await;
    for invalid in [
        "",
        ".",
        "..",
        "Bad",
        "a/b",
        "/absolute",
        "a\\b",
        "é",
        &"x".repeat(129),
    ] {
        assert!(store.list(invalid).is_err());
        assert!(store.put("chain", invalid, b"x").is_err());
        assert!(store.get("chain", invalid).is_err());
        assert!(store.delete("chain", invalid).is_err());
    }
    assert!(store.list("a.b").is_err());
    assert!(store.list(&"a".repeat(65)).is_err());
    store.put(&"a".repeat(64), &"b".repeat(128), b"").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let root = dir.0.join("functions.json.records");
        let target = dir.0.join("outside");
        fs::write(&target, b"safe").unwrap();
        symlink(&dir.0, root.join("escape")).unwrap();
        assert!(store.put("escape", "key", &[]).is_err());
        store.put("chain", "good", b"x").unwrap();
        let mode = |path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(root.join("chain")), 0o700);
        assert_eq!(mode(root.join("chain/good.record")), 0o600);
        symlink(&target, root.join("chain/link.record")).unwrap();
        assert!(store.get("chain", "link").is_err());
        assert!(store.put("chain", "link", &[]).is_err());
        assert!(store.delete("chain", "link").is_err());
        assert_eq!(fs::read(target).unwrap(), b"safe");
    }
}

#[tokio::test]
async fn reports_the_visibility_boundary_of_put_and_delete() {
    let dir = Fixture::new("faults");
    let store = dir.records().await;
    store.put("chain", "state", b"old").unwrap();
    test_hooks::arm(FaultPoint::AfterFileSync);
    assert!(matches!(
        store.put("chain", "state", b"new"),
        Err(RecordStoreError::NotCommitted(_))
    ));
    assert_eq!(store.get("chain", "state").unwrap().unwrap(), b"old");
    test_hooks::arm(FaultPoint::AfterRename);
    assert!(matches!(
        store.put("chain", "state", b"new"),
        Err(RecordStoreError::CommitUncertain(_))
    ));
    assert_eq!(store.get("chain", "state").unwrap().unwrap(), b"new");
    test_hooks::arm(FaultPoint::AfterDelete);
    assert!(matches!(
        store.delete("chain", "state"),
        Err(RecordStoreError::CommitUncertain(_))
    ));
    assert_eq!(store.get("chain", "state").unwrap(), None);
}
