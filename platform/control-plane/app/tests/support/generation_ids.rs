//! Internal checks for the shared process-wide generation allocator. Included
//! from `lib.rs` under `#[cfg(test)]`; production never exposes these helpers.

use crate::capacity::CapacityRegistry;
use crate::catalog_coordinator::MutationError;
use crate::config::{Config, FunctionDefaults};
use crate::registry::{DispatchLookup, FunctionUpdateRequest, Registry};
use crate::resolve::{ResolvedFunctionSpec, resolve};
use crate::state::AppState;
use serde_json::json;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

fn resolved(name: &str) -> ResolvedFunctionSpec {
    resolve(
        serde_json::from_value(json!({
            "name": name,
            "image": "unused",
            "executionMode": "EXTERNAL",
            "endpointUrl": "http://127.0.0.1:1/",
            "maxRetries": 0
        }))
        .expect("spec JSON"),
        FunctionDefaults::default(),
        Duration::from_secs(30 * 60),
    )
    .expect("valid spec")
}

fn register(registry: &mut Registry, name: &str) -> u64 {
    registry
        .register(resolved(name), 16, 64 * 1024)
        .expect("registration");
    registry.generation(name).expect("generation")
}

fn generation(state: &AppState, name: &str) -> u64 {
    match state.dispatch_lookup(name) {
        DispatchLookup::Available(_, generation) => generation,
        other => panic!("expected an available function: {other:?}"),
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "nanofaas-generation-ids-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir(&path).expect("create test directory");
        Self(path)
    }

    fn catalog(&self) -> PathBuf {
        self.0.join("functions.json")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn independent_registries_do_not_reuse_identities() {
    let mut first = Registry::new();
    let mut second = Registry::new();
    let first_id = register(&mut first, "first");
    let second_id = register(&mut second, "second");
    assert_ne!(
        first_id, second_id,
        "separate registries must not mint the same process identity"
    );
}

#[test]
fn cloned_and_discarded_candidates_do_not_reuse_identities() {
    let live = Registry::new();
    let mut first_candidate = live.clone();
    let mut second_candidate = live.clone();
    let first_id = register(&mut first_candidate, "first");
    let second_id = register(&mut second_candidate, "second");
    assert_ne!(
        first_id, second_id,
        "two candidates cloned from one registry must not reuse an identity"
    );

    let mut discarded = live.clone();
    let burned_id = register(&mut discarded, "discarded");
    drop(discarded);
    let mut committed = live.clone();
    let committed_id = register(&mut committed, "committed");
    assert_ne!(
        burned_id, committed_id,
        "a discarded candidate may burn an identity but must not reuse it"
    );
}

#[test]
fn concurrent_allocation_is_unique_and_positive() {
    const THREADS: usize = 16;
    let barrier = Arc::new(Barrier::new(THREADS));
    let ids = Arc::new(Mutex::new(Vec::with_capacity(THREADS)));
    let mut handles = Vec::new();
    for _ in 0..THREADS {
        let barrier = Arc::clone(&barrier);
        let ids = Arc::clone(&ids);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let id = crate::generation::allocate().expect("allocated identity");
            ids.lock().expect("identity list").push(id);
        }));
    }
    for handle in handles {
        handle.join().expect("allocation thread");
    }

    let ids = ids.lock().expect("identity list");
    assert!(ids.iter().all(|id| *id > 0));
    let mut unique = ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        ids.len(),
        "allocated identities must be unique"
    );
}

#[test]
fn allocator_exhaustion_is_checked_without_wrap_or_reuse() {
    let initial = AtomicU64::new(1);
    assert_eq!(crate::generation::allocate_from(&initial), Some(1));
    assert_eq!(crate::generation::allocate_from(&initial), Some(2));
    assert_eq!(initial.load(Ordering::SeqCst), 3);

    let local = AtomicU64::new(u64::MAX - 1);
    let last = crate::generation::allocate_from(&local).expect("last identity");
    assert_eq!(last, u64::MAX - 1);
    assert!(last > 0);
    assert_eq!(local.load(Ordering::SeqCst), u64::MAX);
    assert_eq!(crate::generation::allocate_from(&local), None);
    assert_eq!(
        local.load(Ordering::SeqCst),
        u64::MAX,
        "a failed allocation must not advance or wrap the counter"
    );

    let exhausted = AtomicU64::new(u64::MAX);
    assert_eq!(crate::generation::allocate_from(&exhausted), None);
    assert_eq!(exhausted.load(Ordering::SeqCst), u64::MAX);
}

#[test]
fn registry_and_capacity_foundation_share_the_process_allocator() {
    let mut registry = Registry::new();
    let mut ids = Vec::new();
    for index in 0..4 {
        ids.push(register(&mut registry, &format!("registry-{index}")));
    }

    let capacity = CapacityRegistry::new();
    for index in 0..4 {
        ids.push(
            capacity
                .register(&format!("capacity-{index}"), 1)
                .expect("capacity registration")
                .id,
        );
    }

    let mut unique = ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        ids.len(),
        "registry and capacity identities must come from one source"
    );
    assert!(ids.iter().all(|id| *id > 0));
}

#[tokio::test]
async fn patch_preserves_identity_and_delete_recreate_changes_it() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .expect("in-memory state");
    state
        .register_function(resolved("patch"))
        .await
        .expect("register");
    let before = generation(&state, "patch");

    state
        .update_function(
            "patch",
            FunctionUpdateRequest {
                concurrency: Some(2),
                timeout_ms: None,
                max_retries: None,
                concurrency_control: None,
                ..Default::default()
            },
        )
        .await
        .expect("patch");
    assert_eq!(
        generation(&state, "patch"),
        before,
        "PATCH must preserve the registration identity"
    );

    state.remove_function("patch").await.expect("delete");
    state
        .register_function(resolved("patch"))
        .await
        .expect("re-register");
    assert_ne!(
        generation(&state, "patch"),
        before,
        "delete/recreate must allocate a new identity"
    );
}

#[tokio::test]
async fn failed_candidate_save_does_not_change_live_identity() {
    let dir = TempDir::new("save-failure");
    let state = AppState::new(Config {
        experimental_in_memory: false,
        catalog_path: dir.catalog(),
        ..Config::default()
    })
    .await
    .expect("persistent state");
    state
        .register_function(resolved("kept"))
        .await
        .expect("register kept");
    let kept = generation(&state, "kept");

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let failed = state
        .register_function(resolved("failed"))
        .await
        .expect_err("injected file-sync failure");
    assert!(matches!(failed, MutationError::SaveFailed(_)), "{failed:?}");
    assert!(state.get_function("failed").is_none());
    assert_eq!(
        generation(&state, "kept"),
        kept,
        "a non-committed candidate must not alter a live identity"
    );

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterRename);
    let uncertain = state
        .register_function(resolved("uncertain"))
        .await
        .expect_err("injected post-rename failure");
    assert!(
        matches!(uncertain, MutationError::CommitUncertain(_)),
        "{uncertain:?}"
    );
    assert!(state.get_function("uncertain").is_none());
    assert_eq!(
        generation(&state, "kept"),
        kept,
        "an uncertain commit must not alter the visible registry identity"
    );
    assert!(!state.is_ready());
}
