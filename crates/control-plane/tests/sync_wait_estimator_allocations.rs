#![cfg(feature = "sync-queue")]
//! Dedicated test executable so allocation instrumentation stays out of the
//! control plane and other test binaries. Measure the estimator used in this build.

#[cfg(composed_modules)]
use nanofaas_sync_queue::sync_wait_estimator;
#[cfg(not(composed_modules))]
#[allow(dead_code)]
#[path = "../../../platform/modules/sync-queue/src/sync_wait_estimator.rs"]
mod sync_wait_estimator;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

use sync_wait_estimator::{EpochTime, WaitEstimator};

thread_local! {
    static ALLOCATED_BYTES: Cell<Option<usize>> = const { Cell::new(None) };
}

fn record_bytes(size: usize) {
    // Const TLS needs no allocation. If teardown has made it unavailable,
    // the allocator can still forward the request to System.
    let _ = ALLOCATED_BYTES.try_with(|counter| {
        if let Some(bytes) = counter.get() {
            counter.set(Some(bytes.saturating_add(size)));
        }
    });
}

struct MeasuringAllocator;

// SAFETY: Each operation delegates unchanged to System. The thread-local
// measurement uses no heap storage and never unwinds into the allocator.
unsafe impl GlobalAlloc for MeasuringAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_bytes(layout.size());
        // SAFETY: The caller of GlobalAlloc::alloc supplies the valid layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_bytes(layout.size());
        // SAFETY: The caller supplies the same valid layout needed by System.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_bytes(new_size);
        // SAFETY: ptr was allocated by System and its layout is unchanged.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: System owns the allocation and receives its original layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: MeasuringAllocator = MeasuringAllocator;

fn allocated_bytes(run: impl FnOnce()) -> usize {
    ALLOCATED_BYTES.with(|counter| counter.set(Some(0)));
    run();
    ALLOCATED_BYTES.with(|counter| counter.take().expect("allocation counter is active"))
}

#[test]
fn recording_a_warmed_function_stays_within_the_java_allocation_budget() {
    const WARMUP: i32 = 200_000;
    const SAMPLES: i32 = 1_000_000;
    const MAX_BYTES: usize = 64 * 1024;

    let probe_bytes = allocated_bytes(|| {
        let probe = vec![0_u8; black_box(256)];
        black_box(probe);
    });
    assert!(
        probe_bytes >= 256,
        "the instrumented allocator must see the control allocation"
    );

    let estimator = WaitEstimator::new(30_000_000_000, 50).unwrap();
    let now = EpochTime::new(10, 0);
    for _ in 0..WARMUP {
        estimator.record_dispatch("fn", now);
    }

    let bytes = allocated_bytes(|| {
        for _ in 0..SAMPLES {
            estimator.record_dispatch(black_box("fn"), now);
        }
    });
    let retention = estimator.retention_snapshot();
    assert_eq!(retention.function_states, 1);
    assert_eq!(retention.per_function_samples, WARMUP + SAMPLES);
    eprintln!("{bytes} bytes requested from the allocator for {SAMPLES} samples");
    assert!(bytes < MAX_BYTES, "{bytes} bytes for {SAMPLES} dispatches");
}
