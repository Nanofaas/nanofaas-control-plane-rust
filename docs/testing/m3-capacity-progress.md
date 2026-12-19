# M3 capacity/generation foundation

2026-12-02. **Accepted after independent Codex review; private and test-only.**
Runtime baseline: `3b3bac5`. This is not a delivered queue module, M3 completion
or production binary content. D15 was resolved by retaining existing limits.

## Behavior and ownership

The foundation reuses `scheduler::FunctionGeneration`, with process-wide positive
IDs and checked exhaustion. One mutex protects active and draining generations,
configured/effective concurrency and independent replica/idle-operation pauses.
Registration updates preserve an active identity; remove/re-register creates a
new one. Retired leases drain their own generation and never debit a replacement.

Non-clone RAII leases release exactly once. Both lease kinds use the same release
and cleanup implementation. Direct releases notify only when active capacity
opens; generation leases invoke their own release callback after accounting.
Callbacks and idle operations run outside capacity locks. The idle pause is
restored on return or panic without resuming a replacement generation.

Snapshots take a mutex and are **not lock-free**. There is no await under that
lock. Stored listeners that reference their owner must capture Weak references;
the reentry test verifies the registry is actually destroyed after its owners
are dropped. Arbitrary strongly capturing callbacks can still create cycles.

## Independent findings and corrections

- A controlled interleaving reproduced a configuration race: standalone
  initialization observing absence could later override a completed lifecycle
  registration. The added Rust regression failed with configured concurrency
  **99 instead of 1**. Initialization now preserves a lifecycle-owned value;
  explicit updates and standalone-only configuration retain their behavior.
- Both orders of draining two fully retired generations now have independent
  coverage, together with preservation of an active idle replacement and its
  governor limit. The implementation already passed these cleanup checks.
- Codex unified duplicate release/cleanup code and removed the redundant
  generation string from the lease's release action. No RSS improvement is claimed.
- DeepSeek corrected the initially strong listener back-reference before handoff;
  Codex added a destruction assertion, which passed on the delivered Weak capture.

The Java source also reproduces the retained-entry problem and the registration
race. Following the user's request, they were reported as
[#288](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/288) and
[#289](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/289). The latter used two threads
and a paused map lookup as a synchronization seam. Both probes compiled unchanged
capacity sources with explicit no-op logging stubs; neither was a full Java
server or Gradle/JUnit run. The current upstream registry blob matched the pinned
source when the issues were filed.

## Verification

DeepSeek's actual test-first run: 24 new tests failed on compiling unimplemented
bodies; four unrelated tests matching the filter passed. After implementation:
24 capacity tests and 281 library tests passed.

Codex's independent regression run: 30 passed, one failed on the configuration
race. The shell wrapper also failed because it expected a second listener-cycle
failure, but DeepSeek had already corrected that capture before handoff. The
recorded Cargo result is **one actual failing regression**, not two.

After the correction and simplification, Codex ran:

```sh
cargo test -p nanofaas-control-plane --lib capacity --locked --offline
cargo test -p nanofaas-control-plane --lib --locked --offline
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
python3 -I scripts/check_contract_inventory.py --source ../nanofaas
```

Results: **27 capacity tests passed** (31 including four unrelated filter matches),
**284 library tests passed**, 0 failures, 1 pre-existing ignored TLS probe. Clippy,
fmt and inventory passed; all **262 SDK file hashes remained unchanged**. Source
and local evidence hashes are in [the verification record](m3-capacity-verification.json).
No SDK/TLS/workspace runtime repeat or footprint measurement was needed for this
entirely test-only increment.

The separate [18-case Java lifecycle/state oracle](../../tools/java-oracles/capacity-state-provenance.json)
was independently recompiled and reproduced byte for byte. It does not execute
the registry or certify full parity.

## Integration boundary

- No production invocation/config/API/dependency, Cargo feature, build guard,
  manifest, SDK or Java checkout was changed.
- Production direct dispatch still uses its existing capacity accounting. Before
  queue integration, establish one runtime capacity and generation authority;
  do not keep two independent counters or identity sources.
- The engine's readiness observation must respect its gate discipline: these
  locking snapshots cannot simply replace Java's lock-free reads inside a leaf
  engine gate. Resolve that integration explicitly.
- Native snapshots replace Java's retained mutable state handles. A fully
  removed generation returns None; a release callback reports a lease release,
  not exclusively a transition to CLOSED.
- Checked ID exhaustion, locking snapshots and native ownership types are
  deliberate internal adaptations. Java SPI traits and reentrant lock callbacks
  are not reproduced. Listener panics are isolated; generation release callbacks
  retain ordinary Rust panic behavior.
- Queue runtime/API/configuration, full module availability and M2 memory/profile
  acceptance remain separate work. Disk backing is a future option only.
