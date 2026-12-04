# Kubernetes exec credential implementation plan

Status: Tasks 1 and 2 independently accepted as private foundations. Task 2
evidence: ../../reviews/2026-12-04-exec-integration-checkpoint.md. See
../../reviews/2026-12-04-kubernetes-exec-root-review.md for checks and limits.

**Goal:** Add corrected exec authentication to the private Kubernetes source facade.
**Architecture:** A concrete private executor owns one child and returns an update.
Bootstrap owns source selection and command rebasing. SharedTokenClient remains
the sole owner of active credentials, generation, timestamp and refresh locking.
**Tech stack:** Existing Tokio with process feature, kube AuthInfo, serde and
already-resolved serde-saphyr 2.2.0; dev/test dependencies while provider is gated.
**Spec:** ../../architecture/README.md and
../../reviews/2026-12-04-exec-outcomes-root-review.md.
DeepSeek implements bounded tasks at xhigh; root independently reviews and commits.

## Constraints and review focus

No SDK/Java edits, VM, public provider claim, new crate/trait/cache/task framework.
Keep normal core dependency graph Kubernetes-free. No arbitrary output cap or
new timeout policy: document trusted local command output as unbounded, without
claiming a complete memory bound. No raw stdout/stderr/credential parser errors
in diagnostics. Preserve native transport across credential-only reload.

Review cancellation while a child runs; missing executable fallback; empty-token
precedence when an ignored auth-provider exists; certificate-only initial mTLS;
and concurrent refresh publication. These have explicit tests below.

## Task 1 — private concrete executor

Files: create `crates/control-plane/src/kubernetes_exec.rs`, child tests under
`crates/control-plane/tests/support/kubernetes_exec.rs`; minimal cfg(test) wiring
in lib.rs and dev dependency feature changes in Cargo.toml/Cargo.lock only.
Do not integrate bootstrap or client until root reviews this increment.

Interface: `execute(exec: &kube::config::ExecConfig)` asynchronously returns
`Result<ExecUpdate, ExecError>`. Use concrete Unchanged, Token and Certificate
variants; secrets and Debug/error formatting must be redacted. Keep types private
to the provider. No state persists after the call.

- [x] Add executable tests for JSON/YAML token, empty/absent token,
  certificate-only, token+certificate, mismatch/missing apiVersion, malformed
  output, valid nonzero output, missing/nonexecutable command.
- [x] Add corrected-behavior tests: literal dollar substitution argument
  arrives unchanged; stderr before/after stdout cannot corrupt credentials.
- [x] Implement using Tokio Command with the amended child owner below, stdin null,
  stdout piped, stderr null, kill_on_drop true. Do not use Command.output(),
  which overrides stderr to piped; no spawn_blocking. Resolve parent-PATH before
  applying exec.env. Reuse already rebased relative command. NotFound and
  PermissionDenied mean Unchanged; other I/O errors are redacted typed errors.
- [x] Parse JSON/YAML with serde-saphyr; compare configured/returned apiVersion
  including both absent; ignore expiration; Some token wins even empty;
  otherwise require nonempty cert and key. Invalid/no-op output is Unchanged.
- [x] Prove current-thread progress and cancellation/reaping of the direct child,
  using the bounded cleanup exception below. Capture diagnostics with a synthetic secret and a
  deliberate leak positive control so the assertion cannot pass vacuously.
- [x] Run focused tests, fmt and core Clippy; report dependency delta, ownership,
  exact test scope and limitations. Root independently reviewed and accepted; negative-control evidence and
  red-first development limitations are recorded in the root review.

## Task 2 — source integration (root gate after Task 1)

Files: kubernetes_bootstrap.rs, kubernetes_client.rs, their support tests.
Make credential-only loading async without a second source parser. Select the
plugin branch from original AuthInfo once: empty inline plus provider chooses
provider; otherwise ignored provider is cleared before exec mutates token.
Apply update to local AuthInfo and clear exec before building native Client.
Initial certificate update uses existing base64 encoding for AuthInfo data;
refresh never replaces native TLS transport. Basic precedence stays Java-like,
including initial exec side effects where selected.

Initial empty exec token clears the source inline fallback and produces no
bearer; it must not activate a previously ignored provider. During refresh,
the same empty result retains the already-active bearer, generation and
timestamp and does not replay the 401, matching the accepted client policy.
Certificate-only refresh with no inline token also yields Empty for header
publication, while the initial TLS snapshot remains unchanged. Successful
nonempty reload may publish even when token bytes are unchanged. Test these
distinctions explicitly rather than flattening every empty outcome into a new
error or credential publication.

The management fail-safe must cancel the child owner and release the existing
refresh lock without partial publication; a later request must make progress.
Do not introduce a separate timeout, credential cache or global dispatch limit.

- [x] Add failing initial execution-count, fallback/empty-token, ignored-provider
  temporal-precedence, Basic+exec and certificate-only local mTLS tests.
- [x] Implement initial resolution and async credential-only reload, reusing
  shared source selection and the existing generation/refresh publication site.
  Drop full merged source data before awaiting where straightforward. No std
  mutex held across await; retain one existing async refresh owner.
- [x] Add source401/proactive rotation and coalescing tests, cancellation with no
  partial publication, transport retention and subsequent request progress.
- [x] Run full locked/offline no-default core suite, fmt, Clippy, architecture
  profiles + violation fixtures and SDK hash verification. Root independently
  reviews/tests and records acceptance; public provider/OIDC remain pending.

Commands use normal Cargo and versioned scripts (toolchain activation is local
setup only): `cargo test -p nanofaas-control-plane --locked --offline
--no-default-features`, `cargo fmt --all -- --check`,
`cargo clippy -p nanofaas-control-plane --locked --offline --no-default-features
--all-targets -- -D warnings`, `sh scripts/check_architecture.sh target/exec-arch`.
Architecture extraction limitations and unknown references must be reported;
passing source rules is not proof of locks, macros or every runtime path.

## Evidence-driven lifecycle amendment: A8

Root's independent cancellation test failed with a killed but unreaped child,
including eight isolated repeats and five host repeats. The versioned native
probe in `tools/kubernetes-exec-process-probe/reap-race.py` reproduced the issue;
preregistering SIGCHLD did not fix it. An explicit owned async-wait control passed
eight consecutive runs. See the probe README and upstream Tokio #8749/#8750.

Replace the planned direct wait_with_output ownership with one concrete child
guard. Capture the runtime Handle when creating it; normal stdout reading and
child wait remain inline, with the completed child removed from the guard.
On cancellation/error Drop, start_kill synchronously and transfer only that child
to a cleanup task that awaits wait(). Keep native kill_on_drop as fallback.
This explicitly permits one cleanup task per cancelled exec, not one task per
ordinary request, a periodic reaper, global queue, thread or blocking wait.
The captured Handle permits dropping the owner outside an entered runtime.
Reaping still requires the captured runtime to remain alive; no claim about
runtime shutdown or descendants is added. Do not retain credential buffers in
the cleanup task. No new dependency or public compatibility change is needed.

Root authorized this narrow exception because the simpler native drop path
failed its lifecycle test. Revisit after adopting a released Tokio fix, with
repeated local cancellation regressions before removing the guard. Acceptance
still requires the real executor tests, not only the isolated control.
