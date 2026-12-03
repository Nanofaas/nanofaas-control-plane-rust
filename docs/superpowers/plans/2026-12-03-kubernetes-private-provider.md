# Private Kubernetes provider composition implementation plan

DeepSeek implements through the existing persistent Claude session at xhigh;
Codex reviews source and runs independent local acceptance. Continuous execution
is authorized. No SDK or Java edits, public feature, dependency, or remote test.

**Goal:** Connect the accepted resource manager, EndpointSlice observer and
ordinary replica pool into one concrete private provider.
**Architecture:** One configured namespace, one observer and a service-to-pool
index. Reuse existing ownership; no second function registry or provider SPI.
**Spec:** `../specs/2026-12-01-rust-port-design.md` and the M4 integration plan.
**Baseline:** 8584e06; 955 core tests passed, one ignored.

## Files and interfaces

Create `crates/control-plane/src/kubernetes_provider.rs` and
`crates/control-plane/tests/support/kubernetes_provider.rs`; register under the
existing cfg(test) boundary in `crates/control-plane/src/lib.rs`.
Small changes to `kubernetes_endpoints.rs` may expose a read-only shared view of
its existing state. Do not retain a second slice store. Reuse the HTTP fixture;
change it only for a concrete missing test capability.

Consume `SharedTokenClient`, `KubernetesResourceManager`,
`KubernetesResourceBuilder`, `EndpointSliceObserver`, `ManagedReplicaPool` and
`ManagedReplicaLease`. Produce a concrete private `KubernetesProvider` with
provision/reconcile/update_spec/deprovision/set_replicas/replica_status,
synchronous acquire and owned shutdown. Keep original operation errors typed.
Use existing FunctionSpec, metadata and ReplicaStatus types rather than clones.
A private async constructor may start observation from an explicit client;
public integration must later retain Java lazy start before first provision,
not introduce an application-startup cluster availability requirement.

## Required behavior

Read the original KubernetesManagedDeploymentProvider at Java 8a681ff4 first.
- Initial watch readiness precedes resource writes; a permission failure must
  leave zero Deployment/Service/HPA writes.
- Follow only after successful provision/reconcile. Read the current complete
  watch view after insertion, including slices listed before the function.
- Callback refresh reads latest shared state, not an event payload; reject stale
  removed-entry callbacks by identity. No strong callback/provider ownership cycle.
- Per-Pod concurrency defaults to 4, minimum 1. Pool global limit follows Java
  max(1, count * perPod). Root is investigating Java signed-int overflow: preserve
  explicit Java i32 wrapping arithmetic until a correction is approved; test its
  boundary separately. No accidental debug panic or silent saturating correction.
- Lower reachable count before pool removal and raise it after pool installation.
  Status is min(desired, deployment-ready, reachable); absent pool means zero.
- Update local per-Pod limits before environment HTTP update. A failed environment
  update leaves new limits in place and supports retry. Unfollowed update is noop.
- Deprovision attempts all resource removals through the accepted manager. Remove
  and close the pool only on success; preserve the cleanup handle on partial
  failure. Public D23 unavailability/409 belongs to the catalog transaction,
  not a competing pending-state authority inside this private adapter.
- Acquire never waits on lifecycle/network I/O. Drop/shutdown stop observation
  and close pools even if external leases remain; late release is safe.
- Preserve D25 incoming-service-only notifications while decision is pending.
  Explicit client only: no D26 kubeconfig/bootstrap choice in this increment.

## Review focus and test cycle

- [ ] Write focused failing integration tests before implementation, and record
  whether failure is a missing interface, behavioral regression or fixture error.
- [ ] Implement the minimal composition, retaining only necessary per-function
  state (per-Pod limit rather than full spec if sufficient). No mutex across I/O,
  additional dispatcher queue, detached worker or duplicate observer owner.
- [ ] Exercise local real HTTP plus native watcher: initial-list endpoints become
  acquirable after provision; readiness changes affect pool/status; watcher failure
  precedes writes; reconcile preserves pool ownership; failed update keeps limits.
- [ ] Test partial deletion then successful retry, removed-entry callback fencing,
  outstanding lease release after close, repeated shutdown/drop and cancellation
  while the client remains alive. Assert actual watch connection closure.
- [ ] Test per-Pod/global limits and defaults, independent from outer core capacity;
  include Java overflow boundary as baseline rather than silently fixing it.
- [ ] Run focused provider tests, watch/pool/resource regressions, fmt and clippy.
  Use `python3 .local/run_cargo.py test -p nanofaas-control-plane
  --no-default-features --locked --offline kubernetes_provider` and corresponding
  existing test filters; root runs full core and source-hash/dependency/SDK checks.
- [ ] Freeze source and report exact tests, failures/fixes and residual limits in
  `.local/m4-private-provider-progress.md`. Do not commit or push implementation;
  root accepts and publishes reviewed evidence.

## Remaining gates

This does not implement public catalog/API/D23, generation-fenced physical
invocation dispatch, bootstrap/auth-source mapping, full watcher timing parity,
or a Kubernetes release footprint. Those remain explicit subsequent tasks.
