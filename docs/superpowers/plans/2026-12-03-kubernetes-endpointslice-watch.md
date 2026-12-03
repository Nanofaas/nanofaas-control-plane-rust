# Compact EndpointSlice observation implementation plan

DeepSeek implements at xhigh through the authorized launcher; Codex reviews and verifies independently. Continuous execution is authorized. Spec: ../specs/2026-12-01-rust-port-design.md; master plan: 2026-12-03-m4-provider-integration.md.

## Goal and boundaries

Provide a private cfg(test) namespace-wide EndpointSlice observer backed by the accepted explicit shared client. Retain only slice identity, service label and ready backend strings. No public provider, Pod dispatch pool, catalog/D23, autoscaler or SDK changes. Bootstrap credentials and complete management response-body/timeout parity remain gates before public exposure.

Use kube-runtime5.2.0 watcher for list/watch/relist transitions; do not write another watch protocol or retain a reflector full-object store. Permit the existing pinned kube dev dependency's runtime feature and a direct dev futures-util dependency using the already locked version. Resolve additions offline without updating existing package versions or normal dependencies. Report missing cached packages before fetching. References: .local/m4-kube-source/kube-runtime-5.2.0/src/watcher.rs and tools/client-probes/kubernetes/; the standalone probe does not prove this integration.

## Interfaces and ownership

Create crates/control-plane/src/kubernetes_endpoints.rs and focused tests/support file, with minimal lib.rs/fixture wiring and manifest/lock changes described above.

An async EndpointSliceObserver::start(client: kube::Client, namespace: String, changed_service: Arc<dyn Fn(&str) + Send + Sync>) -> Result<Self, watcher::Error> owns one worker and returns only after the complete initial list is published. The provider will own one observer per namespace, not per function. Construction starts once; no speculative restart API. ready_backends(&self, service: &str) -> Vec<String> returns current sorted/deduplicated URLs. Explicit async shutdown(self) cancels and joins; Drop cancels even without explicit shutdown. No detached child worker/timer per slice/service. Short ownership guards; callback outside the guard must be able to query the observer without deadlock.

Retain compact current data and at most one compact pending list during reinitialization. Keep the previous complete view until InitDone, replace atomically and remove omitted slices. Drop full typed objects after projection. Discard partial initial/relist state on restart/error as appropriate. Closed state must not be republished by a racing worker; shutdown clears after join, Drop marks closed and cancels. No event history or unbounded notification queue.

## Behavior

Reference original Java EndpointSliceWatcher.java, its tests and RecoveryTest at8a681ff4. One namespaced API with label selector EXISTS kubernetes.io/service-name, ordinary paginated ListWatch, native resourceVersion/410 recovery. Startup listing error fails startup and releases its worker/stream; no empty-store false readiness. After initialization, errors/closure recover rather than freeze the store.

Project endpoint addresses whose ready condition is not false and terminating is not true. Missing conditions are admissible. Ignore slice ports and serving condition. Format http://address:8080, or http://[address]:8080 only for addressType exactly IPv6. Union all slices of the exact service label, deduplicate and sort; no IP normalization or prefix matching. Use namespace/name informer identity; no arbitrary cap silently dropping valid slices.

Apply/Delete updates the compact store before reporting the affected service. Preserve Java notification scope: Apply reports incoming service label, Delete reports deleted service label. Do not silently fix the possible old-service notification defect on label changes; root tracks it separately. InitDone reports services affected by snapshot replacement, including removed services. Every30s re-report current services locally without another API list; coalescing duplicate service names is sufficient. Skip missed ticks, no catch-up burst.

Use native recoverable watch errors and owned bounded backoff, no busy loop. Fabric8 source uses1s reconnect base, exponent capped5 and unlimited reconnects; prefer a small configured/native mechanism over default jitter with different parameters. Startup fails on first listing error; after readiness errors continue recovering. Trace/reset semantics and native differences precisely instead of claiming identical HTTP timing. In particular kube-runtime swallows clean watch EOF inside its trampoline; outer stream-error backoff alone does not pace repeated successful empty watches. Verify this path explicitly before acceptance. Keep management Retry-After and watch reconnect policies separate.

## Tests and verification

- [ ] Projection/state: multiple slices/services, deletion/empty last slice, ready false/absent, terminating true/absent, serving ignored, IPv6 brackets, ports ignored, sorted union/dedup, exact service match, updates and compact relist replacement. No retained full-object/annotation history.
- [ ] Actual local HTTP: paginated list before readiness, existence selector on list/watch, apply/update/delete,410 relist replacing old data, stream close and ERROR403 then later update proving recovery. Use accepted shared management client for at least one lifecycle/401 case.
- [ ] Startup403 propagates with no worker; no readiness before complete initial list. Thirty-second resync notifies local state with no extra list. Deterministic time only where real TCP remains reliable.
- [ ] Cancellation/drop: fixture sees watch EOF while process and another client request remain alive. Keep a deliberately non-cancelled watch negative control. Explicit shutdown joins fixture/workers; cancelling start before InitDone or cancelling shutdown while it joins must not detach a worker. No process-exit-only proof. Cancellation during reconnect delay prevents reopening.
- [ ] Targeted tests then full isolated core/fmt/clippy locked/offline; unchanged normal core tree and262 SDK hashes; inspect lock delta/new dev packages. Record commands/counts/limits early in .local/m4-endpointslice-watch-progress.md and on completion.

Root owns acceptance docs, commits/push and independent review. Tests/synthetic fixtures local; no VM or tests on inference server. Preserve resource, token refresh and management retry regressions.

## Acceptance checkpoint

Private foundation accepted after root13553:910 core tests passed/1 ignored, fmt/clippy clean, stable source hashes, normal core graph identical, SDK262 unchanged. See ../../reviews/2026-12-03-kubernetes-endpointslice-watch.md for exact scope and public recovery gates. Native watcher plus pacing does NOT yet replicate Fabric8 fast empty-watch stale-RV recovery or all in-band-error/reset timing. D25 still pending. No public provider capability.
