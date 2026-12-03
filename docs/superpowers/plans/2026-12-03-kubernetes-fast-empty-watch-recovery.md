# Close the fast empty-watch recovery gap

DeepSeek implements at xhigh through the existing persistent launcher; root
reviews and verifies independently. This is the next bounded private M4 task
after the ordinary pool. Preserve SDKs and accepted client/pool behavior.

## Reference contract and scope

The executed original Java oracle in
`tools/java-oracles/k8s-empty-watch-recovery/` proves three distinct paths:

- An immediate clean, message-free HTTP watch close triggers a new list, uses
  its new resourceVersion and replaces the observer's backend view.
- A clean empty close after2.2s reconnects with the previous version, no list.
- In-band ERROR403 reconnects with the previous version, no list.

Read the root watch review and notes31–32. Fabric88.0.0
AbstractWatchManager.java:103–113,346,407,491–510 tracks request age and whether
any newline-delimited message arrived; an empty clean close before2s with a
resourceVersion is reported as410. Reflector.java:376–386 then schedules a
new native list/watch cycle. This is normal Java behavior, not a bug to fix.

The accepted Rust body adapter only bounds EOF reconnect rate; native watcher
reuses the old version. Add the missing relist trigger, reusing native
kube-runtime list/watch/relist. Do not fork kube, fabricate watch JSON frames,
write another watch protocol, buffer a response, or add another Client buffer.
No public provider/bootstrap/catalog/D23/SDK changes or dependencies.

## Ownership and minimal design constraints

Use the existing response-body adapter to recognize the proven condition and
a bounded signal to the observer's existing owned loop, which can discard and
restart its native watcher to obtain a new complete list. Choose the simplest
concrete private API that makes this association explicit. A body can report
its own terminal condition without owning a task or retaining event history.

The signal must be scoped to its observer/namespace, not a global client flag
that makes unrelated watches relist. Any attachment state must scale only
with active observers and be removed on shutdown/Drop/startup cancellation.
Old responses must not notify a replacement observer. Preserve one observer
per namespace and one shared client for management/token refresh. Do not build
a generic event bus/provider registry. Short locks; no I/O/callback under them.

Measure the age from the watch request start (before awaiting headers), not
only the first body poll. Count received message delimiters in forwarded
frames, including bookmarks that native watcher does not expose as Apply.
Do not parse or retain whole messages merely to detect that a message arrived.
Only a successful versioned watch with clean EOF, no message and age <2s
requests relist. Body/transport errors, long-lived empty streams, messages and
ordinary requests must not trigger this heuristic. Keep successful-watch EOF
pacing and bounded ownership; avoid an immediate reconnect escaping before the
observer can process its signal.

Restart/relist preserves the old complete compact view until InitDone, drops
partial pending data and coalesces affected services. Cancellation must stop
both the recovery delay and the old/new watch. Preserve original initial-list
failure behavior and one-401 refresh/D24 management retries.

This task fixes the demonstrated stale-version recovery behavior. Do not claim
all Fabric8 HTTP timing is identical: in-band ERROR/EOF double waiting and
handshake-vs-event reset details remain separately documented. Do not silently
solve those by relisting on every error (the original control proves otherwise).

## Verification

- Actual local HTTP fast-empty case: initial listRV1/backendA, empty watch,
  relistRV2/backendB, next watchRV2 and updated compact view. Bounded request
  counts, not merely a second connection.
- Slow-empty control: reconnect sameRV with no additional list; message and
  bookmark controls likewise do not trigger heuristic relist. Check threshold
  boundaries with deterministic time where TCP is not involved.
- Body error, non-watch responses and non-success responses do not signal the
  heuristic. No buffering/extra task/extra client buffer.
- Two namespaces on a shared client remain isolated; cancellation/unregister
  and a replacement observer cannot receive stale notifications. Retained
  registration state is removed, with no history of stopped namespaces.
- Shutdown/Drop/startup cancellation while recovery is pending closes streams
  while client/process remain alive. Keep the existing negative control.
- Targeted watcher/body/client tests, full isolated core, fmt/clippy,
  unchanged normal graph/manifests/lock and262 SDK hashes; all local/offline.

Root owns acceptance documents and commits. Report exact tests and boundaries
in `.local/m4-fast-empty-watch-progress.md`; freeze source on completion.

## Acceptance

Accepted privately after root run49832:942 core tests passed/1 ignored, fmt/clippy clean, stable source hashes, normal graph and262 SDK files unchanged. [Review](../../reviews/2026-12-03-kubernetes-fast-empty-watch-recovery.md). Next bounded task: management timeout boundary. D25 and full public provider integration remain open.
