# Kubernetes management timeout boundary

Queued bounded task after fast-empty-watch acceptance. DeepSeek implements via
the existing persistent Claude session at xhigh; root reviews and accepts.
All tests local, SDK/Java immutable, no public provider or dependencies added.

## Evidence and scope

[Original Java four-case proof](../../../tools/java-oracles/k8s-request-timeout/README.md)
executes the unchanged factory with request timeout200ms and retry limit0/1.
Headers delayed800ms fail; body delayed800ms after immediate headers succeeds;
header timeout can retry and succeed. Existing original/Rust body-corruption
proofs also prohibit retry after successful response headers.

Fabric88 source `StandardHttpClient.retryWithExponentialBackoff` adds a per-action
fail-safe of request timeout + min(request timeout,5s). `consumeBytesOnce` includes
one401 refresh/replay in that action. The ordinary JDK request timeout applies
to each send; `AsyncUtils` fail-safe is TimeoutException, not IOException, so
it is not transport-retryable. Defaults are request/connect10s and fail-safe15s.
The additional [original action-timeout proof](../../../tools/java-oracles/k8s-action-timeout/README.md) now exercises the outer boundary: two8.5s header delays around401 replay,10s request timeout/15s action fail-safe, typed TimeoutException and exactly2requests despite retry limit1. Focused Rust checks are still required.

Preserve this management send/header contract in the existing facade, without
putting a deadline around response-body consumption or the whole retry loop.
Native socket read-timeout is not an equivalent substitute. Keep watcher
streaming behavior separate: original WatchHTTPManager uses a streaming request
without the management request timeout. Do not silently add an overall watch
stream deadline. Bootstrap and D26 remain separate tasks.

## Implementation constraints

- Reuse the current facade and owned request futures; no new Client/Buffer,
  background timer, response collection, generic policy framework or dependency.
- Keep existing `from_config` native policy behavior. Explicit management path
  uses the Java default deadline; use a small private test/configuration seam
  for shorter deadlines rather than sleeping10s in every test. Do not conflate
  native socket read timeout with this request deadline.
- Each actual management send/header timeout is eligible for the existing
  bounded transport retry, including replayable POST. Preserve parts/body and
  D24 backoff; cancellation drops the pending send/timer and prevents retries.
- Keep one401 refresh/replay per attempt and coalescing. The action fail-safe
  covers both sends/refresh and is terminal, not retried as transport I/O.
  Preserve typed error classification; do not identify errors by strings.
- Received headers end these deadlines. A slow valid body succeeds; truncated
  or invalid body still fails without replay. Noncloneable request bodies stay
  single-attempt, with no collection.
- Watch=true requests retain their streaming contract. Maintain transport/TLS
  config supplied by the caller; document separate connect/bootstrap gates.

## Acceptance checks

1. Failing regressions first: withheld headers, slow body, timeout retry with
   identical POST bytes, no overall retry-loop deadline, exhausted attempts.
2. 401 first/second send ownership; action fail-safe classification and no retry.
3. Cancellation during header wait and backoff: no subsequent sends, actual
   connection closes while client stays alive, unrelated request succeeds.
4. Positive/negative watch control and unchanged native-constructor policy.
5. Existing management/shared-token/watch regressions, full isolated core,
   fmt/clippy, normal dependency graph and262 SDK hashes unchanged. No source
   edits after root starts the stable-hash acceptance run.

Write `.local/m4-management-timeouts-progress.md` early. Report any mismatch
between native APIs and this contract before expanding scope. Root owns final
documentation/commits/push; private tests do not establish public integration,
full bootstrap parity, footprint or cluster behavior.

Root clarification: watch=true bypasses newly introduced management deadlines, not the existing status/transport retry policy of for_management. Original WatchHTTPManager calls StandardHttpClient.consumeBytes, which still wraps streaming sends in retryWithExponentialBackoff. Preserve the separate native policy of for_watch.

## Acceptance

Accepted privately after root run88567:955 core tests passed/1 ignored, fmt/clippy clean, stable source hashes, normal dependency tree and262 SDK files unchanged. [Root review](../../reviews/2026-12-03-kubernetes-management-timeouts.md). Single401 path, header/action distinction, watch retry preservation and strengthened cancellation controls verified. Bootstrap/public lifecycle remain open.
