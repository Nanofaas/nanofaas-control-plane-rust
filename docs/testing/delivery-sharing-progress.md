# M2 Task 5c1 — shared encoded invocation bodies

Date: 2026-12-02. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

Status: **independently accepted.** This increment shares
encoded invocation POST envelopes only. Task 5c2 (aggregate ownership for
distinct outputs and transient buffers) and Task 5c remain open, as does M2. No
complete-M2 or final edge-footprint claim is made.

## Scope

- Only `POST /v1/functions/{name}:invoke` responses: fresh initial waiters and
  keyed archived replays of the same immutable first-terminal answer.
- `GET /v1/executions/{execution_id}` has a different envelope and is untouched.
- No public configuration, admission error, SDK, Java baseline or wire contract
  change. No runtime dependency, custom encoder, streaming assembler or
  serialization framework was added.

## Behavior

`AppState` owns a bounded native `Mutex<HashMap<DeliveryBodyKey, Weak<EncodedBody>>>`
with at most 128 metadata entries:

- The key is the immutable execution id plus the effective envelope
  `statusCode`. A fresh callback status of `0` and the archived `null` are
  distinct keys; a normal status such as `200` shares the same key on both
  views because every other field comes from the same immutable
  `TerminalAnswer`.
- On a miss, `InvocationResponseRef` is serialized once with
  `serde_json::to_vec` while the cache mutex is held, so concurrent same-key
  misses cannot allocate duplicate buffers. No invocation or registry lock is
  held and there is no `await` under the cache lock. A miss or eviction may
  reserialize; this is not an aggregate byte bound.
- The owner is an exact-length `Box<[u8]>` (`Vec::into_boxed_slice`). It is
  handed to `axum::body::Bytes::from_owner` through a small
  `BodyOwner(Arc<EncodedBody>)` wrapper implementing `AsRef<[u8]>`. Body frames
  and cloned `Bytes` keep the real allocation alive after the `Body` reaches EOF
  or is dropped; the cache itself stores only `Weak` owners.
- Dead metadata is removed on a miss. At the bound one arbitrary metadata entry
  is evicted (no LRU crate); an evicted live body stays owned by its deliveries
  and is reserialized on a later miss.
- HTTP status and headers are still applied per response after the shared body
  is built. The body bytes and `application/json` content type match the
  previous `Json(payload)` path. Serialization errors keep the previous error
  body/content type handling without panicking; the existing subsequent status
  and header application is unchanged.
- The weak map adds no strong retention, so the existing outcome-weight budget
  is not bypassed.

## Independent verification

Codex ran 422 workspace tests (0 failures, 2 ignored), both ignored real CLI
tests, three HTTPS probes, three Rust SDK probes and three Python SDK probes
with callbacks, retries and idempotent replay. The four metadata-enabled tests,
inventory, fmt and clippy passed. All 262 tracked SDK hashes remain unchanged;
the Java checkout retains only its pre-existing performance-report edits.

The independent public-router test was RED before implementation: a replay
allocated a second body while a transport frame from the first remained live.
It is now GREEN and also protects distinct execution IDs and fresh status0
versus archived null. Codex strengthened the concurrent waiter test to gate
upstream completion until all four callers are actually subscribed, and the
owner test to cover EOF and cloned frame lifetime. Those focused tests (1 owner
plus 5 router tests), fmt and clippy passed after the test-only corrections.
No production logic changed after the complete suite and frozen measurement.

## Bounded memory diagnostic

[Recorded evidence](delivery-sharing-diagnostic.json) contains the binary and
script hashes, per-run response/dispatch counts, process RSS snapshots, gauges
and environment. The comparison uses two frozen **core debug binaries**; both
return 404 for the optional metadata route. The script is
`scripts/check_slow_delivery_local.py`, SHA-256
`f690f6168d7d26460da6790bc347d7a741c71b4287d438871923ea0eadb181f2`.
Each run uses twelve slow clients, 8 MiB payloads, and requested socket receive
buffers of 4096 bytes; clients consume only response headers before the held
snapshot. This is one observation per mode/stage, not a release benchmark,
statistical speed comparison or Java comparison. Host activity was not isolated.

| Scenario | Before held RSS | After held RSS | After closing clients (new binary) |
|---|---:|---:|---:|
| Same idempotency key, one upstream result | 126.91 MiB | 38.13 MiB | 30.13 MiB |
| Twelve distinct executions/results | 182.13 MiB | 155.23 MiB | 23.79 MiB |

Every response was 200, health remained UP and both servers exited cleanly.
Live execution, input and waiter gauges were zero while bodies were still held;
these gauges therefore must not be presented as complete memory accounting.
Owner tests separately establish that the final transport-held bytes release
the encoded allocation. RSS includes allocator effects; the distinct-result
change is an observation, not an isolated attribution to boxed-slice sizing.
The 96 MiB of distinct payload data alone cannot fit within a 64 MiB total RSS
budget. Admission and aggregate ownership remain separate work.

Reproduce against saved binaries with fresh report paths (existing reports are
never overwritten):

```sh
python3 scripts/check_slow_delivery_local.py --binary /path/to/core-debug \
  --report /tmp/keyed-delivery.json --source-ref SOURCE_LABEL
python3 scripts/check_slow_delivery_local.py --binary /path/to/core-debug \
  --report /tmp/distinct-delivery.json --source-ref SOURCE_LABEL --distinct
```

## Limits

- Sharing reduces repeated serialization only.
- Distinct source outputs, decoding/encoding transient buffers, retry-failure
  retention, registry/header/key metadata and allocator slack still need the
  aggregate budget work of Task 5c2.
- The retained encoded owner is exactly the logical envelope length, but
  process RSS includes allocator slack and the transient `Vec` capacity during
  `into_boxed_slice`; logical byte length does not account for those.
- This does not close Task 5c or M2, and it does not certify the final edge
  footprint.
