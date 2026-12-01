# M2 Task 2a callback acceptance

Accepted after independent Codex review on 2026-12-01. DeepSeek implemented the
increment through Claude Code with explicit xhigh; Codex supplied source-backed
corrections, independent tests and final accounting/documentation fixes.

`POST /v1/internal/executions/{executionId}:complete` now selects a single result
and wakes the caller. Valid unknown, duplicate or stale callbacks return 204.
Positive signed-32-bit attempt values fence completion; missing, blank, invalid,
overflowing or nonpositive values use the Java unspecified-attempt path.
Only attempt 1 exists in this increment; retry registration is still refused.

Logical execution quota releases at settlement. Canonical input and physical
concurrency remain charged until the transport drains. Shutdown still owns the
transport after callback completion. Caller timeout/disconnect does not cancel
shared work, and a late HTTP result cannot replace the selected outcome.

The caller receives the callback payload with raw numeric precision and D10
lowercase header keys, values unchanged. Keyless archived status drops output
and encoding, retains statusCode and only the terminal execution ID header.
Java's zero status sentinel becomes null only in the archive. Invalid signed
status values stay in caller JSON but select HTTP 200 without a function-status
marker. A present error object preserves null code/message; a missing error
object on failure receives UNSPECIFIED_ERROR.

## Independent evidence

- Four real-TCP regressions cover callback-before-drain capacity, shutdown while
  transport remains held, status/header retention and nullable error fields.
  They exposed missing callback support, logical quota lifetime and zero-sentinel
  behavior before correction.
- Final workspace: 86 server tests (including the 40-case fixture runner),
  54 CLI contracts plus two explicit real-server integrations, 39 xtask tests.
  Format and Clippy passed; feature-specific metadata/OpenAPI checks passed.
- Inventory: 52 Python tests, 40 original cases, 15 M2 scenarios, 72 configuration
  keys and 112 pinned source files. Original fixtures and 262 SDK hashes unchanged.
- Real local HTTPS: trusted certificate 200, untrusted/wrong-host 502.
- Unchanged Rust SDK: selected 200/404/500 dispatch and terminal status passed.
- Unchanged Python SDK: selected 200/404/500, real callback delivery through a
  local observing forwarder, control-plane acknowledgment 204, attempt 1,
  trace and payload identity passed. This proves wire delivery; gated Rust
  tests separately prove callback-first result selection.

Raw logs are ignored local files `.local/m2-task2a-accepted-*.txt`. The SDK
callback check is reproducible with:

```sh
python3 scripts/check_sdk_python_local.py \
  --server-binary target/debug/nanofaas-control-plane \
  --python .local/sdk-python-probe/.venv/bin/python \
  --sdk-root ../nanofaas/sdks/python --callbacks
```

## Limits

Retry scheduling, idempotency, LOCAL, durable catalog and the later modules are
not implemented by 2a. Typed Serde does not yet emulate every Jackson coercion;
custom callback body-limit configuration also awaits the core configuration
mapping. Java tests were read as oracles, not executed. No VM was created.

The M1 release footprint remains the published baseline; these checks use the
updated debug server and do not claim a new release footprint. Actual retained
transport/response bytes and large metadata with early callbacks need the edge
budget tests in the M2 plan. A one-entry retained header map measured 544 bytes
for its node on the pinned toolchain; accounting now includes a conservative
1024-byte node allowance plus entry/string weights, not a claimed RSS cap.
