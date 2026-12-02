# Retained retry errors: local release diagnostic

Date: 2026-12-02. Frozen core source `53ab66ab9d69164421399b0c1fba3c6cfc6cc0ee`,
release SHA-256 `76d2e35004eae17c9bc804908484a675807d1e29a0047d5a663009154e31fd15`.
This is the previously measured 7.05 MiB core artifact, before Slice 3b; it is
not a new complete-M2 footprint result or a comparison with Java.

Each row starts a fresh local server. A loopback upstream returns an unmarked
503 containing 8 MiB of ASCII text and `Retry-After: 60`. The function permits
one retry with a 30-second attempt timeout and a configured 120-second maximum
execution lifetime. Invocations are started successively with a 10 ms caller
budget, all returning 408. The shared execution continues and its GET status is
verified `queued`; no caller waiter remains.

The probe confirms all expected errors are queued, waits another two seconds,
then samples memory again. It sends a successful callback for attempt 2, checks
terminal success and waits for live/execution/input/waiter gauges to become
zero. No second upstream dispatch occurs. All three owned server processes
exit successfully. It does not wait the full 60 seconds or measure retry-start
replacement; those ownership transitions still need their own memory coverage.

## Observed RSS (MiB)

| Queued executions | Error-text data alone | Idle | Queued after 2 seconds | After callbacks |
|---|---|---|---|---|
| 1 | 8 | 4.89 | 13.26 | 13.27 |
| 4 | 32 | 4.93 | 46.11 | 21.76 |
| 12 | 96 | 4.82 | 117.61 | 13.77 |

The twelve-message case has a 96 MiB data floor before transport/decoding,
metadata, allocator and runtime costs. The canonical-input gauge accounts for
only 782 bytes in that case: it is not accounting for error-response memory.
After callbacks, twelve small successful archive entries remain while all four
live ownership gauges are zero. RSS does not have to return to its startup
value; this run neither proves a leak nor proves leak freedom.

`VmRSS` and `VmHWM` are raw `/proc/<pid>/status` observations. The raw report
includes a small downward variation in reported HWM between samples; do not
interpret it as an exact monotonic peak instrument. The report retains the
observations unchanged. Preliminary short runs varied materially, so this is a
diagnostic of retained data and release behavior, not a tight RSS threshold.

No new admission/refusal policy or edge default was introduced. The result
supports sizing payload and concurrency limits together before claiming an
edge memory bound. Aggregate output/delivery, retry errors and request metadata
remain open M2 work.

## Reproduction

```sh
python3 scripts/check_retry_retention_local.py \
  --binary artifacts/m2-http-transport-53ab66a/nanofaas-control-plane \
  --source 53ab66ab9d69164421399b0c1fba3c6cfc6cc0ee \
  --report /tmp/retry-retention.json
```

[Raw observations and hashes](retry-retention-diagnostic.json) include the script
and binary hashes. The script reuses the repository's existing local child/HTTP
helpers, creates no VM, and runs no application on the inference server.
