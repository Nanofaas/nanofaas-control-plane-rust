# Callback settlement and retained transport metadata

2026-12-02. Frozen **debug** core source `8ae9a7f`, SHA-256
`46bb47b116d14ac3cb1e4a92d5f327020fcfd0a8c261073d05052d4768f9a4ad`.
This is an ownership diagnostic, not release footprint acceptance.

A local upstream reads each request fully, then withholds its response. The
function permits 32 concurrent dispatches and no retry. Global and per-function
logical execution limits are both four; canonical input byte limits are both
1 MiB. Each request has a small integer input plus 512 KiB of ASCII metadata.

The probe admits four requests, observes caller 408 responses under a 10 ms
caller budget, then sends successful attempt-1 callbacks. Logical counters
return to zero while physical transports remain open. It repeats eight batches
without releasing the upstream. All 32 callbacks return 204, and health remains
200. This is expected compat lifecycle behavior, not a reported leak.

At the held observation:

- 32 active connections and 32 actual upstream requests;
- 16,780,822 bytes of forwarded request bodies in total, including 16 MiB metadata;
- zero live logical executions, execution reservations and waiters;
- **2,102 bytes** charged to canonical inputs;
- RSS **29.07 MiB**, versus **10.88 MiB** idle.

After releasing all upstream responses, active connections and canonical input
charge reach zero; RSS is **12.95 MiB**. The 32 connections are idle and reusable
in the pool, not closed yet. The owned server subsequently exits with code zero.
No SDK, runtime policy, VM or remote application test was involved.

`run_execution` keeps its `ExecutionContext.input` until the attempts drain;
for EXTERNAL this owns the serialized request, including metadata. The
canonical-input policy intentionally charges the input value instead. The
measurements therefore do not turn that gauge into an aggregate heap bound.
They motivate checking physical dispatch capacity alongside logical limits in
an explicit edge configuration. RSS samples do not certify an allocator bound.

Reproduce with a frozen binary from the stated source:

```sh
python3 scripts/check_callback_metadata_local.py \
  --binary /path/to/nanofaas-control-plane \
  --source 8ae9a7f \
  --report /tmp/callback-metadata.json
```

[Raw observations](callback-metadata-diagnostic.json) include script, helper and
binary hashes and all eight batch snapshots. The protocol is fixed and bounded:
32 requests, 512 KiB metadata each, local sockets and owned child cleanup.
