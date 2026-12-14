# M2 Task 5a — LOCAL identity dispatch

The historical DEPLOYMENT refusal below changed to 503 after
[Java #387](contract-decisions.md#registrazione-senza-provider-dopo-java-387).

Status: **accepted after independent Codex review (2026-12-01).**
M2 is not complete and no footprint or aggregate-memory claim is made. This
increment covers only LOCAL identity execution plus its registration, durable
restore, PATCH, dispatch, OpenAPI and contract tests. Broader configuration and
HTTP charset/obs-text gaps are Task 5b; aggregate output/transport/error-retention
budgets and complete-M2 measurements are Task 5c.

## Scope and behavior

LOCAL follows the pinned Java `LocalDispatcher`:

```java
return CompletableFuture.completedFuture(
        DispatchResult.warm(InvocationResult.success(task.request().input())));
```

`DispatchResult.warm` means `coldStart=false`, `initDurationMs=null`, no
retry hint and no external status/header/encoding envelope. The canonical input
is the output. LOCAL ignores `endpointUrl` and `runtimeCommand`, does not spawn
processes, and performs no outbound request.

- Registration accepts LOCAL without an endpoint. `FunctionSpecResolver` still
  applies the name/image and lifetime-budget validation, and non-DEPLOYMENT
  scaling is left exactly as supplied (Java behavior).
- DEPLOYMENT is still refused with 501 before registry mutation; an omitted mode
  still resolves to DEPLOYMENT and is refused. The build never silently infers
  LOCAL or EXTERNAL for an omitted/DEPLOYMENT mode.
- A valid restored LOCAL catalog record is available after restart. The Task 4b
  temporary unavailable marker is removed for LOCAL; DEPLOYMENT recovery records
  and records with no execution mode remain explicitly unavailable.
- PATCH preserves LOCAL: `FunctionUpdateRequest` still changes only
  concurrency/timeoutMs/maxRetries/concurrencyControl, and the resolved mode is
  unchanged.
- LOCAL does not bypass lifecycle machinery. It uses the same admission quotas,
  execution id, caller/function deadlines, waiter reservation, physical
  concurrency slot, logical settlement, idempotency claim/binding and bounded
  outcome retention as EXTERNAL. There is no production test-only delay and no
  shortcut that returns input before those steps.
- The canonical input is owned once as `Arc<RawValue>`; LOCAL never builds an
  upstream body, so it does not retain a second input copy. The raw JSON lexeme
  survives serialization, including integers beyond 2^53, large exponents,
  decimal scale, nested objects/arrays, strings, booleans and empty containers.
- Keyless synchronous status stays compact (`output` null); keyed status retains
  the full output. Both report `coldStart=false` and `initDurationMs=null`, per
  `InvocationResponseMapper`.
- Idempotency stores one outcome: a replacement input for the same
  (function, key) replays the original execution and original output.

## RED evidence

Raw evidence is kept locally in `.local/m2-task5a-local-red.txt` (ignored by
Git). Before implementation:

```text
cargo test -p nanofaas-control-plane --test local_dispatch --locked --offline
FAILED. 0 passed; 9 failed; 0 ignored
```

All failures were assertion-level, not compile errors. Registration/invocation
cases received 501 `PORTING_CAPABILITY_UNAVAILABLE` with
`capability=execution-mode`; the restored valid LOCAL record was hidden (404 on
GET, with the same unavailable marker that answers invoke with 409
`FUNCTION_APPLICATION_PENDING`).

After implementation the same focused command reports **9 passed**. The
independent reviewer contract file added by Codex,
`tests/local_identity_review.rs`, reports **2 passed** without modification.

## Checks actually run (local, no VM)

- `cargo test -p nanofaas-control-plane --test local_dispatch --locked --offline`:
  **9 passed** (registration/no endpoint; arbitrary-precision input with a
  controlled endpoint and zero outbound requests; keyed replay with changed
  input; keyless compact/keyed full status; concurrent same-key sharing;
  validation and input-quota admission; repeated ownership drain; seeded
  restored LOCAL; child-process register/restart/PATCH/invoke with zero outbound
  requests).
- `cargo test -p nanofaas-control-plane --test local_identity_review --locked
  --offline`: **2 passed** (Codex reviewer file, unmodified).
- `cargo test -p nanofaas-control-plane --locked --offline`: all targets passed,
  including the 92 library tests (one new fail-closed check: LOCAL admission is
  refused with 503 after an uncertain catalog commit, with no execution/input
  reservation left behind), 10 child-process catalog restart tests and the
  40-case fixture runner with `register-explicit-local` now selecting its
  original Java expectation.
- `cargo test --workspace --locked --offline`: **336 passed, 0 failed, 2
  ignored** (the pre-existing ordinary CLI ignores).
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`:
  clean.
- `cargo fmt --all -- --check`: clean.
- `python3 -I scripts/check_contract_inventory.py --source
  /home/michele/projects/nanofaas`: **40 contract cases, 15 M2 scenarios, 72
  configuration keys**; original fixture expectations preserved.
- `python3 -I scripts/check_catalog_process_local.py`: **PASS** for the accepted
  catalog transaction checks (concurrent registrations surviving restart,
  no-op storage avoidance, failed-save isolation, deletion survival and bounded
  recovery metadata).
- SDK hashes: **262 checked, 0 changed** against `.local/sdk-before.json`.

## Sources read for this increment

Pinned Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; the sibling
checkout stayed read-only. Read directly: `LocalDispatcher.java`,
`DispatchResult.java`, `InvocationResult.java`, `FunctionSpecResolver.java`,
`FunctionService.java`, `InvocationResponseMapper.java`,
`InvocationController.java`, `ExecutionRecord.java`, `ExecutionStore.java`,
`InvocationTask.java`, `InvocationRequest.java`, `AttemptTransportAdapter.java`,
`DispatcherRouter.java`, `ExecutionCompletionHandler.java`,
`FunctionServiceTest.java` and `LocalDispatcherLoggingTest.java`.

All increment sources listed above are now pinned in the manifest (140 sources
in total); several were already frozen by earlier increments.

## Independent acceptance

Codex reviewed canonical input ownership, dispatch, restore, capability selection
and the changed tests, including the LOCAL fail-closed regression. Independent
final workspace verification reports 336 passed, 0 failed, 2 ignored.
The two ignored CLI process integrations were then run explicitly and passed.
HTTPS verified trusted/untrusted/wrong-host cases; unchanged Rust SDK and Python
SDK each passed their three status cases, with Python exercising callbacks,
retry and keyed replay. Core+metadata passed its four focused tests. Clippy,
formatting, source inventory and all 262 unchanged SDK hashes were verified.

Evidence is in ignored `.local/m2-task5a-*-independent.txt` files. The two Codex
identity tests were recorded as actual 501 failures before implementation.
The agent's nine-test RED output was also checked in its original tool result;
`m2-task5a-agent-red-actual.txt` preserves that result without model commentary.
No SDK files or original Java fixtures were changed. Java checkout changes are
only the pre-existing performance documentation updates.

## Remaining work and temporary incompatibilities

- DEPLOYMENT provider application/reconciliation remains M4; the provider,
  queue and replica routes remain refused.
- Task 5b owns broader configuration mapping and remaining core HTTP
  compatibility (including charset/obs-text behavior).
- Task 5c owns aggregate output/delivery and retained transport/error budgets
  and complete-M2 measurement. No footprint claim is made here.
- CLI PATCH completion and the remaining modules/CLI work keep their own
  milestone gates.
