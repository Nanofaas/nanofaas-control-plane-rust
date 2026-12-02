# Retry-answer sharing — Task 5c2f

Date: 2026-12-02. Accepted baseline: `8ae9a7f` (pool configuration
independently reviewed, 597 workspace tests and 82 Java Binder process cases).

Status: accepted after independent Codex review and local verification. No new
limits, error codes, metrics profile, dependency or aggregate-memory claim.

## Source finding and change

`LiveExecution.retry_answer` retained the failed attempt that triggered a
pending retry. `conclude_attempt` already received `&Arc<TerminalAnswer>` but
stored `answer.as_ref().clone()`, deep-copying large error text and header
strings under the record lock. The private `refuse_retry` and
`retire_function` paths then moved that owned copy into a fresh `Arc`.

The field is now `Option<Arc<TerminalAnswer>>`:

- retry preparation stores `Arc::clone(answer)`; no inner clone;
- `refuse_retry` and `retire_function` take the existing `Arc` from the record;
- `begin_retry`, terminal settlement and shutdown still clear the field, so the
  pending failure is released at each transition.

`without_cold_start` was already copy-on-write (`Arc::make_mut`) and is
unchanged. Clearing cold metadata:

- mutates the answer in place when the pending `Arc` is uniquely owned;
- makes the necessary deep copy only when another reader still shares the
  original, leaving that original unchanged.

Raw successful output was already shared through `TerminalAnswer.output`; this
change does not claim that every output or every retained answer is deep-cloned.
It removes one eager copy on the retry path only.

## Test-first RED evidence

Before the production change, the new regression
`retry_preparation_shares_the_terminal_answer_instead_of_copying_it` failed on
the actual code:

```text
assertion `left == right` failed: the pending retry must share the original error allocation
  left: 0x7f6c3804c120
 right: 0x7f6c38026c10
test result: FAILED. 0 passed; 1 failed
```

The test creates a retryable `EXTERNAL_ERROR` with a large message and header
through the existing private `publish_live` fixture and `conclude_attempt`,
then confirms the expected retry state before comparing backing pointers:
not completed, status `queued`, attempt 2, a due time, one retry job, and the
stored error/status/header values.

## Focused GREEN coverage

The added private tests cover:

- retry preparation shares the original error and header allocations;
- refusal preserves error, status and headers while clearing cold metadata, and
  leaves the shared original unchanged (the necessary COW copy case);
- retirement delivers the same preserved fields with cleared cold metadata and
  leaves the shared original unchanged;
- a uniquely owned answer clears cold metadata without copying its large error
  or header strings;
- the pending failure is released on retry start, replacement, terminal
  settlement and shutdown (refusal and retirement are covered above).

Existing retry/callback/generation tests were not changed in behavior. Two
existing private fixtures only wrapped their manually installed retry answers in
`Arc` to match the field type.

## Verification actually run

```text
cargo test -p nanofaas-control-plane --lib --locked --offline
257 passed; 0 failed; 1 ignored (environment-driven TLS probe)

cargo test -p nanofaas-control-plane --test retry_callback --test retry_scheduling --test retry_timing_review --test retry_ownership_review --test cold_start_archive --test callback_review --test callback_ownership_review --locked --offline
44 passed; 0 failed

cargo test --workspace --locked --offline
602 passed; 0 failed; 59 suites

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
passed

cargo fmt --all -- --check
passed
```

Core debug binary was rebuilt before the unchanged SDK probes:

```text
cargo build -p nanofaas-control-plane --locked --offline
passed
```

Unchanged Python SDK callback/retry/keyed probe:

```text
python3 scripts/check_sdk_python_local.py --server-binary target/debug/nanofaas-control-plane --python .local/sdk-python-probe/.venv/bin/python --sdk-root ../nanofaas/sdks/python --callbacks --retries --idempotency
200/404/500: two physical dispatches, callback 204 on attempt 2,
keyed replay without another dispatch
```

Unchanged Rust SDK probe:

```text
python3 -I scripts/check_sdk_rust_local.py --server-binary target/debug/nanofaas-control-plane --function-binary target/sdk-probe/debug/nanofaas-sdk-compatibility-probe
200/404/500, terminal status success
```

## Limitations

- This avoids eager copies of error/header strings into the pending retry. It
  does not promise zero allocation or a global memory/RSS bound.
- The existing
  [retry-retention diagnostic](retry-retention-diagnostic.md) remains the
  relevant measurement: 12 distinct 8 MiB error messages still have a 96 MiB
  data floor and observed 117.61 MiB RSS while queued on frozen `53ab66a`.
  Those messages are distinct payloads, so this ownership change cannot remove
  that floor and is not advertised as an aggregate memory fix.
- No complete release footprint run was made for this isolated ownership change.
- No timer, configuration, API, SDK, Java, retry policy, refusal policy or
  source lifecycle ownership change is included. No deployment, VM or remote
  application test was performed.

## Independent acceptance

Codex reviewed the production diff and the actual failing backing-pointer test
output, corrected the ownership comment and moved the five new tests into the
existing private retry review module. After those changes, the independent
workspace run passed 602 tests (0 failed, 3 ignored across 59 suites); Clippy,
formatting, contract inventory and the 262-file SDK hash check passed. The core
binary was rebuilt and the local Python SDK callback/retry/keyed cases and Rust
SDK cases above were independently rerun successfully.

The verification record contains source and evidence hashes:
[retry-answer-sharing-verification.json](retry-answer-sharing-verification.json).
No new RSS measurement or aggregate-memory claim accompanies this acceptance.
