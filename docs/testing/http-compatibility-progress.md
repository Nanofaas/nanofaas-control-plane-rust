# M2 Task 5b1 — HTTP header bytes, Spring binding, archived cold start

Status: **accepted after independent Codex review (2026-12-01).** Task 5b remains split: 5b2 (declared text charset) and 5b3
(recognized configuration inputs) are separate, and Task 5c (aggregate resource
ownership and complete-M2 measurements) remains open. This note makes no
complete-M2 or footprint claim.

## Scope

Pinned Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205` (Boot 4.2.0,
Spring 7.1.0, Netty 4.2.20.Final). Read directly: `InvocationController`,
`ExternalDispatcher`, `ResponseHeaderPolicy`, `AttemptCompletion`,
`ExecutionRecord`, `Outcome` and `InvocationResponseMapper`.

### Header values

- Netty's HTTP/1 decoder exposes wire octets as ISO-8859-1 Strings. Rust now
  decodes header bytes one character per byte (instead of ASCII-only
  `HeaderValue::to_str`) for caller headers forwarded in the upstream JSON,
  allowed upstream response headers in the envelope, control headers
  (`X-NanoFaaS-Encoding`, `Content-Type`, cold-start headers, `Retry-After`) and
  `Connection` nominations. First-value and allow-list policies are unchanged.
- Outward header construction follows the pinned Netty `HttpHeadersEncoder` ->
  `setCharSequence(US_ASCII)`: each UTF-16 code unit at or below U+00FF becomes
  its Latin-1 byte, larger units become `?`. A Latin-1-decoded wire value
  therefore round-trips to its original bytes rather than being re-encoded as
  UTF-8. Callback JSON header values keep their JSON Unicode form; only the
  outward wire bytes follow Netty (including both emoji surrogates as `?`).
- CR/LF and other invalid header bytes are still skipped on the outward hop,
  preserving the existing safe policy; the JSON envelope retains the value.
- D10 is unchanged (JSON header keys lowercase, values unchanged), D11 is
  unchanged, and the frozen fixtures are untouched.

### Spring header binding

- `@RequestHeader String` binds repeated values by joining them with `,` and
  Latin-1 decoding each occurrence: `X-Trace-Id`, `Idempotency-Key` and the
  callback `X-Dispatch-Attempt` all reuse that helper.
- Callback `X-Dispatch-Attempt` still applies `Integer.parseInt` (no trim, no
  hex) after the String binding, so `"1,2"` is unspecified; valid positive
  attempts still fence the completion.
- `@RequestHeader Integer X-Timeout-Ms` binds the first repeated value
  (`CollectionToObjectConverter`); an empty first value converts to null and
  leaves the function timeout in force. Conversion removes all Java
  `Character.isWhitespace`, treats `0x`/`0X`/`#` as `Integer.decode` hex (a sign
  after the prefix is rejected), uses `Integer.parseInt` for decimal and reports
  overflow as a conversion error. A conversion failure returns WebFlux's
  `{"error":"BAD_REQUEST","message":"Type mismatch."}`, distinct from the
  `timeoutMs: ...` Bean Validation body for an out-of-range converted value.

### Archived cold-start metadata

- `AttemptCompletion` marks cold metadata only when `dispatchResult.coldStart`
  is true; an absent or unparseable init duration becomes `0`. A warm dispatch
  never carries an init duration into the outcome.
- `Outcome.NO_INIT = -1` maps archived `GET` `initDurationMs` to null, while `0`
  and other negative values are retained. The immediate `InvocationResponse`
  envelope is unchanged because it does not include these fields.
- Retry exhaustion and retirement (`concludeExhaustedRetry` /
  `retryExhaustedUnderLock`) record the failed answer's error, status and
  headers but never cold metadata. This applies when a retry is refused because
  the function generation changed or the direct scheduler is full, and when a
  pending retry is retired by deletion. A retry that cannot fit the remaining
  lifetime instead falls through to normal completion and keeps the attempt's
  cold metadata, as Java does. A warm final success therefore does not expose a
  failed attempt's metadata.

## Evidence

All execution ran locally with plain `cargo`, `--locked --offline`:

- `cargo test --workspace --locked --offline`: **353 passed, 0 failed, 2
  ignored** (the two CLI process tests that require a prebuilt server binary).
- Focused suites: `http_headers_review` (5), `cold_start_metadata_review` (1),
  `header_binding` (2), `cold_start_archive` (3), plus new unit regressions in
  `invocation.rs`.
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`:
  clean.
- `cargo fmt --all -- --check`: clean after Codex formatted the independent
  test file together with the production changes.

The independent Codex suites were RED before the fix (Latin-1 value dropped,
repeated trace forwarded as the first value, empty/hex/internal-whitespace
timeouts refused, callback Unicode wire re-encoded, `-1`/missing init duration
not mapped, false cold start retaining 42) and pass after it. Codex also reproduced and checked the fixes for misplaced
hex signs, Java non-breaking-space handling in the encoding header, and the
`BAD_REQUEST` body on failed Integer conversion.

## Remaining gaps

- Task 5b2 (declared text charset) is implemented against the executed
  4,503-case Netty oracle and is independently accepted; see
  [text charset progress](text-charset-progress.md).
- Task 5b3 maps 27 canonical inputs, including the accepted global rate limiter
  and the delivered physical reader cap; the remaining configuration is still
  open. See [configuration progress](configuration-progress.md).
- Blank function names after rate admission still need Java method-validation
  alignment: Rust currently reaches lookup404, while Java declares `@NotBlank`.
  The rate filter itself now recognizes empty captures correctly; see
  [rate review](../reviews/2026-12-02-rate-limiter.md).
- Task 5c aggregate resource ownership and complete-M2 measurements remain open.
- Codex also executed the exact Netty buffer-encoding operation used by
  `HttpHeadersEncoder` and Spring's real conversion service. Reproducible probes
  and artifact hashes are in `tools/java-oracles/`. These are primitive-level
  checks, not a full Java HTTP-server integration test.
- No new dependencies, no SDK changes, and no module/provider/queue/CLI changes.

## Independent review

Codex reviewed the runtime changes and source contracts, then simplified the
header join to one String, used `trim_matches` for Java whitespace and removed
an unnecessary clone of owned retry failure payloads when clearing metadata.
Shared answers still preserve their other readers through `Arc::make_mut`.
The final independent workspace run passed 353 tests, with 0 failures and the
2 ordinary CLI ignores. Clippy, formatting and the source inventory passed;
all 262 SDK file hashes remained unchanged. The Java checkout retains only its
pre-existing performance documentation changes.

Actual RED and final verification logs are local `.local/m2-task5b1-*.txt`
artifacts. The original 40 Java fixtures remain unchanged; 141 Java source
files are pinned, including the newly frozen `Outcome.java`.

Final real-process checks also passed: trusted/untrusted/wrong-host HTTPS,
three unchanged Rust SDK cases, three Python SDK cases with callbacks/retries/
keyed replay, both CLI process tests, and four core+metadata/OpenAPI tests.
These checks validate this increment, not a completed M2 memory bound.
