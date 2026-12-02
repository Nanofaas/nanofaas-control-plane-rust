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
  and the accepted physical reader cap; the remaining configuration is still
  open. See [configuration progress](configuration-progress.md).
- Blank invocation names and execution-status IDs now follow the pinned
  `@NotBlank` method validation; see Task 5b4 below and
  [invocation method validation review](../reviews/2026-12-02-invocation-method-validation.md).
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

## Task 5b4 — invocation method validation (independently accepted)

The pinned `InvocationController` declares `@Validated` and
`@PathVariable @NotBlank(message="Function name is required")` on both
`invokeSync` and `invokeAsync`, plus
`@PathVariable @NotBlank(message="Execution ID is required")` on
`getExecution`. `GlobalExceptionHandler.handleConstraintViolation` strips the
method prefix from the property path, so the Rust responses are the same
`400 VALIDATION_ERROR` shape as the existing callback-ID validation:
`Request validation failed` with `name: Function name is required` or
`executionId: Execution ID is required`.

The actual pinned Hibernate Validator 9.1.6.Final `NotBlankValidator` was
executed on 15 null/empty/Unicode cases (`tools/java-oracles/NotBlankProbe.java`,
`notblank-results.tsv`, `notblank-provenance.json`). It delegates to Java
`String.isBlank`; the Rust implementation reuses `java_is_whitespace`. U+0085,
NBSP/U+00A0, U+2007 and U+202F are not blank; U+001C, U+1680, U+2003, U+2028
and U+3000 are blank. An empty captured path segment (`:invoke`/`:enqueue` and
the already-accepted encoded-colon mapping) reaches the constraint; an empty
GET path segment remains an unmatched 404.

Source-derived ordering in `invokeSync`:

- Outer ingress/rate filters keep precedence: declared or streamed oversize is
  413 and rate refusal is an empty 429 before validation. The accepted matrix,
  query and empty-capture routing is unchanged.
- Media selection (415) remains before controller validation.
- An empty required `@RequestBody byte[]` is the framework's missing-body
  error and keeps the existing `BAD_REQUEST` path; method constraints are not
  evaluated for it.
- For a nonempty body, `@RequestHeader Integer X-Timeout-Ms` conversion runs
  before method validation and before the controller's manual JSON parse. A
  conversion failure is `BAD_REQUEST` `Type mismatch.` and wins over a blank
  name and malformed JSON.
- Method constraints run before `read(body)`: a blank name and/or an
  out-of-range timeout produce `VALIDATION_ERROR` before malformed-JSON,
  missing-input or `null`-input checks. Combined name+range details are tested
  as an unordered set because the Java source collects a `Set`.
- `invokeAsync` binds no typed timeout header, so `X-Timeout-Ms` is ignored
  there; its name constraint still runs before the manual JSON parse.

Focused regressions in `crates/control-plane/tests/invocation_method_validation.rs`
cover valid/invalid Unicode names for invoke/enqueue, empty captures, GET
status, rate/declared/chunked oversize priority, nonempty malformed JSON with
invalid conversion or range, missing input with a blank name, combined
constraints, nonblank missing 404, and the ignored enqueue timeout. The root
independent process suite `http_method_validation_review.rs` also passes.

Checks run locally: focused 6 tests; `http_headers_review` (5),
`lifecycle_capacity` (20), `local_dispatch` (9), `rate_inputs_review` (2) and
`rate_limit` (8); full workspace **478 passed, 0 failed, 2 ignored** (the two
ordinary real-CLI tests; the passing count includes the root review suite); fmt and clippy
clean. No new dependency, config flag, status code, framework or routing
change was introduced. SDKs and the Java checkout were not modified.

Ordering gap recorded: the source shows argument values are collected as a
reactive `Mono.zip` in parameter order, with body at index 1 and timeout at
index 4, then method validation runs. The empty-body-versus-header-conversion
tie keeps the existing Rust body-first behavior. Parameter order alone does
not prove precedence between asynchronous argument-resolution errors; no
full Java controller/server oracle was run for this combined tie.


Independent acceptance: Codex ran 478 workspace tests (zero failures, two
ordinary CLI ignores), 48 focused HTTP/lifecycle checks, both real CLI tests,
three TLS cases, three unchanged Rust SDK cases, three Python SDK cases with
callback/retry/idempotency and four metadata-enabled tests. Fmt, clippy and
source inventory passed; all 262 SDK hashes remain unchanged. The two new
independent process tests exercise the Unicode matrix and conversion/constraint
ordering. Source/artifact/generator/output hashes of the executed validator
oracle were independently verified. The simultaneous empty-body/header-error
case above remains explicitly unproven against a complete Java controller.
