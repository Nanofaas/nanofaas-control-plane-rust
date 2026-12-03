# Kubernetes management retry implementation plan

DeepSeek implements at xhigh through the authorized launcher; Codex reviews and accepts independently. Continuous execution is authorized. Spec: `../specs/2026-12-01-rust-port-design.md`; approved D24: `../../reviews/2026-12-03-kubernetes-retry-after.md`.

## Deliverable

Extend the private explicit-config shared client with an explicit management-policy constructor. Preserve existing `from_config` native policy behavior. No public feature, bootstrap, SDK, Java, catalog or function-dispatch changes. Reuse the existing facade rather than nesting another kube Client/worker. Fixed auth bypasses the facade only when no management policy is selected. Keep old token-file tests passing.

New constructor `SharedTokenClient::for_management(config: Config) -> Result<Self, kube::Error>` selects Java management retry defaults and disables kube's native retry inside that constructor only, avoiding multiplied retries. Existing native policy constructor remains unchanged. This task covers status/transport retry and D24, not a claim of full timeout/watch/body-consumption parity.

## Contract

- Initial attempt plus at most10 retries. Backoff100,200,400,800,1600,3200ms, capped3200 thereafter. Status429 and all5xx retry for every replayable method, including POST. No retry on other statuses except the existing one401 token refresh per management attempt. Preserve request parts and bytes on every replay; noncloneable bodies receive only the original attempt and are never collected.
- Retry transport IO failures, excluding deterministic TLS trust failures. Inspect kube/hyper source and typed error/source chain; never retry Auth/config/serialization errors just because they are boxed, and never classify by matching error text. If typed distinction needs an additional direct dev dependency or cannot be reliable with current types, report evidence before expanding scope. Root decides; do not silently retry all errors.
- D24 uses max(backoff, valid first Retry-After value). Numeric parse follows Java signed32-bit seconds, including leading plus; invalid/overflow values contribute zero. Past/negative dates contribute zero. Dates use Java RFC1123 accepted forms; preserve case-insensitivity, optional weekday/seconds, one-digit day/hour and numeric offsets. Avoid a custom calendar parser. Existing `k8s_openapi::jiff` is available without a dependency change. Root's exploratory13-case Java/Jiff strtime comparison is in `.local/m4-k8s-retry-after-parser-oracle/`; it is guidance, not exhaustive proof. Do not reuse the distinct function-invocation parser blindly. Use an explicit time input for deterministic parser tests, system clock only at policy boundary.
- Drop failed response before sleeping/replaying; last exhausted response/error is returned. Delays remain owned by the request future; no spawned timer/retry task, no HTTP/wait under ownership locks. Cancellation during delay must prevent the next send and permit other requests.
- Keep supplied native timeouts and existing TLS construction. Do not invent a global deadline. Full Java per-attempt/body timeout equivalence remains a separately documented gate before public provider integration.
- Preserve coalesced shared token refresh, with refresh generation observed by all clones. A management retry may itself receive401 and refresh once; a repeated401 ends that attempt and is not a management retry status.

## Files and steps

Modify `crates/control-plane/src/kubernetes_client.rs`; add `crates/control-plane/tests/support/kubernetes_management_retries.rs` and minimal cfg(test) wiring/fixture helpers. A small private `kubernetes_retry.rs` is acceptable if it keeps date/policy code separate; no generic middleware framework or new package without root review.

- [ ] Write targeted failing tests before implementation: POST500/429 and closed connection replay with identical bytes; all5xx classification;403/404 unchanged; native retry not multiplied; exhaustion exactly11 attempts; backoff sequence/cap; second401 stops; management retry plus token refresh shares generation; streaming body not replayed.
- [ ] Test D24 seconds/date/past/invalid/overflow/duplicate-header and13 known date forms. Unit tests use fixed clocks; runtime proof includes a real local429 with Retry-After1s and no second request before the delay, followed by success. Prefer virtual time for exhaustion/backoff only if actual TCP fixture interaction remains deterministic; do not spend32s per status variant unnecessarily.
- [ ] Test cancellation during Retry-After wait: request count stays1 beyond its original deadline, another API call succeeds, joined fixture shutdown. No child retry task.
- [ ] Implement the minimal policy and typed transport classification, preserving all prior shared-client behavior.
- [ ] Run focused tests, existing Kubernetes regressions, full isolated core tests, fmt and clippy using locked/offline local toolchain. Record actual commands/results and unresolved gates in `.local/m4-management-retry-progress.md` early and on completion.

Root owns documentation acceptance/commits/push and independent review. No production parity or footprint claims for this cfg(test) increment. All runtime tests local, no VM or tests on the inference server.

## Additional root parser evidence during implementation

Root expanded the original Fabric8 parser probe to29 cases in `.local/m4-k8s-retry-after-parser-oracle/expanded-comparison.json`. The13-case strtime match is NOT sufficient. Java SMART resolution accepts padded numeric day001, short offset+00, 24:00:00 and clamps29Feb2051 toFebruary28; rejects repeated spaces, seconds60 and offsets beyond18:00. The exploratory strtime helper disagrees. Year050 cannot be inferred from positive-delay boolean because it is in the past: do not call that an acceptance difference without a better probe. These are parser-helper observations, not fullHTTPwire proof. Reuse Jiff calendar validation/conversion with small lexical normalization if straightforward; do not silently narrow accepted forms or build an entire Java date library. Report remaining concrete differences for root review.

The independent parser evidence is now reproducible in `tools/java-oracles/k8s-retry-after-parser/`:44 cases with exact delay or resolved epoch assertions, including past dates (fixing the exploratory positive-only ambiguity). Root replay passed locally. Use these as additional parser regression inputs; they do not prove HTTP header transport decoding or exhaust all Java formats.

## Acceptance

Accepted as a private send/header retry foundation after root corrections:878 core tests passed/1 ignored,26 focused tests, fmt/clippy clean, unchanged normal core tree and262 SDK hashes. D24 waits verified on local HTTP. See `docs/reviews/2026-12-03-kubernetes-management-retry-implementation.md`. Response-body failures, complete timeout semantics and bootstrap remain explicit gates before public provider integration.
