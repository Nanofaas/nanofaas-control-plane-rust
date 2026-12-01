# M2 Task 5b2 — declared `text/plain` charset decoding

Status: **accepted after independent Codex review on 2026-12-01.**
This increment implements the user-approved D12 decision. It does **not**
complete M2 and makes no footprint or aggregate-memory claim. Recognized
configuration inputs (Task 5b3) and aggregate resource ownership plus
complete-M2 measurements (Task 5c) remain open.

## Approved scope

D12 supports exactly seven charsets for unmarked `text/plain` EXTERNAL
responses, including the JDK aliases recorded by the executed oracle:

- UTF-8, also the default when the `charset` parameter is omitted;
- US-ASCII;
- ISO-8859-1;
- UTF-16, UTF-16LE and UTF-16BE;
- windows-1252.

Any other declared plaintext charset is an explicit `EXTERNAL_ERROR` HTTP 502
under the normal retry policy. There is no silent UTF-8 fallback and no
corrupted text result. This is the accepted material difference from the
examined JDK, which exposes 173 charsets.

## Implementation

New `crates/control-plane/src/text_charset.rs`:

- `TextCharset` is a small enum with an explicit alias match for the seven
  sets. Alias matching is ASCII case-insensitive, as `Charset.forName` is.
- The decoders reproduce the executed Temurin 25 / Netty 4.2.20.Final
  `ByteBuf.toString(Charset)` oracle:
  - US-ASCII follows Netty's fast path (`new String(bytes, 0, offset, len)`),
    which maps each octet to a Latin-1 code point; byte `0x80` becomes U+0080,
    not the JDK US-ASCII replacement U+FFFD.
  - ISO-8859-1 is one code point per octet; byte `0x80` is U+0080, not the
    windows-1252 euro sign.
  - UTF-8 uses `std::str::from_utf8` as the native validation and copy fast
    path; only malformed input enters a small replacement loop. That loop
    appends the valid prefix, emits one U+FFFD and advances by `error_len` (or
    the remaining bytes for truncation), with one explicit JDK adaptation for
    `ED A0..BF` surrogate prefixes (consume two bytes, or three when the next
    byte continues). This preserves `EDA080` → one U+FFFD, truncated
    `EDA0`/`EDBF` → one U+FFFD, and a UTF-8 BOM. No `unsafe`.
  - UTF-16/LE/BE follow `UnicodeDecoder`: UTF-16 consumes a leading BOM and
    defaults to big-endian; explicit UTF-16LE/BE keep the BOM. An unpaired high
    surrogate consumes the following code unit as JDK does (`0041D8000042`
    becomes `A` + U+FFFD).
  - windows-1252 uses a compact 32-entry table for `0x80..=0x9F`; the five
    undefined octets become U+FFFD. No large table is allocated per request.
- A small borrowed `&str`/byte-slice `Content-Type` parser covers the pinned
  Spring 7.1.0 probe cases without copying the full 11-state `MimeTypeParser`:
  it parses the first media type, then a quote-aware parameter loop. Type,
  subtype and parameter names borrow the header value; case-insensitive
  comparison happens in place, with no lowercased copies or `Vec<char>` of the
  whole header. Duplicate parameter names are rejected case-insensitively;
  empty values, invalid tokens, missing `;` separators and unterminated quotes
  are errors. Double-quoted values support backslash escapes; single-quoted
  values follow `MimeType.unquote`. Only the charset value is unquoted, and it
  stays borrowed unless an escape requires an owned string. The observed probe
  cases in `.local/java-probes/mime-results.txt` are covered.
- `unmarked_success` parses the first Content-Type value before branching. An
  empty header value is treated as absent, as Spring's `HttpHeaders`
  `getContentType` does. An invalid value or an unsupported text charset is an
  explicit 502, including for an empty body. A supported text charset decodes
  the body (default UTF-8); an empty body still yields no output.
- Marked function envelopes continue to parse the body as JSON bytes whatever
  the Content-Type says, so `text/plain; charset=IBM437` on a marked response
  does not trigger the plaintext decoder.
- JSON and base64 success behavior is unchanged: JSON is still parsed from the
  raw bytes and other media types still travel as base64 with their original
  Content-Type label.
- The non-2xx error branch reads the body through the same decoder before
  extracting a runtime error code, matching Java's `bodyToMono(String.class)`:
  the declared charset applies for any media type, and the valid-charset HTTP
  tests show UTF-16LE `application/json` still yielding
  `RUNTIME_STOPPING`. Status mapping and `Retry-After` hints are preserved for
  valid charsets. A well-formed but unsupported charset returns an explicit
  502 `EXTERNAL_ERROR` (even for an empty body); a syntactically invalid
  Content-Type keeps the upstream status/retry hint and reports the parse
  failure explicitly rather than decoding with a guessed charset.

No new dependency, no SDK change, no module/provider/queue/CLI change and no
JVM runtime dependency. The decoder is safe Rust; there is no `unsafe`.

## Executed oracle and checks

The differential corpus is the actual Netty call, not model-invented
expectations: `tests/contracts/text-charsets.json` contains **4,503 cases**
generated by `tools/java-oracles/CharsetCorpus.java` with Temurin 25.0.5.1+2
and Netty 4.2.20.Final (`tools/java-oracles/charset-provenance.json`). It covers
every single byte, all 256 bytes in sequence, BOM and malformed Unicode
boundaries, 512 fixed-seed random sequences per Unicode charset and targeted
UTF-8 surrogate prefixes. The original 40 Java HTTP fixtures are unchanged.

Checks actually run locally with plain `cargo`, `--locked --offline`:

- Unit differential test `every_executed_netty_case_matches_the_rust_decoder`:
  **all 4,503 cases match**, with no corpus expectation edited.
- `every_jdk_alias_resolves_case_insensitively`: every alias in the corpus
  resolves to its canonical set in original, upper- and lower-case form.
- Focused decoder semantics: invalid default UTF-8 replacement, one U+FFFD for
  `EDA080`, preserved UTF-8 BOM, ISO-8859-1 `0x80`, Netty US-ASCII high bytes,
  undefined windows-1252 octets, explicit and automatic UTF-16 BOMs, and the
  unpaired-high-surrogate consumption rule.
- HTTP review suite `text_charset_review`: **4 tests passed**, covering the
  23-variant plaintext matrix (including unsupported/unknown empty bodies and
  the independently executed `EDA0`/`EDBF` truncated prefixes), the marked
  200/500 IBM437 guard (JSON output and retained headers), the valid-charset
  error-body/retry case and the explicit-502 rule for unsupported plaintext
  charsets on upstream 429/503 responses. The additional prefixes come from
  the Codex-owned `CharsetPrefixProbe.java`; its results are recorded in
  `tools/java-oracles/README.md` and `charset-provenance.json`. The original
  4,503-case corpus remains unchanged.
- `cargo test --workspace --locked --offline`: **361 passed, 0 failed, 2
  ignored** (the two ordinary CLI process tests that require a prebuilt server
  binary). The first full run observed a readiness timeout in an unrelated
  `catalog_restart` process test; the isolated rerun and the repeated full run
  passed.
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`:
  clean.
- `cargo fmt --all -- --check`: clean.

## Limits

- The corpus is a finite executed oracle; it is not a proof over all Unicode
  inputs. The decoder follows the JDK/Netty algorithms, but a new corpus can
  still reveal a boundary case.
- Charsets outside the seven approved sets remain unsupported by decision;
  they produce an explicit 502 rather than the Java-compatible decode the JDK
  would perform. This difference is recorded in D12.
- On a non-2xx response, a syntactically invalid Content-Type preserves the
  upstream status/retry hint (as Java's `onErrorResume` does) and reports an
  explicit message; a well-formed unsupported charset becomes 502.
- The existing per-upstream-body byte cap is unchanged. Worst-case decoded
  expansion (for example windows-1252 or UTF-16 to UTF-8) is bounded and must be
  accounted for with the Task 5c aggregate delivery budget; no memory budget is
  claimed here.
- This is decoder-level differential evidence plus real Rust HTTP tests, not a
  full Java HTTP-server integration run.

## Independent acceptance

Codex reviewed the decoder and integration, then requested and verified a
simplification: native UTF-8 validation with only the JDK surrogate adaptation,
and borrowed Content-Type slices instead of the copied Spring state machine.
The decoder module decreased from 748 to 564 production lines; this is a code
comparison, not a binary-size or memory measurement. No dependency was added.

The independent final run passed **361 workspace tests, zero failures and two
ordinary CLI ignores**. Both ignored CLI process tests were then run explicitly
and passed. Formatting, clippy and the contract inventory passed (40 original
HTTP fixtures, 15 scenarios, 72 configuration keys, 141 pinned Java sources).
All 262 SDK file hashes remained unchanged; the Java checkout retained only its
pre-existing performance-documentation changes.

Real local checks passed for trusted/untrusted/wrong-host TLS, three unchanged
Rust SDK cases, three Python SDK cases with callbacks/retries/idempotent replay,
and four core+metadata/OpenAPI checks. Codex also added the D12 declaration to
the published OpenAPI contract and advanced its informational M2 increment to
5b2. The API version is unchanged. Final logs are `.local/m2-task5b2-*-independent.txt`.
The final independent workspace run did not reproduce the earlier readiness
timeout recorded above.

The independent HTTP regressions were observed failing before the relevant
fixes: malformed UTF-8, declared legacy charsets, unknown/unsupported labels,
empty-body bypass, error-body decoding and unsupported charset status mapping.
The supplementary truncated-prefix probe and original 4,503-case corpus remain
reproducible through `tools/java-oracles/`. Task 5b3 and Task 5c remain open.
