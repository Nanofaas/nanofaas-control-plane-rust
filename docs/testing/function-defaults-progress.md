# Configurable function defaults — Task 5b3d (D13)

Independently accepted on 2026-12-02 from baseline `0c25687`. Scope: the four canonical `nanofaas.defaults` inputs, their D13
startup validation, and the resolver hand-off. The HTTP pool, body buffer,
root-owned plans/ROADMAP/decision document and SDKs were not modified.

## Test-first RED

The tests were written and executed before the implementation. On the baseline
the four keys were still in the unsupported-input table, so configuration failed
and the resolver had no configured-default parameter.

```
cargo test -p nanofaas-control-plane --test function_defaults --locked --offline
...
test result: FAILED. 2 passed; 9 failed; 0 ignored; 0 measured; 0 filtered out
```

Representative real failures:

```
defaults_are_unchanged_without_configuration
  assertion `left == right` failed
    left: Null
   right: 30000

canonical_cli_properties_configure_defaults_and_win_over_environment
  dump failed: error: --nanofaas.defaults.timeout-ms is not implemented in this build:
  configurable function defaults (next configuration delivery)

every_canonical_environment_key_configures_its_default
  dump failed: error: unsupported environment input NANOFAAS_DEFAULTS_CONCURRENCY
  (nanofaas.defaults.concurrency): configurable function defaults (next
  configuration delivery) is not implemented in this build

registration_uses_all_four_configured_defaults_and_explicit_values_win
  management endpoint ... did not become ready
```

The two passing baseline tests were the fail-closed empty/malformed and
invalid-default cases: the old unsupported-input rejection also exited non-zero
and named the property/environment key. They now pass for the intended reason
(Java integer conversion failure or D13 validation) and assert the property
name, not merely a non-zero exit.

## Implementation

- `Config` owns a single `FunctionDefaults` value (timeout 30000, concurrency 4,
  queue size 100, max retries 3). The four constants moved out of `resolve.rs`
  so there is one source of defaults.
- `nanofaas.defaults.timeout-ms`, `.concurrency`, `.queue-size` and
  `.max-retries` use the existing `spring_integer` conversion: signed Java
  `int`, hexadecimal/`#` forms, Java whitespace removal, and empty/overflow
  rejection. CLI (last occurrence, aliases included) > environment > default,
  with a malformed lower-priority environment value never parsed when the CLI
  set the property.
- D13 validation runs in `Config::validate`, so both the startup path and a
  programmatic `Config` reject timeout/concurrency/queueSize `< 1` and
  maxRetries `< 0` with the canonical property name. `maxRetries: 0` is valid.
  The unrelated rate limiter still accepts zero/negative limits.
- The resolver receives the configured defaults and uses them only when the
  request omitted a field. Explicit `FunctionSpec` values win. The
  timeout x (maxRetries + 1) budget against `max-lifetime` is still checked only
  after per-function resolution, never at startup, so a request can override a
  large but otherwise-valid default.
- Registration resolves with the defaults from `AppState::config` before
  storing the resolved spec; PATCH and the catalog coordinator receive the same value. Persisted resolved specs are
  unchanged on restart: reads never rewrite them, and the new defaults only
  affect fresh registrations/PATCHes that omit a field.
- `registry::response_for` keeps its static projection constants for a
  hand-made partial catalog. Stored history is not rewritten and no full
  Java-null projection parity is claimed.
- The four entries were removed from the explicit unsupported-input table; the
  remaining unsupported keys still fail closed by name.

## Java oracle

The actual pinned Spring Boot `Binder` probe was executed before this delivery
and is now published under `tools/java-oracles`:

- `FunctionDefaultsProbe.java` (SHA-256
  `530cece7764cd59a328cb97256583e3f6f7cb5678122e0ba435e28fd207c87b7`)
- `function-defaults-results.tsv` (SHA-256
  `4e3678688d48bfb597b4fe88ba3ab1c17800baf186cb6f087a0e2e582eb32641`, 28 lines)
- `function-defaults-provenance.json` (pinned source
  `FunctionDefaults.java`, SHA-256
  `dafe0cc198636258ddb08b416e2aa0123edaf9c1b9e4fbc1e260e6c7b19647f8`; JDK
  Temurin 25.0.5.1+2; binary artifacts from
  `configuration-provenance.json`).

The probe was re-run during this delivery with the isolated JDK, explicit
binary JARs and `-sourcepath ''`; its output reproduced the committed file byte
for byte. It shows the Java record accepts zero and negative values (no
validation), and rejects empty/whitespace-only and out-of-`int` inputs. This is
Binder-level evidence, not a full Java server, not environment-property
precedence, and not a Jakarta validation oracle. D13 is the deliberate Rust
deviation: invalid defaults fail startup instead of being accepted and later
applied.

Reproduction is in `tools/java-oracles/README.md` ("Function defaults
binding").

## Implementer verification actually run

- Targeted: `cargo test -p nanofaas-control-plane --test function_defaults`
  -> 11 passed, 0 failed. The resolver unit test
  `omitted_fields_use_the_configured_defaults_and_explicit_fields_win` and the
  startup unit test `function_defaults_are_signed_java_ints_with_d13_bounds`
  also passed.
- `cargo test --workspace --locked --offline` -> 544 passed, 0 failed,
  3 ignored (two opt-in CLI tests and the separate private TLS probe).
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`
  -> clean.
- `cargo fmt --all -- --check` -> clean.
- `python3 -I scripts/check_contract_inventory.py --source ../nanofaas` ->
  40 contract cases, 15 M2 scenarios, 72 configuration keys verified.
- No SDK file was modified. Root owns the process/SDK acceptance runs.

## Limits and open items

- No end-to-end Java server was executed for these properties; the oracle is
  the real Binder only. The Java permissive-binding behavior is documented, not
  reproduced by Rust.
- The 72-key frozen inventory in `tests/contracts/m2-scenarios.json` keeps its
  historical `rustM1: constant` mappings and M1 diagnostics unchanged. Current
  support is recorded in the 31-key table in `configuration-progress.md`; the
  runtime unsupported entries and `--help` text were updated.
- No footprint, RSS or aggregate-memory claim is made. Task 5b3, Task 5c and M2
  remain open.

## Independent acceptance

Codex reviewed the configuration/resolver/API/PATCH/catalog diff and the actual
pre-implementation RED output. An additional real-process test sets all four
defaults to `i32::MAX`: startup succeeds, an omitted-value registration fails
with the exact widened budget `4611686016279904256`, and an explicit small
function succeeds. This additional boundary test passed on its first run; it
is not presented as a reproduced defect.

Final independent checks on the consolidated source:

- Workspace: **545 passed, 0 failed, 3 ignored**; this includes all 12
  `function_defaults` process tests.
- Clippy all targets with warnings denied, fmt check and contract inventory:
  pass (40 contracts, 15 M2 scenarios, 72 historical keys).
- Opt-in CLI process contracts: 2 passed. Build-metadata/OpenAPI feature checks:
  passed; see the verification record for counts.
- Real local HTTPS: trusted 200, untrusted CA 502, wrong hostname 502.
- Real unmodified Rust SDK: marked 200/404/500 each retained as successful
  function results. Python SDK: the same three statuses with retry attempt 2,
  callback 204 and keyed replay without another physical dispatch.
- All 262 frozen SDK file hashes unchanged.
- Independently compiled the tracked Java generator against the source extracted
  from the pinned Git commit and the six recorded binary JARs. All 28 output
  rows reproduced byte for byte; source/generator/output/JAR hashes verified.

The README reproduction now extracts the pinned source rather than relying on
an unverified working-tree Java file. D13 wording explicitly retains zero
retries as valid. [Verification record](function-defaults-verification.json)
records the tested source hashes and observed integration outcomes.
