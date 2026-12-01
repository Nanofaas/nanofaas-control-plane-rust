# M2 Task 5b3a — startup configuration review

Status: **independently accepted**. This increment maps twenty
canonical inputs to existing mechanisms; it does not complete Task 5b3 or M2.

DeepSeek implemented the assignment through Claude Code with explicit `xhigh`.
Codex reviewed the source mapping and added independent real-process checks.
No SDK, Java reference source or production dependency was changed.

## Findings and corrections

- **Global JSON limit:** Codex's initial brief incorrectly exempted registration
  from the invocation ingress setting. The pinned Java
  `InvocationCapacityConfiguration.invocationCodecLimit` changes the global JSON
  codecs as well as the invocation filter. Registration, PATCH and callback
  must therefore honor both lowered and raised canonical limits. The new source
  is pinned in the contract manifest. A provisional 1 MiB registration ceiling
  cannot silently override a larger canonical ingress setting.
- **Distinct 413 responses:** invocation-filter rejection is empty. Spring 7.1.0
  converts global JSON decoder overflow to `ContentTooLargeException`; Java's
  controller advice returns `CONTENT_TOO_LARGE` and `Request error`. Independent
  HTTP tests assert both forms.
- **Derived drain ceiling:** a valid 32 MiB canonical ingress setting must not
  fail because Rust's internal default drain ceiling is 16 MiB. Startup raises
  the effective drain ceiling; reads remain bounded. Invalid programmatic
  configurations still fail validation.
- **Metric profile normalization:** Java trims only code points through U+0020
  and uses Unicode uppercase with `Locale.ROOT`. Rust Unicode whitespace trim
  and ASCII-only case conversion differ. Executed JDK probes cover C0 controls,
  non-breaking/em spaces, long-s and dotless-i.
- **Nullable HTTP integers:** actual Boot Binder probes against the pinned Java
  property classes distinguish empty nullable HTTP settings (constructor
  defaults) from empty primitive execution/capacity limits (binding errors).
  Whitespace-only numeric input remains invalid.
- **LOCAL coverage preserved:** adapting test configuration to Java's retained
  input/per-function relationship initially changed a LOCAL quota regression
  into an EXTERNAL-only test. Codex restored a LOCAL invocation while a gated
  EXTERNAL call holds the shared global input quota. The focused test passed.
- **Test isolation simplified:** real server child processes clear inherited
  environment before adding test inputs, replacing a duplicated 72-key removal
  list and preventing future configuration keys from contaminating tests.

The first independent run recorded four passing and three failing tests. Later
cases exposed the residual 1 MiB cap, the precise 413 body and empty nullable
HTTP values. All nine independent configuration tests passed in the final independent run.

Final acceptance: 388 workspace tests passed, zero failed, two CLI integration
tests ignored by the normal suite and then explicitly run successfully. Three
TLS cases, three unchanged Rust SDK cases and three unchanged Python SDK cases
passed (Python includes callback, retry and idempotent replay). Four
metadata/OpenAPI checks passed, as did fmt, clippy and the contract inventory
(40 fixtures, 15 scenarios, 72 settings, 142 pinned Java sources). After the
OpenAPI scope/413 documentation update, core OpenAPI (3) and core+metadata (4)
checks passed again. All 262 SDK file hashes remain unchanged. No Rust implementation
changed after the workspace run; only OpenAPI data and its existing
version assertion required the focused rerun.

## Reproduction and limits

`crates/control-plane/tests/configuration_inputs_review.rs` exercises the real
server executable, CLI/environment precedence, source-specific normalization,
checked derived budgets, exact port/address alias ordering, dump without catalog
I/O and JSON body enforcement. Java probes, output hashes, dependency hashes and
reproduction commands are in `tools/java-oracles/README.md` and
`configuration-provenance.json`. Binder evidence uses
`MapConfigurationPropertySource`, not full Java server startup.

Canonical duration inputs, function defaults, rate limiting, physical reader
limits, outbound connection policy, provider and optional module configuration
retain their subsequent delivery gates. No M2 footprint result is claimed.
