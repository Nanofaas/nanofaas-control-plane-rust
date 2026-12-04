# Original Fabric8 exec credential outcomes

Seventeen deterministic local observations invoke original Fabric8 8.0.0
`Config.fromKubeconfig` and explicit-file `Config.refresh` with synthetic local
commands. Every kubeconfig also has a nonempty inline token `inline-fallback`, so
fallback preservation is observable. Scripted cases increment a temporary
invocation counter; no NanoFaaS factory, HTTP send, TLS handshake, real
credential or external service is involved.

All cases report `failure: null`. Scripted cases report one execution during
initial parsing and two after explicit refresh. `missing-command`,
`non-executable-command` and `path-override-control` report 0/0 because the
counted script is not reached. All credentials and diagnostics are synthetic.

| Case | Initial / refreshed token | Certificate selected | Observed notes |
|---|---|---|---|
| `valid-token` | `synthetic-token` / same | no | token overrides inline |
| `malformed-json` | `inline-fallback` / same | no | parse warning; fallback preserved |
| `missing-api-version` | `inline-fallback` / same | no | `Wrong apiVersion null` warning; fallback |
| `mismatched-api-version` | `inline-fallback` / same | no | `Wrong apiVersion ...v1alpha1` warning; fallback |
| `missing-status` | `inline-fallback` / same | no | no exec warning observed; fallback |
| `missing-token` | `inline-fallback` / same | no | `No token or certificate returned`; fallback |
| `empty-token` | `""` / same | no | non-null empty token clears inline fallback |
| `cert-only` | `inline-fallback` / same | yes | fallback token preserved; cert/key applied |
| `token-and-cert` | `synthetic-token-and-cert` / same | no | token wins; certificate ignored |
| `valid-yaml` | `synthetic-yaml-token` / same | no | YAML ExecCredential accepted |
| `stderr-before-stdout` | `inline-fallback` / same | no | merged diagnostic before JSON causes parse failure; fallback; raw token appears in parse-error logs |
| `stderr-after-stdout` | `synthetic-stderr-token` / same | no | trailing diagnostic after JSON is tolerated; token selected |
| `literal-argv-expansion` | `synthetic-literal-token` / same | no | configured literal `$(printf synthetic-expanded)`; captured argv is `synthetic-expanded` |
| `nonzero-exit-valid` | `synthetic-nonzero-token` / same | no | valid token accepted despite exit 7; raw output logged twice |
| `missing-command` | `inline-fallback` / same | no | shell 127/`not found`; NoChange/fallback, no `IOException`/failure; raw shell diagnostic logged twice |
| `non-executable-command` | `inline-fallback` / same | no | shell 126/`Permission denied`; NoChange/fallback, no `IOException`/failure; raw shell diagnostic logged twice |
| `path-override-control` | `synthetic-token-host` / same | no | command `printf` resolved from parent `PATH`; exec.env `PATH` temp directory was not used for lookup; temp `printf` script not executed |

## D29 logging observations

The runner captures stderr separately from canonical JSON. With the official
SLF4J Simple 2.0.20 binding, six lines contain synthetic credentials:

- two `nonzero-exit-valid` WARN lines contain the raw valid JSON, twice (initial
  parse and refresh);
- four `stderr-before-stdout` parse-error lines contain the raw merged diagnostic
  plus JSON, twice each across the initial and refresh stack traces.

In addition, eight non-credential shell-diagnostic lines come from
`missing-command` (`sh: 1: ... not found`) and `non-executable-command`
(`sh: 1: ... Permission denied`): four raw WARN lines (two per case) plus four
truncated parse-error stack snippets. The malformed-JSON parse warning does not
contain the token. The runner asserts these exact counts; all logged credentials
are synthetic. The four parse-error lines that expose `synthetic-stderr-token`
extend the demonstrated #303/D29 raw-credential logging class beyond the
nonzero-exit path; root owns classification and any issue update. No new issue is
opened by this oracle. This records actual Java behavior only.

## Implications for a Rust executor

- Java accepts YAML as well as JSON for `ExecCredential`; a `serde_json`-only
  parser is not equivalent. The future executor must use a parser matching the
  observed YAML/JSON acceptance (for example the already-resolved
  serde-saphyr path if it proves equivalent) or document a compatibility
  decision.
- Java merges stderr into stdout. Stream order matters: a diagnostic before valid
  JSON causes parse failure and inline fallback; a trailing diagnostic after
  valid JSON is tolerated. A direct-argv executor that captures stdout and
  stderr separately and parses stdout only would accept the former case and
  diverge. If Tokio process is used, the merged capture/order policy must be
  explicit and tested, not assumed.
- Java's shell execution is observable: the literal argv
  `$(printf synthetic-expanded)` arrives at the child as `synthetic-expanded`.
  A direct argv executor would pass the literal text. This is observed shell
  behavior, not a proven bug. Root will classify literal argv expansion and
  `stderr-before-stdout` against the Kubernetes ExecConfig args/structured-stdout
  contract after independent replay; no routine user permission is assumed here.
- Error/NoChange cases preserve the nonempty inline fallback. A non-null empty
  token clears it. Certificate-only output preserves the fallback token while
  applying initial identity. Token+certificate selects the token and ignores the
  certificate. These must not be flattened into one typed error.
- Missing and non-executable commands do not become `IOException`/fatal spawn
  errors in Java: the shell reports 127/126, the output does not parse, and the
  inline fallback remains. A direct-argv executor that treats spawn failure as a
  fatal credential error would diverge; this needs an explicit compatibility
  decision.
- Command lookup uses the parent `PATH`, not the exec env's `PATH`. In the
  `path-override-control` case Java selected the host `printf` and never ran the
  temp-directory `printf`; the child env override applies only after command
  resolution. This matches client-go's resolve-before-child-env behavior and is
  not automatically a Java bug. The executor must preserve Java parent-`PATH`
  lookup; silently resolving through an overridden `PATH` would diverge.
- Source bootstrap already rebases `exec.command` in `rebase_relative_paths`;
  future integration should reuse that single path owner rather than add a
  second path-origin state.
- Temporal precedence trap for the future integration: choose the plugin/auth
  branch once from the original `AuthInfo` snapshot before mutating token state.
  If the original inline token was nonempty and auth-provider was present, and
  exec returns an empty token, Java never falls back to auth-provider. The Rust
  path must clear the ignored provider (or otherwise preserve the selected
  branch) before applying the exec result, so `credential_from_auth_info` cannot
  reroute the now-empty token to auth-provider. The same applies to
  Basic+inline+ignored provider. No retained selection state is needed: resolve
  the local AuthInfo snapshot and clear unselected plugin fields. These 17 cases
  do not include auth-provider; the eventual integration needs a regression for
  this temporal coupling.
- Root's process probe found Tokio's `process` feature adds zero resolved
  packages on this host, and async current-thread progress plus direct-child
  cancellation/reaping pass. Prefer Tokio process over `spawn_blocking` for the
  future executor. No arbitrary output cap or timeout policy is invented here;
  trusted local admin commands and Java compatibility remain the baseline.

## Provenance and replay

`provenance.json` records the pinned baseline, zero original application
sources, 17 supplied JARs, driver SHA-256
`274817fc16ed5393f650d4f7d8b9d7e1ef067ba78fef1cb3b92114f9ca1e7998`,
results SHA-256
`a01b9ef1da640217cef6b32373a7b42567f185b2994dc5e58904ca0441352b50`,
17 observations, and the exact log counts. `results.jsonl` is the canonical
driver output. The runner verifies driver/results/JAR hashes, compiles in a fresh
directory, sanitizes Kubernetes/Java-option/proxy environment overrides, and
compares canonical JSON.

```sh
python3 tools/java-oracles/k8s-exec-outcomes/run.py \
  --jdk /path/to/jdk25 \
  --jar-dir /path/to/pinned-jars \
  --output /tmp/new-exec-outcomes-replay
```

Multiple JAR directories are accepted. Include the official Maven artifact
`org.slf4j:slf4j-simple:2.0.20` in one directory (archive SHA-256
`8e701404786a4f87219d39d4853c86dfe4e86ae99376a39749df6c08e75022e0`). This
logging binding is a harness dependency, not a product dependency. The runner
uses no `.local` files.

## Limitations

This probe does not exercise the NanoFaaS factory wiring, HTTP/401/proactive
integration, TLS/mTLS identity, cancellation, process timeout/kill, output caps,
working-directory behavior, cross-platform shells, OIDC/auth-provider, real
credentials or remote services. It uses Linux `/bin/sh`; Windows `cmd.exe /c`
behavior is not observed. It does not claim that every supplied JAR class was
loaded. The YAML acceptance, merged-stream ordering and shell-expansion results
are observations for the future executor decision, not an implementation.
