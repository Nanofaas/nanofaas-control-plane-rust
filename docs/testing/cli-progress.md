# Rust CLI progress — Task 3

Date: 2026-12-01. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Status: **M1 CLI subset verified locally (Task 3)**. The complete CLI is still M5
work. Codex verified the CLI against both a real TCP fake and the Rust server
with a separate local HTTP upstream, including execution-status lookup and a
function-decided 404 response.

## Asynchronous invocation

`nanofaas enqueue <name> -d <json|@file|@->` is available. The CLI reads
`/openapi.yaml` before loading the payload and requires a documented `202`
response on `POST /v1/functions/{name}:enqueue`. This distinguishes the
async module from the core route that advertises `501`. The client sends
`--trace-id` and `--idempotency-key` when supplied and prints the JSON
invocation response on `202`. Other HTTP statuses are CLI errors.

The local process check sends the same payload from stdin twice with one
idempotency key and verifies that both commands return the same execution ID.
It then reads the completed result with `nanofaas exec get --watch` and verifies that
the upstream received one invocation and the monitored resources drained.
The CLI contract test separately exercises core capability refusal, path
escaping, header propagation and rejection of an unexpected status or body.

```sh
cargo test --locked --offline -p nanofaas-cli
cargo build --locked --offline -p nanofaas-control-plane --features async-queue -p nanofaas-cli
python3 scripts/check_async_queue_local.py --case cli \
  --binary target/debug/nanofaas-control-plane --cli target/debug/nanofaas
```

## Control-plane inspection

`nanofaas control-plane contract` copies the served OpenAPI document to
stdout. `nanofaas control-plane info` prints the advertised capabilities
and fetches build metadata only when the contract advertises the route.
The metadata field is null when the route is absent or returns HTTP 404.
`nanofaas --version` prints the version of the compiled CLI locally.

The CLI process check compares the contract verbatim and compares the build
metadata with the server response. Run it with the build above and repeat
with `--features async-queue,build-metadata` to cover both profiles.

## Execution watching

`nanofaas exec get <execution-id> --watch` prints one JSON line for each
response. It exits successfully when the execution reports `success`,
`error` or `timeout`. The polling interval defaults to `PT1S` and the
overall timeout to `PT5M`. Both accept Java-style ISO durations. A timeout
ends the watch with exit 70 and does not change the execution.

The watch uses one monotonic deadline for sleeps and HTTP requests. It
starts no poll after expiry and gives a response arriving at or after the
deadline no effect. This corrects [Java issue #327](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/327).
The pinned command returned success after 1,021 ms with a 400 ms timeout.
The [Java oracle](../../tools/java-oracles/cli-watch-timeout/run.sh) uses the
unchanged watch loop with a controlled status source. The local CLI tests
exercise a long interval and a stalled HTTP response separately.

## Function updates and replica management

- `nanofaas fn update <name> -f <patch.yaml>` sends a PATCH with the
  supplied `concurrency`, `timeoutMs`, `maxRetries` or
  `concurrencyControl`. It omits top-level nulls, rejects unknown fields
  and empty patches, and prints nothing on success.
- `nanofaas fn replicas get <name>` prints desired and ready replica
  counts. `nanofaas fn replicas set <name> <count>` sends the new count
  and prints the server response. Zero is valid. Negative counts are
  rejected before contacting the server.
- `nanofaas fn resources get <name>` prints the CPU and memory limits and how
  many replicas run with them. `nanofaas fn resources set <name> [--cpu <cores>]
  [--memory <MiB>]` sends only the limits given, the CPU as written. The server
  decides whether they are valid.

These commands check the appropriate OpenAPI operations before calling
the API. The process test runs the real CLI and a Kubernetes-enabled Rust
control plane against a fake Kubernetes API on loopback. It verifies the
timeout update and scaling in persistent and in-memory catalog modes.

```sh
cargo build --locked --offline -p nanofaas-cli
NANOFAAS_CLI_BINARY="$PWD/target/debug/nanofaas" \
  cargo test --locked --offline -p nanofaas-control-plane \
  --features k8s-deployment-provider --test catalog_restart \
  binary_kubeconfig_runs_managed_function_in_both_catalog_modes
```

## Function contract tests

`nanofaas fn test <name> --payloads <path>` invokes a function with one
JSON case or the immediate `.json` files in a directory sorted by filename.
Each case requires `input` and `expected` and can specify
`expectedStatusCode` (default `200`). Input can reference a file with
`@path`. References are relative to the case directory and can supply
JSON, UTF-8 text or bytes encoded as Base64 using `input-encoding: base64`.

The CLI reports each case and returns exit 1 if any invocation or comparison
fails. It compares JSON objects independently of field order and follows
Jackson's distinction between integral and floating-point values. The
case and each referenced file use the CLI's existing 16 MiB per-file limit.

A bare case filename such as `case.json` resolves input references from the
current directory. This corrects [Java issue #328](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/328).
The [Java oracle](../../tools/java-oracles/cli-payload-relative-path/run.sh)
runs the unchanged reference resolver with a local input file. The CLI
process check exercises the corrected case against a real control plane.

## Workspace

- `clients/cli` — package `nanofaas-cli`, binary `nanofaas`.
- It depends only on `platform/libs/protocol`, `serde`, `serde_json`, `serde_yaml`,
  `reqwest` 0.13 (`default-features = false`, `rustls`, `json`) and Tokio
  (current-thread runtime). It does not depend on the server crate and adds no
  CLI/TLS dependency to the core control-plane binary.
- A hand-written parser implements the public
  subset and rejects everything else.

## Implemented public subset

- `fn apply -f/--file <path>` — YAML or JSON spec.
- `fn list`.
- `fn get <name>`.
- `fn delete <name>`.
- `invoke <name> -d/--data <json|@file|@->` with `--timeout-ms`, `--trace-id`
  and `--idempotency-key`.
- `exec get <execution-id>` (single shot).
- `--endpoint`, `--config` and `--help` are accepted at the root and at
  inherited positions (for example `nanofaas --endpoint U fn list`,
  `nanofaas fn --endpoint U list`, `nanofaas fn list --endpoint U`).

The initial M1 slice rejected the following as invalid CLI usage (exit 2):

- Unsupported commands in that initial slice included `controlplane` and
  `exec watch`.
- Any unknown option or extra positional argument.

## Configuration and endpoint precedence

- Endpoint: `--endpoint` > `NANOFAAS_ENDPOINT` > selected context
  `endpoint` > `http://localhost:8080`.
- Context selection: `NANOFAAS_CONTEXT` > `currentContext`.
- Default config path: `~/.config/nanofaas/config.yaml` (resolved from `HOME`).
  An explicit `--config` overrides it.
- Config is read-only; there is no context management. Unknown config fields
  are ignored, as in the Java `ConfigStore`.
- The endpoint must parse as an `http`/`https` URL with a host. Query and
  fragment are dropped when requests are built; the base path is preserved.
  Credentials embedded in the endpoint are redacted from error messages.

## Output and exit codes

- `fn list` prints `NAME<TAB>IMAGE` per line.
- `fn get` prints the function details as JSON; a 404 becomes
  `Error: Function not found: NAME` (exit 70).
- `fn apply` and `fn delete` are silent on success.
- `fn delete` treats 404 as an idempotent success.
- `exec get` prints the execution JSON returned by the server (validated as
  JSON) and exits 0; non-200 is a runtime error (exit 70).
- Runtime/transport/server errors go to stderr as `Error: ...` and exit 70.
- Invalid CLI usage exits 2; help exits 0.

## Apply semantics

Apply first attempts to register the function. On HTTP 409 it fetches the
current spec. A missing function triggers one retry of registration.
Differences in mutable fields are sent in one PATCH. An equivalent spec
finishes without another write. Omitted fields are ignored. Deployment
endpoint URLs are derived by the provider, and the comparison recognizes
both stored Rust controller settings and Java-normalized settings.

Changes to immutable fields require `--replace`. Replacement is a
non-atomic DELETE followed by registration. The CLI saves the previous
spec and the desired count for a managed function before deletion. If the
replacement returns an HTTP error, it attempts to restore that spec and
replica count and reports which step succeeded. If contacting the server or decoding
the replacement response fails, it reports an unconfirmed outcome without
starting a restore. The replacement and restore cases use a fake HTTP server.
The real local CLI process check exercises mutable apply and repeat apply.

## Image builds and deploy

`nanofaas deploy -f <function.yaml>` builds the image declared in the
function spec and then runs the same apply workflow. Build options live in
`x-cli.build`. The context is relative to the recipe directory and the
Dockerfile is relative to that context by default. Docker uses Buildx and
pushes by default. Set `push: false` for Docker's load mode or to use
`--runtime podman`. The optional `--replace` has the same behavior as for
`fn apply`.

The local process check invokes a fake Docker executable and a real Rust
control plane. The CLI suite also covers the Podman command, build-argument
order and a failed build before any request to the server.

Note that M2 Task 2b implements bounded retry scheduling for EXTERNAL
functions, so an effective `maxRetries > 0` (including the Java default 3) is
accepted. Task 2c real CLI process checks passed; retry-specific SDK evidence
comes from the Python callback/retry probe, not the ordinary CLI cases.

## Invocation semantics

- Body: Java-shaped `{"input": <json>, "metadata": null, "headers": null}`;
  `Content-Type: application/json`.
- `Idempotency-Key` and `X-Trace-Id` are sent only when non-blank;
  `X-Timeout-Ms` is sent when supplied.
- Management timeout 30 s; invoke timeout 300 s.
- HTTP 200 is accepted without a function-status marker. Any other status is
  accepted only when `X-NanoFaaS-Function-Status` parses as `true`.
- A non-200 without the marker is a runtime error (exit 70).
- A marked 4xx/5xx prints the invocation JSON and exits 1; any 2xx exits 0
  (including a 200 carrying an error envelope).
- Empty bodies synthesize the Java envelope from the status and
  `X-Execution-Id`. A 204 prints exactly `{"statusCode":204}`. A marked empty
  205 prints the synthesized envelope with `statusCode: 205` and exits 0.

## Explicit M1 limits

Declared 16 MiB caps, with clear errors:

- control-plane response body;
- invocation input from `@file` or `@-`;
- function spec file;
- config file.

Paths are percent-encoded as path segments with Java `URLEncoder` semantics
(space as `%20`, `/` as `%2F`, UTF-8 bytes escaped). Function and execution ids
are never interpolated unescaped.

## Tests run locally

All tests use loopback only. The CLI suite spawns the real `nanofaas` child
binary and a real TCP fake control plane, asserting method, path, body, headers,
stdout, stderr and exit code.

- `cargo test -p nanofaas-cli --locked` — 54 passed, two explicit integration tests ignored. Covers help and usage
  errors, unsupported M5 flags, list/get/delete, escaped names, endpoint base
  path, endpoint/config precedence (CLI > env > context, explicit `--config`,
  context selection), YAML/JSON spec parsing with unknown top-level fields,
  `@file`/`@-` input, apply create/no-op/refused-change/no-DELETE-or-PATCH,
  apply race recovery, delete 404, marked 404 vs platform 502, 200 error
  envelope, empty 204/205/200 and marked 500, malformed input/config/spec,
  unavailable endpoint, invalid scheme, and all four 16 MiB caps.
- The same suite includes `real_registry_process_roundtrip`,
  which spawns the workspace `nanofaas-control-plane` binary with
  `env_clear()` on reserved loopback ports and verifies apply/list/get/re-apply
  no-op/delete/get-missing against the real registry.
- `cargo test --workspace --locked` — CLI 54 passed, two explicit integration tests ignored; integrated control-plane
  suite has 29 passed (including the runner of 40 M1 HTTP cases).
- `cargo fmt --all -- --check` — clean.
- `cargo clippy --workspace --all-targets --locked -- -D warnings` — clean.

Codex independently reproduced CPU precision loss in both JSON and YAML specs,
added two failing regressions, and corrected parsing. CPU quantities now retain
all decimal digits and trailing zeroes in both `resources.requests` and
`resources.limits`. JSON bypasses the YAML float conversion; YAML CPU scalar
text is preserved separately before constructing the exact JSON number.

The two real-server integrations are explicitly marked `#[ignore]`, so an
unavailable server binary cannot silently count as a passed integration. Both
were separately run and passed on the local server binary. Child processes are
cleaned up even if an assertion fails. Reproduce with:

```bash
cargo build -p nanofaas-control-plane --locked
cargo test -p nanofaas-cli --locked real_ -- --ignored
```

The second integration exercises CLI → Rust control plane → local HTTP upstream:
apply, successful invoke, immediate terminal status with compact keyless output,
and a function-decided 404 (CLI exit 1). It also checks D10: header key `ETag`
becomes `etag`, its value stays unchanged, and mixed-case keys inside the actual
function output are preserved.

This gives 56 CLI tests executed and passed overall. During integration, Codex
also fixed the shared protocol's explicit `serde_json/raw_value` dependency so
that building the CLI alone does not rely on server feature unification. Evidence is in
`.local/task3-tests.txt`, `.local/task3-independent-checks.txt` (isolated branch),
and `.local/cli-merge-checks.txt` (integrated workspace), all uncommitted logs.

## M1 gaps recorded at the initial checkpoint

- Callback/retry lifecycle and saturation acceptance is recorded in
  [server retry evidence](retry-progress.md); idempotency is recorded in
  [server idempotency evidence](idempotency-progress.md). The full core
  milestone still requires catalog and LOCAL.
- `exec get` prints the server's JSON body rather than re-serializing a typed
  `ExecutionStatus`; pretty-printed or unknown-field bodies can therefore differ
  from Java CLI output.
- Invocation output objects are re-serialized through `serde_json::Value`
  without `preserve_order`, so nested object key order may differ from Jackson
  while remaining semantically identical.
- Unknown fields inside nested spec objects (resources, scaling, offload) are
  rejected by the protocol types' `deny_unknown_fields`, whereas the Java YAML
  reader ignores unknown properties at every level. Top-level spec unknown
  fields are ignored like Java.
- Java `FunctionApplier` image-error code mapping
  (`IMAGE_NOT_FOUND`, `IMAGE_PULL_AUTH_REQUIRED`, `IMAGE_REGISTRY_UNAVAILABLE`)
  is not ported; those responses surface as the generic control-plane HTTP
  error.
- `--timeout-ms` is parsed as `i64`, while Picocli converts to Java `Integer`;
  out-of-range values differ only outside the practical range.
- The default endpoint (`http://localhost:8080`) is covered by resolution code
  but not by an integration test, to avoid depending on port 8080 being free.
- HTTPS/TLS behaviour is compiled in via rustls but no HTTPS integration test
  was run locally.
- The registry is still volatile; durable catalog and full execution lifecycle
  parity remain later server work.

## CLI verification after the M5 increments

The CLI now includes asynchronous enqueue, execution watch, function updates
and replica management, control-plane inspection and runtime configuration,
Docker Buildx and Podman deployment, and function contract payloads. Function
apply maps the three image errors recorded in the M1 checkpoint above.

The current CLI suite passed 86 tests using its loopback fixtures. The two
separately enabled tests also passed against the real Rust control plane.
Those processes exercised registry operations and synchronous invocation
through a loopback upstream. Deployment command coverage uses fixture
executables for Docker and Podman.

```sh
cargo test --locked --offline -p nanofaas-cli
cargo build --locked --offline -p nanofaas-control-plane
cargo test --locked --offline -p nanofaas-cli --test cli_contract real_ -- --ignored
```

## Compatibilità dei file e dei timeout CLI

`fn apply` e `deploy` condividono la decodifica dei file. Il lettore Java
`YamlIO.read` ignora le proprietà sconosciute anche negli oggetti
annidati. Il binario Rust di partenza rifiutava il file con l’aggiunta di
un solo campo a `resources.requests` prima di inviare la richiesta HTTP.
Il filtro lavora sul documento già decodificato. Conserva valori e
forme dei campi conosciuti, compresa la rappresentazione decimale della
CPU e la mappa libera `env`. La fixture verifica i campi sconosciuti
in risorse, quantità, scaling, metriche, controllo della concorrenza e
offload. I tipi HTTP condivisi mantengono la validazione stretta.

`invoke` e `fn test` usano `Integer` per `--timeout-ms` nella CLI Java.
Il binario Rust precedente arrivava a un tentativo HTTP per
`2147483648`. Il parser condiviso applica i limiti `i32` e conserva le
cifre decimali BMP accettate da Java. Il provider Kubernetes riusa lo
stesso parser e mantiene il valore 50 quando il target HPA è assente o
invalido. Il convertitore del riferimento usa `Integer.valueOf`.
[Picocli 4.7.7](https://raw.githubusercontent.com/remkop/picocli/v4.7.7/src/main/java/picocli/CommandLine.java#L14311-L14313)

```sh
cargo test --locked --offline -p nanofaas-cli
NANOFAAS_CONTROL_PLANE_BIN="$core_artifact/nanofaas-control-plane" \
  cargo test --locked --offline -p nanofaas-cli --test cli_contract real_ -- --ignored
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --lib kubernetes_resources_tests
```

### Verifica della CLI in release

La suite debug ha completato 90 test e le due prove di processo
separate. Con la CLI compilata in release passano tutti i 92 test,
comprese entrambe le prove contro il core release `4ed6997`. Il provider
Kubernetes ha superato i nove test mirati al builder di risorse. I test
architetturali e le dieci regole statiche configurate sono passati
nell’ambito dichiarato dal checker.

L’eseguibile Linux x86_64 GNU della CLI occupa 7.230.560 byte e riporta
`nanofaas 0.1.0`. L'hash SHA-256 è
`87629d43a6d17f65aa5c07b518027a0412cd09e2b94c672e8b27954d5f7e4f00`.

```sh
cargo build --release --locked --offline -p nanofaas-cli
NANOFAAS_CONTROL_PLANE_BIN="$core_artifact/nanofaas-control-plane" \
  cargo test --release --locked --offline -p nanofaas-cli \
    --test cli_contract -- --include-ignored
```

### Output di exec get

Il client Java legge la risposta in un record `ExecutionStatus`
attraverso `HttpJson`. `ExecGetCommand` stampa quel record con il mapper
Jackson 2.23.0 e il modulo Java Time, sia in modalità singola sia in
`--watch`. L’oracolo locale ha ricompilato i sorgenti Java fissati di
`HttpJson`, `ExecutionStatus` ed `ErrorInfo` e ha usato il mapper di
stampa del comando. La CLI Rust release è stata interrogata in entrambe
le modalità con la stessa risposta HTTP su loopback.

| Proprietà della fixture | stdout Java | stdout Rust prima della correzione |
| --- | --- | --- |
| `startedAt: "2025-01-02T03:04:05.123456789Z"` | Numero `1735787045.123456789` | Stringa ISO |
| `finishedAt: "2025-01-02T03:04:06Z"` | Numero `1735787046.000000000` | Stringa ISO |
| `futureField: 42` | Campo scartato | Campo conservato |
| Campi conosciuti omessi | Valore `null`, `coldStart` uguale a `false` | Campi assenti |

Il 2026-12-07 l’utente ha approvato l’allineamento. Entrambe le modalità
stampano lo stesso record compatto, con secondi Unix numerici e precisione
al nanosecondo. La CLI conserva le cifre e l’ordine delle proprietà
dell’output della funzione. Il parsing ISO usa `jiff` nella sola CLI.
L’API del server, gli SDK e le scadenze di `--watch` conservano i loro contratti.

La prova release ha eseguito 92 test, comprese le due prove contro il
control plane release. Clippy è passato su tutti i target della CLI.
L’oracolo Java e le due modalità Rust hanno restituito gli stessi byte
per il caso con offset ISO, cifra al nanosecondo, epoch negativo
frazionario e un campo sconosciuto. Il grafo normale e di build del core
continua a escludere `jiff`.

La CLI Linux x86_64 pesa 7.460.272 byte, 229.712 byte in più della
release precedente. SHA-256
`3c3b092c10befcd11afe120094dbe5abc515a56e77a1777a74683ac8e30151da`.
