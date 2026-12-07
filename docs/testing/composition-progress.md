# Rust composition, build identity and OpenAPI — Task 4

Date: 2026-12-01. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
This first section records Task 4 on 2026-12-01. At acceptance, the
selector, build driver, artifact manifest, OpenAPI subset and `build-metadata`
were implemented. The other pinned modules were selectable but could not yet
be built. Later measurements appear below, including the
[`java-default` release](#release-core-e-java-default). For the module inventory
of your checkout, run `cargo run -p xtask --locked -- modules list`.

## Files

- `xtask/{Cargo.toml,src/lib.rs,src/main.rs,src/modules.rs}` — std-only exact
  selector plus the build driver. `modules.rs` remains the accepted validator;
  a `known_ids()` helper exposes the descriptor ids for feature mapping.
- `xtask/tests/{cli.rs,build_fixture.rs,provenance_review.rs}` — selector/error
  tests, end-to-end temporary Git fixtures and provenance regressions.
- `crates/control-plane/build.rs` — direct-Cargo feature guard, actual Cargo
  profile constants and static OpenAPI composition.
- `crates/control-plane/src/openapi/{core.json,build-metadata.json}` — JSON
  documents, valid YAML, embedded as bytes.
- `crates/control-plane/src/{openapi.rs,build_metadata.rs}` — static document
  serving and the optional metadata endpoint.
- `crates/control-plane/src/api.rs`, `src/lib.rs` — route composition hooks only.
- `crates/control-plane/tests/{openapi_routes.rs,build_metadata.rs}`.

No invocation, lifecycle, configuration, management, `main`, CLI or Java
fixture was changed.

## Commands

```text
cargo run -p xtask -- modules validate --preset core|java-default
cargo run -p xtask -- modules validate --modules <comma,list>
cargo run -p xtask -- build --preset core|java-default --profile release|dev --output <directory>
cargo run -p xtask -- build --modules <comma,list> --profile release|dev --output <directory>
```

`--preset` and `--modules` are mutually exclusive. Unknown options, unknown
modules, duplicate modules and invalid combinations exit non-zero. `validate`
distinguishes architectural validity from buildability. At Task 4 acceptance:

- `core` is valid and buildable (empty selection).
- `java-default` is architecturally valid (eight modules) but not buildable;
  `build` refuses it before invoking Cargo.
- Strong and `oneOf` requirements never auto-enable dependencies. Weak
  requirements stay optional. At most one deployment provider is accepted.
- Only `build-metadata` is in `IMPLEMENTED_MODULES`. No empty Cargo feature or
  fake implementation exists for the other modules.

## Build and artifact manifest

The build command invokes only:

```text
cargo build -p nanofaas-control-plane --locked --no-default-features \
  [--features <exact,comma,list>] --target <rustc host> \
  --profile <release|dev> --message-format=json-render-diagnostics
```

`--all-features` is never used. `default = []` in the server crate. The
manifest is `schemaVersion: 1`:

```json
{
  "schemaVersion": 1,
  "requestedModules": [],
  "effectiveModules": [],
  "dependencyFeatures": [],
  "sourceCommit": "<40 hex>",
  "lockfileSha256": "<64 hex>",
  "target": "<host triple>",
  "rustcVersion": "<release>",
  "profile": "release",
  "tls": "rustls",
  "binarySha256": "<64 hex>"
}
```

- `requestedModules` and `effectiveModules` must match exactly. Duplicates are
  rejected. `effectiveModules` comes from the `compiler-artifact` record of the
  server binary, mapped onto the thirteen pinned module ids; it is not inferred
  from Cargo's additive feature model.
- `dependencyFeatures` is derived from the actual compiler-artifact messages of
  the server-only build, formatted as `package/feature`. It includes build-script
  and proc-macro units when they are compiled. **It is not proof of runtime
  linkage.** Because the build is server-only, CLI-only features (for example
  `serde_yaml`) cannot enter the list. The driver also refuses a server build
  that contains `nanofaas-cli`, YAML crates, or known provider runtime crates.
- `tls` is derived from the actual units: `rustls` when the Rustls package or
  `reqwest/rustls` is present, otherwise `none`.
- `binarySha256` is the SHA-256 of the binary copied into the output directory.
  Hashing uses `ring`, an existing workspace crate, in the build tool only.
  The server does not hash itself.
- The binary is located from the Cargo `executable` field of the server
  `compiler-artifact` record. A failed Cargo run produces no manifest and no
  copied binary.

### Provenance gate

Distribution builds require a clean tracked tree **and no nonignored untracked
files**, so a source file absent from HEAD cannot be certified as the commit.
`git status --porcelain --untracked-files=all` is used. Ignored build output
(`target/`, local artifacts) does not invalidate identity. The commit and
`Cargo.lock` SHA-256 are checked before and after Cargo; any change fails the
build. The output directory must be new or empty. The publisher reserves a
staging directory inside it while checking for existing files and publishing
the binary and manifest. Competing builds targeting the same directory fail
without replacing existing artifacts. A forced interruption can leave staging
files. A retry can use a fresh output directory. Normal `cargo build` and
`cargo test` remain possible in a dirty tree.

## OpenAPI

`GET /openapi.yaml` is served on the API listener as `application/yaml`. The
document is a versioned subset (`info.version` `0.24.0`) of the pinned
`openapi/core.yaml` and is JSON (therefore valid YAML); the server embeds bytes
and has no runtime YAML parser. Only these public operations are documented:

```text
get  /v1/functions
post /v1/functions
get  /v1/functions/{name}
delete /v1/functions/{name}
post /v1/functions/{name}:invoke
post /v1/functions/{name}:enqueue
get  /v1/executions/{executionId}
```

`PATCH`, replica routes, unimplemented module routes and the management
listener are absent. Explicit M1 refusals are documented: registration capability
501, idempotency-key 501 on `:invoke`, and the async-queue 501 on `:enqueue`.
`x-nanofaas-m1` records the volatile catalog, provisional limits, supported and
unavailable capabilities, and the approved D10 permanent delta: envelope
`headers` map keys are lowercase in Rust while values are unchanged.

`GET /openapi.yaml` itself is served but intentionally not listed under `paths`,
matching the Java static-resource contract. Routes under `/v1/internal/` are
function-pod callbacks and are intentionally excluded from the public document,
as in the Java `OpenApiRouteCoverageTest`. The `build-metadata` path and schema
are merged only when the `build-metadata` feature is compiled.

The route test compares the documented method/path set with the real public API
inventory and separately probes route presence/absence over real TCP. Core and
core+build-metadata are tested as separate builds; `--all-features` is not used.

## Build metadata endpoint

`GET /modules/build-metadata` exists only with `--features build-metadata`.
The core build returns 404. The wire shape matches the Java `BuildMetadata`
record: `version`, `revision`, `dirty`, `modules`,
`build{type,variant,optimization,baseImages{builder,runtime}}` and
`runtime{architecture,kernelVersion,javaVersion,vm,garbageCollectors}`. Null
values are present as JSON `null`, never omitted.

- `build.type` is `rust`; `build.variant` is the actual Cargo profile and
  `build.optimization` the actual Cargo optimization level.
- `build.baseImages.builder`/`runtime` are null: no Docker or Kubernetes API is
  queried and no image value is invented.
- `runtime.architecture` is normalized to `x86_64` or `arm64` (unknown is
  null); `kernelVersion` comes from `/proc/sys/kernel/osrelease` on Linux.
  `javaVersion`, `vm` and `garbageCollectors` are null for Rust.
- Identity comes from explicit compile-time environment values supplied by
  `xtask`: `NANOFAAS_BUILD_REVISION` (the manifest `sourceCommit`),
  `NANOFAAS_BUILD_DIRTY=false`, and `NANOFAAS_BUILD_MODULES` (the manifest
  `effectiveModules`). The build script declares `rerun-if-env-changed` for
  these names and the server reads them with `option_env!`. A direct Cargo build
  without them reports `revision`, `dirty` and `modules` as null rather than a
  guessed revision or a false clean state.
- The embedded identity is a subset of the external artifact manifest and must
  agree with `sourceCommit`/`effectiveModules`. The binary SHA-256 exists only
  in the external manifest.

## Checks run locally

```text
cargo test --workspace --locked
cargo test -p nanofaas-control-plane --no-default-features
cargo test -p nanofaas-control-plane --no-default-features --features build-metadata
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo clippy -p nanofaas-control-plane --all-targets --no-default-features --features build-metadata --locked -- -D warnings
cargo build -p nanofaas-control-plane --locked --no-default-features --profile release
cargo build -p nanofaas-control-plane --locked --no-default-features --features build-metadata --profile release
```

Results:

- Workspace: **126 passed, 2 ignored, 0 failed** (CLI 54 + 2 ignored;
  control-plane 33; xtask 39). The existing 29 server and 54 CLI tests are
  preserved; the two ignored CLI integrations are the same explicit cases.
- Core server: **33 passed** (3 invocation unit, 11 new composition/OpenAPI
  integration tests across `openapi_routes` and `build_metadata`, and the
  existing 19 integration tests).
- Core+build-metadata server: **41 passed** (11 unit including 8 metadata tests,
  30 integration including the metadata shape test).
- Format and Clippy are clean in both feature configurations.
- Both release builds succeed. The pre-existing linker warning
  (`ignoring deprecated linker optimization setting "1"`) is unchanged and not
  a build failure.
- A core server-only artifact list contains no `nanofaas-cli`, YAML or provider
  runtime crate.
- The temporary Git-fixture build tests exercise the complete Cargo invocation,
  compiler-artifact parsing, effective-feature equality, manifest hashing,
  provenance re-check, and no-artifact-on-failure paths.

Raw command output is in `.local/task4-tests.txt` (not committed).

## Explicit gaps

- Distribution builds and real runtime probes passed after independent review
  and integration with the bounded lifecycle at commit
  `9e1e5a8ae6af898484fef010c58fb4efccb9c707`. Both artifacts use Rust 1.100.1,
  target `x86_64-unknown-linux-gnu`, release profile and rustls.
- Core: **7,306,992 bytes (6.97 MiB)**, SHA-256
  `f7399f98be664ec2a575dcc2748476e887ed9fe3f8fe5c025c45b5a064d855de`.
- Only `build-metadata` is implemented. The other twelve modules are validated
  but intentionally have no Cargo feature and no stub. `java-default` remains
  architecturally valid and unbuildable.
- The OpenAPI document is a route-level subset. Response schemas are included
  for the documented operations, but every possible status/schema combination is
  not exhaustively tested. The route method/path inventory and key M1 deltas are
  tested.
- `dependencyFeatures` includes build-time units and must not be read as proof
  of linked runtime dependencies. The core dependency guard covers CLI, YAML and
  known provider runtime crates, not every possible future dependency.
- No Java runtime comparison was executed; field oracles were read from the
  pinned Java sources/tests. Base images are intentionally null; container and
  provider metadata are M4/M5 work.

## Independent integrated acceptance

The integrated workspace passed 65 core server tests, 54 normal CLI tests
(two separately exercised CLI process tests remain opt-in) and 39 xtask tests.
The server with `build-metadata` passed 73 tests. Formatting and workspace
Clippy passed. Earlier counts above describe the isolated composition branch.

Clean builds, from the commit above and an empty output directory:

```sh
cargo run -p xtask --locked -- build --preset core --profile release --output artifacts/m1-core
cargo run -p xtask --locked -- build --modules build-metadata --profile release --output artifacts/m1-metadata
```

Real processes were started on distinct loopback ports. Both served OpenAPI;
the core returned 404 for metadata, and the optional module returned 200 with
revision, clean state and exact modules matching its manifest. Both binary
hashes were independently verified and both validated configuration dumps ran
before listeners. Raw local evidence: `.local/artifact-runtime-checks.jsonl`.

The metadata artifact is **7,354,704 bytes (7.01 MiB)**, SHA-256
`38fbbe57827ab9e40d7bbb6000bc41a181ea3da079a883054ff181d213b9ee85`.
These are executable file sizes, not RSS, container image sizes or complete
runtime footprints. Actual memory and loaded shared-library measurements are
Task 5. No Java runtime comparison has been made.

The first metadata publication failed because development build caches filled
the local disk. The partial output was cleaned by the artifact writer; after
removing generated caches from the integrated worktrees, publication and
runtime checks passed. Source and SDK files were not removed.

## NanoLab inputs for the M6 distribution milestone

The user deferred NanoLab integration beyond this delivery on 2026-12-07.
The standalone Docker one-shot bundle is the verified local package.

The local NanoLab checkout at `d9f768b3` has two distinct entry points.

- `packages/nanolab/src/nanolab/plans/_local_control_plane.py` starts
  `platform/control-plane/build/libs/app.jar` and probes
  `/actuator/health` on the management port. A local Rust launch needs
  a process command and configuration for the Rust binary, with the same
  API and management ports assigned by the scenario.
- `packages/nanolab/src/nanolab/tasks/recipes/workflow.py` invokes
  `assembleRecipe` or `publishRecipe` through Gradle and checks
  `distribution.json` schema version 2. That consumer checks the recipe
  hash, tag, modules, component identity, image reference and local image
  ID. For publication it also requires the image digest. It currently
  identifies the control-plane component as SDK `java`.

The Rust recipe currently produces the executable and
`artifact-manifest.json` with its hash and exact composition. Keep that
artifact contract for local process launches. An image-based NanoLab
workflow needs real image identities and an explicit Rust input to the
distribution consumer. Preserve the Java plugin for existing Java
recipes and SDK builds. This inventory comes from source inspection.
The local integration oracle invokes the real NanoLab
`read_distribution` from `d9f768b3`, using a hash-matched synthetic
single-platform profile and report. The Java identity was accepted. Changing
only the control-plane SDK to `rust` failed with
`Recipe distribution components differ from recipe`. This checks the
consumer's component-identity validation and uses no image or daemon.
An end-to-end NanoLab recipe integration needs a consumer path that accepts
an explicitly Rust component. Both prebuilt one-shot paths, `runtimeDistribution`
and `runtimeDistributions`, still call `read_distribution`. The pinned
`ScenarioConfig._validate_one_shot` rejects direct `controlPlaneImage` and
`functionImages` overrides.

```sh
# NANOLAB_PYTHON points to the environment for NanoLab d9f768b3.
"$NANOLAB_PYTHON" -B tools/nanolab-oracles/distribution_identity.py
```

The local-process probe starts the core release independently on the NanoLab
API and management ports inside a loopback-only Linux namespace. NanoLab
`d9f768b3` accepted its own management readiness check, then its HTTP
contract parser read a 200 response with a successful LOCAL invocation and
the original JSON payload. The built-in NanoLab launcher still points to
the Java JAR. The probe exercises readiness and the HTTP parser, distinct
from the built-in launcher, packaging or end-to-end recipe workflow.

```sh
# Set SERVER_BINARY to the absolute path of the Rust core release.
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  PYTHONPATH="$PWD/scripts" exec "$1" -B tools/nanolab-oracles/local_control_plane.py \
    --server-binary "$2"' sh "$NANOLAB_PYTHON" "$SERVER_BINARY"
```

The local release build of `recipes/core.yaml` at
`9f0fd2109e3b480521d019aadd3164cdb027346b` produced a 7,576,376-byte
executable. The SHA-256 matched the manifest and the effective module list
was empty. Both CLI process integrations passed with that executable on
loopback. This exercises the artifact and server launch outside NanoLab.

```text
64b4dfefc2922b92dffeb4639072a8a7bd982bda7c0bdc7f1beb1737145fa6db
```

### Core release checkpoint after containerd scaling

The local release build of `recipes/core.yaml` at
`d13894c9d5dd589316255007e57262d60dc23051` produced a 7,576,376-byte
Linux x86-64 executable with an empty module list. Its SHA-256 matched
the manifest.

```text
be6fa0a1145f26c55ef4e7c4f947cbde107cc92adecfe8dc33b2b017034dc645
```

With a loopback upstream, a fresh trial and a load/drain cycle each
completed 20 requests. The server RSS peaked at 5,980,160 bytes during
the trial and 5,914,624 bytes during the cycle. Both phases returned the
tracked gauges to zero. This short run covers the bare release binary.
The distribution image and the nominal workload need separate evidence.

```sh
cargo run --locked --offline -p xtask -- recipe assemble \
  --recipe recipes/core.yaml --output /tmp/nanofaas-core-artifact
env -i PATH=/usr/bin:/bin LANG=C python3 scripts/measure_local.py \
  --binary /tmp/nanofaas-core-artifact/nanofaas-control-plane \
  --manifest /tmp/nanofaas-core-artifact/artifact-manifest.json \
  --output /tmp/nanofaas-core-measurement --smoke
```

The workspace passed 1,633 tests, with six ignored. The architecture
script passed all 470 dependency profiles for normal and build edges
and the nine configured source rules. The source analyzer reported
7,332 unresolved references outside the verified scope. The native
containerd evidence is recorded separately in the
[provider review](../reviews/2026-12-04-containerd-adapter-first-review.md).

### Core release image smoke test

`scripts/test-core-image-local.sh` takes the artifact directory and a
disposable Docker socket in the caller's private network namespace. It
calls `scripts/package-control-plane-image.sh`, loads the resulting archive
back into the disposable daemon, and starts the server with a read-only
root and a temporary catalog mount. It verifies the loaded image ID,
health, the empty function list, binary identity and graceful shutdown.

```sh
sh scripts/test-core-image-local.sh /absolute/path/test-docker.sock /tmp/nanofaas-core-artifact
```

On Docker Engine 20.10.24, the image for the release checkpoint above
occupied 9,939,681 bytes in Docker's image metadata. The archive was
9,960,448 bytes. Both endpoints returned 200, the in-image executable
matched the artifact byte for byte and shutdown returned exit code 0.
The fixture builds from local files and uses no registry. These are
diagnostic image sizes for the tested GNU/Linux host. Packaging SDK
components and emitting the final distribution report remain M6 work.

```text
image ID    sha256:75189aef4440ecf37b89e3696252c81fc573dc19baa5368531dafffbf6112f5e
archive SHA 23b73634a6991f0a80910f37f9c887696736c445b49560256f85c4f56e0be95d
```


### Baseline for the local image packager

The release assembled at `2f9652d` uses the empty core module set and
weighs 7,576,376 bytes on Linux x86_64 GNU. Its SHA-256 is
`853dd65bdb9c3ad104987de54548da0dc2273b91fb30a6374eb7eb8c45bc6bbf`.
The commands above reproduce the build and smoke workload. The fresh
trial and the load/drain cycle each completed 20 loopback invocations
with the expected result. The control-plane process peaked at 5,906,432
bytes RSS in the trial and 5,898,240 bytes in the cycle. Both phases
returned their tracked gauges to zero. This is the short smoke protocol.

The existing image smoke passed on an isolated local Docker Engine
20.10.24. It reported 9,939,681 image bytes and 9,960,448 archive bytes,
verified the exact executable, and observed two HTTP 200 responses and
a clean shutdown. The archive SHA-256 for this run was
`9cb0aa47eb7a86cf8ff3a4526610ed42bde335fefabb6dacd490434dfd25e84c`.
The disposable runner needs working `ldd` and `awk` when assembling the
runtime libraries.

The local packager accepts the same xtask artifact. It verifies a private
copy of the executable against the artifact manifest before contacting
Docker, then uses those bytes in the image. It publishes the archive and
its report together in a new directory and removes its temporary image.

```sh
sh scripts/package-control-plane-image.sh /absolute/path/test-docker.sock \
  /tmp/nanofaas-core-artifact /tmp/nanofaas-new-package
sh scripts/test-package-control-plane-image-failure.sh
```

The report records artifact identity, the Docker image ID, and archive
size and SHA-256. Packaging and reload passed on isolated Engine 20.10.24.
The report and archive are local Docker outputs. NanoLab distribution
integration has a separate milestone.

The package identifies the control plane as Rust. The pinned
[NanoLab consumer contract](#nanolab-inputs-for-the-m6-distribution-milestone)
requires a separate integration for one-shot.


### Java recipe conversion

`recipe convert` imports the name and exact module selection from Java
schema versions 1 and 2. The caller supplies the Cargo profile. The
converter validates the projected fields and reports each omitted
section by path. The destination must be new.

```sh
cargo test --locked --offline -p xtask
java_repo=../nanofaas
baseline=8a681ff4a83badd28f8350f68f227737e8cb5ce8
work=$(mktemp -d)
git -C "$java_repo" archive "$baseline" recipes | tar -xf - -C "$work"
for recipe in "$work"/recipes/*.yaml; do
  converted="$work/rust-${recipe##*/}"
  cargo run --locked --offline -p xtask -- recipe convert \
    --recipe "$recipe" --profile release --output "$converted" || exit 1
  cargo run --locked --offline -p xtask -- recipe validate \
    --recipe "$converted" || exit 1
done
```

All 47 xtask tests passed. The CLI covered both versions, duplicate
YAML keys, multiple documents, invalid selections, and refusal to
overwrite the source, an existing destination, or a dangling symlink.
All four archived recipes converted and passed Rust validation.
`local-demo` is buildable. The three one-shot recipes retain their
selected modules and report `offload` and `p2p-discovery` as unavailable
for assembly. This conversion covers the control-plane recipe.

### Combined Kubernetes, queues and forecasting release

At `2debe3a6bcd052151b97a38b7cb5ea6644b256c6`, the exact
nine-module Linux x86_64 GNU release occupied 20,599,160 bytes. Its
SHA-256 was `c6beeb333461562d47730df35f82f3477592362e9f721e9fdb06abb43ef2f1dc`.
The manifest lists the same requested and effective modules. The real
release returned the same revision and modules from `/modules/build-metadata`.
The forecast smoke switched `holt_wasm` to `ewma` and back, reached revision
2 and exited cleanly. The startup and hot-switch smoke peaked at 13,520,896
bytes of kernel-reported RSS for the control-plane process.

Five process tests against that release passed with a simulated Kubernetes
API on loopback. They cover readiness fencing and timeout, behavior without
a valid readiness observation, autoscaler metrics and managed invocation
with volatile and persistent catalogs. Each catalog mode completed 20
invocations. Peak RSS under this short test was 15,116 KiB with the persistent
catalog and 15,144 KiB with the volatile catalog. There was no Kubernetes
cluster involved. The compiled composition also passed 14 OpenAPI tests,
two forecasting tests and the build metadata field-shape test.

Build from a checkout fixed at the intended commit. The builder checks
source provenance before and after compilation and refuses to publish an
artifact if HEAD changes during the build.

The distribution builder uses Cargo's configured target root, including
`CARGO_TARGET_DIR` on an external disk. It assigns a separate namespace
within that root to each canonical checkout and exact set of modules.
The lock for that namespace stays held through provenance verification and
publication of the binary and manifest. The build fixture compiles a valid
checkout, then tries a second checkout with the same package name and
invalid source under the same configured Cargo target root. The second build
must fail without publishing an artifact.

```sh
features=async-queue,autoscaler,build-metadata,concurrency-control,forecasting,forecasting-wasm,k8s-deployment-provider,runtime-config,sync-queue
cargo run --locked --offline -p xtask -- build --modules "$features" \
  --profile release --output "$artifact_dir"
python3 scripts/test-forecasting-wasm-release.py "$artifact_dir" --modules "$features"
NANOFAAS_MEASURE_K8S_BINARY="$artifact_dir/nanofaas-control-plane" \
NANOFAAS_TEST_K8S_AUTOSCALER_BINARY="$artifact_dir/nanofaas-control-plane" \
  cargo test --locked --offline --no-default-features --features "$features" \
  -p nanofaas-control-plane --test catalog_restart binary_kube -- --nocapture
```

The same release completed scale-to-zero and wake-up (`1 → 0 → 1`)
against the loopback Kubernetes fixture in 61.84 seconds, including the
production idle window. The six runtime-config integration tests passed
with the nine-module Cargo selection. They include both scheduler
switching directions and a pending invocation dispatched exactly once
across the change.

```sh
NANOFAAS_TEST_K8S_AUTOSCALER_BINARY="$artifact_dir/nanofaas-control-plane" \
  cargo test --locked --offline --no-default-features --features "$features" \
  -p nanofaas-control-plane --test catalog_restart binary_kubernetes_scale_zero_round_trip -- --ignored
cargo test --locked --offline --no-default-features --features "$features" \
  -p nanofaas-control-plane --test runtime_config
```

### Combined Docker, queues and forecasting release

The alternative nine-module release at `bb2b82e8f0693551aefa863dda58a0c3b886a14f`
uses `container-deployment-provider` in place of `k8s-deployment-provider`.
The artifact occupied 12,474,296 bytes on Linux x86_64 GNU, with SHA-256
`f4fbe6dd4bbc83e088825f4514f0888fdfd23ca476c501ce77372b94b91f6c6c`.
The smoke against a local Docker Engine socket verified the manifest revision
and module set through `/modules/build-metadata`. It switched from `holt_wasm`
to `ewma` and back, reached revision 2 and exited cleanly. The startup and
hot-switch smoke peaked at 10,706,944 bytes of kernel-reported RSS.

The same executable passed the native lifecycle with Docker Engine 20.10.24
on a named bridge and with Podman 4.3.1 through its CLI adapter. Both used the
original Rust SDK workload and checked registration, three invocations,
physical release, recovery of the same replica after a control-plane restart,
and deletion. Both runtimes were disposable and local.

```sh
features=async-queue,autoscaler,build-metadata,concurrency-control,container-deployment-provider,forecasting,forecasting-wasm,runtime-config,sync-queue
cargo run --locked --offline -p xtask -- build --modules "$features" \
  --profile release --output "$artifact_dir"
python3 scripts/test-forecasting-wasm-release.py "$artifact_dir" --modules "$features" \
  --docker-socket "$test_docker_socket"
NANOFAAS_NATIVE_ONE_SHOT_BINARY="$workload" sh scripts/test-docker-native.sh \
  "$test_docker_socket" "$artifact_dir/nanofaas-control-plane"
NANOFAAS_NATIVE_ONE_SHOT_BINARY="$workload" sh scripts/test-docker-native.sh \
  - "$artifact_dir/nanofaas-control-plane" "$podman_adapter"
```

### Full-duration core memory checkpoint

The core release from `2f9652d64ccb1b8cf2b1859f58ccb387408520c3` ran the
nominal protocol on the local Linux x86_64 development host. Three
processes each ran 60 seconds of idle sampling and 600 seconds at 100
scheduled requests/s. Another process ran five 60-second load/drain
cycles. Each request and result carried 1 KiB of JSON. The loopback
upstream waited 5 ms, client and function concurrency were 16, and retry
was zero. The executable weighed 7,576,376 bytes with SHA-256
`853dd65bdb9c3ad104987de54548da0dc2273b91fb30a6374eb7eb8c45bc6bbf`.

| Phase | Control-plane peak RSS | Requests completed |
| --- | ---: | ---: |
| Trial 1 | 8,445,952 bytes | 60,000 |
| Trial 2 | 8,368,128 bytes | 59,999 |
| Trial 3 | 8,310,784 bytes | 60,000 |
| Five cycles | 8,478,720 bytes | 30,000 |

The median trial peak was 8,368,128 bytes (7.98 MiB). All eight drains
returned the five tracked gauges to zero in 30.44–30.55 seconds with
30-second retention. The server completed all 209,999 requests actually
sent, with zero rejections, transport errors or unexpected responses.
The host was also running build and test work. The strict result is
**inconclusive** because one scheduled slot in trial 2 was never attempted.
The report from this run cannot distinguish a late slot from the driver's
concurrency limit. The benchmark now records these separately as
`lateArrivals` and `concurrencySkipped` and applies the same nominal rule.
The measurements refer to the core process on this host.

#### Repeat with generator diagnostics

The same 7,576,376-byte artifact was measured again in a loopback-only
Linux namespace with the nominal protocol and the two generator counters.
The kernel high-water marks of the control-plane processes were
8,454,144, 8,380,416 and 8,421,376 bytes across the three trials. The
median was **8,421,376 bytes (8.03 MiB)**. The five-cycle process peaked
at 8,450,048 bytes. All eight drains returned all five gauges to zero in
30.42–30.54 seconds with 30-second retention.

| Phase | Scheduled | Sent and completed | Late arrivals | Concurrency skips |
| --- | ---: | ---: | ---: | ---: |
| Trial 1 | 60,000 | 60,000 | 0 | 0 |
| Trial 2 | 60,000 | 59,989 | 11 | 0 |
| Trial 3 | 60,000 | 60,000 | 0 | 0 |
| Five cycles | 30,000 | 30,000 | 0 | 0 |

All 209,989 workload requests sent completed with zero rejections,
transport errors or unexpected responses. The upstream counted those
requests and four preflight invocations. The two raw artifacts matched
the hashes recorded in the report. The strict nominal result remains
**inconclusive** because trial 2 missed eleven scheduler deadlines on the
generator. The concurrency cap caused no skipped slot. The measurements
cover the core on the local development host, under the stated workload.

```sh
python3 scripts/measure_local.py \
  --binary "$artifact_dir/nanofaas-control-plane" \
  --manifest "$artifact_dir/artifact-manifest.json" --output "$measurement_dir"
```

### Exact local-demo profile with the original function images

The release assembled from the pinned Java `local-demo` recipe at Rust
`9528850` contains exactly `async-queue` and
`container-deployment-provider`. Its GNU/Linux x86-64 executable is
10,196,328 bytes with SHA-256
`b58adbe98c22cd82c408e08ecff067370a36b05485c78f2406872d0e756bb287`.
The local archive occupied 12,581,888 bytes. On isolated Docker Engine
20.10.24, the packaged control plane started and created replicas from
both original SDK images by immutable Docker image ID. For each function,
registration returned 201, synchronous invocation returned 200, enqueue
returned 202, the terminal result returned 200 with the expected word
counts, and deletion returned 204. No managed replica remained. The
control plane stopped with exit code 0. In a separate repeat of this smoke
workload, Linux reported 9,360 KiB for both `VmHWM` and `VmRSS` of the
control-plane process after both functions were deleted. The measurement
covers the Rust process only and excludes Docker and the two SDK processes.

Use the converter and assembly commands above to produce the profile and
run the two original producer examples to obtain the Java Lite and Python
image archives. Load all three archives into one disposable, isolated
Docker daemon. The control-plane image ID comes from `package-report.json`.
`JAVA_IMAGE_ID` and `PYTHON_IMAGE_ID` are the IDs of the two loaded function
images, each prefixed with `sha256:`. Run the probe within the daemon's
network namespace. The two function names in the probe distinguish the
recipe's two SDK implementations of `word-stats`.

```sh
export DOCKER_HOST="unix://$TEST_DOCKER_SOCKET"
unset DOCKER_CONTEXT
docker network create local-demo-net
trap 'docker rm -f local-demo-plane >/dev/null 2>&1 || true
  docker network rm local-demo-net >/dev/null 2>&1 || true' EXIT
docker run -d --name local-demo-plane --network local-demo-net --read-only \
  --mount "type=bind,source=$TEST_DOCKER_SOCKET,target=/daemon.sock" \
  --env DOCKER_HOST=unix:///daemon.sock "$CONTROL_IMAGE_ID" \
  --experimental-in-memory --listen 0.0.0.0:28080 --management-listen 0.0.0.0:28081 \
  --nanofaas.container-local.runtime-adapter=docker-java \
  --nanofaas.container-local.network-name=local-demo-net \
  --nanofaas.container-local.callback-url=http://local-demo-plane:28080/v1/internal/executions
ip=$(docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' local-demo-plane)
python3 -B tools/java-oracles/recipe-producer/check_managed_word_stats.py \
  "$ip" "$JAVA_IMAGE_ID" "$PYTHON_IMAGE_ID"
test -z "$(docker ps -aq --filter label=io.nanofaas.managed=true)"
docker stop --time 3 local-demo-plane
test "$(docker inspect --format '{{.State.ExitCode}}' local-demo-plane)" = 0
```

A separate run with the three archives in a loopback-only daemon used
EXTERNAL registration and observed each SDK callback. Both callbacks
preserved the trace and received HTTP 204. These runs cover consumption
of the three images. The command that assembles them into one bundle and
its report are tracked separately.

### Original Rust SDK image for the one-shot recipes

All three original one-shot recipes use the Rust workload image. The five
handler Dockerfiles in the multifunction recipe are symlinks to the
`one-shot-workload` Dockerfile. At Java baseline
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` the original Dockerfile and
unchanged SDK built in an isolated Docker Engine 20.10.24. The Rust Alpine
builder resolved to digest
`sha256:18f976945a72e7862f00f6aa3b3c96e4abb0db4316dbb098498b0eb1b936c915`.
The resulting image used 6,375,719 bytes in Docker metadata. Its saved
archive occupied 6,394,880 bytes with SHA-256
`7b8111c646712cd28a59804dbd81928ab1cba91e22a7ada05e7d31c4319a06aa`.
The locked upstream Cargo tests also passed all three tests for the five
alias handlers, zero-work behavior and input validation.

The archive was loaded into a second isolated daemon. The packaged Rust
Docker profile from `bb2b82e` managed the image by immutable ID and invoked
all six handler configurations. The fifteen original vectors matched their
exact checksums, including five results greater than `i64::MAX`. A separate
zero-work call checked the original default workload handler. All sixteen
calls returned a `RELEASED` receipt with `handlerStarted` for the execution
ID returned by NanoFaaS. All six registrations were deleted and no managed
container remained. The control-plane process stopped with exit code 0.
This covers the image producer and local managed dispatch. Offload and P2P
activation require separate runtime evidence.

To reproduce, archive the pinned `sdks/rust` and
`functions/rust/one-shot-workload` sources. Build using that directory as
context on an isolated Docker daemon with public package egress, then save
and load the result into a second disposable daemon for the runtime check.
Use the earlier managed `local-demo` launch command with a packaged Rust
Docker profile. In the runtime daemon's namespace, run the one-shot probe
against the control-plane container IP and loaded workload image ID.

```sh
export DOCKER_HOST="unix://$BUILD_DOCKER_SOCKET"
unset DOCKER_CONTEXT
DOCKER_BUILDKIT=0 docker build --network host \
  -f "$JAVA_SNAPSHOT/functions/rust/one-shot-workload/Dockerfile" \
  -t nanofaas-port/one-shot-workload:local "$JAVA_SNAPSHOT"
docker save -o "$ARCHIVE" nanofaas-port/one-shot-workload:local
export DOCKER_HOST="unix://$TEST_DOCKER_SOCKET"
docker load -i "$ARCHIVE"
image=$(docker image inspect --format '{{.Id}}' nanofaas-port/one-shot-workload:local)
python3 -B tools/java-oracles/recipe-producer/check_managed_one_shot.py \
  "$ip" "$image" "$JAVA_SNAPSHOT/functions/rust/one-shot-workload/tests/vectors.json"
test -z "$(docker ps -aq --filter label=io.nanofaas.managed=true)"
```


## Bundle locale local-demo

Il bundle riunisce l’archivio del control plane prodotto da
`scripts/package-control-plane-image.sh` e gli archivi Docker delle
due funzioni originali della ricetta Java `local-demo`. La pipeline
esistente continua a produrre Java Lite con il plugin Gradle originale
e Python con il suo Dockerfile. L’assemblaggio usa Python 3.11 e GNU
`mv` e legge gli artefatti già prodotti.

```sh
python3 scripts/assemble-local-demo-bundle.py \
  "$control_plane_package" "$java_lite_archive" "$python_archive" "$new_bundle"
```

La directory di destinazione deve essere nuova. Il comando pubblica
tre archivi e `bundle-report.json`. Il report registra le funzioni
per nome e SDK, gli ID immutabili delle immagini, i digest degli
archivi e i metadati del pacchetto del control plane. Due assemblaggi
degli stessi input producono lo stesso report. Le prove rifiutano
un digest del control plane alterato, gli archivi Java e Python
scambiati e la sovrascrittura di un bundle esistente.

Nel collaudo con Docker rootless sono stati caricati i tre archivi
del bundle. Entrambi gli SDK originali hanno completato registrazione
201, invocazione 200, accodamento 202, recupero del risultato 200 e
cancellazione 204. Il control plane è uscito con codice 0 dopo la
rimozione delle repliche gestite. L’assembly della distribuzione
NanoLab resta un traguardo distinto.

## Release core e java-default

Il commit `4ed6997` è stato assemblato localmente in release su Linux.
`core` ha una selezione vuota e pesa 7.592.328 byte. Il suo SHA-256 è
`bced124726525a15834a2b8fa8a731a1e0c52452594382fa497b31061988010e`.
La prova breve del core ha completato 20 richieste su 20 con un picco RSS
campionato di 5.808.128 byte e un ciclo di carico e drain a zero con un
picco di 5.926.912 byte. La misura nominale separata usa tre trial e cinque
cicli di drain.

`java-default`
seleziona `async-queue`, `autoscaler`, `build-metadata`,
`concurrency-control`, `k8s-deployment-provider`, `offload`,
`runtime-config` e `sync-queue`. Pesa 19.113.048 byte. Il suo SHA-256 è
`847e888b569a84057b59a374b9c9d08c3bfb674d9629cd8f3fd0b7490745df68`.

Il binario release di `java-default` ha completato 20 invocazioni con
catalogo persistente e 20 con catalogo volatile contro l’API Kubernetes
simulata su loopback. Il massimo RSS osservato sotto carico è stato di
14.440 KiB. La prova verifica il lifecycle Kubernetes della composizione
su API simulata con un carico breve.

```sh
cargo run --locked --offline -p xtask -- build --preset java-default \
  --profile release --output "$default_artifact"
cargo run --locked --offline -p xtask -- recipe assemble \
  --recipe recipes/core.yaml --output "$core_artifact"
NANOFAAS_MEASURE_K8S_BINARY="$default_artifact/nanofaas-control-plane" \
  cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features async-queue,autoscaler,build-metadata,concurrency-control,k8s-deployment-provider,offload,runtime-config,sync-queue \
  --test catalog_restart binary_kubeconfig_runs_managed_function_in_both_catalog_modes -- --nocapture
```

### Misura nominale del core

Il core release `4ed6997` ha completato il protocollo nominale in un
namespace Linux con solo loopback. Il generatore ha programmato tre
trial con 60 s a riposo e 600 s a 100 richieste/s, seguiti da cinque cicli
di 60 s di carico e svuotamento. Input e output JSON da 1 KiB, concorrenti
al massimo 16 richieste, ritardo upstream di 5 ms, nessun retry e TTL
sincrono di 30 s.

| Fase | Offerte | Inviate e completate | Slot tardivi | Picco RSS server campionato |
| --- | ---: | ---: | ---: | ---: |
| Trial 1 | 60.000 | 60.000 | 0 | 8.458.240 B |
| Trial 2 | 60.000 | 59.999 | 1 | 8.355.840 B |
| Trial 3 | 60.000 | 60.000 | 0 | 8.531.968 B |
| Cinque cicli | 30.000 | 30.000 | 0 | 8.400.896 B |

Tutte le 209.999 richieste inviate hanno restituito il risultato atteso.
Zero rifiuti, errori di trasporto, richieste residue o slot saltati per
concorrenza. Un arrivo del generatore ha superato la sua finestra di
invio nel trial 2. Il verdetto nominale è **inconclusivo** per quello slot.

Il picco RSS mediano del server nei trial è **8.458.240 B (8,07 MiB)**,
uguale alla mediana dei massimi del kernel. CPU mediana del server
25,81 s per trial. Latenze mediane tra trial p50 6,23 ms, p95 6,69 ms e
p99 6,94 ms. Le librerie condivise rilevate per il binario occupano
2.141.232 B. Il report attribuisce separatamente memoria e CPU al
generatore Python e all’upstream.

Gli otto svuotamenti hanno riportato a zero tutti e cinque i gauge
controllati in 30,44–30,55 s. Negli ultimi due cicli l’ultimo campione RSS
è stato 8.400.896 B in entrambi. Queste osservazioni valgono per il
carico keyless con retry zero.

```sh
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec env -i PATH=/usr/bin:/bin LANG=C python3 -B scripts/measure_local.py \
    --binary "$1/nanofaas-control-plane" --manifest "$1/artifact-manifest.json" --output "$2"' \
  sh "$core_artifact" "$measurement_dir"
```

Gli SHA-256 dei dati grezzi corrispondono ai valori nel report locale.

| File | SHA-256 |
| --- | --- |
| `raw-load-results.json` | `239e9e9d96ec983638d6a708deb1171f49388b9c474a6e5af84a75533ac67166` |
| `raw-samples.json` | `4acc01409d9bd53160387626a0185f2c133b82473e81f12f1cb08216afacfd98` |

### Prova del profilo edge per payload piccoli

Lo stesso binario è stato avviato con i tre flag del
[profilo edge](../../README.md#profilo-edge-per-payload-piccoli). Su loopback
una funzione EXTERNAL con retry zero ha restituito un corpo JSON da
1.048.576 B con HTTP 200. Un corpo da 1.048.577 B ha prodotto HTTP 502
`EXTERNAL_ERROR`. L’upstream ha ricevuto due richieste, il listener
management ha risposto 200 e il processo è uscito con codice 0.

### Stress locale del core release

Le prove usano il binario `4ed6997` con i limiti di compatibilità,
salvo i valori espliciti del singolo scenario. Sono diagnostici di
ownership e footprint con scenari isolati.

| Scenario | Risultato osservato |
| --- | --- |
| SDK Python originale, 8 client e TTL 2 s | 480 chiavi, 480 replay, 960 tentativi e 480 callback riconosciuti. Drain 2,24 s. RSS iniziale 5.636.096 B e finale 6.561.792 B |
| 12 errori distinti da 8 MiB in attesa di retry | RSS 124.452.864 B dopo due secondi e 32.993.280 B dopo i callback. Nessun retry partito prima del callback |
| 12 lettori della stessa risposta da 8 MiB | Una chiamata upstream. RSS con le risposte trattenute 31.141.888 B |
| 12 lettori GET dello stesso esito da 8 MiB | Una chiamata upstream. RSS con le risposte trattenute 31.338.496 B |
| 32 corpi in ingresso incompleti da 1.048.575 B | RSS da 5.283.840 B a 56.479.744 B con i socket aperti e 6.189.056 B dopo la chiusura. Health 200 in tutte le fasi |

Nei tre scenari di retry e consegna, i gauge di esecuzioni in corso,
prenotazioni, byte input canonico e waiter arrivano a zero. Lo store
conserva gli esiti durante la TTL. Nello scenario ingress gli stessi
quattro gauge restano a zero anche con i corpi HTTP ancora aperti. Il
budget dell’input canonico copre dati ammessi alla pipeline. Le letture
incomplete e le risposte distinte possono dominare la memoria prima o
fuori da quella contabilità. Il profilo edge esplicito limita le
dimensioni per richiesta e risposta.

Il probe di retry leggeva solo 65.536 byte della scrape. La riproduzione
locale mostra il gauge dei waiter al byte 80.161 di un corpo da 80.190 B.
Il probe per lettori lenti cercava di convertire come intero anche il
valore frazionario di un timer. Entrambi riusano ora la lettura limitata
e la selezione dei cinque gauge del benchmark. Una metrica mancante non
viene trattata come zero. Le tre ripetizioni sul binario release sono
passate.

Con il profilo edge per payload piccoli, tre ripetizioni del caso da
12 retry con errori da **1 MiB** hanno osservato **20,33–21,22 MiB RSS**
dopo due secondi di attesa. Dopo i callback il processo era a
10,67–12,45 MiB e i quattro gauge di ownership erano a zero. Il caso con
errori da 8 MiB usa il limite di compatibilità. La differenza mostra il
costo di trattenere payload distinti alla concorrenza provata.

```sh
export PYTHONPATH="$PWD/scripts"
unshare --user --map-root-user --net sh -eu -c '
  ip link set lo up
  exec python3 -B - "$1"
' sh "$core_artifact/nanofaas-control-plane" <<'PY'
from pathlib import Path
import sys
import check_retry_retention_local as retry

start = retry.child
flags = [
    "--max-api-connections", "16",
    "--nanofaas.invocation-capacity.ingress-body-bytes=65536",
    "--nanofaas.http-client.max-in-memory-size-mb=1",
]
retry.BODY = b"x" * (1024 * 1024)

def launch(command, *args):
    return start([*command, *flags], *args)

retry.child = launch
for _ in range(3):
    result = retry.trial(Path(sys.argv[1]), 12)
    print(result["queuedAfterTwoSeconds"], result["afterCallbacks"])
PY
```

### Ricostruzione delle tre release dal candidato

I tre artefatti sono stati prodotti dal checkout pulito di `ce20c31`.
Per ciascuno, commit e selezione effettiva coincidono col manifest.
La verifica indipendente ha ricalcolato i digest dei binari e
dell’archivio Docker.

| Artefatto Linux x86_64 | Byte | SHA-256 |
| --- | ---: | --- |
| `core` | 7.592.328 | `3a48cb2ee7b0060e8ed440770984239c10f68ee8c5d875e765c647e7f61899eb` |
| `java-default` | 19.111.384 | `00a3d33c853c59b9ff3013b6ee8cf4122a252d082cea436ff08c3cce384c3898` |
| `docker-one-shot` | 15.595.784 | `a3d95a05a5c5aeaf9ca0099d75e77b2393701210ac7b423bbded12cf360f0a84` |
| Archivio Docker one-shot | 18.892.288 | `72296d7242c0aeac77a418dcffb6b1ee4e7a35d6c940ce029d5f251f1c63cce9` |

La prova breve del nuovo core ha completato 20 invocazioni su 20 in
entrambi i passaggi. Il primo ha raggiunto 5.898.240 B di picco RSS e
il ciclo 5.894.144 B. Entrambi gli svuotamenti hanno riportato i
gauge a zero. Il nuovo `java-default` ha completato 20 invocazioni
con catalogo persistente e 20 con catalogo volatile contro l’API
Kubernetes simulata. Picco RSS sotto carico 14.636 KiB.

Il nuovo pacchetto Docker ha superato `legacy-scheduled`,
`legacy-mesh-forward` e `mesh-forward` nel namespace del daemon
rootless locale, con l’immagine SDK originale `283e01a`. In V1
schedulato è stato osservato un solo evento PREPARED all’epoca 20.
Nelle due prove di inoltro la funzione ha restituito `42` sul
venditore, con tasso locale e cloud del buyer entrambi a zero.
Tutti i processi hanno restituito codice 0 e tutte le repliche gestite
sono state rimosse.

```sh
cargo run --locked --offline -p xtask -- recipe assemble \
  --recipe recipes/docker-one-shot.yaml --output "$docker_artifact"
sh scripts/package-control-plane-image.sh \
  "$test_docker_socket" "$docker_artifact" "$control_plane_package"
for mode in legacy-scheduled legacy-mesh-forward mesh-forward; do
  nsenter -t "$docker_rootless_child_pid" -U -n \
    sh scripts/test-offload-preview-native.sh "$test_docker_socket" \
      "$control_plane_package" "$one_shot_workload_archive" "$mode"
done
```

### Ripetizione nominale con affinità CPU

Il core `ce20c31` ha ripetuto il protocollo nominale con l’intero
harness vincolato ai core fisici locali 11, 12, 16, 17, 18 e 19,
senza compilazioni concorrenti. Su 210.000 slot è rimasto tardivo un
solo arrivo del generatore nel secondo trial. Le 209.999 richieste
inviate hanno tutte restituito il risultato atteso. Il verdetto
nominale rimane inconclusivo per la regola sul rate offerto.

Il picco RSS mediano dei tre trial è **8.339.456 B (7,95 MiB)**.
Il processo dei cinque cicli ha raggiunto 8.429.568 B. Gli otto
svuotamenti hanno riportato a zero tutti e cinque i gauge in
30,42–30,52 s. CPU mediana del server 21,79 s per trial. Latenze
mediane tra trial p50 6,07 ms, p95 6,36 ms e p99 6,48 ms.

Il comando di riproduzione della misura nominale usa
`taskset -c 11,12,16,17,18,19` prima di `python3`, nel namespace
loopback. Gli SHA-256 ricalcolati dei dati grezzi sono
`09ca7f73a5c8bce77f95bc732a94ae52424432b937f4191ecdb692af1f38daec`
per il carico e
`25ef835cada697b3ffb15b251488bed7cdd66283d940acb4de18e1215c093e02`
per i campioni. I due collaudi forniscono la misura RSS e il drain del
profilo osservato. Non è stato programmato un terzo tentativo con lo
stesso generatore.

### Credenziali Kubernetes nel binario pubblico

Il binario `java-default` di `ce20c31` è stato avviato con un
kubeconfig sintetico. Il provider ha invocato una sola volta il comando
`exec` di test e ha inviato il token risultante all’API simulata su
loopback durante la registrazione. Il processo è uscito con codice 0.
Sostituendo la credenziale con un `auth-provider` OIDC sintetico,
l’avvio è fallito con l’errore esplicito sul tipo di credenziale,
codice 1 e zero richieste ulteriori all’API simulata.

### OpenAPI della release one-shot corretta

Nel pacchetto `ce20c31` le chiamate amministrative one-shot riuscivano
nel runtime e mancavano dall’OpenAPI incorporato. Il commit `8a1b67f`
usa la stessa selezione per compilare il runtime e scegliere il frammento
OpenAPI. Il frammento one-shot conserva il contratto forwarding, incluso
lo schema JSON della risposta 504, ed espone le dieci operazioni V1/V2.
La composizione ordinaria mantiene il frammento precedente.

I test del compositore sono passati nelle tre build `core`,
`java-default` e `docker-one-shot` con 17 test per build. Il documento
incorporato nella nuova release coincide byte per byte con quello
restituito da `GET /openapi.yaml` nel container rootless. Sono presenti
esattamente le dieci operazioni one-shot della fixture. La stessa
immagine ha superato l’inoltro V1 con il workload SDK originale,
output 42 sul venditore e rimozione di tutte le repliche gestite.

| Artefatto `8a1b67f` | Byte | SHA-256 |
| --- | ---: | --- |
| Binario Docker one-shot | 15.632.648 | `ca8bb6cd10ca84c7ffe4076c56339a3f215a2e2b5f32b2338bb9667a87ba1a56` |
| Archivio Docker | 18.933.248 | `90d03e8575128af7b74ac8259e9cec9b8009257f950423a3e3879f98f18402f9` |
| OpenAPI restituito via HTTP | 125.540 | `f4ec77adcff398202c9725af26fd882db37a30b75a76446a242dde020e726201` |

### Controlli finali del workspace

`cargo test --workspace --locked --offline` ha completato 1.749 test
e ne ha lasciati 19 ignorati. L’esecuzione usa un namespace loopback
con le capability DAC rimosse prima dei test. La prova della CA
illeggibile richiede che il processo rispetti i permessi del file.
Il primo avvio nel namespace con capability DAC attive aveva aggirato
i permessi della fixture e fallito quella prova.

`cargo fmt --all -- --check` e Clippy con `-D warnings` passano sui
target normali del workspace. Passa anche Clippy su tutti i target di
CLI e protocollo. Il controllo stretto del workspace con
`--all-targets` rileva ancora 23 avvisi nei target di test del control
plane, registrati nel [registro dei rilievi](../architecture/debt.md).

Il comando `sh scripts/check_architecture.sh` ha superato le 11
fixture delle dipendenze, i 2.501 grafi Cargo su Linux x86_64 e i 20
test del checker sorgente. Il grafo normale e di build del core
contiene 110 pacchetti e zero dipendenze vietate. Le 10 regole
sorgente configurate riportano zero violazioni e il checker ha
lasciato 8.773 riferimenti fuori dalla propria risoluzione. Il
[contratto architetturale](../architecture/README.md) descrive i limiti
per dev-dependencies, macro, codice generato e codice compilato nei test.

### Bundle locale Docker one-shot

Il [report del bundle `8a1b67f`](docker-one-shot-bundle-8a1b67f.json)
identifica l’archivio del control plane e quello della funzione originale
`one-shot-workload`, costruita dal riferimento Java `283e01a` con il
suo SDK Rust. La directory include inoltre `artifact-manifest.json`,
`package-report.json`, l’OpenAPI restituito realmente via HTTP e
`SHA256SUMS`. La verifica rilegge gli ID immutabili dalle immagini
negli archivi e confronta i digest con il report del packager.

Il bundle è stato caricato in un nuovo daemon Docker rootless locale.
L’inoltro V2 ha restituito 42 sul venditore. Il buyer ha registrato
tasso locale e cloud zero. I due control plane sono usciti con codice
0 e il daemon non aveva repliche gestite residue.

```sh
(cd "$bundle" && sha256sum -c SHA256SUMS)
nsenter -t "$docker_rootless_child_pid" -U -n \
  sh scripts/test-offload-preview-native.sh "$test_docker_socket" \
    "$bundle" "$bundle/one-shot-workload-image.tar" mesh-forward
```

Il report usa il formato bundle locale. Per NanoLab resta aperta la
[compatibilità del consumer fissato](#nanolab-inputs-for-the-m6-distribution-milestone).

## Assemblaggio e pubblicazione con il plugin Gradle

Il plugin Gradle al commit `f57af720766723165dfeb5e99b11cdd62b18ddcd`
accetta il control plane `build.mode: rust` nelle ricette v2.
Il codice verificato è pubblicato nel plugin a
[`a383ad7`](https://github.com/Nanofaas/nanofaas-gradle-plugin/commit/a383ad7703e2053389f78cb4b0f975f32657c946),
con lo stesso albero del commit collaudato.
`validateRecipe` delega la selezione a `xtask`, `assembleRecipe`
include l’artefatto Rust e `publishRecipe` pubblica con il flusso
registry del plugin. La distribuzione contiene il riferimento al
manifest Rust, il commit, il profilo, il target e il digest del
binario. Le funzioni e i servizi seguono le build già previste.
La [ricetta di esempio](../../recipes/gradle/local-demo-rust.yaml)
seleziona Docker, coda async e funzioni Java Lite e Python.

- La suite del plugin esegue 253 test senza fallimenti o esclusioni.
  Passano `validatePlugins` e PMD stretto. Le prove del plugin
  includono anche Buildx per la singola piattaforma host e il rifiuto
  di una piattaforma diversa, usando il driver Docker simulato.
- Gradle 9.9.3 nel checkout Java `8a681ff4` valida la ricetta di
  esempio con il plugin incluso e risolve i produttori Java Lite
  e Python. Gli SDK originali risultano invariati al confronto Git.
- Con Gradle 9.7.1, Docker rootless 28.5.2 e Docker Distribution
  2.8.2 su loopback, sono state assemblate e pubblicate due immagini.
  La ricetta di collaudo combina il control plane Rust `c0ea7f4`
  con un servizio Dockerfile sintetico. Dopo `assembleRecipe` il
  registry risponde 404 al riferimento dell’immagine. Dopo
  `publishRecipe` i due digest del report coincidono con quelli
  letti dal registry. Il pull del control plane riesce e l’immagine
  avviata senza rete esterna risponde `UP` su `/actuator/health`
  e `[]` su `/v1/functions`. Solo per il container di collaudo
  è stato usato `apparmor=unconfined` con il daemon rootless.
- Passano le fixture negative del packager Rust che condivide
  la preparazione del filesystem minimo Linux. Il binario core
  misurato nel test di pubblicazione ha SHA-256
  `833bc4fbcecc57d6ea06594a70b6923e8def33e17169ba58e17417d1f8583d86`.

Il collaudo ha usato un registry locale. Il progetto Java può
consumare il checkout del plugin con `nanofaasGradlePluginDir`.
NanoLab conserva il proprio traguardo già rinviato.

### Collaudo della ricetta Gradle con gli SDK originali

Con il plugin `f57af72`, il checkout Java `8a681ff4` e il checkout
Rust `6d158b8`, Gradle 9.9.3 ha eseguito `assembleRecipe` sulla
ricetta di esempio in Docker rootless 28.5.2. La build ha prodotto
il control plane Rust e le immagini dei due `word-stats`, usando
`installDist` e il Dockerfile Java per Java Lite e il Dockerfile
Python originale per Python. Il manifest Rust conferma i moduli
`async-queue` e `container-deployment-provider` e il digest del
binario `675e6f2fd5926fb649065fa2558a27d57fadc41caf701c7b070703859e88e63d`.

Con una copia della ricetta che aggiungeva solo repository e tag,
`publishRecipe` ha pubblicato le tre immagini nel registry
Docker Distribution 2.8.2 su loopback. Il registry ha restituito
gli stessi digest registrati nel report. Gli ID locali coincidono
con quelli dell’assemblaggio senza pubblicazione.

Avviato con gli ID immutabili del report, il control plane ha
registrato e invocato entrambe le funzioni gestite. Per ciascuna
sono passati registrazione 201, invocazione 200, accodamento 202,
lettura del risultato 200 e cancellazione 204. Il risultato contiene
i conteggi attesi, la pulizia lascia zero container gestiti e
il control plane termina con codice 0.

Nel primo tentativo di dispatch, il resolver della rete Docker
temporanea ha restituito un errore perché `iptables` era fuori
dal PATH del daemon. La ripetizione ha aggiunto `/usr/sbin` al
PATH del solo daemon di prova e ha riusato le immagini già pubblicate.
DeepSeek ha riesaminato l’ordine dei task. La revisione ha verificato
che `stageRecipe` precede l’assemblaggio Rust e che questo scrive
in `control-plane/`, mentre Java Lite viene scritto in `functions/`.
