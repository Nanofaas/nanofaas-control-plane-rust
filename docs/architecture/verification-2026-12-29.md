# Java and Rust architecture verification

Local working trees on 29 December 2026, based on Java `0cadbdb`,
Rust `47181bf` and Gradle plugin `0f752ee`. See the [component model](component-model.md)
for the migration, ownership and dependency rules. Builds used Java 25,
GraalVM and Rust 1.100.1 on macOS ARM64, with Linux ARM64 containers for
Linux-only checks. The hosts loaded the local 0.4.0 plugin.

## Results

Counts describe executions within each row. Some profiles exercise the same
tests. Adding the rows would count them more than once.

| Suite | Passed | Skipped or ignored | Evidence |
| --- | ---: | ---: | --- |
| Java Gradle | 3,029 | 13 | 42 XML report directories across the hosts, modules, libraries and build tests. Final Gradle invocation succeeded with 243 actionable tasks. |
| Gradle plugin | 410 | 0 | Separate build with the plugin wrapper, including positive and negative provider layout cases. |
| Rust workspace | 1,107 | 3 | Locked, offline workspace tests, including integration tests. |
| Rust ten optional features, no provider | 1,418 | 12 | Combined server configuration with queues, P2P, scaling, offload, forecasting, runtime config and build metadata. |
| Rust standalone packages | 805 | 2 | All 13 module manifests with the server feature, containerd client and probe, architecture tool. |
| Rust Docker and Kubernetes checks | 1,888 | 17 | Provider, restart, queue, P2P, HTTP and OpenAPI selections. The Linux-only containerd build was run separately. |
| Rust containerd on Linux | 150 | 5 | Server, provider, client and diagnostic, with the local cached toolchain and no external network. |
| Rust CLI with all CLI features | 123 | 2 | Unit and contract tests. |

Additional checks included the following.

* Java ran `./gradlew test :verifyModuleContracts :namingStyle :nanofaas-cli:verifyCliCommands`.
  The core was also built without the optional source tree. Java command
  verification passed with `cli-core`, `cli-admin` and `cli-offload`.
  All five Java recipes passed `validateRecipe`. GraalVM generated the
  control plane and CLI. Both passed `scripts/native-build.sh` smoke checks.
* `scripts/verify-java-selection.py core-absent` packaged a 34,457,302-byte
  server JAR and observed attempts 1, 2 and 3 before HTTP 429 on exhaustion.
  The `container` case packaged a 57,059,440-byte server with Docker,
  forecasting, P2P, offload and build metadata. Both omitted the scheduler.
  The artifact check distinguishes the forecasting implementation from
  the separately packaged math library and checks the owner of the P2P API.
* Both builds use `nanofaasPluginVersion` and `nanofaasPluginDir`. The plugin
  passed its Gradle-to-xtask source validation with a partial Rust checkout.
  Java's previous `nanofaasGradlePluginVersion` and `nanofaasGradlePluginDir`
  properties are retired. Recipe schema v3 is unchanged.
* `cargo test --locked --offline --workspace --no-fail-fast` was supplemented
  with selected profiles and standalone manifests. The five sparse source
  cases in `scripts/test-recipe-isolation.py` passed, including rejection of
  deliberately broken selections. Ten Rust recipes and the invalid recipe
  cases were checked by Gradle.
* The Rust architecture audit checked 2,117 Cargo profiles without dependency
  errors and 11 source rules without fatal diagnostics or violations.
  Its negative fixtures included 16 dependency tests and the architecture
  tool ran 35 tests. The shared component tests passed six cases in each
  checkout, including forbidden commands and routes, missing contracts,
  forbidden OpenAPI task configuration and a dependency cycle.
* The independent peer check compared inventories and selection descriptors.
  Direct CLI probes checked 39 operations in three profiles plus headers,
  overload handling and absent commands. Ten OpenAPI fragments were compared
  against the local Java contract. Two separate CLI process tests, nine
  offload process tests and two Rust-to-Java peer probes passed when supplied
  with the required binaries or Java reference classes.
* The Python Java host tests required the JSON Schema dependency. The SDK
  fixture passed with a longer Gradle download timeout in a temporary copy.
  A five-second Sonar fixture timeout under concurrent builds cleared on
  rerunning all 12 cases in its file with the original limit.
* GitNexus reported 25 affected flows in Java (critical), seven in Rust
  (high) and eight in the plugin (high). These are impact estimates.
  Analysis included moved sources via a temporary index, leaving the
  repositories' staging areas intact.

## Limits and exceptions

* A separate attempt to run all generic integration tests with the Docker
  provider enabled exposed four provider-free assumptions. The same four
  tests failed against the original Rust revision. The tests are
  `m1_fixture_cases_pass`, `s7_unsupported_rejections_do_not_admit_dispatch_or_mutate`,
  `basic_metrics_are_management_only_and_omit_soak_metrics` and
  `experimental_refusals_precede_registration`. Three expect no provider
  instead of a registry error. One expects no deployment metric. Their
  assertions remain intact.
* The TLS harness reported `UnknownIssuer` in the trusted case on macOS.
  With the same ephemeral trust setup on Linux all five checks passed,
  including rejection and timeout cases. System trust was unchanged.
* The five distribution parity tests that compare artifact manifests require
  committed, clean sources. The local comparison of HTTP requests and
  commands does not establish binary or provenance parity.
* No live Kubernetes cluster or disposable containerd, registry, CNI and
  crun installation was provisioned. The native smoke checks do not measure
  throughput, latency or resident memory. There was no release, publication
  or deployment.
