# Local container provider increments

The Java recipes `recipes/one-shot-local-jvm.yaml`,
`recipes/one-shot-local-native.yaml` and `recipes/one-shot-multifunction-jvm.yaml`
select `container-deployment-provider` with `runtime-adapter: docker-java`.
These recipes establish Docker Engine as a product entry point for the Rust
port. They also depend on offload, forecasting and P2P modules, so the complete
recipe remains an integration acceptance case for M5/M6.

The Java P19 report records a real Docker registration returning 201 with
`docker-java`. The invocation in that historical Native Image smoke returned
500. The current Rust checks use a simulated socket. Java defaults to the
`docker` CLI adapter, and its image registry documentation includes a
private-registry workflow for that adapter. Keep CLI selection and registry
credentials in the acceptance matrix. The initial Rust Engine fixture covers
the default Linux Unix socket for the Engine adapter. A remote daemon and its
credentials require separate compatibility evidence.

## Ordinary Docker Engine preview

The `container-deployment-provider` Cargo feature currently supports the
Docker Engine adapter on Unix for ordinary functions on a named network.
Select it explicitly at startup. The Engine socket defaults to
`unix:///var/run/docker.sock` and accepts a local Unix URL in `DOCKER_HOST`.
The existing versioned module descriptors reject combinations with another
deployment provider. On Unix, `xtask` can build the preview and write its
artifact manifest from a clean checkout.

```sh
cargo run --locked --offline -p xtask -- build \
  --modules container-deployment-provider --profile release \
  --output artifacts/docker-engine-preview
```

For a direct development build:

```sh
cargo build --locked --offline --no-default-features \
  --features container-deployment-provider -p nanofaas-control-plane
target/debug/nanofaas-control-plane \
  --nanofaas.container-local.runtime-adapter=docker-java \
  --nanofaas.container-local.network-name=nanofaas
```

Registration, PATCH, scaling and deletion share catalog transactions with
Kubernetes. The transactions validate the requested operation before saving
and preserve exact ownership for recovery and retries. One-shot functions on
a named network use receipt-based physical release. The Engine profile also
accepts host publication when `network-name` is absent. `bind-host` selects
the publication address and defaults to `127.0.0.1`. The process checks use a
simulated Engine or CLI and real local HTTP dispatch. Daemon startup remains
a separate acceptance case.

Docker startup recovery uses the same owned catalog timer as Kubernetes.
The positive `nanofaas.registry.restore-retry-interval` defaults to 30 seconds.
A failed startup reconciliation retains the durable identity and keeps the
function unavailable. Each retry checks the pending generation and backend,
persists the reconciled record, then installs dispatch capacity. A clean
startup creates no retry task.

The one-shot recipes select the Engine without setting a named network.
Their direct runtime URLs use mapped host ports. The private allocator keeps
the Java bounds of 1,024 recent ports and 100 attempts per allocation. It binds
to the configured host with port zero to acquire a candidate, then releases
the probe socket. One allocator is shared across deployments. Docker receives
the resolved IP explicitly. Adoption requires a matching published address and
port. A replica with a conflicting or unreported binding remains discoverable
by its immutable ID for cleanup. [Java #309 and local reproduction](../../../tools/java-oracles/docker-host-binding/README.md)

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib container_ports
```

The CLI subprocess must drain its output while waiting for exit.
[Java issue #310](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/310) reproduces
the wait-before-drain failure with a successful child producing 256 KiB.
Pin the same output case in the Rust suite. Treat hitting the output limit as
a failure so that truncated discovery cannot be interpreted as absent
containers. Keep the two-minute command deadline from the Java provider and
exercise cancellation with the established child reaping contract.
The [CLI fixture](../../../tests/fixtures/local-provider/docker-cli.json)
pins the original argument vectors for launch, ownership discovery and the
absence check after failed removal. Its publication argument preserves
the original Java behavior for comparison with the explicit Rust binding.

The [private CLI adapter checkpoint](../../reviews/2026-12-04-container-cli-adapter.md)
exercises the original workflows with a static fake executable. An exhausted
port query now produces a discovery error, preserving the running replica for
retry. [Java issue #312](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/312)

### Docker CLI process fixture

`nanofaas.container-local.runtime-adapter=docker` selects the local executable.
An explicit path selects a Docker-compatible executable and `docker-java`
selects the socket API. The CLI uses host publication. It calls `create` and
records the returned ID before `start`, so rollback can target that ID. It
publishes the resolved `bind-host` and requires the same address during
rediscovery. [Docker create command](https://docs.docker.com/reference/cli/docker/container/create/) · [Java issue #309](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/309)

New CLI deployments record the configured `containerRuntimeAdapter` string
under `deploymentObjects`. That metadata is also included in the recovery
record if a failed registration leaves a replica to clean up.
Restoring or deleting via CLI requires a matching recorded adapter. To import
an older Java record, identify the executable that owns its replica inventory
and record that exact value with the server stopped. The value identifies the
configured executable. Its daemon endpoint or context still needs to point at
the owning inventory. An older Engine catalog can continue through the Engine
path with its existing prefix validation.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features container-deployment-provider --test catalog_restart \
  binary_docker_cli_restores_only_with_the_identified_adapter
```

The test starts the Rust binary with the scripted CLI and a loopback HTTP
runtime. It exercises dispatch, restart and deletion by ID. With a missing
or mismatched adapter, DELETE returns 503 and the CLI sees only `version`.
Live Docker and Podman smoke tests remain separate.

DeepSeek used Claude Code with `--effort xhigh` for port publication and
rediscovery. Its patch has SHA-256
`a37a5d74e5a6bc109aebc58cfe4b2934e0f733b7a4136aaafb356eb3050de307`.
The review reused the Engine's IP and URL helpers, validates every reported
port row before accepting an inventory and tests malformed output after a
conflicting address. The provider boundary fixture rejects application
imports of `docker_runtime` and reverse imports from it into application state.

Java shares lifecycle logic across its Docker and containerd adapters in
`platform/libs/container-deployment-runtime`. The adapter operates on
concrete functions and replicas through pull, run, remove and list. The runtime
must leave a resource discoverable after a failed start. A stopped container is
a cleanup target and is ineligible for adoption. Inventory listing and image
validation are separate uses of the same runtime connection.

## Implementable sequence

1. Pin request and response fixtures from the Java providers. Cover labels,
   runtime arguments, read-only ownership recovery, stopped containers,
   dynamic ports, environment, readiness, scaling, partial remove and restart.
2. Fit the local provider to the existing catalog mutation owner and physical
   dispatch. Give the provider ownership of runtime I/O and replica readiness.
   Keep the registry and execution generations in their current owners. The
   composition descriptors already make these deployment providers mutually
   exclusive, so first evaluate a compile-time selection of concrete providers.
   Introduce a shared interface only for operations with matching contracts.
3. Exercise Docker Engine requests with a fake local socket, driven through the
   actual control-plane process. Include the recipe's Docker Engine selection,
   address discovery, failed-start cleanup, a retired replica and a retryable
   partial remove. Check Docker CLI selection separately against its Java path.
4. Implement containerd transport and fields behind its own feature. Reuse
   lifecycle only where naming, ownership and adoption invariants agree.
   Track the image inventory and validation work for both backends.
5. Verify the supported compositions and runtime dependency graphs. Measure
   the release profiles with the same managed workload once each binary can
   run it. Run real-runtime smoke tests when the host supplies those runtimes.

The local preflight found no `docker`, `podman`, `nerdctl` or `ctr` on PATH
and no socket at `/var/run/docker.sock`, `/run/containerd/containerd.sock` or
`/run/podman/podman.sock`. Local protocol fixtures can verify the control
plane and transport. Real container startup remains a separate check.

## Rootless containerd acceptance

The Java product path joins the daemon's RootlessKit namespaces, calls a
namespaced Unix socket and reaches functions at their CNI addresses. It uses
`crun`, an `overlayfs` snapshotter and CNI bridge callbacks. NanoLab has
recorded rootless containerd deployments. Preserve this product path when
evaluating transports. [Pinned deployment guide](https://github.com/Nanofaas/nanofaas-control-plane-java/blob/8a681ff4a83badd28f8350f68f227737e8cb5ce8/docs/deployment-containerd.md)

The upstream Rust `containerd-client` can supply Unix gRPC transport and
request namespaces. Its API generation requires `protoc`. The isolated
probe passes with Rust 1.100.1 and distinguishes a missing task from a failed
inventory request. Its report records dependency graphs and the size of the
read-only probe. Establish which component will own OCI configuration, task
creation, CNI and restart cleanup before accepting the transport. `nerdctl`
already drives CNI and would introduce an executable prerequisite and its own
network and lifecycle state. Check those differences against the rootless
deployment before considering a public CLI adapter.
[Reproducible transport probe](../../../tools/containerd-transport-probe/README.md) · [nerdctl rootless](https://github.com/containerd/nerdctl/blob/main/docs/rootless.md)

The first protocol fixture covers version availability, namespace on every
request, creation and CNI address discovery, failed start, and teardown that
retries task, CNI and snapshot cleanup when runtime metadata has already gone.
Check IPv4 and IPv6 addresses, an absent task versus a failing inspection, and
distinct evidence of live resources and pending cleanup. Reuse timeout,
readiness, capacity and catalog orchestration only where they preserve these
ownership rules. Keep the optional provider graph outside core and Docker.
The [first adapter review](../../reviews/2026-12-04-containerd-adapter-first-review.md)
records the rejected-Create regression and the remaining image, CNI and
recovery requirements before the prototype can be integrated.

The original containerd provider verifies the function-derived prefix but the
catalog does not record the daemon namespace. The same saved prefix can
therefore adopt the wrong replica and authorize its deletion. The Rust
provider must persist the namespace in the deployment identity and verify it
before inventory or removal. Keep the identity when recovery fails and leave
both deployments alone. A Java catalog without a namespace requires an
explicit compatibility decision before enabling adoption. This is separate
from Docker's namespace handling. [Java issue #317](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/317) · [Local original-source probe](../../../tools/java-oracles/containerd-namespace-recovery/README.md)

### Native runtime progress and remaining lifecycle

The standalone test exercises native Transfer, platform image config,
leased overlayfs preparation, task creation and exit with `crun`, and
ordered removal. The optional CNI fixture attaches `bridge`, `firewall`
and `loopback`, checks both HTTP directions and verifies IPAM lease release.
With a delegated cgroup, the fixture verifies the configured CPU and memory
attributes, restarts containerd, and confirms the same owner, PID and
reachable address. The Rust address selector follows the CNI interface
index and sandbox. The same fixture reproduces Java choosing a host-side
address. [Runtime evidence](../../../tools/containerd-transport-probe/README.md#prova-locale-del-task-con-crun) · [Java issue #338](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/338)

The native control-plane fixture joins the Rust network and task
operations for one attempt and confirms that releasing it preserves a
second attachment. The product catalog still needs to drive that
sequence. [Native evidence](../../reviews/2026-12-04-containerd-adapter-first-review.md#avvio-del-task-con-la-rete-rust)

Use the existing serialized catalog lifecycle for desired state and
ownership. Before mutation or adoption, bind a replica attempt to its daemon
namespace, container ID, snapshot key and CNI attachment. Containerd owns
task state. Persist the attachment identity and the plugin configuration
needed for `DEL` before admitting work that could survive a restart.
Keep the namespace available until task stop and network cleanup succeed.
A failed `ADD` can leave resources and must preserve enough information for
reverse-order `DEL`. Reuse the existing bounded CLI runner and direct-child
owner for plugin execution when wiring the provider. Keep process protocol,
OCI construction and durable catalog effects in their respective owners.

Managed registration currently saves the catalog after provisioning.
For containerd, the coordinator must durably record the replica attempt
before its first side effect. Otherwise a crash during CNI ADD can leave
an attachment that the next control plane cannot identify. Keep the
function out of dispatch until readiness and the final catalog commit.
The catalog owns the desired state and attempt identity. The private
containerd state directory holds the CNI configuration and result used
for cleanup. Associate those files with the same attempt and daemon
namespace, so recovery can use the original configuration after an
operator edits the CNI directory. The Java deployment configures the
CNI cache and runtime state separately. The CNI fixture exercises a
separate receipt directory and a state directory for namespaces and
scratch mounts. Save the effective private locations with the attempt,
or require the configured locations to match the recorded values before
recovery. A newly configured directory says nothing about whether the
original attachment was released.

Store the provider's recovery identity in the existing deployment objects
map. Project only the provider metadata needed by the public function
response. Charge the private recovery record to the registry byte budget.
The registry's in-memory availability marker does not survive catalog
serialization, so startup must determine the attempt's phase from the saved
deployment record. Readiness can open admission only once the final catalog
commit succeeds. If the preparatory commit is uncertain, make no runtime
calls before reconciliation. If a rollback leaves resources, keep the same
attempt and leave admission closed.

Keep the pending save, launch, readiness and final save or cleanup within
one serialized mutation. If that mutation ends with a pending catalog
record, the live registry must reserve the function name with an
unavailable entry. A subsequent registration or an unrelated catalog save
must preserve the recovery record.

The first integration is private and covers one attempt. The record in
`containerdAttemptRecord` stores its phase, daemon socket and namespace,
both private directories, container ID, token, snapshot, parent chain and
lease. An absent key remains distinguishable from a corrupt record. Compare
the configured recovery location and reject duplicate tokens or owned
handles before making recovery calls. The format is still a draft while
multi-replica registration and scale are being wired.

Exercise the following cases through the real serialized coordinator and its
catalog fault hooks before exposing containerd as a provider:

| Point of failure | Expected behavior |
| --- | --- |
| Pending save rejected before rename | No lease, snapshot, attachment or task is started. |
| Pending save outcome uncertain | No attempt starts. Startup reads the catalog to determine whether there is an intent to clean up. |
| Task or readiness fails after pending save | Cleanup uses the saved attempt. Keep the pending record and admission closed if cleanup is incomplete. |
| Final save rejected before rename | The pending record still owns the attempt. Cleanup can be retried after restart. |
| Final save outcome uncertain | Keep admission closed and allow startup to resolve the saved phase before mutating runtime resources. |
| Restart with a published attempt | Validate ownership and readiness before admitting dispatch. |
| Startup catalog contains duplicate owned handles | Reject startup before any containerd calls so neither recovery nor a later request can act on the ambiguous ownership. |
| Ordinary DELETE intent save rejected before rename | Preserve the published record and running task. |
| Ordinary DELETE cannot complete CNI cleanup | Leave the function unavailable and retain the same attempt as pending. Retrying DELETE after the receipt becomes available removes the attempt and catalog entry. |

Published recovery must also exercise a stopped or missing owned replica.
Match Java's restoration of desired capacity by completing the old
attempt's cleanup, saving a new identity, then starting its replacement.
An observation or ownership error leaves the function unavailable and
preserves the recovery record.

For the single-replica replacement, distinguish a durable replacement
intent from a pending registration or deletion. The replacement intent
keeps the function desired while storing the one identity that may own
resources. Retain the old published identity until its cleanup completes.
After the replacement intent is durable, the control plane may launch the
new attempt. On startup, recover a ready replacement with its recorded
identity. A missing task can still have an attachment, lease or snapshot.
Confirm cleanup of that identity before saving and launching a fresh
attempt. Save the published state before installing capacity and pool
references. These steps belong to the catalog startup owner before
listeners are bound.

The local acceptance sequence includes an existing healthy task with
unchanged PID, a stopped task replaced with a fresh token, and a resumed
replacement intent whose healthy task survives publication. Verify from
the catalog and daemon that the function name and desired capacity survive
each recovery. A save error aborts startup. Before launching after a save
whose outcome is uncertain, read the saved phase in a new startup.

For the multi-replica follow-up, the catalog remains authoritative for
desired count and owns attempts by replica index. Ready membership derives
from verified observations. Reuse `ManagedReplicaPool` for ordinary
admission and drain as Docker already does. Resolve a lease by exact
attempt identity, since a replacement may reuse an IP. Keep pool state
derived and leave the function generation in place during scale. Exercise
zero replicas, growth to two, shrink with a retained request and startup
with a gap in the indices. The zero-replica case keeps the function
registered and has no task to adopt. Delay one-shot admission until it
can require physical release for every departing replica.

Use a versioned collection under the existing containerd deployment
object key. Map the original single attempt to replica index 1. Index
replicas from 1, as Java does. Only the catalog's desired replica count
specifies how many replicas should exist. Keep absent indices and
indices pending removal distinguishable from the desired count.
Reject duplicate encoded indices and ambiguous ownership before runtime
calls. Reserve a function-level cleanup intent for interrupted
registration and accepted deletion. A desired deployment can have an
empty replica map. Cleanup and readiness retain exact per-attempt
identity and phase.

The restart and live-scale slices share the saved desired count. Test
both directions of an interrupted scale before public activation.

| Saved state at process exit | Required observations after restart |
| --- | --- |
| Desired two, only index 2 ready | Preserve its PID and attempt identity, reserve a new identity for index 1 before launch, then route to both replicas. |
| Desired one, indices 1 and 2 still owned | Preserve index 1 and clean up exactly the saved index 2. A cleanup error must retain index 2 in the catalog for retry. |
| Desired zero, one or more attempts still owned | Keep the function registered, publish no invocation endpoint, and clean up the saved attempts or retain them for retry. |
| An in-range attempt has unknown ownership or a failed readiness probe | Keep its identity and leave it out of admission. A failed observation cannot authorize a replacement. |

Verify the next restart as well as the first one. A repair that succeeds
once must publish the same identities it observed and launched, so the
next startup can reuse them.

For ordinary DELETE, validate the entire saved collection before touching
the runtime. Save the function-level cleanup intent before closing the
generation's admission. Let physical HTTP leases drain under one absolute
function deadline, then attempt all exact cleanups. Keep the durable
collection if any attempt still owns resources. Repeated cleanup of an
already removed attempt must succeed safely. Startup must finish the same
intent before dropping the function. Exercise an empty deployment, a
failed save before rename, partial cleanup of two attempts, and recovery
when the cleanup intent is on disk after an uncertain save.

For initial multi-replica registration, reserve the name with a cleanup
intent and persist an attempt before creating its runtime resources.
Publish the desired deployment only once every requested replica is
ready. A known failed launch may clean up proven saved identities. An
uncertain commit leaves startup to read and act on the saved intent.

Resolve and unpack the image before saving the attempt. This populates
containerd’s shared image cache and supplies the overlayfs parent chain ID.
Persist that parent with the attempt before creating its lease, snapshot,
network namespace or task. The snapshot ownership check includes the
parent, and a mutable image tag may resolve differently when a later
process completes cleanup.

Create the network namespace at an attempt-specific path in the private
state directory. The native CNI fixture attaches and detaches real plugins
using an `unshare --net=<path>` bind mount under a temporary directory.
Keep the mount until task stop and CNI DEL complete. Recovery tests must
exercise a crash before catalog publication and a retry after partial
cleanup through the real coordinator.

Before exposing the provider, drive registration and both HTTP directions
from the actual control-plane process. Test catalog recovery, concurrent
lifecycle fencing, ordinary and one-shot dispatch, and a failure after
task or CNI creation. Keep the existing provider conflict
rules and add the containerd dependency graph to the architecture checks
when it becomes a shipped feature.

Reuse the local SDK readiness and one-shot observation probe when wiring
containerd. A locked Cargo normal-dependency comparison between
`containerd-backend` and `containerd-backend,container-deployment-provider`
adds three packages to the containerd preview graph on Linux:
`reqwest`, `tower-http` and `ipnet`. Keep the probe feature-gated and
measure the release binary and RSS when the provider uses it.

### Local named-network process fixture

The binary can exercise a named-network replica using ordinary system
resolution and TCP. On this Linux host a private mount namespace can expose
a temporary hosts file to the test process and its children. The outer
hosts file retains its checksum. A private network namespace supplies the
test's loopback interface and port 8080. Bind the fixture to
`127.0.0.37:8080` and run the binary in the same namespaces. Docker and
the control plane keep their existing address contracts. The probe requires
Linux user namespaces and the `unshare`, `mount`, `ip` and Python tools.

```sh
set -eu
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
before=$(sha256sum /etc/hosts)
cat /etc/hosts > "$fixture/hosts"
printf '\n127.0.0.37 nanofaas-probe-r1\n' >> "$fixture/hosts"
unshare --user --map-root-user --mount --propagation private --net \
  sh -eu -c '
    mount --bind "$1" /etc/hosts
    ip link set lo up
    python3 - <<\PY
import socket

with socket.socket() as listener:
    listener.bind(("127.0.0.37", 8080))
    listener.listen()
    with socket.create_connection(("nanofaas-probe-r1", 8080), timeout=1):
        connection, _ = listener.accept()
        connection.close()
PY
  ' sh "$fixture/hosts"
test "$before" = "$(sha256sum /etc/hosts)"
```

The probe passed locally. It establishes how a real binary test can route to
a fixture through a Docker-style hostname on this host. It checks TCP
reachability and leaves the application lifecycle test for binary wiring.

The process regression `binary_docker_runs_and_restores_a_named_network_function`
uses the same Unix Engine fixture as the adapter tests. It checks registration,
dispatch to both replicas after growth, exact-ID scale-down, retry after a
failed startup inventory request using the saved deployment prefix, and
persistent deletion. An injected
Engine error during DELETE must return `409 FUNCTION_REMOVAL_PENDING`, keep
the catalog identity, and block invocation until a retry deletes the same ID.
Ordinary runs skip the test because it requires isolated namespaces.

The versioned process command passed with the Docker feature after sharing
the catalog transactions. The Docker and Kubernetes library suites passed
1,017 and 1,015 tests respectively, with one ignored in each. Both binary
process regressions passed with local protocol fixtures. Clippy passed for
core and both providers. The architecture checks passed five scoped source
rules and 42 dependency profiles.

The same integration worktree verifies a catalog failure after file sync
and before rename, after Docker has confirmed DELETE. If reconciliation
recreates the container, the function returns with a new invocation target
and the same durable prefix. If discovery fails, the catalog keeps the
identity and the registry hides the function from admission. This fault
uses the existing catalog hook.

Run the Docker process regressions in isolated Linux namespaces. To test a
release artifact and measure sampled RSS and kernel peak with 20 serial calls,
export `NANOFAAS_MEASURE_DOCKER_BINARY` with its absolute binary path before the
command. Use `--nocapture` to print the samples.

```sh
set -eu
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
cat /etc/hosts > "$fixture/hosts"
printf '\n127.0.0.37 nanofaas-echo-092c79e8f80e559e-r1\n' >> "$fixture/hosts"
printf '127.0.0.38 nanofaas-echo-092c79e8f80e559e-r2\n' >> "$fixture/hosts"
printf '127.0.0.39 nanofaas-echo-092c79e8f80e559e-r3\n' >> "$fixture/hosts"
python3 - >> "$fixture/hosts" <<'PYTHON'
import json
from pathlib import Path

cases = Path("tests/fixtures/local-provider/docker-identity-http.json")
for pair in json.loads(cases.read_text(encoding="utf-8")):
    for address, (_, suffix) in zip(("127.0.0.57", "127.0.0.58"), pair):
        print(f"{address} nanofaas-{suffix}-r1")
PYTHON
unshare --user --map-root-user --mount --propagation private --net \
  sh -eu -c '
    mount --bind "$1" /etc/hosts
    ip link set lo up
    exec cargo test --locked --offline --no-default-features \
      --features container-deployment-provider -p nanofaas-control-plane \
      --test catalog_restart -- binary_docker --ignored --test-threads=1
  ' sh "$fixture/hosts"
```

## Runtime lifecycle cases from the pinned Java commit

The Docker Engine adapter contract is in
[`docker-engine.json`](../../../tests/fixtures/local-provider/docker-engine.json).
The lifecycle fixtures should drive the catalog and provider together. The
following expectations come from Java commit `8a681ff4a83badd28f8350f68f227737e8cb5ce8`
and apply after the adapter increment.

| Case | Expected behavior | Java regression |
|---|---|---|
| Name and identity | `Word_Stats` → `nanofaas-word-stats-f1153f98e2d7b875`. Names that normalize to the same slug get distinct prefixes. The catalog persists the actual prefix and the invocation incarnation. | `ContainerLocalDeploymentProviderTest.provision_reportsThePrefixTheReplicaContainersAreActuallyNamedWith`, `distinctFunctionNamesDoNotReplaceEachOther` |
| Adopt a legacy deployment | Adopt running `nanofaas-echo-r1` for saved prefix `nanofaas-echo`; scale to two by creating `nanofaas-echo-r2`. Preserve the prefix across restart and use a new invocation incarnation. Check the discovered names and indexes before adoption. | `ContainerLocalDeploymentProviderTest.reconcileAdoptsOwnedLegacyPrefixAndKeepsItForScaleUp` |
| Zero initial replicas | Register with minimum zero and start no containers. The response has a null endpoint. Scale to one and report ready after the runtime probe. | `ContainerLocalDeploymentProviderTest.provisionWithZeroMinReplicas_scalesToOneAndReportsReadyStatus` |
| Scale down | After scaling one replica to three, reducing the target to one removes replicas 3 and 2 in that order. The first ready replica continues serving. | `ContainerLocalDeploymentProviderTest.setReplicas_scalesUpAndDownAndTracksReadyReplicas` |
| Failed partial removal | With three replicas and removal failing for replica 2, attempt removal of 3, 2 and 1. Retain the identity of replica 2 and admit no new work. A repeat DELETE removes the survivor. | `ContainerLocalDeprovisionRecoveryTest.oneFailingReplicaStillRemovesTheOthersAndKeepsOnlyTheSurvivorTracked`, `aSecondAttemptResumesTheCleanupAndLeavesNothingBehind` |
| Provider restart | Shutdown releases the proxy and leaves live containers recoverable. A new provider rediscovers the survivors by ownership labels before cleanup. | `ContainerLocalDeprovisionRecoveryTest.aNewProviderRediscoversAndRemovesTheContainersLeftByTheOldOne` |

For Docker's `container-local` backend, the current prefix hashes the original
UTF-8 function name. The provider appends the first eight SHA-256 bytes in hex
to the normalized slug, with the slug limited to 44 characters. A configured
namespace prefixes the generated name and scopes `io.nanofaas.function` as
`namespace/function`. The legacy path accepts only the function's computed
legacy prefix. Retain the recovered prefix for later scale operations.
The Engine adapter receives the complete names and labels from the provider.
The Engine and CLI adapters return the same private types for started
containers and observed inventory. Cleanup uses the immutable ID even when
inventory has no ready address.

NanoFaaS one-shot recipes use the Docker Engine entry point documented above.
Their lifecycle also requires physical execution probes and admission epochs
before retaining or adopting a container. Track that separately from ordinary
warm replica readiness in the lifecycle increment.

The private `container_names` module now covers this prefix contract. The
10 expected name pairs were generated in JDK 25 from the pinned Java
normalization, truncation and SHA-256 expressions. Rust tests compare both
forms and check namespace scoping for saved prefixes. This prerequisite is
compiled for tests. The core normal/build graph still contains 110 packages
and the SHA-256 implementation is already locked through Rustls.

```bash
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib container_names
```

Recovery also checks the entire replica name after the prefix has been
validated. The suffix must be a positive, canonical Java signed integer.
The local tests cover foreign prefixes, leading zeros and signs, embedded
suffixes and numeric overflow. The lifecycle will still verify ownership
labels and uniqueness of discovered indices before adopting any replica.

The full legal control-plane composition with Kubernetes, both queues,
concurrency control and build metadata passed Clippy with warnings denied.
This records the pre-Docker integration baseline for the shared control plane.

The private HTTP readiness probe uses the runtime's existing `GET /health`
contract. It requires a 2xx response and drains its body without keeping the
payload. A local fixture verifies retry after 503 and 302 and checks that the
client does not follow the redirect. A separate fixture sends successful
headers and stalls the body. The configured overall deadline now stops the
probe, without allowing the two-second per-request timeout to overrun it.
Both tests passed via `cargo test --locked --offline --no-default-features
-p nanofaas-control-plane --lib container_readiness`. The probe is ready
for lifecycle integration.

The private probe also verifies `GET /runtime/status` for one-shot recovery.
An eligible response is HTTP 200, with integer schema version 1, exactly one
supported handler, zero active handlers, a boolean physical-release proof
and a nonblank incarnation of at most 256 UTF-16 code units. The response
body is bounded at 64 KiB, matching the Java probe. The loopback test covers a
busy runtime, decimal schema version, string-valued proof, blank or oversized
incarnation and an oversized body. These are prerequisites for adoption.
Physical release after dispatch and catalog integration remain lifecycle work.

The private probe now reads the physical execution receipt at
`GET /runtime/executions/{executionId}` with the same bounded JSON reader.
The receipt must match the runtime incarnation, execution ID and dispatch
attempt. A `RELEASED` receipt also requires finite, nonnegative occupancy time.
The loopback test covers stale receipts, invalid occupancy, a valid ACTIVE
observation, a valid release and URL encoding of the execution ID. All four
`container_readiness` tests passed. The managed pool will still own the
physical slot and decide when to release it.

## Dispatch acceptance for the one-shot recipes

The Java local provider selects one-shot admission only when the function
environment contains the exact marker `NANOFAAS_ONE_SHOT_PROFILE=true`.
Registration and catalog recovery must use the same predicate on the
resolved function spec. A function's HTTP, STDIO or FILE runtime mode does
not select admission. [Pinned Java predicate](https://github.com/Nanofaas/nanofaas-control-plane-java/blob/8a681ff4a83badd28f8350f68f227737e8cb5ce8/platform/libs/container-deployment-runtime/src/main/java/it/unimib/datai/nanofaas/containerdeployment/LocalManagedDeploymentProvider.java#L712-L714)

The current Kubernetes lease releases its slot when the HTTP dispatch future
ends. In a one-shot runtime, HTTP cancellation can leave the handler active.
The local provider must keep the physical slot occupied until a matching
release observation arrives or the specific container is confirmed removed.
The catalog coordinator continues to own durable mutation ordering, and the
invocation path keeps ownership of the logical result. A failed runtime probe
grants no eligibility to adopt or reopen a replica.

Drive the following checks through the local provider with a fake Engine
socket and a loopback runtime:

1. A callback or timed-out HTTP attempt ends the logical call while the
   runtime reports ACTIVE. A second dispatch cannot claim that replica.
2. A RELEASED observation with a different attempt or incarnation leaves
   the slot occupied. A matching observation reopens it once.
3. Scale-down closes admission before touching the Engine. Replacing a
   container at the same name or address does not let the retired lease
   reopen the replacement. Correlate Engine identity and runtime incarnation.
4. An execution with an existing physical reservation cannot retry on a
   different replica before the original reservation is released. An unrelated
   execution can still use the idle replica. The Rust slot binds identity
   when it reserves capacity and preserves it when the request is sent.
   The provider must serialize that check and reservation across all replicas
   of the function. [Original Java admission probe](../../../tools/java-oracles/container-execution-admission/README.md)

These are the behaviors exercised by Java's `ReplicaEpochFenceTest` and
`AcceptedDispatchTransitionTest`. Reuse the current admission path where the
lease contracts agree. Verify the one-shot path independently before accepting
the end-to-end recipes. Track ordinary warm replicas and one-shot recovery in
the same release checklist.

The private `container_one_shot` slot now verifies idle capability on adoption.
It transfers a sent reservation from the invocation lease to the replica.
One mutex guards its phase and drain flag. Receipt I/O runs outside the lock,
and completion rechecks the exact dispatch object under the lock before
releasing occupancy. A replacement gets a distinct slot, even if it reuses
the old address. The provider schedules observations and supplies the
confirmed Engine ID when removing a slot.
An observation requested for a specific execution and attempt checks both
when it takes the dispatch snapshot. After slot reuse, an old observer makes
no receipt request for the replacement. The general drain loop can still
observe the current dispatch of each slot it has fenced.

One observer per one-shot function sleeps until a sent lease wakes it. When
active it probes only sent slots and uses the existing bounded receipt client.
Shutdown aborts the observer while retaining its join handle until the join
finishes. Runtime identity and the exact dispatch object fence each release.

In Java, a matching receipt on the error path can separately attribute a failed
invocation to the planned local execution node. That consumer belongs to the
offload integration. The current observer releases physical occupancy and leaves
the invocation result to its existing owner. [Pinned Java dispatch](https://github.com/Nanofaas/nanofaas-control-plane-java/blob/8a681ff4a83badd28f8350f68f227737e8cb5ce8/platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/dispatch/ExternalDispatcher.java#L65-L82)

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib container_one_shot_tests
```

The loopback fixtures cover dropped dispatch owners, ACTIVE and mismatched
receipts, simultaneous sent slots, recovery and a blocked probe during shutdown.
The binary test posts an actual internal callback while the runtime's HTTP
answer is still gated. After that answer completes, the one-shot slot remains
unavailable until the runtime reports RELEASED. The same test dispatches to
the reopened slot and deletes by exact Engine ID. The binary uses a named
network and the local simulated Engine. The unmodified one-shot recipes still
need host-port publication and their other selected modules.

The integrated Docker profile passed 1,025 library tests with one ignored and
all three binary process regressions. Clippy passed for the Docker targets.
The architecture checker passed six source rules and 42 dependency profiles.

The private drain wait uses one absolute deadline for the receipt probes and
the intervals between them. The original Java wait can report success after
its budget expires. The Rust fixture stalls a matching response past the
deadline, keeps admission closed and requires a separate wait to observe the
release. [Java issue #313](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/313) ·
[Reproduction](../../../tools/java-oracles/container-drain-deadline/README.md)

### Lifecycle acceptance before public wiring

| Entry point | Required evidence |
|---|---|
| Provision | A successful registration is idempotent on the same deployment owner, including at zero replicas. A create conflict leaves the conflicting container untouched. A failed batch publishes no candidate replicas. Failed rollback retains the exact Engine IDs for later cleanup. |
| Restart reconciliation | Validate the saved identity and the complete read-only inventory before mutation. For one-shot, require an idle proof for every discovered replica, including excess replicas. A stopped one-shot container fails this preflight. Replace the eligible replica view from the verified inventory on success and give recovery a new invocation target identity. |
| Live scale | Use the tracked replica set. Keep healthy retained replicas eligible, including one-shot replicas with work in progress. Fence and drain each departing replica before removal. Preserve the invocation target identity across scaling. |
| Explicit DELETE | Fence new work, drain the affected owner and then invoke the cleanup worker. Keep failed removals retryable through the catalog. |

The catalog serializes mutations and owns desired replica count. The provider
owns observed identities and routing eligibility. Runtime and readiness I/O
run without holding the observed-state lock. Run these cases before using the
private lifecycle through the public catalog. [Pinned Java lifecycle](https://github.com/Nanofaas/nanofaas-control-plane-java/blob/8a681ff4a83badd28f8350f68f227737e8cb5ce8/platform/libs/container-deployment-runtime/src/main/java/it/unimib/datai/nanofaas/containerdeployment/LocalManagedDeploymentProvider.java)

### Docker Engine lifecycle on a named network

The Unix test module drives provision, restart reconciliation and DELETE
against the fake Engine and a loopback runtime. Image pull and create share
one batch path. A batch publishes after all readiness probes succeed. A
failed start can supply the acknowledged ID for rollback. During DELETE,
observed readiness closes and cleanup takes ownership under the same lock.
That lock is released before runtime I/O. Failed cleanup preserves immutable
IDs even when a replacement has the same replica index as a tracked container.

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib docker_provider
```

The independent review ran 18 lifecycle cases in the control-plane library
suite with Kubernetes enabled. The full suite reported 980 passed and one
ignored. The source architecture rules and all 28 Linux Cargo profiles
passed. The review added a retry that preserves two failed removals at the
same replica index when the next inventory read fails.

The Engine socket is simulated. The fixture checks the named-network endpoint
on the acquired lease and uses a local HTTP connection to exercise the real
pre-send hook. The provider keeps one physical slot per verified Engine ID
and runtime incarnation. A retry cannot use an idle second replica while its
first attempt owns the original slot. DELETE retains the occupied slots if
the wait is cancelled or times out. Reconciliation reuses a retained slot
with the same Engine ID and incarnation, including when it becomes occupied
between the idle probe and publication.
The independent one-shot integration check added three lifecycle tests. The
control-plane library reported 987 passed and one ignored. Clippy with
warnings denied and the source and dependency architecture checks passed.

Public catalog wiring, live scaling, ordinary dispatch and real-runtime
verification remain in the acceptance criteria above.

For containerd, the catalog still owns exact attempt identities and
`container_one_shot` owns the physical occupation of a verified runtime.
Use the existing incarnation and receipt checks when connecting the
lease to dispatch. The ordinary pool remains the hot path for unmarked
functions. The shared one-shot baseline passed 32 local library tests
before the containerd integration. The command can be run locally.

```sh
cargo test --locked --offline -p nanofaas-control-plane --lib one_shot
```

Containerd acceptance still requires its own live check with the
unchanged SDK. With an ACTIVE receipt after the logical caller has ended,
the SDK must receive no successor dispatch on that slot. Accept a matching
RELEASED receipt, then prove reuse and verify the saved identity after
restart. Also hold an ACTIVE receipt during scale-down and verify that
the departing slot stays fenced while a retained replica continues to
serve requests.

### Ordinary replica admission

Docker can use immutable container IDs as keys in the shared ordinary pool.
The provider resolves the selected ID to the observed URL before issuing the
lease to dispatch. The pool retains a retiring replica's outstanding count
until its leases end. A replacement has a separate slot even when its DNS
address is unchanged. Kubernetes continues to use its existing endpoint keys.

The pinned Java provider uses a single function-timeout budget to drain
ordinary invocations before explicit DELETE and then attempts removal even
when they have not finished. Its scale-down uses the readiness timeout and
leaves containers in place if the drain fails. As with the one-shot wait, the
shared Rust drain helper uses the caller's absolute deadline. An ordinary
lease wakes drain waiters when it releases the last in-flight slot. The
recorded release time decides whether it met the deadline, including when
the waiter resumes later. [Java issue #343](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/343)
[Original Java admission and removal probe](../../../tools/java-oracles/container-ordinary-lifecycle/README.md) ·
[Pinned Java removal](https://github.com/Nanofaas/nanofaas-control-plane-java/blob/8a681ff4a83badd28f8350f68f227737e8cb5ce8/platform/libs/container-deployment-runtime/src/main/java/it/unimib/datai/nanofaas/containerdeployment/LocalManagedDeploymentProvider.java#L284-L318)

The same probe reproduced the signed limit overflow in the local provider.
Both Rust providers use the accepted D27 calculation. The private Docker
fixture checks four round-robin reservations and the first value that overflows
the Java multiplication. It drives the HTTP pre-send hook after recovery
with the same Engine ID and checks a subsequent replacement at the same DNS
address. The committed ordinary timeout remains in effect when recovery fails.
The independent control-plane library run passed 992 tests with one ignored.
[Java issue #314](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/314)

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib managed_replica_pool
```

### Live replica count changes

The original local provider removes departing replicas from the highest
index down. A live shrink keeps the invocation target identity and the
retained replica's admission state, even with a request already running.
During a failed live increase, it keeps the contiguous ready prefix and
removes the failed replica and any started replicas after that gap. The
durable desired count still belongs to the catalog. Keep these cases distinct
from creating a new deployment generation. [Original Java scale probe](../../../tools/java-oracles/container-ordinary-lifecycle/README.md)

Select departing replicas by their actual indexes, and fill absent indexes
within the desired range. Java can leave replicas 1 and 3 after a failed
rolling update and then try to recreate replica 3 instead of replica 2.
Rust restart reconciliation and live scale-up fill the gap while preserving
the higher replica.
[Java issue #315](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/315)

The private Rust scale-down fences and drains one departing replica at a
time. It leaves the global admission limit in place while that replica has
outstanding leases and recalculates the limit after confirmed removal.
When a drain fails, ordinary routing is restored for the surviving replica.
A failed one-shot departure remains fenced while its slot retains ownership.
The independent control-plane run passed 997 tests with one ignored, including
four live shrink cases and a startup recovery with a sparse replica inventory.

The multi-function Docker entry point applies both halves of a scale to the
selected function. It removes excess indexes before filling gaps, so an
observed count alone cannot hide a missing index. It reads ready replicas
from the provider and takes the desired count from the caller's catalog
snapshot. The local fixture grows and shrinks one of two functions, checks
that neither invocation target changes, and verifies that the only Engine
DELETE is for the departing replica. The filtered suite passed 84 Docker tests.

The private Docker Engine grow path starts missing indexes in order. Each
ready replica joins the current generation and its admission pool. A failed
start leaves the successful prefix serving. Java starts a batch and removes
the suffix after a failed index. Rust stops launching at the first failure,
so the final membership agrees while startup timing and transient resource
use can differ. This checkpoint exercises named networking only.

### Rolling timeout updates and retries

The public `PATCH /v1/functions/{name}` accepts `timeoutMs`, `concurrency`,
`maxRetries` and `concurrencyControl`. Of those fields, only `timeoutMs`
changes the launch environment through `TIMEOUT_MS`. The Java local provider
compares the effective launch environment and rolls replicas in descending
index order. Concurrency changes can update ordinary pool limits in place.

The Java probe also shows an independent failure after replica 3 is replaced
and replica 2 fails to start. An identical PATCH returns success with replica
2 missing and replica 1 still running the old environment. The Rust update
must keep application pending and reconcile the remaining replicas, including
after a control-plane restart. [Java issue #316](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/316)

The managed PATCH transaction saves the desired timeout to the existing
catalog. The Docker provider records one applied timeout per observed replica
and reuses the scale-down drain and removal for each replacement. Startup
recovery issues one bounded inspection per retained running container by
exact Engine ID. It uses `TIMEOUT_MS` from the existing runtime environment
and drops the other environment fields. A malformed inspection leaves recovery
pending before deployment mutations. Matching replicas are kept, missing
indexes are filled and outdated replicas are drained before replacement.

The process regression fails the second start once and verifies that the same
PATCH preserves the newly updated replica 3 while updating replicas 2 and 1.
It also runs the scenario with a process restart between failure and recovery,
checks a concurrency-only PATCH and a completed idempotent PATCH, and verifies
that the live retry preserves the invocation target. All Engine operations
in the fixture are simulated on the local Unix socket.

The multifunction recipe sets `strict-memory: true`. The Docker provider
keeps that flag and the optional `cpuset` as immutable runtime settings
and passes them through the same launch path on provision and grow. The
Engine fixture checks that a 512 MiB limit sets both `Memory` and
`MemorySwap` to 536,870,912 bytes on both replicas, along with
`CpusetCpus`. The 37 Docker provider tests passed against local protocol
fixtures. The public configuration still needs to supply these settings
when constructing the provider.

The provider records each acknowledged Engine ID before awaiting start or
readiness. The observed state owns unpublished IDs until successful
publication or confirmed removal. Growth retry and reconciliation both
attempt exact-ID cleanup before further startup or discovery. Explicit DELETE
takes ownership of the same IDs. The catalog will serialize lifecycle
mutations. Provider locks cover state and admission publication and are
released before Engine and readiness I/O.

Run the local Unix-socket and loopback fixtures with:

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib docker_engine_tests::docker_provider
```

Fixtures cover a sparse membership, partial readiness, failed cleanup,
ordinary leases, one-shot idle checks, and cancellation at Engine start
and readiness. The library suite with `k8s-deployment-provider` passed
1,006 tests with one ignored. The architecture gate passed five scoped
source rules and 28 Linux Cargo dependency profiles. A cancelled create
with no acknowledged Engine ID remains a
discovery case for the public lifecycle. Real Docker and public route wiring
remain separate acceptance steps.

## Private Docker cleanup checkpoint

The private multi-function Docker entry point shares an Engine client and a
readiness client across functions. Its map owns only the live per-function
handles, and releases a handle after confirmed deletion or a failed fresh
provision that has returned to vacant state. The per-function provider owns
observations and residual Engine IDs. The catalog will continue to own the
desired function spec and replica count and to serialize lifecycle
mutations. The map lock is released before Engine or readiness I/O.

Fresh registration derives the prefix from the function name and configured
namespace. Restore and delete require the catalog prefix. Local protocol
fixtures cover two functions, one-shot admission selection, retry by exact
ID after a partial deletion, legacy and current catalog names after restart,
and zero provider requests for blank or foreign prefixes. The library
suite with Kubernetes enabled passed 1,014 tests with one ignored. The
architecture gate passed five scoped source rules and 28 dependency
profiles. Public composition, route wiring and an actual Docker run remain
separate acceptance steps.

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib docker_lifecycle
```

The Engine cleanup worker requires a catalog identity validated against the
current function and namespace. This closes the dispatch to the wrong
namespace reproduced with the original Java provider and a fake adapter.
The eventual catalog entry point must perform that check before detaching the
record. [Java issue #311](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/311)
· [Reproduction](../../../tools/java-oracles/container-delete-namespace/README.md)

The identity constructor also enforces Java's configured namespace format
`[a-z0-9][a-z0-9-]{0,62}`, even if an invalid namespace and saved prefix
agree. Bootstrap should reuse the same validator.

The worker discovers containers using the deployment label, checks exact
names and rejects duplicate indexes or daemon IDs before accepting an
inventory. It attempts all tracked removals in descending replica order by
immutable Engine ID. Failed removals stay tracked, and discovery failure
remains an incomplete result even after the known containers are gone.
A retry after restart rediscovers the survivors. The caller owns the list,
admission fencing, drain and serialized catalog commit. Cleanup has no new
lock, task or persistent state.

Automatic reconciliation requires a successful discovery before it changes
resources. A failed CLI port query leaves the replica in place. An explicit
DELETE can still remove previously verified Engine IDs when discovery fails.
It retains the discovery failure so a later DELETE can check for other
replicas. [Java issue #312](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/312)

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib lifecycle_cleanup
```

Three local socket fixtures cover partial removal and restart, discovery
failure with tracked replicas, and duplicate discovery with a foreign
catalog identity check. The control-plane library suite passed 922 tests
with one ignored. Clippy passed for its library and tests, and the scoped
architecture check passed all 28 Linux Cargo dependency profiles. The actual
catalog and invocation wiring are pending.

The shared runtime environment builder preserves Kubernetes' variable order
and lets Docker serialize the same values in its existing sorted map. The
Engine fixture verifies that function-owned variables cannot replace the
callback, name or invocation timeout, and that an explicit handler timeout
and one-shot flag reach the runtime. Nine Kubernetes resource-builder tests,
13 Kubernetes environment update tests and the Engine wire case passed.

## Shared resource quantity conversion

Commit `4c1235f` separates exact CPU conversion from Kubernetes object
formatting so the Docker adapter can use the same millicore calculation.
The existing catalog validator still checks the submitted decimal scale.
Kubernetes preserves its whole-core and millicore formatting, while the
Docker transport owns its shares and NanoCPU conversions. There is no
dependency edge between the providers.

`cargo test --locked --offline --no-default-features --features
k8s-deployment-provider -p nanofaas-control-plane --lib kubernetes_resource`
passed 50 tests, including the pinned resource builder rows and added decimal
exponent cases. The feature's library passed Clippy with warnings denied.
`sh scripts/check_architecture.sh` passed the source checks and all 28
normal/build dependency profiles on Linux x86_64.
The library test suite with default features disabled passed 873 tests and
reported one ignored test.
