# Docker Engine transport review

[Java issue #309](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/309) records
the host port binding behavior. Both Java adapters use the configured
`bindHost` to construct the connection URL. The Engine request omits
a binding IP, and the CLI omits it from `-p`. The latter forms inherit the
Docker bridge publication default. On a stock configuration Docker publishes
such ports on all interfaces. [Docker port publishing](https://docs.docker.com/engine/network/port-publishing/)

The proposed Rust change explicitly publishes to the configured IP when the
provider uses a mapped host port. It defaults to loopback. This is observable
for callers connecting from another host and requires the operator's decision.
A named-network deployment continues to reach replicas via container DNS
without publishing a host port. Source review used the pinned NanoFaaS commit
and docker-java 3.7.1. Execution on a real daemon is pending.

Use versioned resource operations in the adapter. Docker documents unversioned
operation URLs as deprecated. Establish the compatibility window during
adapter startup or pin a tested API version with its supported range
documented. Cover the actual versioned paths in the Unix-socket fixture and
test how an incompatible Engine is reported. [Docker Engine API](https://docs.docker.com/reference/api/engine/)

## Private adapter checkpoint

The adapter is compiled for Unix tests. It uses Reqwest over a local Unix
socket, with 5 s connect and 30 s read-idle deadlines, no redirects and no
automatic retries. The deadlines follow the values set by Java's
`ContainerDeploymentProviderConfiguration.createDockerClient` at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. A pull with steady progress has
no 30 s total deadline. The adapter holds at most one 64 KiB progress line,
caps cumulative progress at 16 MiB and bounds ordinary response bodies at
1 MiB. These limits need validation with large image pulls and inventories.

The adapter negotiates API 1.41–1.44 with fixtures for disjoint and newer
daemon ranges. It reuses NanoFaaS's canonical replica-index parser and exact
millicore conversion. A successful discovery returns the Engine ID with the
replica name. A failed start carries the ID returned by the acknowledged
create, including when the start response ends early. This lets the lifecycle
roll back by ID and record the survivor if removal fails. A create conflict
continues to return a distinct error. A missing ID
or a labelled name outside the verified prefix fails discovery. The
lifecycle owns validation of the saved prefix against the function and
namespace, adoption, and cleanup retry. An empty host publication IP appears
only in compatibility fixtures while the publication decision is pending.

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib docker_engine_tests
sh scripts/check_architecture.sh
```

Independent checks passed 36 fake-socket tests and the scoped architecture
rules including all 28 Linux dependency profiles. The full control-plane
library suite without default features passed 909 tests with one ignored.
Clippy passed for its library and tests with warnings denied. The fake socket verifies
requests and fault handling. Real daemon execution, production composition
and lifecycle admission remain pending.

The private adapter regression after the typed start error passed 41 socket
fixtures. A truncated start response leaves an acknowledged ID available
for an exact removal request in the fixture.
