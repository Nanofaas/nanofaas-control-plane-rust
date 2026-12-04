# Docker Engine transport review

[Java issue #309](https://github.com/Nanofaas/nanofaas/issues/309) records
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
