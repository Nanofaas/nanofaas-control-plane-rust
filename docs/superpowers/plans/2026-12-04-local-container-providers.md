# Local container provider increments

The Java recipes `recipes/one-shot-local-jvm.yaml`,
`recipes/one-shot-local-native.yaml` and `recipes/one-shot-multifunction-jvm.yaml`
select `container-deployment-provider` with `runtime-adapter: docker-java`.
These recipes establish Docker Engine as a product entry point for the Rust
port. They also depend on offload, forecasting and P2P modules, so the complete
recipe remains an integration acceptance case for M5/M6.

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
