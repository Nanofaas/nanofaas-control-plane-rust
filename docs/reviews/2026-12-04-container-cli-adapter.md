# Docker-compatible container CLI

The local provider's default CLI needs version availability, pull or exact
image inspection, detached run, inventory, port discovery and removal. The
adapter uses the existing subprocess runner with literal arguments, concurrent
bounded pipe reads and one deadline per command. It carries operation and status into
failures, and uses the CLI's diagnostic phrases internally to classify a name
conflict. Diagnostic phrasing can vary with the installed client.
[Pinned Java cases](../../tests/fixtures/local-provider/docker-cli.json)

Recovery uses `ps --no-trunc` and correlates port lookup and removal by ID.
After a failed removal it requires a successful, well-formed ID inventory to
confirm absence. A malformed row or an exceeded stream limit keeps cleanup
incomplete. The absence check validates every row in one scan without
allocating an additional ID list. The saved prefix and replica index validation belong to the
provider's container identity contract. [Docker list format](https://docs.docker.com/reference/cli/docker/container/ls/) ·
[Podman list format](https://docs.podman.io/en/latest/markdown/podman-ps.1.html)

The port lookup retries three unsuccessful or empty observations. Exhausted
command failures abort inventory so recovery can preserve existing replicas.
Successful empty output can report a missing binding. [Java issue #312](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/312) ·
[Reproduction](../../tools/java-oracles/container-cli-port-discovery/README.md)

The checked-in helper is a static executable. Each fixture supplies its own
response files via a temporary symlink directory. This avoids the Linux
executable-busy race seen when one test forks while another writes a generated
executable.

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib cli_container
```

The independent review ran 35 fixture cases across three parallel-harness
runs. The combined control-plane library suite reported 958 passed and one
ignored. Clippy passed for its library and tests. The scoped architecture
check covered 28 Linux Cargo profiles, with 110 packages in the unchanged
core normal/build graph.

The adapter is private and compiled for Unix tests. Real Docker, Podman and
nerdctl execution, provider wiring and the runtime behavior of host
publication remain pending. The separate host-address decision is tracked in
[issue #309](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/309).
