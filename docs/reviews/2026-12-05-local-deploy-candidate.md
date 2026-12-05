# Local-image CLI candidate

The DeepSeek snapshot built on `0b4e6ed` had a patch SHA-256 of
`9ffaf6f39020a3fb59578fad48d6e78bc1e78b82aaafccc28842923ce2b26b71`.
Its 86 existing CLI contract tests passed, with two process tests left
ignored by the default command. A separate local native test exercised
the candidate's new path with the release server from `bb2b82e`.

Docker Engine 20.10.24 with Buildx 0.13.1 and Podman 4.3.1 both built the
original SDK workload without a registry, passed a full image ID to the
server, served a function invocation and deleted it. Each daemon ran in
disposable Linux namespaces. The test command is
`scripts/test-docker-native.sh` with `NANOFAAS_NATIVE_DEPLOY_CLI` and
`NANOFAAS_NATIVE_ONE_SHOT_BINARY` set to the candidate CLI and original
SDK workload. The latest candidate includes argument parsing; a previous
partial snapshot could not compile until the parser set the new field.

## Remaining acceptance

- **Temporary ID ownership.** The current builder chooses a path directly
  under the shared temporary directory and removes any preexisting file
  before running the build. Use a directory exclusively created by this
  invocation, with restrictive permissions on Unix, and clean only that
  directory. Read the expected small ID with a bounded input.
- **Versioned coverage still pending.** An independent candidate fixture
  rejected six cases with zero HTTP calls. Push enabled and EXTERNAL mode
  stopped before invoking the runtime. Missing and malformed IDs stopped
  after build. A failed inspect and an ID mismatch stopped after inspect.
  Carry these assertions into the candidate's normal suite and repeat
  Docker and Podman after the final revision.

The shared-store premise is explicit in the new help. The server and SDKs
do not need changes for this CLI increment.
