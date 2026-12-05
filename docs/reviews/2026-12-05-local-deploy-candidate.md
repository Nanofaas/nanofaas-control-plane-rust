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

## Accepted revision

The integration review gave each invocation an exclusively created
temporary directory with mode 0700 on Unix. The build writes its ID
inside that directory. The CLI bounds the read, verifies that the exact
ID is present in the selected store and releases the temporary directory
on return. The regression test checked the private directory, removal
and the immutable ID sent to the server. Seven failure cases verified
no HTTP apply, including oversized ID output. A successful build without
the opt-in continues to use the recipe tag and normal push policy.

All 90 CLI contract tests passed, including the two real core-process
tests. The final CLI was tested again with Docker Engine 20.10.24 and
Buildx 0.13.1, and with Podman 4.3.1. Both isolates built the original
workload, accepted the immutable image ID, ran the unchanged SDK and
deleted the function. Runtime and SDK files were untouched.
