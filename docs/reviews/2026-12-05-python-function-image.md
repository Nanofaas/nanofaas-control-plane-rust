# Python function image in the local-demo recipe

The original `functions/python/word-stats/Dockerfile` from
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` built successfully from the
pinned source tree with Docker Engine 20.10.24. Its dependency build
used user-space network egress from a disposable Linux namespace.
The Python SDK, function and Dockerfile stayed unchanged. The Dockerfile
still uses the upstream `uv:latest` tag; these are the base manifest
digests resolved for this run:

- `python:3.12-alpine` — `sha256:c5ba3deef00c7758561a0f03c26f44f10589263d40e732b8748e0d1f38f6dd89`
- `ghcr.io/astral-sh/uv:latest` — `sha256:b22461f453ec935bce4a4c3f81f6a0b108868936a28d19ba268187a561bb27af`

The 71,784,448-byte Docker archive was loaded into a second isolated
daemon with only loopback available. The image occupied 68,469,133 bytes
in Docker's metadata. A real request from the Rust core yielded the
three-word result and HTTP 200. The SDK callback preserved the trace and
was acknowledged with HTTP 204. The offline test container was removed
on exit.

Together with the [Java Lite image](2026-12-05-java-function-producer.md),
this verifies build and invocation of both original function images in
`local-demo`. The Rust recipe still needs to orchestrate those producers
and emit the combined report.

## Reproduction

Use an explicit Unix socket for a disposable daemon with public package
egress for the build. Its `host` build network is that daemon's private
namespace. Use a second loopback-only daemon for the load and invoke check.
The checkout path below refers to an extracted copy of the pinned Java
source. Set `SERVER_BINARY` to an absolute path of the Rust core and
`JAVA_HOME` to JDK 25 for the shared function probe.

```sh
image=nanofaas-port/word-stats-python:local
env -u DOCKER_CONTEXT DOCKER_BUILDKIT=0 docker --host "unix://$BUILD_DOCKER_SOCKET" \
  build --network host --tag "$image" \
  -f "$JAVA_SNAPSHOT/functions/python/word-stats/Dockerfile" "$JAVA_SNAPSHOT"
env -u DOCKER_CONTEXT docker --host "unix://$BUILD_DOCKER_SOCKET" \
  save -o "$ARCHIVE" "$image"
env -u DOCKER_CONTEXT docker --host "unix://$TEST_DOCKER_SOCKET" \
  load -i "$ARCHIVE"
```

Generate a launcher as in the Java Lite proof, with `docker run --rm
--network host --env CALLBACK_URL` against the test socket and the Python
image. Run the same `check_word_stats.py` from the daemon's private
namespace with the Rust binary, Java executable and launcher.
