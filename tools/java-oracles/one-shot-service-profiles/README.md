# One-shot service profile uploads

The probe compiles the original Java service profile store and its three
local dependencies from NanoFaaS commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. It reads the test profile from that
commit. `profile.json` is the same fixture, included by the Rust test.
`results.tsv` records whether each upload succeeds, conflicts or is invalid.
Successful rows include the revision, SHA-256 digest and original byte count.

Run from the Rust repository root with `JAVA_REPO` pointing to the Java checkout,
JDK 25 and a Java classpath with Jackson core and databind 3.1.8 and annotations 2.21.
The script accepts a directory wildcard in its classpath argument.

```sh
sh tools/java-oracles/one-shot-service-profiles/run.sh "$JACKSON_CLASSPATH" \
  | diff -u tools/java-oracles/one-shot-service-profiles/results.tsv -
cargo test --locked --offline --no-default-features --features async-queue -p nanofaas-control-plane --lib service_profiles
```

The Rust tests also cover concurrent compare-and-set, retained immutable
snapshots and compatibility checks for the profile's environment, purpose
and function set. The byte quota accounts for the uploads represented by the
current entries, as in Java. The store holds decoded evidence and a raw byte
count. In-flight epochs can retain their previously acquired snapshot through
a replacement.

The explicit Cargo preview `offload-profile-api` mounts
`PUT /v1/admin/offload/one-shot/profiles/{id}` in the application router.
It accepts JSON with `If-Match` and `X-Content-SHA256` and returns
the stored profile, revision, digest and byte count. This exposes calibration
upload alone. The configuration, activation and composition of the offload
module remain open.

```sh
cargo test --locked --offline -p nanofaas-control-plane --features offload-profile-api --test offload_profile_http
cargo test --locked --offline -p nanofaas-control-plane --no-default-features --test offload_profile_http
cargo build --locked --offline -p nanofaas-control-plane --features offload-profile-api
```

Run the binary on loopback with `--experimental-in-memory --listen
127.0.0.1:18080 --management-listen 127.0.0.1:0`. Use the fixture in a
second shell:

```sh
profile=tools/java-oracles/one-shot-service-profiles/profile.json
hash=$(sha256sum "$profile")
curl -sS -X PUT -H 'Content-Type: application/json' -H 'If-Match: 0' \
  -H "X-Content-SHA256: sha256:${hash%% *}" --data-binary "@$profile" \
  http://127.0.0.1:18080/v1/admin/offload/one-shot/profiles/profile
```

The loopback run returned HTTP 200 with revision 1 and the fixture's
exact 1,358-byte size. Repeating the request returned HTTP 409.

The architecture checker includes this standalone preview and compares
its regular and build dependency package set to the core.

The local integration test uses the real application router and Oracle
forecast store, with simulated Docker Engine and function runtime. It
uploads calibration over HTTP, validates the detached registration and
its backend, checks the V1 and V2 budget rules, and freezes the accepted
configuration for the local solver. The test starts the configured V2
auction, drives the exchanges with a simulated peer and activates the
Docker-backed local route. Both participants receive messages while their
outgoing requests await receipts. The test drops a receipt and checks
that the same bytes are reused on retry. It also checks the canonical label grid,
initial solver size limit, auction expiry and byte-exact receipt replay
after publication. Receipt replay ends at the activation deadline while
local routing can remain available. The configuration and
activation entry points are internal to this test composition.

```sh
cargo test --locked --offline -p nanofaas-control-plane \
  --features forecasting,offload-profile-api --lib \
  docker_one_shot_freezes_uploaded_profile_and_app_forecast
```

The published Java schema accepts both lists above 128 items, while Java's
store rejects them. The port's schema sets `maxItems` to 128 for `functions`
and `coLocation`. A Rust test uploads lists of distinct names at sizes 128
and 129 and verifies that the published bounds describe the actual behavior.
[Upstream issue and Java reproduction](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/322)
