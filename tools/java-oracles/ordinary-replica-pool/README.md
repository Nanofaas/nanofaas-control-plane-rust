# Original Java ordinary replica-pool contract

This local oracle compiles seven unchanged classes at Java commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`, with no source replacements or
external JARs. It exercises the ordinary (non-physical-slot) path of
`ManagedReplicaPool`. The supplied probe and executor throw if called: these
cases must not perform runtime probing or create background work.

Six scenarios assert round-robin ordering, independent global/per-Pod limits,
limit reduction with outstanding leases, idempotent close, removed backend
leases, remove/re-add of an occupied address, readiness/drain/close checks at
dispatch, and 32 concurrent acquisitions limited to two distinct Pod slots.
The executor used for concurrent test callers is separate from the pool's
fail-on-use executor; each caller future has a two-second bound.

This is an in-process admission/ownership proof, not HTTP dispatch, Kubernetes,
provider integration, or physical runtime slot evidence. Java retains removed
ordinary slot entries until a later membership update; this probe does not
establish a retention budget or require Rust to retain empty retired entries.

Fresh published replay: six scenarios passed. Canonical results SHA-256:
`d1a86ef7cfd4584f60add546fbdcde2b65394f8127d195af3dab6dd98173df50`.
The runner verifies original source, driver and result hashes before comparing
new results. Requires Git, Python 3 and JDK 25; no network or VM.

```bash
python3 tools/java-oracles/ordinary-replica-pool/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk-25 \
  --output /tmp/nanofaas-ordinary-pool-replay
```
