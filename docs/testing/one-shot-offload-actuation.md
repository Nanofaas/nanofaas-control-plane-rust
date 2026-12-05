# One-shot offload actuation

A Unix unit test runs the real application catalog coordinator against a fake
Docker Engine and loopback runtime. The first scale fails, leaving admission
closed and READY unavailable. Retrying the same finalized auction scales from
one to two replicas and uses the resulting runtime observations to publish an
immutable local/cloud picker. A draw in each range verifies the picker while
the logical admission gate is still closed. READY access remains closed during
preparation and opens after catalog publication. Completing the handshake
stage with no peer grants keeps cloud as the fallback. The existing peer
protocol test separately verifies that only acknowledged grants enter the
outbound picker.

The epoch owner sorts decreases before increases using the registered desired
counts. It retains preparation capabilities across a failed scale. Catalog
publication is replayable for the same current capability, since a cancelled
waiter cannot cancel the owned mutation. A replay neither changes capacity
again nor revives a superseded generation or epoch. The draft and picker share
the immutable local plan until the final picker is built.

```sh
cargo test --locked --offline -p nanofaas-control-plane --lib docker_engine_tests
cargo test --locked --offline -p nanofaas-control-plane --lib offload_
sh scripts/check_architecture.sh
```

The actuator is compiled only in Unix tests. Production scheduling, lease
expiry and retirement after a partially applied resize remain to be wired.
