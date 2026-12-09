# NanoFaaS ScaleCube wire codec

This private workspace library implements the bounded subset of the ScaleCube
2.7.12 wire protocol used by NanoFaaS. It exposes framing, typed control
messages and byte envelopes with caller-validated headers. Membership,
transport ownership and NanoFaaS application qualifiers are owned by the
control plane.

The fixture copies in `fixtures/` are bundled for standalone Cargo tests.
`fixtures/source.sha256` records the original captures and their hashes.
The architecture self-test checks both their provenance and byte equality.

Run `cargo test --locked -p nanofaas-scalecube-wire` from the workspace.
The Java–Rust loopback probes live under `tools/java-oracles/p2p-membership`.
