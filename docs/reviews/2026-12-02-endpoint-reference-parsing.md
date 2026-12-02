# D14 — endpoint reference parsing scope

Status: approved by the user on 2026-12-02. Reuse the Rust HTTP/HTTPS URL
parser for pool references. This does not change the accepted transport or
authorize changing registration validation.

The production Rust transport already uses the standard `url` crate (previously
through Reqwest). Reusing the same parser for function-to-pool references keeps
the destination identity consistent with actual connections and avoids a second
URI parser or a handwritten emulation of Java URI.

## Approved behavior

- HTTP/HTTPS endpoints use the existing Rust transport's normalized host and
  effective port. Function execution mode does not filter these references: a
  LOCAL function with an HTTP/HTTPS endpoint still holds its address reference.
- Equivalent textual IP addresses normalize to the same reference address,
  consistent with the pool acquisition key. Internationalized hostnames follow
  the existing Rust URL parser.
- Other schemes and URLs that the existing HTTP/HTTPS parser cannot parse do
  not hold pool references. This does not change function registration or LOCAL
  execution; an invalid EXTERNAL endpoint still fails during dispatch as it does
  in the currently accepted Rust implementation.
- SDKs remain unchanged. No new protocol, redirect or proxy behavior is added.

## Difference from Java

The pinned `DispatchConnectionPool.endpointAddress` uses `java.net.URI`, accepts
host-bearing references for other schemes, and defaults every non-HTTPS scheme
to port 80 if the URI has no explicit port. For example `ftp://localhost` retains
localhost:80, while `ftp://localhost:21` retains localhost:21. A LOCAL function
with such an endpoint can keep a shared HTTP pool alive in Java; under this
decision it would not, so deleting the last HTTP/HTTPS reference retires that
pool earlier. Borrowed requests still finish under their existing ownership.

Java's unresolved address also retains textual IP spelling. The Rust URL parser
normalizes `127.000.000.001` to `127.0.0.1` and
`[0:0:0:0:0:0:0:1]` to `[::1]`. Java URI returns no host for some names accepted
by Rust (e.g. underscores or Unicode), and rejects malformed percent escapes
that the current Rust transport accepts. Current Rust registration does not
replicate errors thrown by Java's registration listener; this decision explicitly
keeps the existing Rust behavior rather than adding a new validator incidentally.

## Executed evidence and limits

Codex executed 26 inputs against the exact extracted endpointAddress body from
Java baseline 283e01a81fad40b05ff1f9a0b0586fcbf13e0205, removing only Nullable
annotations, using the isolated JDK 25. A separate local Rust probe evaluated the
same values with locked url 2 and http 1 parsers. Neither standard Rust parser is
an exact drop-in Java URI replacement. This is actual parser/address execution,
not execution of the full Java registration controller or a Java HTTP error
status oracle.

Published Java [probe and reproduction](../../tools/java-oracles/README.md#endpoint-address-references-d14)
include inputs, results and source/generator hashes. Local Rust comparison:
`.local/endpoint-reference-probe/`. The ordinary HTTP/HTTPS lifecycle tests remain applicable. The implementation
will add explicit coverage of the approved normalization and non-HTTP reference
behavior. No broader compatibility waiver is implied.
