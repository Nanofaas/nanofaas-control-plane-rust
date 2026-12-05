# P2P application ingress candidate

An independent probe used the DeepSeek candidate envelope source with
SHA-256 `5b47b0520f2c311c27c3b61f1c2fafff1edfbcd43dd3ff729d0a0d6bac81ad31`.
The original Java fixtures decoded as request, response and one-way
application messages. The test checked sender, topic, correlation ID and
payload values, including the Unicode one-way topic and a borrowed request
body. The Java membership fixture stayed outside the application decoder.

In a local loopback namespace, the original Java TCP probe sent a request
produced by the unchanged `PeerClusterCodec`. The candidate decoded it and
the Rust writer replied, preserving the correlation ID. The Java codec
decoded the reply and verified the expected payload and sender. The
independent TCP harness supplied the length prefix. The proof covers the
application codecs in both directions. The production TCP lifecycle and
mixed-cluster membership still require their own gates.

The current Java product callers use fixed topic names for node information,
endpoint announcements, latency pings and one-shot coordination. The Rust
decoder handles the fixed application headers and byte arrays at this
boundary. Membership messages require a separate typed contract.

## Accepted private increment

The versioned TCP test now decodes the real Java request in Rust before
creating its reply. It checks the incoming bytes against the Java fixture,
derives the response correlation ID from the typed request, and retains
the Java-side reply assertions. All 12 envelope tests and all four framing
tests passed with default features disabled, including the ignored-by-default
JDK 25 exchange in a local network namespace. The decoder owns its header
state per frame and borrows the payload. This increment changes only the
test-gated P2P components. Production ingress, membership and lifecycle
remain open.
