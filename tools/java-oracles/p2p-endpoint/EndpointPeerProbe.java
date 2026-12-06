package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import it.unimib.datai.nanofaas.p2papi.PeerEndpoint;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

public final class EndpointPeerProbe {
    private static final String TOPIC = "nanofaas.endpoint.v1";

    public static void main(String[] args) throws Exception {
        var local = new PeerEndpoint("java-endpoint", "java-run", URI.create("http://127.0.0.1:19091/invoke"));
        var received = new CountDownLatch(1);
        try (var peer = new PeerCluster(local.peerId(), 0, "127.0.0.1", List.of())) {
            peer.handle(TOPIC, (sender, payload) -> {
                if (payload.length != 0) {
                    return Mono.error(new PeerCluster.Dropped());
                }
                received.countDown();
                return Mono.just(("1\n" + local.peerId() + "\n" + local.incarnation()
                        + "\n" + local.invocationUri()).getBytes(StandardCharsets.UTF_8));
            });
            peer.start().block(Duration.ofSeconds(8));
            var rust = new LinkedBlockingQueue<PeerCluster.MemberEvent>();
            var membership = peer.events().filter(event -> event.type() == PeerCluster.Type.ADDED
                    && event.id().equals("rust-endpoint")).subscribe(rust::add);
            try {
                System.out.println("READY " + peer.address());
                var member = rust.poll(8, TimeUnit.SECONDS);
                if (member == null) {
                    throw new AssertionError("Rust member did not join");
                }
                if (!received.await(8, TimeUnit.SECONDS)) {
                    throw new AssertionError("Rust did not poll the Java endpoint");
                }
                byte[] response = peer.request(member.address(), TOPIC, new byte[0], Duration.ofSeconds(3))
                        .retryWhen(Retry.max(1).filter(TimeoutException.class::isInstance))
                        .block(Duration.ofSeconds(7));
                if (response == null || response.length > 4096) {
                    throw new AssertionError("Missing or oversized Rust announcement");
                }
                var fields = new String(response, StandardCharsets.UTF_8).split("\n", -1);
                if (fields.length != 4 || !fields[0].equals("1")) {
                    throw new AssertionError("Unexpected Rust announcement format");
                }
                var reported = new PeerEndpoint(fields[1], fields[2], URI.create(fields[3]));
                if (!reported.peerId().equals(member.id()) || !fields[3].equals(args[0])) {
                    throw new AssertionError("Unexpected Rust identity or URI");
                }
                System.out.println("ENDPOINT " + reported.peerId());
            } finally {
                membership.dispose();
            }
        }
    }
}
