package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.Mono;

public final class PeerMembershipProbe {
    private static final Duration LIMIT = Duration.ofSeconds(8);
    private static final String TOPIC = "nanofaas.fixture.membership";

    public static void main(String[] args) throws Exception {
        byte[] text = "caffè-😀".getBytes(StandardCharsets.UTF_8);
        try (var first = new PeerCluster("anchor", 0, "127.0.0.1", List.of())) {
            first.handle(TOPIC, (sender, payload) -> Mono.just(payload));
            first.start().block(LIMIT);
            int reusedPort;
            var removed = first.events().filter(event ->
                    event.type() == PeerCluster.Type.REMOVED && event.id().equals("joining")).next().toFuture();
            try (var second = new PeerCluster("joining", 0, "127.0.0.1", List.of(first.address()))) {
                awaitJoin(first, second, "joining");
                assertEcho(second, first, text);
                reusedPort = Integer.parseInt(second.address().substring(second.address().lastIndexOf(':') + 1));
            }
            var left = removed.get(8, TimeUnit.SECONDS);
            if (first.members().stream().anyMatch(peer -> peer.id().equals(left.id()))) {
                throw new AssertionError("departed member remains visible");
            }
            System.out.println("removed=joining");
            try (var restarted = new PeerCluster("replacement", reusedPort, "127.0.0.1", List.of(first.address()))) {
                awaitJoin(first, restarted, "replacement");
                if (!left.address().equals(restarted.address())) {
                    throw new AssertionError("address was not reused");
                }
                assertEcho(restarted, first, text);
            }
        }
        System.out.println("addressReused=true replyBytesPreserved=true closed=true");
    }

    private static void awaitJoin(PeerCluster first, PeerCluster incoming, String id) throws Exception {
        var added = first.events().filter(event ->
                event.type() == PeerCluster.Type.ADDED && event.id().equals(id)).next().toFuture();
        incoming.start().block(LIMIT);
        var accepted = added.get(8, TimeUnit.SECONDS);
        if (!accepted.address().equals(incoming.address()) || first.members().stream().noneMatch(peer ->
                peer.id().equals(id) && peer.address().equals(incoming.address()))) {
            throw new AssertionError("member or address mismatch");
        }
        System.out.println("added=" + id);
    }

    private static void assertEcho(PeerCluster peer, PeerCluster target, byte[] text) {
        byte[] reply = peer.request(target.address(), TOPIC, text, LIMIT).block(LIMIT);
        if (!Arrays.equals(reply, text)) {
            throw new AssertionError("peer request payload changed");
        }
    }
}
