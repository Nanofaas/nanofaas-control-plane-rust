package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.time.Duration;
import java.util.List;
import reactor.core.publisher.Mono;

public final class PeerApplicationReplyProbe {
    public static void main(String[] args) throws Exception {
        try (var peer = new PeerCluster("java-responder", 0, "127.0.0.1", List.of())) {
            peer.handle("fixture.echo", (sender, payload) -> Mono.just(payload));
            peer.start().block(Duration.ofSeconds(8));
            System.out.println("READY " + peer.address());
            System.in.read();
        }
    }
}
