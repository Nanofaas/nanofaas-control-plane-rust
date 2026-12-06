package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

public final class NodeInformationPeerProbe {
    public static void main(String[] args) throws Exception {
        try (var anchor = new PeerCluster("java-information", 0, "127.0.0.1", List.of())) {
            anchor.start().block(Duration.ofSeconds(8));
            var peers = new LinkedBlockingQueue<PeerCluster.MemberEvent>();
            var membership = anchor.events()
                    .filter(event -> event.type() == PeerCluster.Type.ADDED && event.id().equals("rust-probe"))
                    .subscribe(peers::add);
            try {
                System.out.println("READY " + anchor.address());
                var rust = peers.poll(8, TimeUnit.SECONDS);
                if (rust == null) {
                    throw new AssertionError("Java did not observe the Rust peer");
                }
                // Each service publishes membership independently. Retry once if
                // the Rust side is still completing its admission of this Java peer.
                var answer = anchor.request(rust.address(), "nanofaas.node-info.v1", new byte[0],
                        Duration.ofSeconds(3))
                        .retryWhen(Retry.max(1).filter(TimeoutException.class::isInstance))
                        .block(Duration.ofSeconds(7));
                if (answer == null) {
                    throw new AssertionError("Rust did not return a NodeInformation payload");
                }
                var snapshot = new NodeInformationCodec().decode(answer, rust.id());
                if (snapshot == null
                        || !snapshot.functions().status().name().equals("DISABLED")
                        || !snapshot.images().status().name().equals("DISABLED")
                        || !snapshot.resources().status().name().equals("DISABLED")) {
                    throw new AssertionError("The default-sharing snapshot has unexpected categories");
                }
                var unexpected = anchor.request(rust.address(), "nanofaas.node-info.v1", new byte[]{1},
                        Duration.ofMillis(500))
                        .onErrorResume(TimeoutException.class, ignored -> Mono.empty())
                        .block(Duration.ofSeconds(2));
                if (unexpected != null) {
                    throw new AssertionError("Rust answered a request with an unexpected payload");
                }
                System.out.println("INFORMATION " + rust.id());
            } finally {
                membership.dispose();
            }
        }
    }
}
