package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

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
                var answer = anchor.request(rust.address(), "nanofaas.node-info.v1", new byte[0],
                        Duration.ofSeconds(3)).block(Duration.ofSeconds(4));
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
                System.out.println("INFORMATION " + rust.id());
            } finally {
                membership.dispose();
            }
        }
    }
}
