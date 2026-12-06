package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

public final class PeerLateSeedProbe {
    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        try (var seed = new PeerCluster("java-late-seed", port, "127.0.0.1", List.of())) {
            var joining = seed.events().filter(event -> event.type() == PeerCluster.Type.ADDED
                && event.id().equals("rust-joining")).next().toFuture();
            seed.start().block(Duration.ofSeconds(6));
            System.out.println("READY " + seed.address());
            var event = joining.get(8, TimeUnit.SECONDS);
            if (!event.address().equals(args[1]) || !seed.members().contains(event)) {
                throw new AssertionError("Java published a different joining peer " + event);
            }
            System.out.println("ADDED " + event.address());
            Thread.sleep(30_000);
        }
    }
}
