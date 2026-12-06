package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

public final class PeerJavaJoinProbe {
    public static void main(String[] args) throws Exception {
        try (var joining = new PeerCluster("java-joining", 0, "localhost", List.of(args[0]))) {
            var seed = joining.events().filter(event -> event.type() == PeerCluster.Type.ADDED
                && event.id().equals("rust-seed")).next().toFuture();
            joining.start().block(Duration.ofSeconds(9));
            var event = seed.get(8, TimeUnit.SECONDS);
            if (!event.address().equals(args[0]) || !joining.members().contains(event)) {
                throw new AssertionError("Java published a different seed " + event);
            }
            System.out.println("ADDED " + event.address());
            if (args.length > 1 && args[1].equals("hold")) {
                Thread.sleep(60_000);
            } else if (args.length > 1 && args[1].equals("leave") && System.in.read() != 1) {
                throw new AssertionError("Rust did not request the graceful departure");
            }
        }
    }
}
