package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

public final class PeerRustJoinProbe {
    public static void main(String[] args) throws Exception {
        try (var anchor = new PeerCluster("java-anchor", 0, args[1], List.of())) {
            anchor.start().block(Duration.ofSeconds(8));
            var event = anchor.events().filter(item -> item.type() == PeerCluster.Type.ADDED
                && item.id().equals("rust-probe")).next().toFuture();
            var leaving = anchor.events().filter(item -> item.type() == PeerCluster.Type.REMOVED
                && item.id().equals("rust-probe")).next().toFuture();
            System.out.println("READY " + anchor.address());
            var added = event.get(10, TimeUnit.SECONDS);
            var address = args[0].isEmpty() ? added.address() : args[0];
            if (!added.address().equals(address) || !anchor.members().contains(added)) {
                throw new AssertionError("Java published a different peer " + added);
            }
            System.out.println("ADDED " + added.address());
            var removed = leaving.get(8, TimeUnit.SECONDS);
            if (!removed.address().equals(address)
                || anchor.members().stream().anyMatch(peer -> peer.id().equals("rust-probe"))) {
                throw new AssertionError("Java still exposes the departed peer " + removed);
            }
            System.out.println("REMOVED " + removed.address());
        }
    }
}
