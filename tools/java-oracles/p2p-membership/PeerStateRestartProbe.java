package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

public final class PeerStateRestartProbe {
    public static void main(String[] args) throws Exception {
        try (var anchor = new PeerCluster("java-anchor", 0, "127.0.0.1", List.of())) {
            anchor.start().block(Duration.ofSeconds(8));
            var events = new LinkedBlockingQueue<PeerCluster.MemberEvent>();
            var subscription = anchor.events().filter(event -> event.id().equals("rust-probe"))
                .subscribe(events::add);
            try {
                System.out.println("READY " + anchor.address());
                for (int attempt = 0; attempt < 2; attempt++) {
                    var joined = event(events, PeerCluster.Type.ADDED);
                    if (!anchor.members().contains(joined)) {
                        throw new AssertionError("Java did not publish the joining peer");
                    }
                    System.out.println("ADDED " + joined.address());
                    var removed = event(events, PeerCluster.Type.REMOVED);
                    if (!joined.address().equals(removed.address())
                        || anchor.members().stream().anyMatch(member -> member.id().equals("rust-probe"))) {
                        throw new AssertionError("Java retained the departed peer");
                    }
                    System.out.println("REMOVED " + removed.address());
                }
            } finally {
                subscription.dispose();
            }
        }
    }

    private static PeerCluster.MemberEvent event(
        LinkedBlockingQueue<PeerCluster.MemberEvent> events, PeerCluster.Type type
    ) throws InterruptedException {
        var event = events.poll(18, TimeUnit.SECONDS);
        if (event == null || event.type() != type) {
            throw new AssertionError("Expected " + type + ", received " + event);
        }
        return event;
    }
}
