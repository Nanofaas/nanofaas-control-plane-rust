package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Checks the correlated metadata exchange before a real Java peer becomes visible. */
public final class PeerMetadataProbe {
    private static final Duration START_LIMIT = Duration.ofSeconds(12);
    private static final String JOINING = "metadata-joining";

    public static void main(String[] args) throws Exception {
        try (var anchor = new PeerCluster("metadata-anchor", 0, "127.0.0.1", List.of())) {
            anchor.start().block(START_LIMIT);
            var added = anchor.events().filter(event ->
                    event.type() == PeerCluster.Type.ADDED && event.id().equals(JOINING)).next().toFuture();
            try (var incoming = new PeerCluster(JOINING, 0, "127.0.0.1", List.of(anchor.address()))) {
                var mismatched = new CountDownLatch(1);
                TracingPeerClusterCodec.mismatchedMetadata = mismatched;
                var started = incoming.start().toFuture();
                try {
                    if (!mismatched.await(8, TimeUnit.SECONDS)) {
                        throw new AssertionError("no metadata response was rewritten");
                    }
                    try {
                        added.get(3500, TimeUnit.MILLISECONDS);
                        throw new AssertionError("a mismatched correlation allowed ADDED");
                    } catch (TimeoutException expected) {
                        if (anchor.members().stream().anyMatch(peer -> peer.id().equals(JOINING))) {
                            throw new AssertionError("a mismatched correlation published the joining peer");
                        }
                    }
                    System.out.println("mismatchedMetadataPublished=false");
                } finally {
                    TracingPeerClusterCodec.mismatchedMetadata = null;
                }
                var event = added.get(12, TimeUnit.SECONDS);
                started.get(12, TimeUnit.SECONDS);
                if (!event.address().equals(incoming.address()) || anchor.members().stream()
                        .noneMatch(peer -> peer.id().equals(JOINING) && peer.address().equals(incoming.address()))) {
                    throw new AssertionError("correct metadata did not publish the joining address");
                }
                System.out.println("correlatedMetadataPublished=true");
            }
        }
    }
}
