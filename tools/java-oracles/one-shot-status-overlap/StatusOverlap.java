package it.unimib.datai.nanofaas.modules.offload.oneshot.api;

import it.unimib.datai.nanofaas.modules.offload.oneshot.coordination.EpochTiming;
import it.unimib.datai.nanofaas.p2papi.*;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

public class StatusOverlap implements PeerTransport {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final OneShotSettings SETTINGS = new OneShotSettings();
    private final AtomicInteger activeStatus = new AtomicInteger();
    private final AtomicInteger totalStatus = new AtomicInteger();
    private final AtomicInteger prepared = new AtomicInteger();
    private PeerReceiver receiver;

    @Override public Optional<PeerEndpoint> localEndpoint() {
        return Optional.of(new PeerEndpoint("local", "local-run", URI.create("http://local:8080")));
    }

    @Override public List<PeerEndpoint> activeNeighbors() {
        return List.of(new PeerEndpoint("peer", "peer-run", URI.create("http://peer:8080")));
    }

    @Override public PeerSubscription subscribe(String topic, PeerReceiver receiver) {
        this.receiver = receiver;
        return () -> this.receiver = null;
    }

    @Override public Mono<byte[]> request(String peerId, String topic, byte[] payload, Duration timeout) {
        return Mono.defer(() -> {
            var message = JSON.readValue(payload, LogicalEpochInitiator.Message.class);
            if (!message.kind().equals("STATUS_REQUEST")) return Mono.just(new byte[]{1});
            activeStatus.incrementAndGet();
            totalStatus.incrementAndGet();
            return Mono.<byte[]>never().doFinally(signal -> activeStatus.decrementAndGet());
        });
    }

    private boolean propose(long epoch) {
        var from = SETTINGS.anchor().plus(SETTINGS.period().multipliedBy(epoch));
        var packet = new LogicalEpochInitiator.Message(2, "PROPOSE", SETTINGS.sessionId(),
                "peer", "peer-run", epoch, from, from.plus(SETTINGS.period()), SETTINGS.leadTime());
        return receiver.onMessage("peer", JSON.writeValueAsBytes(packet)).block()[0] == 1;
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() - deadline >= 0) throw new AssertionError("Fixture timed out");
            Thread.sleep(5);
        }
    }

    public static void main(String[] args) throws InterruptedException {
        var wire = new StatusOverlap();
        var initiator = new LogicalEpochInitiator(wire, () -> 100L, new LogicalEpochInitiator.Work() {
            @Override public Mono<Boolean> prepare(long epoch, EpochTiming timing, boolean catchUp) {
                return Mono.fromSupplier(() -> {
                    wire.prepared.incrementAndGet();
                    return false;
                });
            }

            @Override public Mono<Void> activate(String session, long epoch) {
                throw new AssertionError("A failed preparation must not activate");
            }
        });
        initiator.start();
        try {
            initiator.arm(SETTINGS, 0, SETTINGS.leadTime());
            if (!wire.propose(2)) throw new AssertionError("Expected initial catch-up probe");
            await(() -> wire.activeStatus.get() == 1);
            if (!wire.propose(0)) throw new AssertionError("Expected contiguous proposal");
            await(() -> wire.prepared.get() == 1);
            await(() -> wire.propose(3));
            await(() -> wire.activeStatus.get() == 2);
            int before = wire.activeStatus.get();
            initiator.disarm();
            await(() -> wire.activeStatus.get() == 1);
            System.out.printf("statusRequests=%d activeBeforeDisarm=%d activeAfterDisarm=%d%n",
                    wire.totalStatus.get(), before, wire.activeStatus.get());
        } finally {
            initiator.stop();
        }
    }
}

final class OneShotSettings {
    record Negotiation(Duration auctionBudget, Duration peerTimeout, int maxPeers, int parallelism) {}
    int schemaVersion() { return 2; }
    boolean scheduled() { return true; }
    String sessionId() { return "session"; }
    Instant anchor() { return Instant.EPOCH; }
    Duration period() { return Duration.ofSeconds(60); }
    Duration leadTime() { return Duration.ofSeconds(5); }
    Negotiation negotiation() { return new Negotiation(Duration.ofSeconds(1), Duration.ofSeconds(30), 4, 1); }
}

final class OneShotOperations {
    record Window(Instant startsAt, Instant endsAt) {}
}
