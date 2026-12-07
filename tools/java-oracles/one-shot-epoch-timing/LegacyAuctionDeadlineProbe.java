import it.unimib.datai.nanofaas.forecastingapi.ForecastQuery;
import it.unimib.datai.nanofaas.forecastingapi.ForecastSnapshot;
import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.AuctionSnapshot;
import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.OneShotAuctionEngine;
import it.unimib.datai.nanofaas.modules.offload.oneshot.coordination.ClockHealth;
import it.unimib.datai.nanofaas.modules.offload.oneshot.coordination.EpochCoordinator;
import it.unimib.datai.nanofaas.modules.offload.oneshot.coordination.EpochInput;
import it.unimib.datai.nanofaas.modules.offload.oneshot.coordination.EpochOutcome;
import it.unimib.datai.nanofaas.modules.offload.oneshot.coordination.EpochSettings;
import it.unimib.datai.nanofaas.modules.offload.oneshot.solver.LocalProblem;
import it.unimib.datai.nanofaas.p2papi.PeerEndpoint;
import it.unimib.datai.nanofaas.p2papi.PeerReceiver;
import it.unimib.datai.nanofaas.p2papi.PeerSubscription;
import it.unimib.datai.nanofaas.p2papi.PeerTransport;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class LegacyAuctionDeadlineProbe {
    private static final Instant INITIAL = Instant.parse("2026-10-04T10:00:00Z");
    private static final Duration BUDGET = Duration.ofMillis(500);

    public static void main(String[] args) {
        expect(0, EpochOutcome.Status.FIXED_ROUNDS_COMPLETED);
        expect(100, EpochOutcome.Status.DEADLINE);
    }

    private static void expect(long freezeMillis, EpochOutcome.Status expected) {
        var wall = new AtomicReference<>(INITIAL);
        var nanos = new AtomicLong();
        var health = new ClockHealth(Duration.ofMillis(100), Duration.ofSeconds(10), wall::get);
        health.sample(Duration.ZERO, INITIAL);
        var settings = new EpochSettings(BUDGET, Duration.ofMillis(20), Duration.ofMillis(100),
                1, 1, 4, 1, 0.1);
        var windowStart = INITIAL.plusMillis(freezeMillis + 40);
        var windowEnd = windowStart.plusSeconds(10);
        EpochInput.Factory freeze = (epoch, from, until) -> {
            wall.set(INITIAL.plusMillis(freezeMillis));
            nanos.set(Duration.ofMillis(freezeMillis).toNanos());
            var row = new LocalProblem.Function("f", 1, 1, 1, 1, 1, 0.9, 0.1, 0, 0, 0, 0);
            var forecast = new ForecastSnapshot(new ForecastQuery("edge", "f", 1, from, until),
                    ForecastSnapshot.Status.AVAILABLE, 1.0, 1, "oracle", INITIAL);
            return new EpochInput(new LocalProblem(LocalProblem.Model.LSP, 2, List.of(row)),
                    Map.of("f", new AuctionSnapshot.FunctionIdentity("image-v1", 1)),
                    Map.of("f", forecast), 1);
        };
        try (var coordinator = new EpochCoordinator(new LocalTransport(), freeze, settings, health,
                wall::get, OneShotAuctionEngine.Options.base(), true, nanos::get)) {
            coordinator.start();
            var outcome = coordinator.prepare(1, windowStart, windowEnd).block(Duration.ofSeconds(5));
            System.out.printf("freeze_ms=%d remaining_ms=40 status=%s reason=%s%n",
                    freezeMillis, outcome.status(), outcome.reason());
            if (outcome.status() != expected) {
                throw new AssertionError("expected " + expected);
            }
        }
    }

    private static final class LocalTransport implements PeerTransport {
        public Optional<PeerEndpoint> localEndpoint() {
            return Optional.of(new PeerEndpoint("edge", "edge-run", URI.create("http://edge:8080")));
        }

        public List<PeerEndpoint> activeNeighbors() {
            return List.of();
        }

        public Mono<byte[]> request(String peerId, String topic, byte[] payload, Duration timeout) {
            return Mono.error(new AssertionError("no peers configured"));
        }

        public PeerSubscription subscribe(String topic, PeerReceiver receiver) {
            return () -> {};
        }
    }
}
