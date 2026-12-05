import java.time.Duration;
import java.time.Instant;
import it.unimib.datai.nanofaas.modules.offload.oneshot.coordination.EpochTiming;

public class Probe {
    public static void main(String[] args) {
        var from = Instant.ofEpochSecond(-1_000_000_000);
        var timing = EpochTiming.capture("session", from, from.plusNanos(5_000_000_001L),
                Duration.ofSeconds(2), () -> 3_000_000_000L);
        for (long budget : new long[]{1, 4}) {
            System.out.printf("%d\t%d\t%d\t%d%n", budget, timing.auctionDeadline(Duration.ofSeconds(budget)),
                    timing.activationDeadline(), timing.expiryDeadline());
        }
    }
}
