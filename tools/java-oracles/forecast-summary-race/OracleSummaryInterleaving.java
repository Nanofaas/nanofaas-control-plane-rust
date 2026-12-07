import it.unimib.datai.nanofaas.modules.forecasting.OracleForecastStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

public class OracleSummaryInterleaving {
    static OracleForecastStore.Trace trace(long revision) {
        return new OracleForecastStore.Trace(1, "edge", revision, "oracle",
                Instant.parse("2026-01-01T00:00:00Z").plusSeconds(revision), List.of());
    }

    public static void main(String[] args) throws Exception {
        var store = new OracleForecastStore(Clock.systemUTC(), Duration.ofSeconds(30));
        var aInstalled = new CountDownLatch(1);
        var bInstalled = new CountDownLatch(1);
        var responseA = new FutureTask<>(() -> {
            store.replace(0, trace(1));
            aInstalled.countDown();
            if (!bInstalled.await(5, TimeUnit.SECONDS)) throw new AssertionError("B did not finish");
            return store.summary();
        });
        var worker = Thread.ofPlatform().daemon().start(responseA);
        if (!aInstalled.await(5, TimeUnit.SECONDS)) throw new AssertionError("A did not start");
        var sequential = store.summary();
        if (sequential.revision() != 1) throw new AssertionError(sequential);
        store.replace(1, trace(2));
        bInstalled.countDown();
        var raced = responseA.get(5, TimeUnit.SECONDS);
        worker.join();
        System.out.printf("A installed revision %d at %s; A summary reports revision %d at %s%n",
                sequential.revision(), sequential.producedAt(), raced.revision(), raced.producedAt());
        if (raced.revision() != 2 || !raced.producedAt().equals(trace(2).producedAt())) {
            throw new AssertionError(raced);
        }
    }
}
