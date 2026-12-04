import it.unimib.datai.nanofaas.forecastingapi.ForecastQuery;
import it.unimib.datai.nanofaas.modules.forecasting.OracleForecastStore;
import it.unimib.datai.nanofaas.modules.forecasting.OracleForecastStore.Entry;
import it.unimib.datai.nanofaas.modules.forecasting.OracleForecastStore.Trace;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

class OracleStoreProbe {
    private static final Instant NOW = Instant.parse("2026-10-04T12:00:00Z");
    private static final Duration MAX_AGE = Duration.ofSeconds(10);

    private static OracleForecastStore store() {
        return new OracleForecastStore(Clock.fixed(NOW, ZoneOffset.UTC), MAX_AGE);
    }

    private static Trace trace(long revision, Instant producedAt, List<Entry> rows) {
        return new Trace(1, "edge", revision, "oracle", producedAt, rows);
    }

    private static Entry row(long generation, long start, long end, double rate) {
        return new Entry("f", generation, NOW.plusNanos(start), NOW.plusNanos(end), rate, "requests/s");
    }

    private static void query(String label, OracleForecastStore store, String node, long generation, long start, long end) {
        var query = new ForecastQuery(node, "f", generation, NOW.plusNanos(start), NOW.plusNanos(end));
        var result = store.forecast(query);
        var rate = result.rate() == null ? "-" : "%016x".formatted(Double.doubleToRawLongBits(result.rate()));
        var age = result.producedAt() == null ? "-" : Long.toString(Duration.between(result.producedAt(), NOW).toNanos());
        System.out.printf("%s\t%s\t%d\t%s\t%s%n", label, result.status(), result.revision(), rate, age);
    }

    public static void main(String[] args) {
        var store = store();
        query("empty", store, "edge", 1, 0, 3);
        var rows = List.of(row(1, 1, 3, 10), row(1, 0, 1, 40), row(1, 4, 5, 0), row(2, 0, 4, 1));
        store.replace(0, trace(1, NOW.minus(MAX_AGE), rows));
        query("adjacent_unsorted", store, "edge", 1, 0, 3);
        query("clipped", store, "edge", 1, 0, 2);
        query("touching_boundary", store, "edge", 1, 1, 3);
        query("gap", store, "edge", 1, 2, 5);
        query("partial", store, "edge", 1, 1, 4);
        query("zero", store, "edge", 1, 4, 5);
        query("other_generation", store, "edge", 2, 0, 4);
        query("missing_generation", store, "edge", 3, 0, 3);
        store.replace(1, trace(3, NOW.minus(MAX_AGE).minusNanos(1), rows));
        query("stale", store, "edge", 1, 0, 3);
        query("stale_missing_generation", store, "edge", 3, 0, 3);
        query("stale_wrong_node", store, "other", 1, 0, 3);
        store.replace(3, trace(4, NOW.plusNanos(1), rows));
        query("future", store, "edge", 1, 0, 3);
    }
}
