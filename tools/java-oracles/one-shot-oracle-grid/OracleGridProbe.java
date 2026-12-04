import it.unimib.datai.nanofaas.forecastingapi.ForecastQuery;
import it.unimib.datai.nanofaas.modules.forecasting.OracleForecastStore;
import it.unimib.datai.nanofaas.modules.forecasting.OracleForecastStore.Entry;
import it.unimib.datai.nanofaas.modules.forecasting.OracleForecastStore.Trace;
import it.unimib.datai.nanofaas.modules.offload.oneshot.solver.FlowUnits;
import java.time.*;
import java.util.ArrayList;

class OracleGridProbe {
    private static void run(String name, double... rates) {
        var start = Instant.parse("2026-10-04T12:00:00Z");
        var store = new OracleForecastStore(Clock.fixed(start, ZoneOffset.UTC), Duration.ofSeconds(30));
        var rows = new ArrayList<Entry>();
        for (int i = 0; i < rates.length; i++) {
            rows.add(new Entry("f", 1, start.plusSeconds(i), start.plusSeconds(i + 1), rates[i], "requests/s"));
        }
        store.replace(0, new Trace(1, "edge", 1, "oracle", start, rows));
        var result = store.forecast(new ForecastQuery("edge", "f", 1, start, start.plusSeconds(rates.length)));
        System.out.printf("%s\t%s\t%s\t", name, result.status(), result.rate());
        try {
            System.out.printf("%d%n", new FlowUnits(0.1).convert(result.rate(), 1, true).units());
        } catch (IllegalArgumentException error) {
            System.out.println(error.getMessage());
        }
    }

    public static void main(String[] args) {
        run("single_0.4", 0.4);
        run("split_constant_0.1", 0.1, 0.1, 0.1, 0.1, 0.1);
        run("weighted_exact_0.4", 0.1, 0.7);
        run("weighted_off_grid_0.15", 0.1, 0.2);
    }
}
