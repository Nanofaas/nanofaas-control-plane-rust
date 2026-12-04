package it.unimib.datai.nanofaas.modules.forecasting;

import it.unimib.datai.nanofaas.forecastingapi.ExternalArrival;
import it.unimib.datai.nanofaas.forecastingapi.ForecastQuery;
import it.unimib.datai.nanofaas.forecastingapi.ForecastSnapshot;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

public final class ForecastWindowsProbe {
    public static void main(String[] args) {
        var clock = new TestClock();
        var source = new EwmaForecastSource(
                "edge", 0.5, Duration.ofSeconds(10), Duration.ofSeconds(2), 1, clock);
        source.observe("echo", 1, Instant.ofEpochSecond(1));
        clock.set(2);
        record(source, 1, 2);
        clock.set(10);
        record(source, 1, 10);
        show(source, clock, 1, 10, "first_incomplete");
        show(source, clock, 1, 20, "first_complete");
        show(source, clock, 1, 23, "aged");
        show(source, clock, 1, 30, "empty_window");
        source.observe("echo", 2, Instant.ofEpochSecond(31));
        clock.set(41);
        record(source, 1, 41);
        record(source, 2, 41);
        show(source, clock, 1, 50, "retired");
        show(source, clock, 2, 50, "replacement");
    }

    private static void record(EwmaForecastSource source, long generation, long at) {
        source.record(new ExternalArrival("echo", generation, Instant.ofEpochSecond(at),
                generation + "-" + at));
    }

    private static void show(EwmaForecastSource source, TestClock clock, long generation, long now, String name) {
        clock.set(now);
        var query = new ForecastQuery("edge", "echo", generation, clock.instant(), clock.instant().plusSeconds(20));
        ForecastSnapshot sample = source.forecast(query);
        var produced = sample.producedAt() == null ? null : sample.producedAt().getEpochSecond();
        System.out.printf("%s\t%s\t%s\t%d\t%s%n",
                name, sample.status(), sample.rate(), sample.revision(), produced);
    }

    private static final class TestClock extends Clock {
        private Instant now = Instant.EPOCH;
        void set(long seconds) { now = Instant.ofEpochSecond(seconds); }
        @Override public Instant instant() { return now; }
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
    }
}
