package it.unimib.datai.nanofaas.modules.concurrencycontrol;

import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.util.LinkedHashMap;
import java.util.Map;

/** Bounded original-source probe for the three ConcurrencyControlProperties inputs. */
public final class PropertiesProbe {

    private static final String POLL = "nanofaas.concurrency-control.poll-interval-ms";
    private static final String TARGET = "nanofaas.concurrency-control.default-target-in-flight-per-pod";
    private static final String TOTAL = "nanofaas.concurrency-control.total-budget";
    private static final String PREFIX = "nanofaas.concurrency-control";

    private PropertiesProbe() {
    }

    public static void main(String[] args) {
        int cpus = Runtime.getRuntime().availableProcessors();
        System.err.println("availableProcessors=" + cpus);

        row("absent", Map.of());
        row("poll_valid", Map.of(POLL, "250"));
        row("poll_zero", Map.of(POLL, "0"));
        row("poll_negative", Map.of(POLL, "-1"));
        row("poll_blank", Map.of(POLL, ""));
        row("poll_whitespace", Map.of(POLL, "   "));
        row("poll_sign", Map.of(POLL, "+250"));
        row("poll_hex", Map.of(POLL, "0x10"));
        row("poll_range", Map.of(POLL, "9223372036854775808"));
        row("poll_type", Map.of(POLL, "abc"));

        row("target_valid", Map.of(TARGET, "7"));
        row("target_zero", Map.of(TARGET, "0"));
        row("target_negative", Map.of(TARGET, "-3"));
        row("target_blank", Map.of(TARGET, ""));
        row("target_whitespace", Map.of(TARGET, "   "));
        row("target_sign", Map.of(TARGET, "+5"));
        row("target_hex", Map.of(TARGET, "0x10"));
        row("target_range", Map.of(TARGET, "2147483648"));
        row("target_type", Map.of(TARGET, "abc"));

        row("total_valid", Map.of(TOTAL, "64"));
        row("total_zero", Map.of(TOTAL, "0"));
        row("total_negative", Map.of(TOTAL, "-5"));
        row("total_blank", Map.of(TOTAL, ""));
        row("total_whitespace", Map.of(TOTAL, "   "));
        row("total_sign", Map.of(TOTAL, "+8"));
        row("total_hex", Map.of(TOTAL, "0x20"));
        row("total_range", Map.of(TOTAL, "2147483648"));
        row("total_type", Map.of(TOTAL, "abc"));
    }

    private static void row(String caseName, Map<String, String> values) {
        Map<String, String> ordered = new LinkedHashMap<>(values);
        ConcurrencyControlProperties properties;
        String error = "-";
        try {
            Binder binder = new Binder(new MapConfigurationPropertySource(ordered));
            properties = binder.bind(PREFIX, Bindable.of(ConcurrencyControlProperties.class))
                    .orElseGet(() -> new ConcurrencyControlProperties(null, null, null));
        } catch (RuntimeException exception) {
            properties = new ConcurrencyControlProperties(null, null, null);
            error = exception.getClass().getSimpleName();
        }

        String rawPoll = ordered.getOrDefault(POLL, "absent");
        String rawTarget = ordered.getOrDefault(TARGET, "absent");
        String rawTotal = ordered.getOrDefault(TOTAL, "absent");
        String poll = error.equals("-") ? String.valueOf(properties.pollIntervalMs()) : "-";
        String target = error.equals("-")
                ? String.valueOf(properties.defaultTargetInFlightPerPod()) : "-";
        String total;
        if (!error.equals("-")) {
            total = "-";
        } else if (properties.totalBudget() != null && properties.totalBudget() > 0) {
            total = Integer.toString(properties.totalBudgetOrDefault());
        } else {
            int expected = Math.max(8, Runtime.getRuntime().availableProcessors() * 4);
            total = "formula_ok=" + (properties.totalBudgetOrDefault() == expected);
        }
        System.out.println(String.join("\t",
                "PROPERTIES", caseName,
                rawPoll, rawTarget, rawTotal,
                poll, target, total,
                Long.toString(properties.pollIntervalMsOrDefault()),
                Integer.toString(properties.defaultTargetInFlightPerPodOrDefault()),
                error));
    }
}
