package it.unimib.datai.nanofaas.controlplane.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import it.unimib.datai.nanofaas.workloadmetrics.WorkloadMetricsBinder;
import it.unimib.datai.nanofaas.workloadmetrics.WorkloadMetricsSource;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

public final class QueueMetricsExportProbe {
    static final class Source implements WorkloadMetricsSource {
        int depth = 2, flight = 1, effective = 3, backlog = 2;
        public int queueDepth(String name) { return depth; }
        public int inFlight(String name) { return flight; }
        public int effectiveConcurrency(String name) { return effective; }
        public int dispatchableBacklog(String name) { return backlog; }
    }
    static void emit(String profile, String phase, PrometheusMeterRegistry registry) {
        String encoded = Base64.getEncoder().encodeToString(registry.scrape().getBytes(StandardCharsets.UTF_8));
        System.out.println(profile + "\t" + phase + "\t" + encoded);
    }
    public static void main(String[] args) {
        for (var profile : MetricsProfileConfiguration.MetricsProfile.values()) {
            var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
            try {
                var config = new MetricsProfileConfiguration();
                registry.config().meterFilter(config.metricsProfileFilter(profile));
                config.metricsProfileInfo(registry, profile);
                var source = new Source();
                var binder = new WorkloadMetricsBinder(registry, source);
                binder.registerFunction("queue-oracle");
                binder.registerFunction("queue-oracle");
                // Exporter fixtures, not execution of Metrics/SchedulerConfiguration.
                for (String path : new String[]{"sync", "async"}) {
                    for (String name : new String[]{"function_admitted_total", "function_refused_total", "function_replayed_total"}) {
                        Counter.builder(name).tag("function", "queue-oracle").tag("path", path).register(registry).increment(path.equals("async") ? 2 : 1);
                    }
                }
                Gauge.builder("scheduler_active", () -> 1).tag("strategy", "per-function").register(registry);
                emit(profile.name(), "registered", registry);
                source.depth = 4; source.flight = 3; source.effective = 3; source.backlog = 0;
                emit(profile.name(), "updated", registry);
                binder.removeFunction("queue-oracle");
                emit(profile.name(), "removed", registry);
                binder.registerFunction("queue-oracle");
                emit(profile.name(), "reregistered", registry);
                binder.registerFunction("quote\" slash\\ line\nΩ");
                emit(profile.name(), "escaped", registry);
            } finally {
                registry.close();
            }
        }
    }
}
