package it.unimib.datai.nanofaas.controlplane.config;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import it.unimib.datai.nanofaas.common.model.InvocationResult;
import it.unimib.datai.nanofaas.controlplane.capacity.FunctionCapacityRegistry;
import it.unimib.datai.nanofaas.controlplane.scheduler.InvocationKind;
import it.unimib.datai.nanofaas.controlplane.service.Metrics;
import it.unimib.datai.nanofaas.controlplane.sync.SyncQueueRejectReason;
import it.unimib.datai.nanofaas.modules.syncqueue.sync.SyncQueueMetrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Driver for the unchanged baseline Metrics, MetricsProfileConfiguration,
 * SyncQueueMetrics and SyncQueueRejectReason with a real Micrometer/Prometheus
 * registry. It records exporter names/types/tags and lifecycle/profile behavior
 * only. The driver calls the original metric methods directly; it does not
 * execute AttemptCompletion, enqueue/dispatch/retry event ordering, Spring,
 * HTTP or a server.
 */
public final class OriginalMetricsProbe {
    private static final Set<String> COUNTER_NAMES = Set.of(
            "function_enqueue_total",
            "function_dispatch_total",
            "function_success_total",
            "function_error_total",
            "function_retry_total",
            "function_timeout_total",
            "function_queue_rejected_total",
            "function_cold_start_total",
            "function_warm_start_total",
            "function_admitted_total",
            "function_refused_total",
            "function_replayed_total");
    private static final List<String> TIMER_NAMES = List.of(
            "function_latency_ms",
            "function_init_duration_ms",
            "function_queue_wait_ms",
            "function_e2e_latency_ms",
            "function_completion_latency_ms");
    private static final String ESCAPED = "quote\" slash\\ line\nΩ";

    private static String profile;
    private static String phase;

    public static void main(String[] args) {
        for (String name : new String[]{"basic", "advanced", "soak"}) {
            runProfile(name);
        }
    }

    private static void runProfile(String name) {
        MetricsProfileConfiguration config = new MetricsProfileConfiguration();
        MetricsProfileConfiguration.MetricsProfile selected = config.metricsProfile(name);
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            registry.config().meterFilter(config.metricsProfileFilter(selected));
            config.metricsProfileInfo(registry, selected);

            FunctionCapacityRegistry capacity = new FunctionCapacityRegistry();
            Metrics metrics = new Metrics(registry, capacity);
            capacity.register("alpha", 4);
            metrics.registerFunction("alpha");
            emit(registry, name, "registered");

            metrics.admitted("alpha", InvocationKind.SYNC);
            metrics.admitted("alpha", InvocationKind.ASYNC);
            metrics.refused("alpha", InvocationKind.SYNC);
            metrics.refused("alpha", InvocationKind.ASYNC);
            metrics.replayed("alpha", InvocationKind.SYNC);
            metrics.replayed("alpha", InvocationKind.ASYNC);
            metrics.enqueue("alpha");
            metrics.dispatch("alpha");
            metrics.success("alpha");
            metrics.error("alpha");
            metrics.retry("alpha");
            metrics.timeout("alpha");
            metrics.queueRejected("alpha");
            metrics.coldStart("alpha");
            metrics.warmStart("alpha");
            metrics.completion("alpha", InvocationKind.SYNC,
                    InvocationResult.success("ok"), 1_000_000L);
            metrics.completion("alpha", InvocationKind.SYNC,
                    InvocationResult.error("TIMEOUT", "waiter"), 2_000_000L);
            metrics.completion("alpha", InvocationKind.SYNC,
                    InvocationResult.error("BOOM", "failure"), 3_000_000L);
            metrics.completion("alpha", InvocationKind.ASYNC,
                    InvocationResult.success("ok"), 4_000_000L);
            metrics.completion("alpha", InvocationKind.ASYNC,
                    InvocationResult.error("EXEC_TIMEOUT", "deadline"), 5_000_000L);
            metrics.completion("alpha", InvocationKind.ASYNC,
                    InvocationResult.error("BOOM", "failure"), 6_000_000L);
            metrics.latency("alpha").record(5, TimeUnit.MILLISECONDS);
            metrics.initDuration("alpha").record(7, TimeUnit.MILLISECONDS);
            metrics.queueWait("alpha").record(9, TimeUnit.MILLISECONDS);
            metrics.e2eLatency("alpha").record(11, TimeUnit.MILLISECONDS);
            emit(registry, name, "incremented");

            metrics.registerFunction("alpha");
            emit(registry, name, "repeated-registration");

            metrics.removeFunction("alpha");
            capacity.remove("alpha");
            emit(registry, name, "removed");

            metrics.enqueue("alpha");
            metrics.dispatch("alpha");
            metrics.success("alpha");
            metrics.error("alpha");
            metrics.retry("alpha");
            metrics.timeout("alpha");
            metrics.queueRejected("alpha");
            metrics.coldStart("alpha");
            metrics.warmStart("alpha");
            metrics.admitted("alpha", InvocationKind.SYNC);
            metrics.refused("alpha", InvocationKind.ASYNC);
            metrics.replayed("alpha", InvocationKind.SYNC);
            metrics.completion("alpha", InvocationKind.SYNC,
                    InvocationResult.success("late"), 7_000_000L);
            metrics.latency("alpha").record(13, TimeUnit.MILLISECONDS);
            emit(registry, name, "late-events");

            capacity.register("alpha", 6);
            metrics.registerFunction("alpha");
            emit(registry, name, "reregistered");

            metrics.enqueue("alpha");
            metrics.dispatch("alpha");
            metrics.success("alpha");
            emit(registry, name, "reregistered-incremented");

            capacity.register(ESCAPED, 2);
            metrics.registerFunction(ESCAPED);
            metrics.enqueue(ESCAPED);
            metrics.dispatch(ESCAPED);
            emit(registry, name, "escaped");

            SyncQueueMetrics sync = new SyncQueueMetrics(registry, () -> 4, function -> 3);
            sync.registerFunction("sync-alpha", 8);
            emit(registry, name, "sync-registered");

            sync.admitted("sync-alpha");
            sync.rejected("sync-alpha", SyncQueueRejectReason.DEPTH);
            sync.rejected("sync-alpha", SyncQueueRejectReason.EST_WAIT);
            sync.rejected("sync-alpha", SyncQueueRejectReason.TIMEOUT);
            emit(registry, name, "sync-incremented");

            sync.registerFunction("sync-alpha", 9);
            emit(registry, name, "sync-repeated-registration");

            sync.removeFunctionState("sync-alpha");
            emit(registry, name, "sync-removed");

            sync.admitted("sync-alpha");
            sync.rejected("sync-alpha", SyncQueueRejectReason.DEPTH);
            emit(registry, name, "sync-late-events");

            sync.registerFunction("sync-alpha", 8);
            emit(registry, name, "sync-reregistered");

            sync.registerFunction(ESCAPED, 2);
            sync.admitted(ESCAPED);
            emit(registry, name, "sync-escaped");
        } finally {
            registry.close();
        }
    }

    private static void emit(PrometheusMeterRegistry registry, String profileName, String phaseName) {
        profile = profileName;
        phase = phaseName;
        TreeMap<String, String> types = new TreeMap<>();
        List<String> samples = new ArrayList<>();
        for (String line : registry.scrape().split("\n")) {
            if (line.startsWith("# TYPE ")) {
                String[] parts = line.split(" ", 4);
                types.put(parts[2], parts[3]);
            } else if (!line.isBlank() && !line.startsWith("#")) {
                samples.add(line);
            }
        }
        List<String> rows = new ArrayList<>();
        for (String counter : COUNTER_NAMES) {
            emitType(rows, types, counter);
            for (String sample : samples) {
                if (sampleName(sample).equals(counter)) {
                    rows.add(sampleRow(sample));
                }
            }
            if (!types.containsKey(counter)) {
                rows.add(absent(counter));
            }
        }
        for (String timer : TIMER_NAMES) {
            String exported = timer + "_seconds";
            boolean present = false;
            for (String sample : samples) {
                String sampleName = sampleName(sample);
                if (sampleName.equals(exported + "_count")
                        || sampleName.equals(exported + "_sum")
                        || sampleName.equals(exported + "_max")) {
                    rows.add(sampleRow(sample));
                    present = true;
                }
            }
            emitType(rows, types, exported);
            int buckets = 0;
            for (String sample : samples) {
                if (sampleName(sample).equals(exported + "_bucket")) {
                    buckets++;
                }
            }
            if (types.containsKey(exported) || present) {
                rows.add(profile + "\t" + phase + "\tbuckets\t" + exported + "\t" + buckets);
            } else {
                rows.add(absent(timer));
            }
        }
        for (String sample : samples) {
            String sampleName = sampleName(sample);
            if (sampleName.startsWith("nanofaas_metrics_profile")
                    || sampleName.startsWith("sync_queue_")) {
                rows.add(sampleRow(sample));
            }
        }
        for (var entry : types.entrySet()) {
            if (entry.getKey().startsWith("nanofaas_metrics_profile")
                    || entry.getKey().startsWith("sync_queue_")) {
                rows.add(profile + "\t" + phase + "\ttype\t" + entry.getKey() + "\t" + entry.getValue());
            }
        }
        Collections.sort(rows);
        rows.forEach(System.out::println);
    }

    private static void emitType(List<String> rows, TreeMap<String, String> types, String name) {
        String type = types.get(name);
        if (type != null) {
            rows.add(profile + "\t" + phase + "\ttype\t" + name + "\t" + type);
        }
    }

    private static String absent(String name) {
        return profile + "\t" + phase + "\tabsent\t" + name + "\t-";
    }

    private static String sampleRow(String sample) {
        int valueStart = sample.lastIndexOf(' ');
        String head = sample.substring(0, valueStart);
        String value = sample.substring(valueStart + 1);
        int tagStart = head.indexOf('{');
        String name = tagStart < 0 ? head : head.substring(0, tagStart);
        String tags = tagStart < 0 ? "-" : head.substring(tagStart);
        return profile + "\t" + phase + "\tsample\t" + name + "\t" + tags + "\t" + value;
    }

    private static String sampleName(String sample) {
        int valueStart = sample.lastIndexOf(' ');
        String head = sample.substring(0, valueStart);
        int tagStart = head.indexOf('{');
        return tagStart < 0 ? head : head.substring(0, tagStart);
    }
}
