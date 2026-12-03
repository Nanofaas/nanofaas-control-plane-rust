import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import it.unimib.datai.nanofaas.modules.syncqueue.sync.SyncQueueMetrics;
import it.unimib.datai.nanofaas.controlplane.sync.SyncQueueRejectReason;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
public final class SyncMetricsExportProbe {
  static void emit(String phase, PrometheusMeterRegistry registry) {
    System.out.println(phase + "\t" + Base64.getEncoder().encodeToString(registry.scrape().getBytes(StandardCharsets.UTF_8)));
  }
  public static void main(String[] args) {
    var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    try {
      var metrics = new SyncQueueMetrics(registry, () -> 2, name -> 2);
      metrics.registerFunction("work", 100);
      emit("registered", registry);
      metrics.admitted("work");
      for (var reason : SyncQueueRejectReason.values()) metrics.rejected("work", reason);
      metrics.registerFunction("work", 7);
      emit("updated", registry);
      metrics.removeFunctionState("work");
      emit("removed", registry);
      metrics.admitted("work");
      metrics.rejected("work", SyncQueueRejectReason.DEPTH);
      emit("late-events", registry);
      metrics.registerFunction("work", 5);
      emit("reregistered", registry);
      metrics.registerFunction("quote\" slash\\ line\nΩ", 1);
      emit("escaped", registry);
    } finally { registry.close(); }
  }
}
