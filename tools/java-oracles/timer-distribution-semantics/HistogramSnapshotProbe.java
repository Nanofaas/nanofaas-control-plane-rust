package it.unimib.datai.nanofaas.controlplane.config;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.distribution.CountAtBucket;
import io.micrometer.core.instrument.distribution.HistogramSnapshot;
import io.micrometer.prometheusmetrics.*;
import io.prometheus.metrics.model.snapshots.ClassicHistogramBuckets;
import java.util.concurrent.TimeUnit;
public final class HistogramSnapshotProbe {
 public static void main(String[] args) throws Exception {
  var registry=new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
  try {
   var config=new MetricsProfileConfiguration();registry.config().meterFilter(config.metricsProfileFilter(config.metricsProfile("advanced")));
   var timer=Timer.builder("function_latency_ms").tag("function","work").register(registry);
   var snapshot=timer.takeSnapshot();emit("before-record",snapshot);
   timer.record(1,TimeUnit.MILLISECONDS);emit("old-after-record",snapshot);emit("fresh-after-record",timer.takeSnapshot());
   // Feed a deliberately skewed snapshot to the actual collector converter.
   // This is a private-method fixture, not a reproduced concurrent HTTP scrape.
   var method=Class.forName("io.micrometer.prometheusmetrics.MicrometerCollector").getDeclaredMethod("nonCumulativeBuckets",CountAtBucket[].class,long.class,TimeUnit.class);
   method.setAccessible(true);
   var buckets=(ClassicHistogramBuckets)method.invoke(null,new CountAtBucket[]{new CountAtBucket(1000000,1)},0L,TimeUnit.SECONDS);
   long cumulative=0;
   for(int i=0;i<buckets.size();i++){cumulative+=buckets.getCount(i);System.out.println("skewed-conversion\t"+buckets.getUpperBound(i)+"\t"+buckets.getCount(i)+"\t"+cumulative);}
  } finally {registry.close();}
 }
 static void emit(String stage,HistogramSnapshot snapshot) {
  var buckets=snapshot.histogramCounts();
  System.out.println(stage+"\t"+snapshot.count()+"\t"+buckets[buckets.length-1].count());
 }
}
