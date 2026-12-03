package it.unimib.datai.nanofaas.controlplane.config;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.*;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.util.concurrent.TimeUnit;
public class ConstructionPhaseProbe {
 static class C implements Clock { long wall=7000; public long wallTime(){return wall;} public long monotonicTime(){return 0;} }
 public static void main(String[] args) {
  for(String profile:new String[]{"basic","advanced","soak"}) {
   var c=new C();var r=new PrometheusMeterRegistry(PrometheusConfig.DEFAULT,new PrometheusRegistry(),c);
   try {
    var config=new MetricsProfileConfiguration();r.config().meterFilter(config.metricsProfileFilter(config.metricsProfile(profile)));
    var t=Timer.builder("function_latency_ms").tag("function","work").register(r);
    t.record(61,TimeUnit.SECONDS);
    for(long w:new long[]{107000,180000,186999,187000,246999,247000,600000,599000,726999,727000,779999,780000}) {
     c.wall=w;if(w==107000)t.record(2,TimeUnit.MILLISECONDS);if(w==600000)t.record(3,TimeUnit.MILLISECONDS);
     System.out.println(profile+"\t"+w+"\t"+t.count()+"\t"+t.max(TimeUnit.MILLISECONDS)+"\t"+t.totalTime(TimeUnit.MILLISECONDS));
    }
   } finally {r.close();}
  }
 }
}
