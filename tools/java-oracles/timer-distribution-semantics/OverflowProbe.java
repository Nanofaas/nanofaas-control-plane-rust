package it.unimib.datai.nanofaas.controlplane.config;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.*;
import java.util.concurrent.TimeUnit;
public final class OverflowProbe {
 public static void main(String[] args) {
  var registry=new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
  try {
   var config=new MetricsProfileConfiguration();registry.config().meterFilter(config.metricsProfileFilter(config.metricsProfile("soak")));
   var timer=Timer.builder("function_init_duration_ms").tag("function","work").register(registry);
   timer.record(Long.MAX_VALUE,TimeUnit.MILLISECONDS);emit("large",timer,registry);
   timer.record(1,TimeUnit.MILLISECONDS);emit("plus-one-ms",timer,registry);
  } finally {registry.close();}
 }
 static void emit(String stage,Timer timer,PrometheusMeterRegistry registry) {
  System.out.println(stage+"\tcount="+timer.count()+"\tsumSeconds="+timer.totalTime(TimeUnit.SECONDS));
  try {registry.scrape();System.out.println(stage+"\tscrape=ok");}
  catch(RuntimeException failure){System.out.println(stage+"\tscrape="+failure.getClass().getName()+":"+failure.getMessage());}
 }
}
