package it.unimib.datai.nanofaas.controlplane.config;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.*;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.util.concurrent.TimeUnit;
public final class TimerSemanticsProbe {
 public static void main(String[] args) {
  for(String profile:new String[]{"basic","advanced","soak"}) {
   MockClock clock=new MockClock();
   PrometheusMeterRegistry registry=new PrometheusMeterRegistry(PrometheusConfig.DEFAULT,new PrometheusRegistry(),clock);
   try {
    var config=new MetricsProfileConfiguration();registry.config().meterFilter(config.metricsProfileFilter(config.metricsProfile(profile)));
    Timer timer=Timer.builder("function_latency_ms").tag("function","work").register(registry);
    emit(profile,"zero",registry);
    timer.record(-1,TimeUnit.NANOSECONDS);emit(profile,"negative",registry);
    for(long ns:new long[]{0,1,999999,1000000,2000000,60000000000L,61000000000L})timer.record(ns,TimeUnit.NANOSECONDS);
    emit(profile,"recorded",registry);
    for(int second:new int[]{59,60,119,120,179,180,181}) {
     clock.addSeconds(second-clock.wallTime()/1000);emit(profile,"second-"+second,registry);
    }
    timer.record(2,TimeUnit.MILLISECONDS);emit(profile,"after-window",registry);
   } finally {registry.close();}
  }
 }
 static void emit(String profile,String phase,PrometheusMeterRegistry registry) {
  registry.scrape().lines().filter(s->s.startsWith("function_latency_ms")||s.startsWith("# TYPE function_latency_ms")).sorted().forEach(s->System.out.println(profile+"\t"+phase+"\t"+s));
 }
}
