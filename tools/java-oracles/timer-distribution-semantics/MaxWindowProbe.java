package it.unimib.datai.nanofaas.controlplane.config;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.*;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.util.concurrent.TimeUnit;
public final class MaxWindowProbe {
 static final class SteeredClock implements Clock {
  long wall;long mono;
  public long wallTime(){return wall;}
  public long monotonicTime(){return mono;}
  void move(long value){mono+=Math.max(0,value-wall)*1000000;wall=value;}
 }
 public static void main(String[] args) {
  for(boolean rollback:new boolean[]{false,true}) {
   var clock=new SteeredClock();var registry=new PrometheusMeterRegistry(PrometheusConfig.DEFAULT,new PrometheusRegistry(),clock);
   try {
    var config=new MetricsProfileConfiguration();registry.config().meterFilter(config.metricsProfileFilter(config.metricsProfile("basic")));
    var timer=Timer.builder("function_latency_ms").tag("function","work").register(registry);
    timer.record(61000,TimeUnit.MILLISECONDS);emit(rollback,"initial",timer);
    clock.move(100000);timer.record(2,TimeUnit.MILLISECONDS);emit(rollback,"record-at-100s",timer);
    if(rollback){clock.move(40000);emit(true,"rollback-to-40s",timer);}
    for(long millis:new long[]{179999,180000,239999,240000}){clock.move(millis);emit(rollback,"wall-ms-"+millis,timer);}
   } finally {registry.close();}
  }
 }
 static void emit(boolean rollback,String stage,Timer timer) {System.out.println(rollback+"\t"+stage+"\tcount="+timer.count()+"\tmaxMs="+timer.max(TimeUnit.MILLISECONDS)+"\tsumMs="+timer.totalTime(TimeUnit.MILLISECONDS));}
}
