package it.unimib.datai.nanofaas.execution;
import it.unimib.datai.nanofaas.common.model.*;
import it.unimib.datai.nanofaas.controlplane.capacity.*;
import it.unimib.datai.nanofaas.controlplane.dispatch.DispatchResult;
import it.unimib.datai.nanofaas.controlplane.execution.*;
import it.unimib.datai.nanofaas.controlplane.scheduler.*;
import it.unimib.datai.nanofaas.controlplane.service.RetryScheduler;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Real AttemptCompletion/record/input/capacity; scheduler throws a real JDK overflow. */
public final class RetryPublicationOverflowProbe {
 public static void main(String[] args) {
  for(long seconds:new long[]{Long.MAX_VALUE,Long.MIN_VALUE}) {
   String label=seconds>0?"positive-overflow":"negative-overflow";
   FunctionCapacityRegistry registry=new FunctionCapacityRegistry();registry.register("work",1);
   InvocationCapacity capacity=new InvocationCapacity(registry,100,100,100,100,3);
   var admission=capacity.reserve("work",1);admission.publish();
   var task=new InvocationTask(label,"work",new FunctionSpec("work",1),new InvocationRequest("input"),null,null,Instant.now(),1,InvocationKind.SYNC);
   ExecutionRecord record=ExecutionRecord.withInputResources(label,task,admission);
   ExecutionStore store=new ExecutionStore();store.put(record);
   PhysicalInput physical=record.openPhysicalInput(task);record.markRunning();record.markColdStart(123);
   AtomicInteger attempts=new AtomicInteger();List<String> exceptions=new ArrayList<>();
   RetryScheduler scheduler=(retry,due,onRejected)->{
    attempts.incrementAndGet();
    try {Instant.parse("2026-12-03T00:00:00Z").plus(Duration.ofSeconds(seconds));}
    catch(RuntimeException failure){exceptions.add(failure.getClass().getSimpleName());throw failure;}
    throw new AssertionError("expected deadline overflow");
   };
   AttemptObserver observer=new AttemptObserver(){
    public void submitted(InvocationTask task){}
    public void retried(InvocationTask task){}
    public void completed(InvocationTask task,DispatchResult result,long queue,long service){}
    public void terminal(InvocationTask task,InvocationResult result,long elapsed){}
   };
   AttemptCompletion completion=new AttemptCompletion(store,scheduler,
       new RetryBackoff(Duration.ofMillis(1),Duration.ofMillis(10),()->0.5),
       new AttemptNotifications(observer,registry));
   var original=new InvocationResult(false,null,new ErrorInfo("ORIGINAL_ERROR","original message"),503,Map.of("x-origin","function"),null);
   completion.complete(label,new DispatchResult(original,true,123L),1);
   var answer=record.completion().join();var snapshot=record.snapshot();
   out(label,"publication","attempts="+attempts+",exceptions="+exceptions);
   out(label,"settled","state="+record.state()+",attempt="+record.task().attempt()+",done="+record.completion().isDone()+",code="+answer.error().code()+",status="+answer.statusCode()+",header="+answer.headers().get("x-origin")+",cold="+snapshot.coldStart()+",init="+snapshot.initDurationMs());
   out(label,"held","logical="+capacity.executionReservedGlobally()+",input="+capacity.inputReservedGlobally()+",settled="+store.settledIds());
   physical.close();
   out(label,"drained","logical="+capacity.executionReservedGlobally()+",input="+capacity.inputReservedGlobally());
  }
 }
 static void out(String scenario,String stage,Object value){System.out.println(scenario+"\t"+stage+"\t"+value);}
}
