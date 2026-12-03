package it.unimib.datai.nanofaas.execution;
import it.unimib.datai.nanofaas.common.model.*;
import it.unimib.datai.nanofaas.controlplane.capacity.*;
import it.unimib.datai.nanofaas.controlplane.dispatch.DispatchResult;
import it.unimib.datai.nanofaas.controlplane.execution.*;
import it.unimib.datai.nanofaas.controlplane.scheduler.*;
import it.unimib.datai.nanofaas.controlplane.service.RetryScheduler;
import java.time.*;
import java.util.*;

/** Actual AttemptCompletion notifications; scheduler and store are explicit fixtures. */
public final class RetryObserverProbe {
 public static void main(String[] args) {
  for(String scenario:List.of("accepted","refused","throws","replacement","retain-failure","throwing-observer")) run(scenario);
 }
 static String marker(long value) {
  return value==AttemptObserver.NO_ATTEMPT?"NO_ATTEMPT":value==AttemptObserver.NOT_MEASURABLE?"NOT_MEASURABLE":"MEASURED";
 }
 static void run(String scenario) {
  FunctionCapacityRegistry registry=new FunctionCapacityRegistry();registry.register("work",1);
  InvocationCapacity capacity=new InvocationCapacity(registry,100,100,100,100,scenario.equals("retain-failure")?2:3);
  var admission=capacity.reserve("work",1);admission.publish();
  var task=new InvocationTask(scenario,"work",new FunctionSpec("work",1),new InvocationRequest("input"),null,null,Instant.now(),1,InvocationKind.SYNC);
  ExecutionRecord record=ExecutionRecord.withInputResources(scenario,task,admission);
  ExecutionStore store=new ExecutionStore();store.put(record);
  PhysicalInput physical=record.openPhysicalInput(task);record.markRunning();
  List<String> events=new ArrayList<>();List<InvocationTask> published=new ArrayList<>();
  if(scenario.equals("replacement")){registry.remove("work");registry.register("work",1);}
  RetryScheduler scheduler=(retry,due,onRejected)->{
   events.add("publish:"+retry.attempt());published.add(retry);
   if(scenario.equals("throws"))throw new ArithmeticException("fixture publication overflow");
   return scenario.equals("accepted")||scenario.equals("throwing-observer");
  };
  AttemptObserver observer=new AttemptObserver(){
   public void submitted(InvocationTask task){events.add("submitted:"+task.attempt());}
   public void retried(InvocationTask task){events.add("retried:"+task.attempt());if(scenario.equals("throwing-observer"))throw new IllegalStateException("fixture observer failure");}
   public void completed(InvocationTask task,DispatchResult result,long queue,long service){events.add("completed:"+task.attempt()+":"+result.result().success()+":"+marker(queue)+":"+marker(service)+":cold="+result.coldStart());}
   public void terminal(InvocationTask task,InvocationResult result,long elapsed){events.add("terminal");}
  };
  AttemptCompletion completion=new AttemptCompletion(store,scheduler,new RetryBackoff(Duration.ofMillis(1),Duration.ofMillis(10),()->0.5),new AttemptNotifications(observer,registry));
  String thrown="none";
  try {completion.complete(scenario,DispatchResult.warm(InvocationResult.error("ORIGINAL_ERROR","original")),1);}
  catch(RuntimeException failure){thrown=failure.getClass().getSimpleName();}
  out(scenario,"after-failure","events="+events+",exception="+thrown+",state="+record.state()+",attempt="+record.task().attempt()+",done="+record.completion().isDone());
  if(scenario.equals("accepted")||scenario.equals("throwing-observer")) {
   completion.complete(scenario,DispatchResult.warm(InvocationResult.success("callback")),2);
   completion.complete(scenario,DispatchResult.warm(InvocationResult.success("duplicate")),2);
   out(scenario,"callback-before-dispatch","events="+events+",state="+record.state()+",answer="+record.completion().join().output());
  }
  // Fixture-only cleanup after observations; never reported as a source event.
  for(var queued:published)queued.releaseQueuedInput();
  if(!record.isTerminal())record.markError(new ErrorInfo("CLEANUP","fixture cleanup"),null,null);
  store.settle(record);physical.close();
  out(scenario,"drained","logical="+capacity.executionReservedGlobally()+",input="+capacity.inputReservedGlobally());
 }
 static void out(String scenario,String stage,Object value){System.out.println(scenario+"\t"+stage+"\t"+value);}
}
