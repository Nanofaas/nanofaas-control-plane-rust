package it.unimib.datai.nanofaas.controlplane.service;
import it.unimib.datai.nanofaas.controlplane.capacity.*;
import it.unimib.datai.nanofaas.controlplane.scheduler.*;
import it.unimib.datai.nanofaas.controlplane.sync.*;
import it.unimib.datai.nanofaas.controlplane.config.SyncQueueRuntimeDefaults;
import it.unimib.datai.nanofaas.execution.*;
import it.unimib.datai.nanofaas.execution.admission.*;
import it.unimib.datai.nanofaas.modules.syncqueue.SharedQueueSchedulingStrategy;
import org.springframework.beans.factory.ObjectProvider;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/** Original gateway/engine/admission/estimator/capacity; synthetic payload and sink. */
public final class SyncGatewayBoundaryProbe {
 static final Instant NOW=Instant.parse("2026-12-03T00:00:00Z");
 static final class Time extends Clock {
  Instant value=NOW;
  public ZoneId getZone(){return ZoneOffset.UTC;}
  public Clock withZone(ZoneId zone){return this;}
  public Instant instant(){return value;}
 }
 static final class Fixture implements EngineDispatch {
  final Time clock=new Time();
  final FunctionCapacityRegistry capacity=new FunctionCapacityRegistry();
  final PendingWorkStore store;
  final SchedulerEngine engine;
  final EngineSyncQueueGateway gateway;
  int admitted, submitted, expired, removed, dispatchRejected;
  final List<String> reasons=new ArrayList<>();
  final List<FunctionGeneration> dispatchedGenerations=new ArrayList<>();
  Fixture(boolean enabled, boolean filter, int depth, Duration wait, Duration estimate,
          EngineInvocationEnqueuer.AdmissionProfile profile) {
   capacity.register("work",1);
   store=new PendingWorkStore(depth);
   engine=new SchedulerEngine(store,new StrategyRegistry(List.of(new SharedQueueSchedulingStrategy())),
       "shared-queue",this,g -> true,g -> g.equals(capacity.activeGeneration(g.functionName())),clock,System::nanoTime);
   var config=SyncQueueConfigSource.fixed(new SyncQueueRuntimeDefaults(enabled,filter,estimate,wait,7));
   var estimator=new WaitEstimator(Duration.ofSeconds(30),50);
   ObjectProvider<SchedulerEngine> provider=new ObjectProvider<>(){
    @Override public SchedulerEngine getObject(){return engine;}
   };
   gateway=new EngineSyncQueueGateway(config,new SyncQueueAdmissionController(config,depth,estimator),
       estimator,provider,store,capacity,new AtomicLong()::getAndIncrement,profile,
       name -> admitted++, (name,reason) -> reasons.add(reason.name()),clock);
  }
  public DispatchOwnership tryAcquire(SchedulingTicket ticket){return capacity.tryAcquireLease(ticket.generation(),() -> {});}
  public void submit(InvocationTask task){submitted++;dispatchedGenerations.add(task.dispatchLease().generation());task.dispatchLease().release();}
  public void expired(InvocationTask task){expired++;}
  public void removed(InvocationTask task){removed++;}
  public void rejected(InvocationTask task,Throwable failure){dispatchRejected++;}
  String counts(){return "admitted="+admitted+",rejected="+reasons+",pending="+store.pendingCount()+",reserved="+store.reservedCount()+",submitted="+submitted+",expired="+expired;}
 }
 static Fixture fixture(Duration wait){return new Fixture(true,false,10,wait,Duration.ofSeconds(2),EngineInvocationEnqueuer.AdmissionProfile.SYNC_QUEUE);}
 static void out(String label,Object value){System.out.println(label+"\t"+value);}
 static String fresh(Fixture f,String id,int cap){
  try {f.gateway.enqueueOrThrow(new InvocationTask(id,cap));return "accepted";}
  catch(SyncQueueRejectedException ex){return "rejected:"+ex.reason()+":retry="+ex.retryAfterSeconds();}
  catch(RuntimeException ex){return "exception:"+ex.getClass().getSimpleName();}
 }
 public static void main(String[] args){
  for(Duration wait:List.of(Duration.ZERO,Duration.ofNanos(-1))){
   Fixture f=fixture(wait);
   String label=wait.isZero()?"zero-wait":"negative-wait";
   out(label+"-admission",fresh(f,label,10)+";"+f.counts());
   f.engine.tick();out(label+"-tick",f.counts());
  }
  Fixture equality=fixture(Duration.ofSeconds(2));
  out("retry-at-deadline",equality.gateway.enqueue(new InvocationTask("equal",10),NOW.plusSeconds(2))+";"+equality.counts());
  Fixture before=fixture(Duration.ofSeconds(2));
  out("retry-before-deadline",before.gateway.enqueue(new InvocationTask("before",10),NOW.plusSeconds(1))+";"+before.counts());
  before.engine.tick();out("retry-not-yet-ready",before.counts());
  before.clock.value=NOW.plusSeconds(1);before.engine.tick();out("retry-ready",before.counts());
  for(Duration wait:List.of(Duration.ofSeconds(Long.MAX_VALUE),Duration.ofSeconds(Long.MIN_VALUE))){
   Fixture f=fixture(wait);
   out(wait.isNegative()?"negative-deadline-overflow":"positive-deadline-overflow",fresh(f,"overflow",10)+";"+f.counts());
  }
  Fixture depth=new Fixture(true,false,1,Duration.ofSeconds(2),Duration.ofSeconds(2),EngineInvocationEnqueuer.AdmissionProfile.SYNC_QUEUE);
  fresh(depth,"one",10);out("global-depth-full",fresh(depth,"two",10)+";"+depth.counts());
  Fixture claimed=new Fixture(true,false,1,Duration.ofSeconds(2),Duration.ofSeconds(2),EngineInvocationEnqueuer.AdmissionProfile.SYNC_QUEUE);
  fresh(claimed,"claim",10);claimed.store.claim(new TicketId("claim",1));
  out("claimed-still-reserves-capacity",fresh(claimed,"other",10)+";"+claimed.counts());
  Fixture perFunction=fixture(Duration.ofSeconds(2));fresh(perFunction,"one",1);
  out("per-function-depth-full",fresh(perFunction,"two",1)+";"+perFunction.counts());
  for(Duration estimate:List.of(Duration.ZERO,Duration.ofNanos(-1))){
   Fixture f=new Fixture(true,true,10,Duration.ofSeconds(2),estimate,EngineInvocationEnqueuer.AdmissionProfile.SYNC_QUEUE);
   out(estimate.isZero()?"zero-estimated-wait":"negative-estimated-wait",fresh(f,"estimate",10)+";"+f.counts());
  }
  Fixture disabled=new Fixture(false,false,10,Duration.ofSeconds(2),Duration.ofSeconds(2),EngineInvocationEnqueuer.AdmissionProfile.SYNC_QUEUE);
  out("disabled-gateway-enabled",disabled.gateway.enabled());
  out("disabled-direct-gateway-call",fresh(disabled,"disabled",10)+";"+disabled.counts());
  disabled.engine.tick();out("disabled-admitted-work-drains",disabled.counts());
  Fixture profile=new Fixture(true,false,10,Duration.ofSeconds(2),Duration.ofSeconds(2),EngineInvocationEnqueuer.AdmissionProfile.FUNCTION_QUEUE);
  out("function-profile-gateway-enabled",profile.gateway.enabled());
  Fixture absent=fixture(Duration.ofSeconds(2));absent.capacity.remove("work");
  out("absent-generation",fresh(absent,"absent",10)+";"+absent.counts());
  Fixture replaced=fixture(Duration.ofSeconds(2));
  var old=replaced.capacity.activeGeneration("work");
  var task=new InvocationTask("captured-before-replacement",10);
  replaced.capacity.remove("work");replaced.capacity.register("work",1);
  var current=replaced.capacity.activeGeneration("work");
  replaced.gateway.enqueueOrThrow(task);
  var queued=replaced.store.snapshotAll().getFirst().ticket().generation();
  out("fresh-generation-after-replacement","changed="+!old.equals(current)+",ticket-is-current="+queued.equals(current));
  replaced.engine.tick();
  out("fresh-dispatch-after-replacement","lease-is-current="+replaced.dispatchedGenerations.getFirst().equals(current)+";"+replaced.counts());
 }
}
