package it.unimib.datai.nanofaas.controlplane.capacity;
import java.util.concurrent.atomic.AtomicInteger;
public class CapacityStateProbe {
  static void out(String name, Object value) { System.out.println(name+"\t"+value); }
  public static void main(String[] args) {
    var life = new GenerationLifecycle();
    out("initial",life.phase()+","+life.retained());
    out("ceiling-zero",life.retainIfBelow(0));
    out("ceiling-one",life.retainIfBelow(1)+","+life.retainIfBelow(1)+","+life.retained());
    out("retire-held",life.retire()+","+life.phase()+","+life.retain());
    out("last-release",life.release()+","+life.phase()+","+life.retained());
    out("duplicate-close",life.release()+","+life.retire());
    var empty = new GenerationLifecycle();
    out("retire-empty",empty.retire()+","+empty.phase()+","+empty.retire());
    var closes = new AtomicInteger();
    var state = new FunctionCapacityState(new FunctionGeneration("a",1),0,closes::incrementAndGet);
    out("normalize-zero",state.configuredConcurrency()+","+state.effectiveConcurrency());
    state.concurrency(4); state.setEffectiveConcurrency(2); state.concurrency(8);
    out("raise-throttled",state.configuredConcurrency()+","+state.effectiveConcurrency());
    state.concurrency(1);
    out("lower-ceiling",state.configuredConcurrency()+","+state.effectiveConcurrency());
    state.concurrency(3);
    out("raise-unthrottled",state.configuredConcurrency()+","+state.effectiveConcurrency());
    state.setEffectiveConcurrency(-1);
    out("negative-effective",state.effectiveConcurrency()+","+state.tryAcquireSlot());
    state.setEffectiveConcurrency(99);
    out("clamp-effective",state.effectiveConcurrency());
    out("acquire-and-pause",state.tryAcquireSlot()+","+state.tryPauseDispatchIfIdle());
    state.releaseSlot();
    out("pause-idle",state.tryPauseDispatchIfIdle()+","+state.canDispatch()+","+state.tryAcquireSlot());
    state.resumeDispatch(); state.setReplicaDispatchPaused(true);
    out("replica-pause",state.canDispatch()+","+state.tryAcquireSlot());
    state.setReplicaDispatchPaused(false); state.tryAcquireSlot(); state.deactivate();
    out("state-retiring",state.phase()+","+state.inFlight()+","+state.canDispatch()+","+closes.get());
    state.releaseSlot(); state.releaseSlot(); state.deactivate();
    out("state-drained-once",state.phase()+","+state.inFlight()+","+closes.get());
  }
}
