package it.unimib.datai.nanofaas.execution;

import it.unimib.datai.nanofaas.controlplane.capacity.*;
import it.unimib.datai.nanofaas.controlplane.scheduler.*;
import it.unimib.datai.nanofaas.modules.asyncqueue.PerFunctionSchedulingStrategy;
import it.unimib.datai.nanofaas.modules.syncqueue.SharedQueueSchedulingStrategy;
import java.time.*;
import java.util.*;
import java.util.function.*;

/** Real engine/store/index execution; inert payload/observation/logging stand-ins. */
public final class EnginePassProbe {
    static final Instant NOW = Instant.parse("2026-12-02T00:00:00Z");
    static final FunctionGeneration GEN = new FunctionGeneration("f", 1);
    static final class Time extends Clock {
        Instant value = NOW;
        public ZoneId getZone() { return ZoneOffset.UTC; }
        public Clock withZone(ZoneId zone) { return this; }
        public Instant instant() { return value; }
    }
    static final class Lease implements DispatchOwnership {
        final FunctionGeneration generation;
        boolean released;
        Lease(FunctionGeneration generation) { this.generation = generation; }
        public FunctionGeneration generation() { return generation; }
        public void release() { released = true; }
        public boolean isReleased() { return released; }
    }
    static final class Dispatch implements EngineDispatch {
        List<String> submitted = new ArrayList<>(), expired = new ArrayList<>(), removed = new ArrayList<>();
        List<Lease> leases = new ArrayList<>();
        Function<SchedulingTicket, DispatchOwnership> acquire = ticket -> {
            Lease lease = new Lease(ticket.generation()); leases.add(lease); return lease;
        };
        Consumer<InvocationTask> onSubmit = task -> {};
        int rejected;
        public DispatchOwnership tryAcquire(SchedulingTicket ticket) { return acquire.apply(ticket); }
        public void submit(InvocationTask task) { onSubmit.accept(task); submitted.add(task.executionId()); }
        public void expired(InvocationTask task) { expired.add(task.executionId()); }
        public void removed(InvocationTask task) { removed.add(task.executionId()); }
        public void rejected(InvocationTask task, Throwable failure) { rejected++; }
    }
    static final class Fixture {
        final Time clock = new Time(); final Dispatch dispatch = new Dispatch();
        final PendingWorkStore store = new PendingWorkStore(256);
        final SchedulerEngine engine;
        Fixture(String strategy) {
            engine = new SchedulerEngine(store, new StrategyRegistry(List.of(
                new PerFunctionSchedulingStrategy(), new SharedQueueSchedulingStrategy())),
                strategy, dispatch, gen -> true, gen -> gen.id() == 1, clock, System::nanoTime);
        }
        PendingEntry entry(String id, long seq, Instant due, Instant deadline) {
            return new PendingEntry(new SchedulingTicket(new TicketId(id, 1), GEN, seq, NOW, due, deadline), new InvocationTask(id));
        }
        void add(String id, long seq, Instant due, Instant deadline) {
            if (!engine.enqueue(entry(id, seq, due, deadline), 256)) throw new AssertionError("admission " + id);
        }
        String counts() { var s = engine.snapshotQueues(); return s.pending()+","+s.claimed()+","+s.submitting()+","+s.delayed()+","+store.reservedCount(); }
    }
    static void out(String strategy, String name, Object value) { System.out.println(strategy+"\t"+name+"\t"+value); }
    public static void main(String[] args) {
        for (String strategy : List.of("per-function", "shared-queue")) {
            Fixture f = new Fixture(strategy);
            f.add("a",0,NOW,null); f.add("b",1,NOW,null); f.engine.tick();
            out(strategy,"one-selection",String.join(",",f.dispatch.submitted)+";"+f.counts());
            out(strategy,"successful-submit-keeps-physical-lease",f.dispatch.leases.getFirst().isReleased());

            f = new Fixture(strategy); f.add("delayed",0,NOW.plusSeconds(1),null); f.add("ready",1,NOW,null);
            f.engine.tick(); out(strategy,"future-not-ready-index",String.join(",",f.dispatch.submitted)+";"+f.counts());
            f.clock.value=NOW.plusSeconds(1); f.engine.tick(); out(strategy,"promoted",String.join(",",f.dispatch.submitted)+";"+f.counts());

            f = new Fixture(strategy); f.add("expires",0,NOW.plusSeconds(1),NOW.plusSeconds(1)); f.clock.value=NOW.plusSeconds(1);
            f.engine.tick(); out(strategy,"expiry-wins-equality",f.dispatch.expired.size()+","+f.dispatch.submitted.size()+";"+f.counts());

            f = new Fixture(strategy); f.add("failed",0,NOW,null);
            f.dispatch.onSubmit = task -> { throw new IllegalStateException("submit failed"); };
            f.engine.tick(); out(strategy,"failed-submit",f.dispatch.rejected+","+f.dispatch.leases.getFirst().isReleased()+";"+f.counts());

            f = new Fixture(strategy); Fixture removed = f; f.add("removed",0,NOW,null);
            f.dispatch.acquire = ticket -> { var lease = new Lease(ticket.generation()); removed.dispatch.leases.add(lease); removed.engine.remove(ticket.id()); return lease; };
            f.engine.tick(); out(strategy,"removed-during-acquire",f.dispatch.removed.size()+","+f.dispatch.submitted.size()+","+f.dispatch.leases.getFirst().isReleased()+";"+f.counts());

            f = new Fixture(strategy); f.add("blocked",0,NOW,null); f.dispatch.acquire = ticket -> null;
            f.engine.tick(); out(strategy,"failed-acquire-retains",f.counts());
            out(strategy,"blocked-idle-ms",f.engine.idleBudgetMs());
            f.engine.removeAllFor("f"); out(strategy,"remove-all",f.dispatch.removed.size()+";"+f.counts());

            f = new Fixture(strategy); f.add("last",0,NOW,null); List<String> drains=new ArrayList<>(); f.engine.addDrainListener(drains::add); f.engine.markDraining("f");
            f.engine.tick(); f.engine.tick(); out(strategy,"drain-once-with-physical-lease-held",String.join(",",drains)+","+f.dispatch.leases.getFirst().isReleased());

            f = new Fixture(strategy); f.add("disposed",0,NOW,null); f.engine.dispose();
            out(strategy,"dispose",f.engine.enqueue(f.entry("late",1,NOW,null),256)+","+f.dispatch.removed.size()+";"+f.counts());

            f = new Fixture(strategy); for(int i=0;i<65;i++) f.add("due"+i,i,NOW,NOW.plusSeconds(1));
            f.clock.value=NOW.plusSeconds(1); f.engine.tick();
            out(strategy,"DIAGNOSTIC-65-due-ready",f.dispatch.expired.size()+","+f.dispatch.submitted.size()+";"+f.counts());

            f = new Fixture(strategy); Fixture crosses = f; f.add("crosses",0,NOW,NOW.plusSeconds(1));
            f.dispatch.acquire = ticket -> { crosses.clock.value=NOW.plusSeconds(1); var lease=new Lease(ticket.generation()); crosses.dispatch.leases.add(lease); return lease; };
            f.engine.tick(); out(strategy,"DIAGNOSTIC-deadline-during-acquire",f.dispatch.expired.size()+","+f.dispatch.submitted.size()+","+f.dispatch.leases.getFirst().isReleased()+";"+f.counts());
        }
    }
}
