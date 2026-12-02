package it.unimib.datai.nanofaas.execution;

import it.unimib.datai.nanofaas.controlplane.scheduler.*;
import it.unimib.datai.nanofaas.modules.asyncqueue.PerFunctionSchedulingStrategy;
import it.unimib.datai.nanofaas.modules.syncqueue.SharedQueueSchedulingStrategy;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import static it.unimib.datai.nanofaas.execution.EnginePassProbe.*;

/** Executes the unchanged Java switch transaction; no worker or HTTP server. */
public final class EngineSwitchProbe {
    static SchedulerEngine engine(PendingWorkStore store, Dispatch dispatch, String strategy, java.util.function.LongSupplier nanos) {
        return new SchedulerEngine(store, new StrategyRegistry(List.of(new PerFunctionSchedulingStrategy(), new SharedQueueSchedulingStrategy())), strategy, dispatch, gen -> true, gen -> true, new Time(), nanos);
    }
    public static void main(String[] args) {
        for (String strategy : List.of("per-function", "shared-queue")) {
            String other = strategy.equals("per-function") ? "shared-queue" : "per-function";
            Fixture f = new Fixture(strategy);
            f.add("later",0,NOW.plusSeconds(1),null); f.add("ready",1,NOW,null);
            f.engine.switchTo(other); out(strategy,"preserves-ready-delayed",f.engine.snapshot().strategy()+";"+f.counts());
            f.engine.tick(); f.clock.value=NOW.plusSeconds(1); f.engine.tick();
            out(strategy,"dispatch-after-switch",String.join(",",f.dispatch.submitted)+";"+f.counts());

            f = new Fixture(strategy); final Fixture race=f; f.add("claim",0,NOW,null);
            var normalAcquire=f.dispatch.acquire;
            f.dispatch.acquire=ticket->{ race.engine.switchTo(other); return normalAcquire.apply(ticket); };
            f.engine.tick(); out(strategy,"switch-invalidates-claim",f.dispatch.submitted.size()+","+f.dispatch.leases.getFirst().isReleased()+";"+f.counts());
            f.dispatch.acquire=normalAcquire; f.engine.tick(); out(strategy,"claim-restored",String.join(",",f.dispatch.submitted)+";"+f.counts());

            f = new Fixture(strategy); final Fixture twice=f; f.add("twice",0,NOW,null); var acquireTwice=f.dispatch.acquire;
            f.dispatch.acquire=ticket->{ twice.engine.switchTo(other); twice.engine.switchTo(strategy); return acquireTwice.apply(ticket); };
            f.engine.tick(); out(strategy,"away-and-back-invalidates",f.dispatch.submitted.size()+","+f.dispatch.leases.getFirst().isReleased()+";"+f.counts());

            f = new Fixture(strategy); final Fixture committed=f; f.add("committed",0,NOW,null);
            f.dispatch.onSubmit=task->{ committed.engine.switchTo(other); committed.add("retry",1,NOW,null); };
            f.engine.tick(); out(strategy,"committed-unaffected",String.join(",",f.dispatch.submitted)+","+f.dispatch.leases.getFirst().isReleased()+";"+f.counts());
            f.dispatch.onSubmit=task->{}; f.engine.tick(); out(strategy,"retry-after-switch",String.join(",",f.dispatch.submitted)+";"+f.counts());

            f = new Fixture(strategy); f.add("valid",0,NOW,null); List<String> observations=new ArrayList<>(); f.engine.setSwitchObserver((name,outcome,nanos)->observations.add(outcome.name()));
            String failure="none"; try { f.engine.switchTo("missing"); } catch (IllegalArgumentException ex) { failure="IllegalArgumentException"; }
            f.engine.tick(); out(strategy,"invalid-target",failure+","+observations.size()+","+f.engine.snapshot().strategy()+";"+String.join(",",f.dispatch.submitted));

            f = new Fixture(strategy); f.add("observer",0,NOW,null); f.engine.setSwitchObserver((name,outcome,nanos)->{ throw new IllegalStateException("observer"); });
            f.engine.switchTo(other); f.engine.tick(); out(strategy,"observer-failure-isolated",f.engine.snapshot().strategy()+";"+String.join(",",f.dispatch.submitted)+";"+f.counts());

            var store=new PendingWorkStore(10002); var dispatch=new Dispatch(); var large=engine(store,dispatch,strategy,()->0L);
            Fixture entries=new Fixture(strategy);
            for(int i=0;i<10001;i++) if(!large.enqueue(entries.entry("cap"+i,i,NOW,null),10002)) throw new AssertionError("admission");
            failure="none"; try { large.switchTo(other); } catch(SchedulerSwitchException ex) { failure=ex.reason().name(); }
            out(strategy,"switch-cap",failure+","+large.snapshot().strategy()+","+store.reservedCount());
            large.switchTo(strategy); out(strategy,"same-strategy-over-cap",large.snapshot().strategy()+","+store.reservedCount());

            store=new PendingWorkStore(4); dispatch=new Dispatch(); AtomicLong nanos=new AtomicLong();
            var timed=engine(store,dispatch,strategy,()->nanos.getAndAdd(50_000_000L));
            timed.enqueue(entries.entry("timed",0,NOW,null),4);
            failure="none"; try { timed.switchTo(other); } catch(SchedulerSwitchException ex) { failure=ex.reason().name(); }
            timed.tick(); out(strategy,"rebuild-timeout-keeps-work",failure+","+timed.snapshot().strategy()+","+String.join(",",dispatch.submitted)+","+store.reservedCount());
        }
    }
}
