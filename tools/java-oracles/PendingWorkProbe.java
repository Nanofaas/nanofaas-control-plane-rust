package it.unimib.datai.nanofaas.execution;
import java.time.Instant;
import java.util.stream.Collectors;
import it.unimib.datai.nanofaas.controlplane.scheduler.*;
import it.unimib.datai.nanofaas.controlplane.capacity.FunctionGeneration;
public class PendingWorkProbe {
  static final Instant NOW = Instant.parse("2026-09-16T10:00:00Z");
  static PendingEntry entry(String id,String fn,long generation,long sequence) {
    return new PendingEntry(new SchedulingTicket(new TicketId(id,1),new FunctionGeneration(fn,generation),sequence,NOW,NOW,null),new InvocationTask(id));
  }
  static String counts(PendingWorkStore s) { return s.reservedCount()+","+s.pendingCount()+","+s.claimedCount()+","+s.submittingCount(); }
  static String ids(java.util.List<PendingEntry> entries) { return entries.stream().map(e->e.ticket().id().executionId()).collect(Collectors.joining(",")); }
  static void out(String name,Object value) { System.out.println(name+"\t"+value); }
  public static void main(String[] args) throws Exception {
    try { new PendingWorkStore(0); out("invalid-capacity","accepted"); } catch (IllegalArgumentException ex) { out("invalid-capacity","rejected"); }
    var s = new PendingWorkStore(1); var a=entry("a","fn",1,0); var b=entry("b","fn",1,1);
    out("offer",s.offer(a)+","+counts(s));
    out("duplicate-preserves-original",s.offer(entry("a","other",2,4))+","+(s.get(a.ticket().id())==a)+","+s.reservedCount("other"));
    out("claim-keeps-reservation",(s.claim(a.ticket().id())==a)+","+counts(s)+","+s.offer(b));
    out("double-claim",s.claim(a.ticket().id())==null);
    s.abort(a.ticket().id());s.abort(a.ticket().id());out("abort",counts(s));
    try { s.commit(a.ticket().id());out("commit-without-claim","accepted"); } catch (IllegalStateException ex) {out("commit-without-claim",counts(s));}
    s.claim(a.ticket().id());out("commit",(s.commit(a.ticket().id())==a)+","+counts(s));
    out("submitting-fences",(s.claim(a.ticket().id())==null)+","+(s.remove(a.ticket().id())==null)+","+s.offer(b)+","+ids(s.snapshotAll()));
    s.finishSubmit(a.ticket().id());s.finishSubmit(a.ticket().id());out("finish-idempotent",counts(s)+","+s.reservedCount("fn"));
    var order=new PendingWorkStore(3);var z=entry("z","same",1,5);var x=entry("a","same",2,5);var low=entry("low","other",1,1);
    order.offer(z);order.offer(x);order.offer(low);
    out("all-insertion",ids(order.snapshotAll()));out("pending-stable-sequence",ids(order.snapshotPending()));
    order.claim(x.ticket().id());order.claim(low.ticket().id());order.commit(low.ticket().id());
    out("pending-excludes-owned",ids(order.snapshotPending())+","+counts(order));
    out("same-name-generations",order.reservedCount("same"));
    out("remove-claimed",(order.remove(x.ticket().id())==x)+","+order.reservedCount("same")+","+counts(order));
    order.remove(z.ticket().id());order.finishSubmit(low.ticket().id());
    var f=PendingWorkStore.class.getDeclaredField("reservedByFunction");f.setAccessible(true);
    out("pruned-names",((java.util.Map<?,?>)f.get(order)).size()+","+counts(order));
    var illegal=new PendingWorkStore(1);illegal.offer(a);illegal.claim(a.ticket().id());illegal.finishSubmit(a.ticket().id());
    out("source-invalid-finish-before-commit",counts(illegal));
  }
}
