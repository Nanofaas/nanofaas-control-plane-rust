import it.unimib.datai.nanofaas.controlplane.capacity.FunctionGeneration;
import it.unimib.datai.nanofaas.controlplane.scheduler.*;
import it.unimib.datai.nanofaas.modules.asyncqueue.PerFunctionSchedulingStrategy;
import it.unimib.datai.nanofaas.modules.syncqueue.SharedQueueSchedulingStrategy;
import java.time.Instant;
import java.util.ArrayList;

public class SchedulingIndexProbe {
    static final Instant NOW = Instant.EPOCH;
    static SchedulingTicket ticket(String id, String name, long generation, long sequence, long delay) {
        return new SchedulingTicket(new TicketId(id, 1), new FunctionGeneration(name, generation),
                sequence, NOW, NOW.plusSeconds(delay), null);
    }
    static String id(SchedulingTicket ticket) { return ticket == null ? "none" : ticket.id().executionId(); }
    static String drain(SchedulingIndex index) {
        var ids = new ArrayList<String>();
        for (int n=0; n<100; n++) {
            var next = index.select(NOW, g -> true);
            if (next == null) return String.join(",", ids);
            ids.add(id(next)); index.remove(next.id());
        }
        throw new AssertionError("unbounded drain");
    }
    static void out(SchedulingStrategy strategy, String name, String value) {
        System.out.println(strategy.id()+"\t"+name+"\t"+value);
    }
    public static void main(String[] args) {
        for (SchedulingStrategy strategy : new SchedulingStrategy[]{new PerFunctionSchedulingStrategy(), new SharedQueueSchedulingStrategy()}) {
            var index = strategy.newIndex();
            for (int n=1;n<=3;n++) index.add(ticket("a"+n,"a",1,n,0));
            for (int n=1;n<=3;n++) index.add(ticket("b"+n,"b",2,n+3,0));
            out(strategy,"batch-order",drain(index));

            index = strategy.newIndex();
            index.add(ticket("a1","a",1,1,0)); index.add(ticket("b1","b",2,2,0));
            String first = id(index.select(NOW,g->true));
            index.defer(new TicketId("a1",1)); index.advanceScanWindow();
            out(strategy,"pure-selection-and-defer",first+","+id(index.select(NOW,g->true))+",size="+index.size());
            out(strategy,"skip-blocked",id(index.select(NOW,g->!g.functionName().equals("a"))));
            index.remove(new TicketId("absent",1));
            out(strategy,"absent-remove",drain(index));

            index = strategy.newIndex();
            index.add(ticket("a-future","a",1,1,10)); index.add(ticket("a-ready","a",1,2,0));
            index.add(ticket("b-ready","b",2,3,0));
            out(strategy,"future-head",drain(index)+",left="+index.size());

            index = strategy.newIndex();
            index.add(ticket("a-old","a",1,1,10)); index.add(ticket("a-new","a",2,2,0));
            index.add(ticket("b-ready","b",3,3,0));
            out(strategy,"same-name-generations",drain(index)+",left="+index.size());

            index = strategy.newIndex();
            var original = ticket("same","a",1,1,0); index.add(original);
            String duplicate;
            try { index.add(ticket("same","b",2,2,0)); duplicate="accepted"; }
            catch (IllegalArgumentException expected) { duplicate="rejected"; }
            out(strategy,"duplicate-identity",duplicate+",size="+index.size()+",next="+id(index.select(NOW,g->true)));
            index.clear(); index.add(ticket("after-clear","c",3,1,0));
            out(strategy,"clear-reuse",drain(index));

            index = strategy.newIndex();
            for (int n=1;n<=3;n++) index.add(ticket("a"+n,"a",1,n,0));
            index.add(ticket("b1","b",2,4,0));
            index.remove(new TicketId("a3",1));
            out(strategy,"middle-remove-turn",drain(index));
        }
    }
}
