import it.unimib.datai.nanofaas.controlplane.capacity.FunctionGeneration;
import it.unimib.datai.nanofaas.controlplane.scheduler.*;
import it.unimib.datai.nanofaas.modules.asyncqueue.PerFunctionSchedulingStrategy;
import it.unimib.datai.nanofaas.modules.syncqueue.SharedQueueSchedulingStrategy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
public class SchedulingIndexReviewProbe {
 static final Instant NOW=Instant.EPOCH;
 static SchedulingTicket t(String id,int attempt,String name,long generation,long seq,long due,long deadline){
  return new SchedulingTicket(new TicketId(id,attempt),new FunctionGeneration(name,generation),seq,NOW,NOW.plusSeconds(due),NOW.plusSeconds(deadline));
 }
 static String drain(SchedulingIndex i){
  var result=new ArrayList<String>();
  for(int n=0;n<100;n++) { var t=i.select(NOW,g->true);if(t==null)return String.join(",",result);
   String id=t.id().executionId(); result.add((id.equals("\ue000")?"bmp":id.equals("\ud800\udc00")?"supp":id)+"/"+t.id().attempt());i.remove(t.id()); }
  throw new AssertionError();
 }
 public static void main(String[] args){
  for(var s:new SchedulingStrategy[]{new PerFunctionSchedulingStrategy(),new SharedQueueSchedulingStrategy()}){
   var i=s.newIndex(); i.add(t("\ue000",1,"a",1,0,0,30));i.add(t("\ud800\udc00",1,"b",2,0,0,30));
   System.out.println(s.id()+"\tutf16-tie\t"+drain(i));
   i=s.newIndex();i.add(t("same",2,"a",1,0,0,30));i.add(t("same",1,"b",2,0,0,30));
   System.out.println(s.id()+"\tattempt-tie\t"+drain(i));
   i=s.newIndex();i.add(t("expired",1,"a",1,0,0,-1));
   System.out.println(s.id()+"\tdeadline-engine-owned\t"+drain(i));
   i=s.newIndex();i.add(t("future",1,"a",1,0,1,30));i.add(t("ready",1,"b",2,1,0,30));
   var calls=new AtomicInteger(); var got=i.select(NOW,g->{calls.incrementAndGet();return true;});
   System.out.println(s.id()+"\tfuture-predicate-skip\t"+got.id().executionId()+",calls="+calls.get());
  }
 }
}
