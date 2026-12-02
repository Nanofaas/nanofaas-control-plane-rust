import it.unimib.datai.nanofaas.execution.admission.*;
import it.unimib.datai.nanofaas.controlplane.config.SyncQueueRuntimeDefaults;
import it.unimib.datai.nanofaas.controlplane.sync.SyncQueueConfigSource;
import java.time.*;
public final class SyncAdmissionRootProbe {
 public static void main(String[] args) {
  var estimator=new WaitEstimator(Duration.ofSeconds(1),1,2);
  estimator.recordDispatch("a",Instant.EPOCH);
  for(boolean admission:new boolean[]{false,true})
   for(Duration limit:new Duration[]{Duration.ZERO,Duration.ofMillis(900),Duration.ofSeconds(1),Duration.ofMillis(1100)}) {
    var defaults=new SyncQueueRuntimeDefaults(true,admission,limit,Duration.ofSeconds(2),2);
    var controller=new SyncQueueAdmissionController(SyncQueueConfigSource.fixed(defaults),2,estimator);
    for(int depth:new int[]{0,1,2}) {
     var result=controller.evaluate("a",depth,Instant.EPOCH);
     System.out.println(admission+"\t"+limit+"\t"+depth+"\t"+result.accepted()+"\t"+result.reason()+"\t"+result.estimatedWaitSeconds());
    }
   }
  for(boolean admission:new boolean[]{false,true}) {
   var defaults=new SyncQueueRuntimeDefaults(false,admission,Duration.ofSeconds(1),Duration.ofSeconds(2),2);
   var controller=new SyncQueueAdmissionController(SyncQueueConfigSource.fixed(defaults),2,estimator);
   var result=controller.evaluate("a",1,Instant.EPOCH);
   System.out.println("module-enabled-false\t"+admission+"\t"+result.accepted()+"\t"+result.reason()+"\t"+result.estimatedWaitSeconds());
  }
 }
}
