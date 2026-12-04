import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.utils.Serialization;
public class ExecParsingProbe {
 public static void main(String[] args) {
  for(String input:args) {
   try { Config.ExecCredential e=Serialization.unmarshal(input,Config.ExecCredential.class);
    System.out.println("accepted:"+(e==null?"null":e.apiVersion+":"+e.kind+":"+(e.status==null?"null":e.status.token)));
   } catch(Exception e) {System.out.println("rejected:"+e.getClass().getSimpleName());}
  }
 }
}