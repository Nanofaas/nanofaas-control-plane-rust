import java.util.*;
import java.nio.charset.StandardCharsets;
import org.springframework.core.env.*;
import org.springframework.boot.actuate.endpoint.*;
import org.springframework.boot.actuate.endpoint.web.ExposableWebEndpoint;
import org.springframework.boot.actuate.autoconfigure.endpoint.expose.IncludeExcludeEndpointFilter;
public class ManagementExposureProbe {
 public static void main(String[] args) {
  String key="management.endpoints.web.exposure.include";
  String[] cases={null,""," ",",",",,","health","prometheus","health,prometheus","*","none","info","Health","heALTH","HEALTH","health,","health,,prometheus",",health"," health , prometheus ","health prometheus","health;prometheus","he-alth","he.alth","health.*","**","*,-","-",".","1health","he_alth","\thealth\t","\u00a0health\u00a0","\u001chealth\u001c","\u2003health\u2003","* , info","true","null"};
  for(String value:cases) {
   String label=value==null?"ABSENT":Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
   try {
    var env=new StandardEnvironment();var sources=env.getPropertySources();var names=new ArrayList<String>();sources.forEach(s->names.add(s.getName()));names.forEach(sources::remove);
    sources.addLast(new MapPropertySource("application",Map.of(key,"health,prometheus")));
    if(value!=null)sources.addFirst(new MapPropertySource("override",Map.of(key,value)));
    var filter=new IncludeExcludeEndpointFilter<ExposableWebEndpoint>(ExposableWebEndpoint.class,env,"management.endpoints.web.exposure","health");
    System.out.println(label+"\t"+filter.match(EndpointId.of("health"))+"\t"+filter.match(EndpointId.of("prometheus"))+"\t"+filter.match(EndpointId.of("info")));
   }catch(Exception e){System.out.println(label+"\tERROR\t"+e.getClass().getSimpleName());}
  }
 }
}
