package it.unimib.datai.nanofaas.gradle;
import java.nio.file.*;
import java.util.*;
import org.yaml.snakeyaml.Yaml;
public class OpenApiProbe {
 @SuppressWarnings("unchecked")
 public static void main(String[] args) throws Exception {
  Path root=Path.of(args[0]);
  for(String name: Files.readAllLines(root.resolve("cases.txt"))) {
   Path dir=root.resolve(name);Map<String,Path> fragments=new LinkedHashMap<>();
   try(var paths=Files.list(dir)) {paths.filter(p->p.getFileName().toString().endsWith(".json")&&!p.getFileName().toString().equals("core.json")).sorted().forEach(p->fragments.put(p.getFileName().toString(),p));}
   try {
    Path result=dir.resolve("out.yaml");OpenApiComposer.compose(dir.resolve("core.json"),fragments,result);
    Map<String,Object> doc=new Yaml().load(Files.readString(result));
    Map<String,Object> methods=(Map<String,Object>)((Map<?,?>)doc.get("paths")).get("/fn:enqueue");
    Map<String,Object> responses=(Map<String,Object>)((Map<?,?>)methods.get("post")).get("responses");
    Map<?,?> schemas=(Map<?,?>)((Map<?,?>)doc.get("components")).get("schemas");
    System.out.println(name+"\tOK\tresponses="+responses.keySet()+"; methods="+methods.keySet()+"; schemas="+schemas.keySet());
   } catch(IllegalArgumentException error) {System.out.println(name+"\tREJECTED\t"+error.getMessage());}
  }
 }
}