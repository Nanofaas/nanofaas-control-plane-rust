package it.unimib.datai.nanofaas.controlplane.registry;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.lang.reflect.Proxy;
import jakarta.validation.Validator;
import tools.jackson.databind.json.JsonMapper;
import it.unimib.datai.nanofaas.common.model.*;
public class PendingRemovalReloadProbe {
 public static void main(String[] args) throws Exception {
  var mapper=JsonMapper.builder().build();
  Validator validator=(Validator)Proxy.newProxyInstance(Validator.class.getClassLoader(),new Class<?>[]{Validator.class},(p,m,a)->{
   if(m.getName().equals("validate")) return Set.of();
   throw new UnsupportedOperationException(m.getName());
  });
  Path path=Path.of(args[0]);
  var properties=new FunctionCatalogProperties(path,Duration.ofSeconds(30));
  var catalog=new FunctionCatalog(properties,mapper,validator);
  var spec=mapper.readValue("{\"name\":\"echo\",\"image\":\"img\",\"executionMode\":\"DEPLOYMENT\"}",FunctionSpec.class);
  var record=new RegisteredFunction(spec,new DeploymentMetadata(ExecutionMode.DEPLOYMENT,ExecutionMode.DEPLOYMENT,"k8s",null,null,Map.of("namespace","probe","deployment","fn-echo","service","fn-echo")));
  var registry=new FunctionRegistry(catalog);
  registry.put(record);
  byte[] before=Files.readAllBytes(path);
  var detached=registry.detach("echo");
  registry.restoreDetachedPendingRemoval(detached,List.of("Service/probe/fn-echo"));
  registry.persistCurrentSnapshot();
  boolean throwsPending=false;
  try {registry.applicationState().requireAvailable("echo");}catch(FunctionRemovalPendingException expected){throwsPending=true;}
  var reloaded=new FunctionRegistry(new FunctionCatalog(properties,mapper,validator));
  var observations=new TreeMap<String,Object>();
  observations.put("beforeUnavailable",registry.applicationState().isUnavailable("echo"));
  observations.put("beforeThrowsRemovalPending",throwsPending);
  observations.put("catalogUnchanged",Arrays.equals(before,Files.readAllBytes(path)));
  observations.put("afterUnavailable",reloaded.applicationState().isUnavailable("echo"));
  observations.put("reloadedRecoveryCount",reloaded.listRegisteredForRecovery().size());
  observations.put("reloadedPublic",reloaded.getRegistered("echo").isPresent());
  observations.put("backend",reloaded.listRegisteredForRecovery().iterator().next().deploymentMetadata().deploymentBackend());
  System.out.println(mapper.writeValueAsString(observations));
 }
}
