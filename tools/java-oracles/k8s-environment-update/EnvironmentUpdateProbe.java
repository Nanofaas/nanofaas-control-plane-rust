package it.unimib.datai.nanofaas.modules.k8s.dispatch;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import io.fabric8.kubernetes.client.*;
import io.fabric8.kubernetes.client.impl.KubernetesClientImpl;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import io.fabric8.kubernetes.client.utils.KubernetesSerialization;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.zjsonpatch.JsonPatch;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.modules.k8s.config.KubernetesProperties;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.json.JsonMapper;
public final class EnvironmentUpdateProbe {
 private static final JsonMapper JSON=JsonMapper.builder().build();
 private static final KubernetesSerialization SERIAL=new KubernetesSerialization();
 public static void main(String[] args) throws Exception {
  for(String mode:List.of("missing","unchanged","changed","missing-env","changed-before-edit","patch-failure","patch-conflict")) run(mode);
 }
 private static void run(String mode) throws Exception {
  var oldSpec=SERIAL.unmarshal("{\"name\":\"probe\",\"image\":\"img\",\"timeoutMs\":1000,\"env\":{\"USER\":\"old\"}}",FunctionSpec.class);
  var newSpec=SERIAL.unmarshal("{\"name\":\"probe\",\"image\":\"img\",\"timeoutMs\":2000,\"env\":{\"USER\":\"new\"}}",FunctionSpec.class);
  var properties=new KubernetesProperties("probe","http://callback","Always");
  var builder=new KubernetesDeploymentBuilder(properties);
  Deployment deployment=builder.buildDeployment(mode.equals("unchanged")?newSpec:oldSpec);
  deployment.getSpec().setReplicas(7);
  deployment.getMetadata().setResourceVersion("rv1");
  deployment.getMetadata().setAnnotations(Map.of("external-owner","retained"));
  deployment.getSpec().getTemplate().getSpec().getContainers().add(new ContainerBuilder().withName("sidecar").withImage("sidecar:v1").build());
  if(mode.equals("missing-env")) deployment.getSpec().getTemplate().getSpec().getContainers().getFirst().setEnv(null);
  var current=new AtomicReference<>(JSON.readTree(SERIAL.asJson(deployment)));
  var requests=new CopyOnWriteArrayList<Map<String,Object>>();
  var gets=new AtomicInteger(); var fixtureFailure=new AtomicReference<Throwable>();
  var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
  var executor=Executors.newSingleThreadExecutor(); server.setExecutor(executor);
  server.createContext("/", exchange->{
   try {
    String method=exchange.getRequestMethod(); String path=exchange.getRequestURI().getPath();
    String body=new String(exchange.getRequestBody().readAllBytes(),StandardCharsets.UTF_8);
    var request=new LinkedHashMap<String,Object>();request.put("method",method);request.put("path",path);request.put("contentType",exchange.getRequestHeaders().getFirst("Content-Type"));request.put("body",body.isEmpty()?null:JSON.readTree(body));requests.add(request);
    int code=200;String response;
    if(method.equals("GET")) {
     int count=gets.incrementAndGet();
     if(mode.equals("missing")){code=404;response="{\"kind\":\"Status\",\"apiVersion\":\"v1\",\"status\":\"Failure\",\"reason\":\"NotFound\",\"code\":404}";}
     else {
      if(count==2){
       Deployment fresh=SERIAL.unmarshal(current.get().toString(),Deployment.class);
       fresh.getSpec().setReplicas(9);fresh.getMetadata().setResourceVersion("rv2");
       fresh.getSpec().getTemplate().getSpec().getContainers().get(1).setImage("sidecar:v2");
       if(mode.equals("changed-before-edit")) fresh.getSpec().getTemplate().getSpec().getContainers().getFirst().setEnv(builder.buildEnvVars(newSpec));
       current.set(JSON.readTree(SERIAL.asJson(fresh)));
      }
      response=current.get().toString();
     }
    } else if(method.equals("PATCH")) {
     if(mode.equals("patch-failure")||mode.equals("patch-conflict")){code=mode.equals("patch-conflict")?409:500;response="{\"kind\":\"Status\",\"apiVersion\":\"v1\",\"status\":\"Failure\",\"reason\":\"InternalError\",\"code\":"+code+"}";}
     else {current.set(JsonPatch.apply(JSON.readTree(body),current.get()));response=current.get().toString();}
    } else throw new AssertionError("Unexpected method "+method);
    byte[] bytes=response.getBytes(StandardCharsets.UTF_8);exchange.getResponseHeaders().set("Content-Type","application/json");exchange.sendResponseHeaders(code,bytes.length);exchange.getResponseBody().write(bytes);
   } catch(Throwable failure){fixtureFailure.set(failure);} finally {exchange.close();}
  });
  server.start();
  try {
   Config config=Config.empty();config.setMasterUrl("http://127.0.0.1:"+server.getAddress().getPort()+"/");config.setOauthToken("fake-probe-token");config.setNamespace("probe");config.setRequestRetryBackoffLimit(0);config.setRequestTimeout(3000);config.setConnectionTimeout(3000);
   RuntimeException failure=null;
   try(KubernetesClient client=new KubernetesClientImpl(new JdkHttpClientFactory().newBuilder(config).build(),config)) {
    var manager=new KubernetesResourceManager(new ObjectProvider<KubernetesClient>(){public KubernetesClient getObject(){return client;}},properties);
    try{manager.updatePodEnvironment(newSpec);}catch(RuntimeException e){failure=e;}
   }
   if(fixtureFailure.get()!=null)throw new AssertionError(fixtureFailure.get());
   boolean noPatch=mode.equals("missing")||mode.equals("unchanged");
   if(requests.size()!=(noPatch?1:3))throw new AssertionError(mode+" requests "+requests.size());
   if((failure!=null)!=(mode.equals("patch-failure")||mode.equals("patch-conflict")))throw new AssertionError(mode+" failure "+failure);
   Deployment result=SERIAL.unmarshal(current.get().toString(),Deployment.class);
   if(!noPatch){
    if(result.getSpec().getReplicas()!=9||!result.getSpec().getTemplate().getSpec().getContainers().get(1).getImage().equals("sidecar:v2"))throw new AssertionError("Unrelated fields overwritten");
    if(!mode.equals("patch-failure")&&!mode.equals("patch-conflict")&&!result.getSpec().getTemplate().getSpec().getContainers().getFirst().getEnv().equals(builder.buildEnvVars(newSpec)))throw new AssertionError("Environment differs");
   }
   var output=new LinkedHashMap<String,Object>();output.put("case",mode);output.put("requests",requests);output.put("exception",failure==null?null:failure.getClass().getName());output.put("finalDeployment",current.get());System.out.println(JSON.writeValueAsString(output));
  } finally {server.stop(0);executor.shutdownNow();if(!executor.awaitTermination(5,TimeUnit.SECONDS))throw new AssertionError("executor not closed");}
 }
}
