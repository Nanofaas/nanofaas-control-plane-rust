package it.unimib.datai.nanofaas.modules.k8s.dispatch;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import io.fabric8.kubernetes.client.*;
import io.fabric8.kubernetes.client.impl.KubernetesClientImpl;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import it.unimib.datai.nanofaas.modules.k8s.config.KubernetesProperties;
import it.unimib.datai.nanofaas.controlplane.deployment.PartialDeprovisionException;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.json.JsonMapper;
public final class ResourceDeletionProbe {
 public static void main(String[] args) throws Exception {
  var requests = new CopyOnWriteArrayList<String>();
  var resources = new ConcurrentHashMap<String, Boolean>();
  resources.put("hpa",true); resources.put("service",true); resources.put("deployment",true);
  var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
  var executor=Executors.newSingleThreadExecutor(); server.setExecutor(executor);
  server.createContext("/", exchange -> {
   String path=exchange.getRequestURI().getPath(); String method=exchange.getRequestMethod();
   requests.add(method+" "+path); exchange.getRequestBody().readAllBytes();
   int code=500;
   if(method.equals("DELETE") && path.contains("/horizontalpodautoscalers/")) {resources.put("hpa",false);code=200;}
   else if(method.equals("DELETE") && path.contains("/services/")) {code=500;}
   else if(method.equals("DELETE") && path.contains("/deployments/")) {resources.put("deployment",false);code=200;}
   String body="{\"kind\":\"Status\",\"apiVersion\":\"v1\",\"status\":\""+(code==200?"Success":"Failure")+"\",\"reason\":\""+(code==200?"Success":"InternalError")+"\",\"message\":\"finite injected failure\",\"code\":"+code+"}";
   byte[] bytes=body.getBytes(StandardCharsets.UTF_8);exchange.getResponseHeaders().set("Content-Type","application/json");exchange.sendResponseHeaders(code,bytes.length);exchange.getResponseBody().write(bytes);exchange.close();
  });
  server.start();
  try {
   Config config=Config.empty();config.setMasterUrl("http://127.0.0.1:"+server.getAddress().getPort()+"/");config.setOauthToken("fake-probe-token");config.setNamespace("probe");config.setRequestRetryBackoffLimit(0);config.setRequestTimeout(3000);config.setConnectionTimeout(3000);
   try(KubernetesClient client=new KubernetesClientImpl(new JdkHttpClientFactory().newBuilder(config).build(),config)) {
    var manager=new KubernetesResourceManager(new ObjectProvider<KubernetesClient>() {public KubernetesClient getObject(){return client;}},new KubernetesProperties("probe","http://callback","Always"));
    RuntimeException failure=null;try {manager.deprovision("probe");}catch(RuntimeException e){failure=e;}
    var result=new LinkedHashMap<String,Object>();result.put("requests",requests);result.put("resourcesRemaining",new TreeMap<>(resources));result.put("exception",failure==null?null:failure.getClass().getName());result.put("partialException",failure instanceof PartialDeprovisionException);
    System.out.println(JsonMapper.builder().build().writeValueAsString(result));
    if(failure==null || failure instanceof PartialDeprovisionException || resources.get("hpa") || !resources.get("service") || !resources.get("deployment") || requests.size()!=2)throw new AssertionError("Expected partial deletion without partial outcome");
   }
  } finally {server.stop(0);executor.shutdownNow();if(!executor.awaitTermination(5,TimeUnit.SECONDS))throw new AssertionError("fixture executor not closed");}
 }
}
