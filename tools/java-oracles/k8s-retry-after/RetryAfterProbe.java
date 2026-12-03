package it.unimib.datai.nanofaas.modules.k8s.config;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import tools.jackson.databind.json.JsonMapper;

public final class RetryAfterProbe {
 private static final JsonMapper JSON=JsonMapper.builder().build();
 public static void main(String[] args) throws Exception {
  for(String mode:List.of("retry-after-a","retry-after-b","retry-after-c")) run(mode);
 }
 private static void run(String mode) throws Exception {
  Path dir=Files.createTempDirectory("nanofaas-management-retry-");Path file=dir.resolve("config");
  var requests=new CopyOnWriteArrayList<Map<String,Object>>();var count=new AtomicInteger();var firstNanos=new AtomicLong();var retryDelayNanos=new AtomicLong();var fixtureFailure=new AtomicReference<Throwable>();
  var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);var executor=Executors.newSingleThreadExecutor();server.setExecutor(executor);
  server.createContext("/", exchange->{
   try {
    var request=new LinkedHashMap<String,Object>();request.put("method",exchange.getRequestMethod());request.put("path",exchange.getRequestURI().getPath());request.put("body",JSON.readTree(new String(exchange.getRequestBody().readAllBytes(),StandardCharsets.UTF_8)));requests.add(request);
    int attempt=count.incrementAndGet();if(attempt==1)firstNanos.set(System.nanoTime());else retryDelayNanos.set(System.nanoTime()-firstNanos.get());
    if(attempt==1&&mode.equals("post-connection-close"))return;
    int code=attempt==1?429:201;if(attempt==1)exchange.getResponseHeaders().set("Retry-After","5");
    String response=code==201?"{\"apiVersion\":\"apps/v1\",\"kind\":\"Deployment\",\"metadata\":{\"name\":\"fn-probe\"}}":"{\"apiVersion\":\"v1\",\"kind\":\"Status\",\"status\":\"Failure\",\"reason\":\"SyntheticFailure\",\"code\":"+code+"}";
    byte[] bytes=response.getBytes(StandardCharsets.UTF_8);exchange.getResponseHeaders().set("Content-Type","application/json");exchange.sendResponseHeaders(code,bytes.length);exchange.getResponseBody().write(bytes);
   }catch(Throwable failure){fixtureFailure.set(failure);}finally{exchange.close();}
  });
  server.start();String endpoint="http://127.0.0.1:"+server.getAddress().getPort()+"/";
  Files.writeString(file,"apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: "+endpoint+"\nusers:\n- name: u\n  user:\n    token: synthetic-token\ncontexts:\n- name: probe\n  context:\n    cluster: c\n    user: u\n    namespace: probe\ncurrent-context: probe\n");
  String old=System.setProperty("kubeconfig",file.toString());
  try(KubernetesClient client=new KubernetesClientConfig().kubernetesClient()){
   int limit=client.getConfiguration().getRequestRetryBackoffLimit(), interval=client.getConfiguration().getRequestRetryBackoffInterval();
   var deployment=new DeploymentBuilder().withNewMetadata().withName("fn-probe").endMetadata().build();
   client.apps().deployments().inNamespace("probe").resource(deployment).create();
   if(fixtureFailure.get()!=null)throw new AssertionError(fixtureFailure.get());
   if(requests.size()!=2||!requests.get(0).equals(requests.get(1))||!requests.get(0).get("method").equals("POST"))throw new AssertionError(mode+" "+requests);
   long delayMs=TimeUnit.NANOSECONDS.toMillis(retryDelayNanos.get());System.err.println(mode+" retryDelayMs="+delayMs);if(delayMs>=2000)throw new AssertionError("did not reproduce ignored Retry-After: "+delayMs);var result=new LinkedHashMap<String,Object>();result.put("retryAfterSeconds",5);result.put("observedDelayUnder2Seconds",true);result.put("case",mode);result.put("defaultBackoffLimit",limit);result.put("defaultBackoffIntervalMs",interval);result.put("requests",requests);System.out.println(JSON.writeValueAsString(result));
  }finally{
   if(old==null)System.clearProperty("kubeconfig");else System.setProperty("kubeconfig",old);
   server.stop(0);executor.shutdownNow();if(!executor.awaitTermination(5,TimeUnit.SECONDS))throw new AssertionError("executor did not stop");Files.delete(file);Files.delete(dir);
  }
 }
}
