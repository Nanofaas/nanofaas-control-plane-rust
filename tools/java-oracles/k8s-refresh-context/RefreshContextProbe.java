package it.unimib.datai.nanofaas.modules.k8s.config;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.impl.KubernetesClientImpl;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import tools.jackson.databind.json.JsonMapper;

public final class RefreshContextProbe {
 private static final JsonMapper JSON=JsonMapper.builder().build();
 private static final String FIRST="Bearer synthetic-first", NEXT="Bearer synthetic-next";
 public static void main(String[] args) throws Exception {
  for(String mode:List.of("current-context-change","missing-cluster-refresh","unreadable-tls-files-refresh")) run(mode);
 }
 private static String kubeconfig(String endpoint,String token) {
  return "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: "+endpoint+"\nusers:\n- name: u\n  user:\n    token: "+token+"\ncontexts:\n- name: probe\n  context:\n    cluster: c\n    user: u\n    namespace: probe\ncurrent-context: probe\n";
 }
 private static void run(String mode) throws Exception {
  Path dir=Files.createTempDirectory("nanofaas-auth-probe-");
  Path file=dir.resolve("config"),token=dir.resolve("token"),namespace=dir.resolve("namespace");
  Files.writeString(token,"synthetic-first");Files.writeString(namespace,"probe");
  var requests=new CopyOnWriteArrayList<String>();var phase=new AtomicInteger();var fixtureFailure=new AtomicReference<Throwable>();
  var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
  var executor=Executors.newSingleThreadExecutor();server.setExecutor(executor);
  server.createContext("/", exchange->{
   try {
    String authorization=exchange.getRequestHeaders().getFirst("Authorization");
    String label=FIRST.equals(authorization)?"first":NEXT.equals(authorization)?"rotated":authorization!=null&&authorization.startsWith("Basic ")?"basic":"other";
    requests.add(label);
    boolean accepted=phase.get()==0||NEXT.equals(authorization);
    int code=accepted?200:401;
    String body=accepted?"{\"apiVersion\":\"apps/v1\",\"kind\":\"Deployment\",\"metadata\":{\"name\":\"fn-probe\"}}":"{\"apiVersion\":\"v1\",\"kind\":\"Status\",\"status\":\"Failure\",\"reason\":\"Unauthorized\",\"code\":"+code+"}";
    byte[] bytes=body.getBytes(StandardCharsets.UTF_8);exchange.getResponseHeaders().set("Content-Type","application/json");exchange.sendResponseHeaders(code,bytes.length);exchange.getResponseBody().write(bytes);
   }catch(Throwable failure){fixtureFailure.set(failure);}finally{exchange.close();}
  });
  server.start();String endpoint="http://127.0.0.1:"+server.getAddress().getPort()+"/";
  Files.writeString(file,kubeconfig(endpoint,"synthetic-first"));
  
  var properties=new LinkedHashMap<String,String>();
  properties.put("kubernetes.auth.tryServiceAccount","false");properties.put("kubeconfig",file.toString());properties.put("kubernetes.auth.serviceAccount.token",token.toString());properties.put("kubenamespace",namespace.toString());properties.put("kubernetes.master",endpoint);properties.put("kubernetes.request.timeout","3000");properties.put("kubernetes.connection.timeout","3000");
  var old=new HashMap<String,String>();properties.forEach((key,value)->old.put(key,System.setProperty(key,value)));
  Integer code=null;String failureClass=null;
  try {
   try(KubernetesClient client=new KubernetesClientConfig().kubernetesClient()) {
    client.apps().deployments().inNamespace("probe").withName("fn-probe").get();
    phase.set(1);Files.writeString(token,"synthetic-next");
    Files.writeString(file,kubeconfig(endpoint,"synthetic-next"));
    String refreshed=kubeconfig(endpoint,"synthetic-next");
    switch(mode) {
     case "current-context-change" -> refreshed=refreshed
       .replace("contexts:\n", "- name: other-user\n  user:\n    token: synthetic-wrong\ncontexts:\n")
       .replace("current-context: probe\n", "- name: other\n  context:\n    cluster: c\n    user: other-user\ncurrent-context: other\n");
     case "missing-cluster-refresh" -> refreshed=refreshed
       .replace("clusters:\n- name: c\n  cluster:\n    server: "+endpoint+"\n", "clusters: []\n");
     case "unreadable-tls-files-refresh" -> refreshed=refreshed
       .replace("    server: "+endpoint+"\n", "    server: "+endpoint+"\n    certificate-authority: "+dir.resolve("missing-ca")+"\n")
       .replace("    token: synthetic-next\n", "    token: synthetic-next\n    client-certificate: "+dir.resolve("missing-cert")+"\n    client-key: "+dir.resolve("missing-key")+"\n");
     default -> throw new IllegalArgumentException(mode);
    }
    Files.writeString(file,refreshed);
    client.apps().deployments().inNamespace("probe").withName("fn-probe").get();
   }catch(RuntimeException failure){failureClass=failure.getClass().getName();if(failure instanceof KubernetesClientException kube)code=kube.getCode();}
   if(fixtureFailure.get()!=null)throw new AssertionError(fixtureFailure.get());
   List<String> expected=List.of("first","first","rotated");
   if(!requests.equals(expected))throw new AssertionError(mode+" requests="+requests);
   if(failureClass!=null)throw new AssertionError(mode+" failure="+failureClass+" code="+code);
   var result=new LinkedHashMap<String,Object>();result.put("case",mode);result.put("presentedCredentials",requests);result.put("errorCode",code);result.put("exception",failureClass);System.out.println(JSON.writeValueAsString(result));
  }finally{
   old.forEach((key,value)->{if(value==null)System.clearProperty(key);else System.setProperty(key,value);});server.stop(0);executor.shutdownNow();if(!executor.awaitTermination(5,TimeUnit.SECONDS))throw new AssertionError("executor did not stop");
   Files.deleteIfExists(file);Files.deleteIfExists(token);Files.deleteIfExists(namespace);Files.delete(dir);
  }
 }
}
