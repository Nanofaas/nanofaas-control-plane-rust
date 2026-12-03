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

public final class AuthRefreshProbe {
 private static final JsonMapper JSON=JsonMapper.builder().build();
 private static final String FIRST="Bearer synthetic-first", NEXT="Bearer synthetic-next";
 public static void main(String[] args) throws Exception {
  for(String mode:List.of("inline-kubeconfig-rotation","inline-kubeconfig-endpoint-change","service-account-rotation","repeated-401","forbidden-403","explicit-static-token","basic-auth","malformed-kubeconfig")) run(mode);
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
    boolean accepted=phase.get()==0||(!mode.equals("repeated-401")&&!mode.equals("forbidden-403")&&NEXT.equals(authorization));
    int code=accepted?200:mode.equals("forbidden-403")?403:401;
    String body=accepted?"{\"apiVersion\":\"apps/v1\",\"kind\":\"Deployment\",\"metadata\":{\"name\":\"fn-probe\"}}":"{\"apiVersion\":\"v1\",\"kind\":\"Status\",\"status\":\"Failure\",\"reason\":\"Unauthorized\",\"code\":"+code+"}";
    byte[] bytes=body.getBytes(StandardCharsets.UTF_8);exchange.getResponseHeaders().set("Content-Type","application/json");exchange.sendResponseHeaders(code,bytes.length);exchange.getResponseBody().write(bytes);
   }catch(Throwable failure){fixtureFailure.set(failure);}finally{exchange.close();}
  });
  server.start();String endpoint="http://127.0.0.1:"+server.getAddress().getPort()+"/";
  Files.writeString(file,kubeconfig(endpoint,"synthetic-first"));
  if(mode.equals("service-account-rotation"))Files.delete(file);
  if(mode.equals("malformed-kubeconfig"))Files.writeString(file,"contexts: [invalid yaml");
  var properties=new LinkedHashMap<String,String>();
  properties.put("kubeconfig",file.toString());properties.put("kubernetes.auth.serviceAccount.token",token.toString());properties.put("kubernetes.namespace.path",namespace.toString());properties.put("kubernetes.master",endpoint);properties.put("kubernetes.request.timeout","3000");properties.put("kubernetes.connection.timeout","3000");
  var old=new HashMap<String,String>();properties.forEach((key,value)->old.put(key,System.setProperty(key,value)));
  Integer code=null;String failureClass=null;
  try {
   try(KubernetesClient client=client(mode,endpoint)) {
    client.apps().deployments().inNamespace("probe").withName("fn-probe").get();
    phase.set(1);Files.writeString(token,"synthetic-next");
    Files.writeString(file,kubeconfig(mode.equals("inline-kubeconfig-endpoint-change")?"http://127.0.0.1:1/":endpoint,"synthetic-next"));
    // Service-account refresh must keep using its service-account source.
    if(mode.equals("service-account-rotation"))Files.delete(file);
    if(mode.equals("inline-kubeconfig-endpoint-change"))System.clearProperty("kubernetes.master");
    client.apps().deployments().inNamespace("probe").withName("fn-probe").get();
   }catch(RuntimeException failure){failureClass=failure.getClass().getName();if(failure instanceof KubernetesClientException kube)code=kube.getCode();}
   if(fixtureFailure.get()!=null)throw new AssertionError(fixtureFailure.get());
   List<String> expected=switch(mode){case "explicit-static-token"->List.of("first","first");case "basic-auth"->List.of("basic","basic");case "forbidden-403"->List.of("first","first");case "malformed-kubeconfig"->List.of();default->List.of("first","first","rotated");};
   if(!requests.equals(expected))throw new AssertionError(mode+" requests="+requests);
   boolean success=mode.equals("inline-kubeconfig-rotation")||mode.equals("inline-kubeconfig-endpoint-change")||mode.equals("service-account-rotation");
   if(success!=(failureClass==null))throw new AssertionError(mode+" failure="+failureClass+" code="+code);
   if(!success&&!mode.equals("malformed-kubeconfig")&&!Objects.equals(code,mode.equals("forbidden-403")?403:401))throw new AssertionError("wrong failure code");
   var result=new LinkedHashMap<String,Object>();result.put("case",mode);result.put("presentedCredentials",requests);result.put("errorCode",code);result.put("exception",failureClass);System.out.println(JSON.writeValueAsString(result));
  }finally{
   old.forEach((key,value)->{if(value==null)System.clearProperty(key);else System.setProperty(key,value);});server.stop(0);executor.shutdownNow();if(!executor.awaitTermination(5,TimeUnit.SECONDS))throw new AssertionError("executor did not stop");
   Files.deleteIfExists(file);Files.deleteIfExists(token);Files.deleteIfExists(namespace);Files.delete(dir);
  }
 }
 private static KubernetesClient client(String mode,String endpoint){
  if(!mode.equals("explicit-static-token")&&!mode.equals("basic-auth"))return new KubernetesClientConfig().kubernetesClient();
  Config config=Config.empty();config.setMasterUrl(endpoint);config.setNamespace("probe");config.setRequestRetryBackoffLimit(0);config.setRequestTimeout(3000);config.setConnectionTimeout(3000);
  if(mode.equals("basic-auth")){config.setUsername("synthetic-user");config.setPassword("synthetic-password");}else config.setOauthToken("synthetic-first");
  return new KubernetesClientImpl(new JdkHttpClientFactory().newBuilder(config).build(),config);
 }
}
