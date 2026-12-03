package it.unimib.datai.nanofaas.modules.k8s.config;
import java.net.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import com.sun.net.httpserver.HttpServer;
public class TimeoutProbe {
 public static void main(String[] args)throws Exception {
  for(String mode:List.of("immediate","delayed-headers","delayed-body","delayed-headers-retry"))run(mode);
 }
 static void run(String mode)throws Exception {
  var count=new AtomicInteger();var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);var executor=Executors.newCachedThreadPool();server.setExecutor(executor);
  server.createContext("/", exchange->{try(exchange){int attempt=count.incrementAndGet();exchange.getRequestBody().readAllBytes();byte[] body="{\"apiVersion\":\"apps/v1\",\"kind\":\"Deployment\",\"metadata\":{\"name\":\"fn-probe\"}}".getBytes(StandardCharsets.UTF_8);if(mode.equals("delayed-headers") || (mode.equals("delayed-headers-retry") && attempt==1))Thread.sleep(800);exchange.getResponseHeaders().add("Content-Type","application/json");exchange.sendResponseHeaders(200,body.length);if(mode.equals("delayed-body")){exchange.getResponseBody().write(body,0,1);exchange.getResponseBody().flush();Thread.sleep(800);exchange.getResponseBody().write(body,1,body.length-1);}else exchange.getResponseBody().write(body);}catch(Exception ignored){}});server.start();
  Path config=Files.createTempFile("timeout-kube-",".yaml");Files.writeString(config,"apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: http://127.0.0.1:"+server.getAddress().getPort()+"/\nusers:\n- name: u\n  user:\n    token: synthetic\ncontexts:\n- name: p\n  context:\n    cluster: c\n    user: u\ncurrent-context: p\n");
  var old=new HashMap<String,String>();Map.of("kubeconfig",config.toString(),"kubernetes.request.timeout","200","kubernetes.request.retry.backoffLimit",mode.equals("delayed-headers-retry")?"1":"0").forEach((k,v)->old.put(k,System.setProperty(k,v)));
  try(var client=new KubernetesClientConfig().kubernetesClient()){
   long start=System.nanoTime();boolean failed=false;try{client.apps().deployments().inNamespace("probe").withName("fn-probe").get();}catch(io.fabric8.kubernetes.client.KubernetesClientException expected){failed=true;}
   long elapsed=TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start);
   if(failed!=mode.equals("delayed-headers") || count.get()!=(mode.equals("delayed-headers-retry")?2:1))throw new AssertionError(mode+" failed="+failed+" count="+count.get());
   System.err.println(mode+" elapsedMs="+elapsed);
   System.out.println("{\"case\":\""+mode+"\",\"failed\":"+failed+",\"requests\":"+count.get()+"}");
  }finally{old.forEach((k,v)->{if(v==null)System.clearProperty(k);else System.setProperty(k,v);});server.stop(0);executor.shutdownNow();executor.awaitTermination(5,TimeUnit.SECONDS);Files.delete(config);}
 }
}
