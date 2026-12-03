package it.unimib.datai.nanofaas.modules.k8s.deployment;
import it.unimib.datai.nanofaas.modules.k8s.config.KubernetesClientConfig;
import java.net.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public final class EmptyWatchProbe {
 static void require(boolean value,String why){if(!value)throw new AssertionError(why);}
 public static void main(String[] args)throws Exception { run("fast"); run("slow"); run("error"); }
 static void run(String mode)throws Exception {
  boolean fast=mode.equals("fast");
  var server=new ServerSocket(0,10,InetAddress.getByName("127.0.0.1"));server.setSoTimeout(10000);
  var executor=Executors.newSingleThreadExecutor();var lists=new AtomicInteger();var watches=new AtomicInteger();var upgrades=new AtomicInteger();
  var targets=new CopyOnWriteArrayList<String>();var secondWatch=new CountDownLatch(1);
  var fixture=executor.submit(()->{
   try {
    while(watches.get()<2)try(var socket=server.accept()){
     socket.setSoTimeout(10000);var in=socket.getInputStream();var head=new ByteArrayOutputStream();
     while(!head.toString(StandardCharsets.US_ASCII).endsWith("\r\n\r\n")){int b=in.read();if(b<0)throw new EOFException();head.write(b);if(head.size()>16384)throw new IOException("bounded header");}
     String headers=head.toString(StandardCharsets.US_ASCII);String target=headers.split("\r\n")[0];
     require(target.startsWith("GET ")&&target.contains("/endpointslices"),"unexpected request "+target);
     if(headers.toLowerCase(Locale.ROOT).contains("upgrade: websocket")){
      upgrades.incrementAndGet();socket.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));continue;
     }
     targets.add(target);
     if(target.contains("watch=true")){
      int n=watches.incrementAndGet();require(target.contains("resourceVersion="+(fast?n:1)),"watch version must follow latest list: "+target);
      socket.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
      if(n==1){if(mode.equals("slow")){socket.getOutputStream().flush();Thread.sleep(2200);}
       if(mode.equals("error")){String event="{\"type\":\"ERROR\",\"object\":{\"apiVersion\":\"v1\",\"kind\":\"Status\",\"code\":403,\"reason\":\"Forbidden\",\"message\":\"synthetic\"}}\n";String chunk=Integer.toHexString(event.length())+"\r\n"+event+"\r\n";socket.getOutputStream().write(chunk.getBytes(StandardCharsets.US_ASCII));}socket.getOutputStream().write("0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));socket.getOutputStream().flush();}
      else{socket.getOutputStream().flush();secondWatch.countDown();while(in.read()!=-1){} }
     }else{
      int n=lists.incrementAndGet();require(n<=2,"unexpected repeated list");
      String body="{\"apiVersion\":\"discovery.k8s.io/v1\",\"kind\":\"EndpointSliceList\",\"metadata\":{\"resourceVersion\":\""+n+"\"},\"items\":[{\"apiVersion\":\"discovery.k8s.io/v1\",\"kind\":\"EndpointSlice\",\"metadata\":{\"namespace\":\"probe\",\"name\":\"slice-one\",\"resourceVersion\":\""+n+"\",\"labels\":{\"kubernetes.io/service-name\":\"svc\"}},\"addressType\":\"IPv4\",\"endpoints\":[{\"addresses\":[\"10.0.0."+n+"\"]}]}]}";
      byte[] bytes=body.getBytes(StandardCharsets.UTF_8);socket.getOutputStream().write(("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "+bytes.length+"\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));socket.getOutputStream().write(bytes);
     }
    }
   }catch(Exception e){throw new RuntimeException(e);}
  });
  Path config=Files.createTempFile("empty-watch-probe-",".yaml");
  Files.writeString(config,"apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: http://127.0.0.1:"+server.getLocalPort()+"/\nusers:\n- name: u\n  user:\n    token: synthetic\ncontexts:\n- name: p\n  context:\n    cluster: c\n    user: u\ncurrent-context: p\n");
  String old=System.setProperty("kubeconfig",config.toString());
  try(var client=new KubernetesClientConfig().kubernetesClient()){
   try(var watcher=new EndpointSliceWatcher(client,"probe",ignored->{})){
    watcher.start();
    require(secondWatch.await(8,TimeUnit.SECONDS),"second watch not opened; "+targets);
    int expectedLists=fast?2:1;
    require(lists.get()==expectedLists&&watches.get()==2,"empty watch recovery; "+targets);
    String expectedBackend="http://10.0.0."+expectedLists+":8080";
    long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(2);
    while(!watcher.readyBackends("svc").equals(List.of(expectedBackend))&&System.nanoTime()<deadline)Thread.sleep(5);
    require(watcher.readyBackends("svc").equals(List.of(expectedBackend)),"fresh list must replace old backend");
    System.out.println("{\"case\":\""+(fast?"fast-empty-watch-recovery":mode.equals("slow")?"slow-empty-watch-control":"inband-error-watch-control")+"\",\"lists\":"+expectedLists+",\"httpWatches\":2,\"nextResourceVersion\":\""+expectedLists+"\",\"backend\":\""+expectedBackend+"\",\"websocketFallbacks\":"+upgrades.get()+"}");
   }
   fixture.get(3,TimeUnit.SECONDS);
  }finally{if(old==null)System.clearProperty("kubeconfig");else System.setProperty("kubeconfig",old);server.close();executor.shutdownNow();executor.awaitTermination(5,TimeUnit.SECONDS);Files.delete(config);}
 }
}
