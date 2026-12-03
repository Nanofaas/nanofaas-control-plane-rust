package it.unimib.datai.nanofaas.modules.k8s.config;
import java.net.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
public class BodyBoundaryProbe {
 public static void main(String[] args) throws Exception {
  for(String mode:List.of("truncated-body","invalid-json"))run(mode);
 }
 static void run(String mode)throws Exception {
  var requests=new CopyOnWriteArrayList<String>();
  var server=new ServerSocket(0,10,InetAddress.getByName("127.0.0.1"));server.setSoTimeout(5000);
  var executor=Executors.newSingleThreadExecutor();
  var fixture=executor.submit(()->{
   try {
    for(int attempt=0;attempt<2;attempt++)try(var s=server.accept()){
     s.setSoTimeout(5000);var in=s.getInputStream();var head=new ByteArrayOutputStream();
     while(!head.toString(StandardCharsets.US_ASCII).endsWith("\r\n\r\n")){int b=in.read();if(b<0)throw new EOFException();head.write(b);if(head.size()>16384)throw new IOException("oversized fixture header");}
     String headers=head.toString(StandardCharsets.US_ASCII);int length=0;
     for(String line:headers.split("\r\n"))if(line.toLowerCase(Locale.ROOT).startsWith("content-length:"))length=Integer.parseInt(line.substring(15).trim());
     byte[] body=in.readNBytes(length);if(body.length!=length)throw new EOFException();requests.add(headers.split("\r\n")[0]+"\n"+new String(body,StandardCharsets.UTF_8));
     if(attempt==0){String bad=mode.equals("truncated-body")?"{":"[]";int declared=mode.equals("truncated-body")?100:bad.length();s.getOutputStream().write(("HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: "+declared+"\r\nConnection: close\r\n\r\n"+bad).getBytes(StandardCharsets.US_ASCII));s.getOutputStream().flush();server.setSoTimeout(1200);continue;}
     String bodyOut="{\"apiVersion\":\"apps/v1\",\"kind\":\"Deployment\",\"metadata\":{\"name\":\"fn-probe\"}}";
     s.getOutputStream().write(("HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: "+bodyOut.length()+"\r\nConnection: close\r\n\r\n"+bodyOut).getBytes(StandardCharsets.US_ASCII));
    }
   }catch(SocketTimeoutException expected){if(requests.size()!=1)throw new RuntimeException(expected);}catch(Exception e){throw new RuntimeException(e);}
  });
  Path config=Files.createTempFile("raw-kube-config-",".yaml");
  Files.writeString(config,"apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: http://127.0.0.1:"+server.getLocalPort()+"/\nusers:\n- name: u\n  user:\n    token: synthetic\ncontexts:\n- name: p\n  context:\n    cluster: c\n    user: u\ncurrent-context: p\n");
  String old=System.setProperty("kubeconfig",config.toString());
  try(var client=new KubernetesClientConfig().kubernetesClient()){
   boolean failed=false;try{client.apps().deployments().inNamespace("probe").resource(new DeploymentBuilder().withNewMetadata().withName("fn-probe").endMetadata().build()).create();}catch(io.fabric8.kubernetes.client.KubernetesClientException expected){failed=true;}
   fixture.get(5,TimeUnit.SECONDS);
   if(!failed||requests.size()!=1)throw new AssertionError("failed="+failed+" requests="+requests.size());
   System.out.println("{\"case\":\""+mode+"\",\"attempts\":1,\"operationFailed\":true}");
  }finally{if(old==null)System.clearProperty("kubeconfig");else System.setProperty("kubeconfig",old);server.close();executor.shutdownNow();executor.awaitTermination(5,TimeUnit.SECONDS);Files.delete(config);}
 }
}
