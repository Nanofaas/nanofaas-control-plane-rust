package it.unimib.datai.nanofaas.modules.k8s.config;
import java.net.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
public class RawTransportProbe {
 public static void main(String[] args) throws Exception {
  for(String mode:List.of("malformed-response","connection-reset"))run(mode);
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
     if(attempt==0){if(mode.equals("connection-reset"))s.setSoLinger(true,0);else{s.getOutputStream().write("THIS IS NOT HTTP\r\n\r\n".getBytes(StandardCharsets.US_ASCII));s.getOutputStream().flush();}continue;}
     String bodyOut="{\"apiVersion\":\"apps/v1\",\"kind\":\"Deployment\",\"metadata\":{\"name\":\"fn-probe\"}}";
     s.getOutputStream().write(("HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: "+bodyOut.length()+"\r\nConnection: close\r\n\r\n"+bodyOut).getBytes(StandardCharsets.US_ASCII));
    }
   }catch(Exception e){throw new RuntimeException(e);}
  });
  Path config=Files.createTempFile("raw-kube-config-",".yaml");
  Files.writeString(config,"apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: http://127.0.0.1:"+server.getLocalPort()+"/\nusers:\n- name: u\n  user:\n    token: synthetic\ncontexts:\n- name: p\n  context:\n    cluster: c\n    user: u\ncurrent-context: p\n");
  String old=System.setProperty("kubeconfig",config.toString());
  try(var client=new KubernetesClientConfig().kubernetesClient()){
   client.apps().deployments().inNamespace("probe").resource(new DeploymentBuilder().withNewMetadata().withName("fn-probe").endMetadata().build()).create();
   fixture.get(5,TimeUnit.SECONDS);
   if(requests.size()!=2||!requests.get(0).equals(requests.get(1)))throw new AssertionError(requests);
   System.out.println("{\"case\":\""+mode+"\",\"attempts\":2,\"identicalPost\":true}");
  }finally{if(old==null)System.clearProperty("kubeconfig");else System.setProperty("kubeconfig",old);server.close();executor.shutdownNow();executor.awaitTermination(5,TimeUnit.SECONDS);Files.delete(config);}
 }
}
