package it.unimib.datai.nanofaas.modules.k8s.config;
import java.nio.file.*;
import java.util.*;
import tools.jackson.databind.json.JsonMapper;

public final class KubeconfigSelectionProbe {
 static String config(String label,String current) {
  return "apiVersion: v1\nkind: Config\nclusters:\n- name: c-"+label+"\n  cluster:\n    server: http://127.0.0.1:1/\nusers:\n- name: u-"+label+"\n  user:\n    token: synthetic-"+label+"\ncontexts:\n- name: ctx-"+label+"\n  context:\n    cluster: c-"+label+"\n    user: u-"+label+"\n    namespace: ns-"+label+"\ncurrent-context: "+current+"\n";
 }
 public static void main(String[] args)throws Exception {
  for(String mode:List.of("valid-kubeconfig","missing-file","empty-file","directory-path","whitespace-file","malformed-file","no-context","two-valid-files","first-current-context-missing","empty-then-valid","malformed-then-valid"))run(mode);
 }
 static void run(String mode)throws Exception {
  Path dir=Files.createTempDirectory("nanofaas-config-select-");Path a=dir.resolve("a"),b=dir.resolve("b"),token=dir.resolve("token"),namespace=dir.resolve("namespace");
  Files.writeString(a,config("a","ctx-a"));Files.writeString(b,config("b","ctx-b"));Files.writeString(token,"synthetic-sa");Files.writeString(namespace,"ns-sa");
  String selected=a.toString();
  switch(mode){
   case "missing-file" -> Files.delete(a);
   case "empty-file","empty-then-valid" -> Files.writeString(a,"");
   case "directory-path" -> {Files.delete(a);Files.createDirectory(a);}
   case "whitespace-file" -> Files.writeString(a," \n\t");
   case "malformed-file","malformed-then-valid" -> Files.writeString(a,"contexts: [invalid yaml");
   case "no-context" -> Files.writeString(a,"apiVersion: v1\nkind: Config\n");
   case "first-current-context-missing" -> Files.writeString(a,config("a","absent"));
  }
  if(Set.of("two-valid-files","first-current-context-missing","empty-then-valid","malformed-then-valid").contains(mode))selected+=java.io.File.pathSeparator+b;
  var properties=new LinkedHashMap<String,String>();properties.put("kubeconfig",selected);properties.put("kubernetes.auth.serviceAccount.token",token.toString());properties.put("kubenamespace",namespace.toString());properties.put("kubernetes.master","http://127.0.0.1:1/");
  var old=new HashMap<String,String>();properties.forEach((key,value)->old.put(key,System.setProperty(key,value)));
  var result=new LinkedHashMap<String,Object>();result.put("case",mode);
  try {
   try(var client=new KubernetesClientConfig().kubernetesClient()){
    var c=client.getConfiguration();String credential=Objects.toString(c.getAutoOAuthToken(),"");
    String source=switch(credential){case "synthetic-a"->"kube-a";case "synthetic-b"->"kube-b";case "synthetic-sa"->"service-account";case ""->"none";default->throw new AssertionError("unexpected non-fixture credentials");};
    result.put("credentialSource",source);result.put("namespace",c.getNamespace());result.put("context",c.getCurrentContext()==null?null:c.getCurrentContext().getName());result.put("exception",null);
   }catch(RuntimeException failure){result.put("exception",failure.getClass().getName());}
   System.out.println(JsonMapper.builder().build().writeValueAsString(result));
  }finally{
   old.forEach((key,value)->{if(value==null)System.clearProperty(key);else System.setProperty(key,value);});
   try(var files=Files.walk(dir)){for(Path p:files.sorted(Comparator.reverseOrder()).toList())Files.delete(p);}
  }
 }
}
