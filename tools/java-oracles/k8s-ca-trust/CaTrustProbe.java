package it.unimib.datai.nanofaas.modules.k8s.config;
import java.nio.file.*;
import java.security.cert.X509Certificate;
import java.util.*;
import javax.net.ssl.*;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.internal.SSLUtils;

public final class CaTrustProbe {
 static Set<String> roots(TrustManager[] managers) throws Exception {
  var roots = new HashSet<String>();
  for(var manager:managers) if(manager instanceof X509TrustManager x)
   for(var cert:x.getAcceptedIssuers()) roots.add(Base64.getEncoder().encodeToString(cert.getEncoded()));
  return roots;
 }
 static void require(boolean value,String message){if(!value)throw new AssertionError(message);}
 public static void main(String[] args) throws Exception {
  var baseline=roots(SSLUtils.trustManagers(null,null,false,null,null));
  require(!baseline.isEmpty(),"fixture requires JDK default roots");
  Path ca=Files.createTempFile("nanofaas-ca-trust-", ".pem");
  var old=new HashMap<String,String>();
  var settings=Map.of(Config.KUBERNETES_AUTH_TRYKUBECONFIG_SYSTEM_PROPERTY,"false",Config.KUBERNETES_AUTH_TRYSERVICEACCOUNT_SYSTEM_PROPERTY,"false",Config.KUBERNETES_CA_CERTIFICATE_FILE_SYSTEM_PROPERTY,ca.toString(),"kubernetes.master","http://127.0.0.1:1/");
  settings.forEach((k,v)->old.put(k,System.setProperty(k,v)));
  try {
   String valid=Files.readString(Path.of(args[0]));
   var cases=new LinkedHashMap<String,String>();
   cases.put("valid-ca",valid);cases.put("empty-ca","");cases.put("garbage-ca","not a PEM certificate");cases.put("invalid-der-ca","-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n");
   for(var entry:cases.entrySet()) {
    Files.writeString(ca,entry.getValue());
    var trust=SSLUtils.trustManagers(null,ca.toString(),false,null,null);
    var current=roots(trust);
    require(current.containsAll(baseline),"explicit CA preserves platform roots");
    boolean added=current.size()>baseline.size();
    require(added==entry.getKey().equals("valid-ca"),"only valid fixture adds a root");
    try(var client=new KubernetesClientConfig().kubernetesClient()) {
     require(client.getConfiguration().getCaCertFile().equals(ca.toString()),"factory selected CA file");
     System.out.printf("{\"case\":\"%s\",\"factoryConstructed\":true,\"includesDefaultRoots\":true,\"addsFixtureRoot\":%s}%n",entry.getKey(),added);
    }
    if(added) {
     Files.writeString(ca,"not a PEM certificate");
     require(roots(trust).equals(current),"existing trust manager retains its snapshot");
     System.out.println("{\"case\":\"loaded-ca-snapshot\",\"unchangedAfterFileRewrite\":true}");
    }
   }
  } finally {old.forEach((k,v)->{if(v==null)System.clearProperty(k);else System.setProperty(k,v);});Files.delete(ca);}
 }
}
