package io.fabric8.kubernetes.client.http;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Scanner;
public class RetryAfterParserProbe {
 public static void main(String[] args) {
  Scanner in=new Scanner(System.in,StandardCharsets.UTF_8);
  int count=0;
  while(in.hasNextLine()) {
   String[] fields=in.nextLine().split("\t",-1);
   String header=new String(Base64.getDecoder().decode(fields[0]),StandardCharsets.UTF_8);
   String kind=fields[1]; long expected=Long.parseLong(fields[2]);
   HttpResponse<?> response=(HttpResponse<?>)Proxy.newProxyInstance(HttpResponse.class.getClassLoader(),new Class<?>[]{HttpResponse.class},(p,m,a)->{if(m.getName().equals("header"))return header;throw new UnsupportedOperationException(m.getName());});
   long before=System.currentTimeMillis(); long actual=StandardHttpClient.retryAfterMillis(response); long after=System.currentTimeMillis();
   boolean matches=kind.equals("date") ? actual+before<=expected && expected<=actual+after : actual==expected;
   if(!matches)throw new AssertionError("case "+count+" expected "+kind+" "+expected+" got delay "+actual);
   System.out.println(count++);
  }
 }
}
