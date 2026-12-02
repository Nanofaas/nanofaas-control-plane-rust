package org.springframework.boot.convert;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import org.springframework.core.convert.TypeDescriptor;
public class DurationReviewCorpus {
 public static void main(String[] args) {
  var converter=new StringToDurationConverter();
  var source=TypeDescriptor.valueOf(String.class);
  var target=TypeDescriptor.valueOf(Duration.class);
  String[] values=args;
  System.out.println("{\"schemaVersion\":1,\"oracle\":\"Spring Boot 4.2.0 StringToDurationConverter / Temurin 25.0.5.1+2\",\"cases\":[");
  boolean first=true;
  for(String value:values) {
   if(!first)System.out.println(",");first=false;
   System.out.print("{\"inputHex\":\""+HexFormat.of().formatHex(value.getBytes(StandardCharsets.UTF_8))+"\",");
   try {
    var result=(Duration)converter.convert(value,source,target);
    if(result==null)System.out.print("\"kind\":\"absent\"}");
    else System.out.print("\"kind\":\"duration\",\"seconds\":"+result.getSeconds()+",\"nanos\":"+result.getNano()+"}");
   } catch(RuntimeException e) {System.out.print("\"kind\":\"error\"}");}
  }
  System.out.println("\n]}");
 }
}
