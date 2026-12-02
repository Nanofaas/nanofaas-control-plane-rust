package org.springframework.boot.convert;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import org.springframework.core.convert.TypeDescriptor;
public class DurationCorpus {
 public static void main(String[] args) {
  var converter=new StringToDurationConverter();
  var source=TypeDescriptor.valueOf(String.class);
  var target=TypeDescriptor.valueOf(Duration.class);
  String[] values={"", "0", "-1", "+1", "100", "100ms", "2s", "5m", "30m", "1h", "1d", "500us", "1ns", "1MS", "1US", "-1ns", "-500us", "-0ms", "1.5s", "1.5ms", "1S", "1w", " 1s", "1s ", "1 s", "PT0S", "PT0.000000001S", "PT0.0005S", "PT1.5S", "PT1,5S", "PT1.S", "PT1,S", "PT1.123456789S", "PT1.1234567890S", "PT-0.5S", "-PT-0.5S", "+PT1S", "pt1s", "P1D", "P1DT2H3M4.5S", "P1DT", "P", "PT", "P1W", "P1M", "PT1H-2M3S", "PT-1H2M-3.5S", "-P1DT2H", "9223372036854775807ns", "9223372036854775808ns", "9223372036854775807s", "9223372036854775807d", "-9223372036854775808ns", "-9223372036854775809ns", "PT9223372036854775807S", "PT9223372036854775808S", "0x10ms", "01s"};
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
