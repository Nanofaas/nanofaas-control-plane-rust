import java.util.List;
import org.springframework.core.convert.support.DefaultConversionService;
public class HeaderConversionProbe {
 public static void main(String[] args) {
  var conversion=new DefaultConversionService();
  for (Object value: List.of(List.of("1","2"),List.of("alpha","beta"),List.of("", "9"),"0x10","#10","010","1 0","+1","2147483648"," 12 ","0x+2710","-0x-2710","+0x2710","-0x80000000","#-2710")) {
   for(Class<?> type:List.of(String.class,Integer.class)) {
    try {System.out.println(value+" -> "+type.getSimpleName()+"="+conversion.convert(value,type));}
    catch(RuntimeException e) {System.out.println(value+" -> "+type.getSimpleName()+"=ERROR:"+e.getClass().getSimpleName());}
   }
  }
 }
}
