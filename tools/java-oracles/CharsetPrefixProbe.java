import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import io.netty.buffer.Unpooled;
public class CharsetPrefixProbe {
 public static void main(String[] args) {
  for(String hex:args) {
   var b=Unpooled.wrappedBuffer(HexFormat.of().parseHex(hex));
   try {System.out.println(hex+"\t"+b.toString(StandardCharsets.UTF_8).codePoints().mapToObj(Integer::toHexString).collect(java.util.stream.Collectors.joining(",")));}
   finally {b.release();}
  }
 }
}
