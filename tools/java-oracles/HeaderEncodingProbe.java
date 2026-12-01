import io.netty.buffer.Unpooled;
import io.netty.util.CharsetUtil;
import java.util.HexFormat;
public class HeaderEncodingProbe {
 public static void main(String[] args) {
  for(String value:new String[]{"\"\u00c3\u00a9\"","\"\u00e9\"","\"\u20ac\"","\"\ud83d\ude00\""}) {
   var b=Unpooled.buffer();
   try {int n=b.setCharSequence(0,value,CharsetUtil.US_ASCII);byte[] bytes=new byte[n];b.getBytes(0,bytes);System.out.println(value+" -> "+HexFormat.of().formatHex(bytes));}finally{b.release();}
  }
 }
}
