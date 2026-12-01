import java.nio.charset.Charset;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Random;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

public class CharsetCorpus {
 static final LinkedHashMap<String,String> cases = new LinkedHashMap<>();
 static void add(String charset, byte[] bytes) {
  String hex=HexFormat.of().formatHex(bytes);
  ByteBuf buffer=Unpooled.wrappedBuffer(bytes);
  try {
   String points=buffer.toString(Charset.forName(charset)).codePoints().mapToObj(Integer::toString).collect(java.util.stream.Collectors.joining(","));
   cases.put(charset+":"+hex,"{\"charset\":\""+charset+"\",\"hex\":\""+hex+"\",\"codepoints\":["+points+"]}");
  } finally { buffer.release(); }
 }
 public static void main(String[] args) {
  var names=List.of("UTF-8","US-ASCII","ISO-8859-1","UTF-16","UTF-16LE","UTF-16BE","windows-1252");
  System.out.print("{\"schemaVersion\":1,\"oracle\":\"Temurin 25.0.5.1+2 / Netty 4.2.20.Final ByteBuf.toString(Charset)\",\"aliases\":{");
  boolean first=true;
  for(String name:names) {
   if(!first)System.out.print(",");first=false;
   System.out.print("\""+name+"\":["+Charset.forName(name).aliases().stream().sorted().map(s->"\""+s+"\"").collect(java.util.stream.Collectors.joining(","))+"]");
   add(name,new byte[0]);
   byte[] all=new byte[256];for(int i=0;i<256;i++){all[i]=(byte)i;add(name,new byte[]{(byte)i});}add(name,all);
  }
  for(String name:List.of("UTF-8","UTF-16","UTF-16LE","UTF-16BE")) {
   for(String hex:List.of("41","efbbbf41","fffe4100","feff0041","0041d8000042","410000d84200","d800dc00","00d800dc","d800d8000041","dc000041","eda080","edbfbf","eda041","e08080","e282","f0808041","f4908080","f48fbfbf","f0908080","c080","c241","c2a0","0000","ffffffff","feff","fffe"))add(name,HexFormat.of().parseHex(hex));
   Random random=new Random(0x4e464141534cL);
   for(int i=0;i<512;i++){byte[] data=new byte[1+random.nextInt(48)];random.nextBytes(data);add(name,data);}
  }
  for(int second=128;second<=191;second++)for(int third:new int[]{0,65,127,128,159,160,191,192,255})add("UTF-8",new byte[]{(byte)0xed,(byte)second,(byte)third});
  System.out.print("},\"cases\":[\n"+String.join(",\n",cases.values())+"\n]}\n");
 }
}
