import java.util.ArrayList;
class MetricTargetDigitsProbe {
 public static void main(String[] args) {
  var zeroes=new ArrayList<Integer>();
  int count=0;
  for(int c=0;c<=0xffff;c++) {
   int digit=Character.digit((char)c,10);
   if(digit>=0) count++;
   if(digit==0) {
    for(int n=0;n<10;n++) if(Character.digit((char)(c+n),10)!=n) throw new AssertionError(c);
    zeroes.add(c);
   }
  }
  if(count!=zeroes.size()*10) throw new AssertionError("non-contiguous decimal digits");
  System.out.print("{\"bmpDecimalZeroes\":"+zeroes+",\"decimalCharacters\":"+count+",\"cases\":[");
  String[] names={"ascii","plus","negative","whitespace","hex","overflow","arabic","fullwidth","supplementary"};
  String[] inputs={"72","+72","-72"," 72","0x48","2147483648","\u0667\u0662","\uff17\uff12","\ud835\udfdf\ud835\udfda"};
  for(int i=0;i<inputs.length;i++) {
   int result;
   try {result=Integer.parseInt(inputs[i]);}catch(NumberFormatException e){result=50;}
   if(i>0)System.out.print(",");
   System.out.print("{\"id\":\""+names[i]+"\",\"target\":"+result+"}");
  }
  System.out.println("]}");
 }
}
