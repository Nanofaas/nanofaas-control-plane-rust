package it.unimib.datai.nanofaas.modules.concurrencycontrol;
public class ForecastProbe {
 static void sample(LoadForecast x,String phase,String fn,double rate){
  System.out.println(phase+"\t"+rate+"\t"+x.next(fn,rate));
 }
 public static void main(String[] args){
  var x=new LoadForecast();
  sample(x,"first_zero","a",0);
  sample(x,"ramp10","a",10);
  sample(x,"ramp20","a",20);
  sample(x,"ramp30","a",30);
  sample(x,"ramp40","a",40);
  sample(x,"peak","a",70);
  sample(x,"fall10","a",10);
  sample(x,"fall0","a",0);
  sample(x,"idle1","a",0);
  sample(x,"idle2","a",0);
  sample(x,"idle3","a",0);
  sample(x,"idle4","a",0);
  sample(x,"recovery10","a",10);
  sample(x,"other_first","b",40);
  sample(x,"other_stable","b",40);
  x.removeFunctionState("a");
  sample(x,"reset_first","a",20);
  sample(x,"reset_stable","a",20);
 }
}
