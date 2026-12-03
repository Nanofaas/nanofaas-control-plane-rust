package it.unimib.datai.nanofaas.modules.concurrencycontrol;
public class LatencyProbe {
 static void sample(LatencyIntervals x,String phase,String fn,long count,double total,long now){
  var i=x.sample(fn,count,total,now);
  System.out.println(phase+"\t"+i.meanLatencyMs()+"\t"+i.throughputRps());
 }
 public static void main(String[] args){
  var x=new LatencyIntervals();
  sample(x,"first","a",100,1000,1000);
  sample(x,"normal","a",110,1200,2000);
  sample(x,"no_completion","a",110,1200,3000);
  sample(x,"after_empty","a",112,1220,4000);
  sample(x,"zero_total_delta","a",114,1220,5000);
  sample(x,"after_zero_total","a",116,1240,6000);
  sample(x,"clock_rollback","a",118,1260,5500);
  sample(x,"after_rollback","a",120,1300,6500);
  sample(x,"counter_reset","a",1,5,7000);
  sample(x,"after_reset","a",3,25,8000);
  sample(x,"second_function_first","b",20,200,8000);
  x.removeFunctionState("a");
  sample(x,"after_remove","a",100,1000,9000);
  sample(x,"after_reregister","a",102,1020,10000);
 }
}
