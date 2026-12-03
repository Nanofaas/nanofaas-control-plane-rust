import it.unimib.datai.nanofaas.modules.concurrencycontrol.*;
import java.util.*;
public class BudgetProbe {
 static ConcurrencyDemand d(String name,int desired,int floor,double weight){return new ConcurrencyDemand(name,desired,floor,weight);}
 static void run(String name,int budget,ConcurrencyDemand... demands){
  var result=new TreeMap<>(new ConcurrencyBudgetAllocator().allocate(Arrays.asList(demands),budget));
  System.out.println(name+"\t"+budget+"\t"+result);
 }
 public static void main(String[] args){
  run("empty",100);
  run("ample",32,d("a",4,1,1),d("b",6,1,1));
  run("equal",24,d("a",40,1,1),d("b",40,1,1),d("c",40,1,1));
  run("small_preserved",20,d("small",2,1,1),d("large",100,1,1));
  run("redistribute",30,d("small",2,1,1),d("a",50,1,1),d("b",50,1,1));
  run("weighted",40,d("gold",100,1,3),d("bronze",100,1,1));
  run("floors",12,d("guaranteed",10,4,1),d("greedy",100,1,10));
  run("under_floors",2,d("a",8,4,1),d("b",8,4,1));
  run("rounding_abc",11,d("a",100,1,1),d("b",100,1,1),d("c",100,1,1));
  run("rounding_cba",11,d("c",100,1,1),d("b",100,1,1),d("a",100,1,1));
  run("zero_budget",0,d("a",100,1,1),d("b",100,1,1));
  run("negative_budget",-1,d("a",100,1,1),d("b",100,1,1));
  run("normalized",7,d("a",-5,-2,0),d("b",20,1,-1));
  run("nan_weight",7,d("a",20,1,Double.NaN),d("b",20,1,1));
  run("infinite_weight",7,d("a",20,1,Double.POSITIVE_INFINITY),d("b",20,1,1));
 }
}
