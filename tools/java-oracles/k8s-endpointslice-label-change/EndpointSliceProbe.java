package it.unimib.datai.nanofaas.modules.k8s.deployment;
import java.lang.reflect.*;
import java.util.*;
import io.fabric8.kubernetes.api.model.discovery.v1.*;
import io.fabric8.kubernetes.client.*;
import io.fabric8.kubernetes.client.dsl.DiscoveryAPIGroupDSL;
import io.fabric8.kubernetes.client.http.HttpClient;
import io.fabric8.kubernetes.client.impl.KubernetesClientImpl;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import io.fabric8.kubernetes.client.informers.*;
import io.fabric8.kubernetes.client.informers.cache.Store;
import tools.jackson.databind.json.JsonMapper;
public class EndpointSliceProbe {
 static final String LABEL="kubernetes.io/service-name";
 static final class Fixture implements InvocationHandler {
  List<EndpointSlice> slices=new ArrayList<>(); ResourceEventHandler<EndpointSlice> handler; String namespace,label;long resync;
  Object proxy(Class<?> type){return Proxy.newProxyInstance(type.getClassLoader(),new Class<?>[]{type},this);}
  @SuppressWarnings("unchecked") public Object invoke(Object proxy,Method method,Object[] args){
   String name=method.getName();
   if(name.equals("inform")){handler=(ResourceEventHandler<EndpointSlice>)args[0];resync=(Long)args[1];return proxy(SharedIndexInformer.class);}
   if(name.equals("getStore"))return proxy(Store.class);
   if(name.equals("list"))return List.copyOf(slices);
   if(name.equals("close"))return null;
   if(name.equals("inNamespace")){namespace=(String)args[0];return proxy(io.fabric8.kubernetes.client.dsl.NonNamespaceOperation.class);}
   if(name.equals("withLabel")){label=(String)args[0];return proxy(io.fabric8.kubernetes.client.dsl.NonNamespaceOperation.class);}
   if(method.getReturnType().isInterface())return proxy(method.getReturnType());
   throw new UnsupportedOperationException(name);
  }
 }
 static final class FixtureClient extends KubernetesClientImpl {
  final Fixture fixture;
  FixtureClient(HttpClient http,Config config,Fixture fixture){super(http,config);this.fixture=fixture;}
  @Override public DiscoveryAPIGroupDSL discovery(){return (DiscoveryAPIGroupDSL)fixture.proxy(DiscoveryAPIGroupDSL.class);}
 }
 static EndpointSlice slice(String service,String address){return new EndpointSliceBuilder().withNewMetadata().withNamespace("probe").withName("slice-one").addToLabels(LABEL,service).endMetadata().withAddressType("IPv4").withEndpoints(new EndpointBuilder().withAddresses(address).build()).build();}
 public static void main(String[] args)throws Exception {
  var config=new ConfigBuilder().withAutoConfigure(false).withMasterUrl("http://127.0.0.1:1/").build();var fixture=new Fixture();
  try(var client=new FixtureClient(new JdkHttpClientFactory().newBuilder(config).build(),config,fixture)){
   var notifications=new ArrayList<String>();var cached=new TreeMap<String,List<String>>();var owner=new EndpointSliceWatcher[1];
   owner[0]=new EndpointSliceWatcher(client,"probe",service->{notifications.add(service);cached.put(service,owner[0].readyBackends(service));});var watcher=owner[0];
   var before=slice("service-a","10.0.0.1");fixture.slices=List.of(before);watcher.start();
   if(!"probe".equals(fixture.namespace)||!LABEL.equals(fixture.label)||fixture.resync!=30000)throw new AssertionError("observer setup");
   cached.put("service-a",watcher.readyBackends("service-a"));
   var updated=slice("service-a","10.0.0.2");fixture.slices=List.of(updated);fixture.handler.onUpdate(before,updated);
   if(!cached.get("service-a").equals(List.of("http://10.0.0.2:8080")))throw new AssertionError("same-service control");
   notifications.clear();var moved=slice("service-b","10.0.0.2");fixture.slices=List.of(moved);fixture.handler.onUpdate(updated,moved);
   if(!notifications.equals(List.of("service-b"))||!watcher.readyBackends("service-a").isEmpty()||cached.get("service-a").isEmpty())throw new AssertionError("move outcome");
   var result=new LinkedHashMap<String,Object>();result.put("case","service-label-move");result.put("notifications",List.copyOf(notifications));result.put("oldServiceCurrentView",watcher.readyBackends("service-a"));result.put("oldServiceCallbackCache",cached.get("service-a"));result.put("newServiceCurrentView",watcher.readyBackends("service-b"));
   notifications.clear();fixture.handler.onUpdate(moved,moved);
   result.put("resyncNotifications",List.copyOf(notifications));result.put("oldServiceCacheAfterResync",cached.get("service-a"));
   if(!notifications.equals(List.of("service-b"))||cached.get("service-a").isEmpty())throw new AssertionError("resync outcome");
   System.out.println(JsonMapper.builder().build().writeValueAsString(result));watcher.close();
   if(!watcher.readyBackends("service-b").isEmpty())throw new AssertionError("closed view");
  }
 }
}
