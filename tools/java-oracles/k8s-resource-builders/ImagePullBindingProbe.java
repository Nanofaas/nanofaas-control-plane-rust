import io.fabric8.kubernetes.client.utils.KubernetesSerialization;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
class ImagePullBindingProbe {
 public static void main(String[] args) {
  var mapper=new KubernetesSerialization();
  for(String tail:new String[]{"",",\"imagePullSecrets\":null",",\"imagePullSecrets\":[]",",\"imagePullSecrets\":[null,\"\",\"  secret  \",\"secret\",null]"}) {
   String raw="{\"name\":\"echo\",\"image\":\"img\""+tail+"}";
   var spec=mapper.unmarshal(raw,FunctionSpec.class);
   System.out.println(mapper.asJson(spec.imagePullSecrets()));
  }
 }
}
