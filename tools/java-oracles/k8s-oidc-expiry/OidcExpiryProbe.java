import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.api.model.AuthProviderConfig;
import io.fabric8.kubernetes.client.utils.OpenIDConnectionUtils;
import java.util.Map;
public class OidcExpiryProbe {
 public static void main(String[] args) {
  for(String token:args) {
   Config c=Config.empty(); AuthProviderConfig a=new AuthProviderConfig();
   a.setName("oidc"); a.setConfig(Map.of("id-token",token)); c.setAuthProvider(a);
   System.out.println(OpenIDConnectionUtils.idTokenExpired(c));
  }
 }
}