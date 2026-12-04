import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.api.model.AuthProviderConfig;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import io.fabric8.kubernetes.client.utils.OpenIDConnectionUtils;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.json.JsonMapper;

/** Original resolver with synthetic credentials and a local HTTP issuer. */
public final class OidcRefreshProbe {
  private static final JsonMapper JSON = JsonMapper.builder().build();

  public static void main(String[] args) throws Exception {
    for (String mode : List.of("missing-ca", "empty-explicit-ca", "no-refresh-token")) {
      var requests = java.util.Collections.synchronizedList(new ArrayList<String>());
      HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
      server.createContext("/", exchange -> {
        String path = exchange.getRequestURI().getPath();
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        requests.add(exchange.getRequestMethod() + " " + path);
        String reply;
        if (path.equals("/issuer/.well-known/openid-configuration")) {
          reply = "{\"token_endpoint\":\"" + endpoint + "/token\"}";
        } else if (path.equals("/token")) {
          if (!"Basic c3ludGhldGljLWNsaWVudDpzeW50aGV0aWMtc2VjcmV0".equals(
              exchange.getRequestHeaders().getFirst("Authorization"))) {
            throw new AssertionError("unexpected token authorization");
          }
          if (!body.contains("refresh_token=synthetic-refresh")
              || !body.contains("grant_type=refresh_token")) {
            throw new AssertionError("unexpected refresh form");
          }
          reply = "{\"id_token\":\"synthetic-new\",\"refresh_token\":\"synthetic-next-refresh\"}";
        } else {
          throw new AssertionError("unexpected issuer path: " + path);
        }
        byte[] bytes = reply.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
      });
      server.start();
      try {
        Config config = Config.empty();
        var fields = new HashMap<String, String>();
        fields.put("id-token", "synthetic-initial");
        fields.put("idp-issuer-url", endpoint + "/issuer");
        fields.put("client-id", "synthetic-client");
        fields.put("client-secret", "synthetic-secret");
        if (!mode.equals("no-refresh-token")) fields.put("refresh-token", "synthetic-refresh");
        if (mode.equals("empty-explicit-ca")) fields.put("idp-certificate-authority-data", "");
        var provider = new AuthProviderConfig();
        provider.setName("oidc");
        provider.setConfig(fields);
        config.setAuthProvider(provider);
        String token = null;
        String failure = null;
        String failureSite = null;
        try {
          token = OpenIDConnectionUtils.resolveOIDCTokenFromAuthConfig(
              config, fields, new JdkHttpClientFactory().newBuilder(Config.empty()))
              .get(10, TimeUnit.SECONDS);
        } catch (Exception error) {
          failure = error.getClass().getName();
          var frame = error.getStackTrace()[0];
          failureSite = frame.getClassName() + "." + frame.getMethodName();
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("case", mode);
        result.put("token", token);
        result.put("failure", failure);
        result.put("failureSite", failureSite);
        result.put("requests", List.copyOf(requests));
        result.put("persistedToken", fields.get("id-token"));
        result.put("persistedRefresh", fields.get("refresh-token"));
        System.out.println(JSON.writeValueAsString(result));
      } finally {
        server.stop(0);
      }
    }
  }
}
