package it.unimib.datai.nanofaas.modules.k8s.config;

import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.http.HttpClient;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import io.fabric8.kubernetes.client.utils.TokenRefreshInterceptor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import tools.jackson.databind.json.JsonMapper;

/** Original native interceptor and JdkHTTP builder; no network or standins. */
public final class ProactiveRefreshProbe {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final String BASIC = "Basic c3ludGhldGljLXVzZXI6c3ludGhldGljLXBhc3M=";

  public static void main(String[] args) throws Exception {
    for (String mode : List.of("fresh", "expired-reset", "empty-then-retry",
        "malformed", "explicit-static", "basic")) {
      run(mode);
    }
  }

  private static String kubeconfig(String token) {
    return "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n"
        + "    server: http://127.0.0.1:1/\nusers:\n- name: u\n  user:\n    token: " + token
        + "\ncontexts:\n- name: probe\n  context:\n    cluster: c\n    user: u\ncurrent-context: probe\n";
  }

  private static void run(String mode) throws Exception {
    Path dir = Files.createTempDirectory("nanofaas-proactive-probe-");
    Path file = dir.resolve("config");
    Files.writeString(file, kubeconfig("synthetic-first"));
    var headers = new ArrayList<List<String>>();
    var remoteCalls = new AtomicInteger();
    String failure = null;
    try (HttpClient http = new JdkHttpClientFactory().newBuilder(Config.empty()).build()) {
      Config config = Config.fromKubeconfig(file.toFile());
      if (mode.equals("explicit-static")) config.setOauthToken("synthetic-static");
      if (mode.equals("basic")) {
        config.setUsername("synthetic-user");
        config.setPassword("synthetic-pass");
      }
      Files.writeString(file, mode.equals("empty-then-retry") ? kubeconfig("''")
          : mode.equals("malformed") || mode.equals("basic") ? "contexts: [invalid yaml"
          : kubeconfig("synthetic-rotated"));
      TokenRefreshInterceptor interceptor = new TokenRefreshInterceptor(
          config, Instant.now().minusSeconds(mode.equals("fresh") ? 30 : 61), newest -> {
            remoteCalls.incrementAndGet();
            return CompletableFuture.failedFuture(new AssertionError("remote refresh unexpected"));
          });
      try {
        before(interceptor, http, headers);
        if (mode.equals("expired-reset")) {
          Files.writeString(file, kubeconfig("synthetic-third"));
          before(interceptor, http, headers);
        } else if (mode.equals("empty-then-retry")) {
          Files.writeString(file, kubeconfig("synthetic-rotated"));
          before(interceptor, http, headers);
        }
      } catch (RuntimeException error) {
        failure = error.getClass().getName();
      }
      List<List<String>> expected = switch (mode) {
        case "fresh" -> List.of(List.of("Bearer synthetic-first"));
        case "expired-reset" -> List.of(List.of("Bearer synthetic-rotated"), List.of("Bearer synthetic-rotated"));
        case "empty-then-retry" -> List.of(List.of("Bearer synthetic-first"), List.of("Bearer synthetic-rotated"));
        case "malformed" -> List.of();
        case "explicit-static" -> List.of(List.of("Bearer synthetic-static"));
        case "basic" -> List.of(List.of(BASIC));
        default -> throw new IllegalArgumentException(mode);
      };
      if (!headers.equals(expected)) throw new AssertionError(mode + " headers=" + headers);
      if (mode.equals("malformed") != (failure != null)) throw new AssertionError(mode + " failure=" + failure);
      if (remoteCalls.get() != 0) throw new AssertionError("remote callback invoked");
      var result = new LinkedHashMap<String, Object>();
      result.put("case", mode);
      result.put("builtHeaders", headers);
      result.put("exception", failure);
      result.put("remoteCalls", remoteCalls.get());
      System.out.println(JSON.writeValueAsString(result));
    } finally {
      Files.deleteIfExists(file);
      Files.delete(dir);
    }
  }

  private static void before(TokenRefreshInterceptor interceptor, HttpClient http,
      List<List<String>> headers) {
    var builder = http.newHttpRequestBuilder().uri("http://127.0.0.1:1/");
    interceptor.before(builder, builder.build(), null);
    headers.add(builder.build().headers("Authorization"));
  }
}
