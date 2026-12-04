package it.unimib.datai.nanofaas.modules.k8s.config;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import io.fabric8.kubernetes.client.KubernetesClient;
import tools.jackson.databind.json.JsonMapper;

/**
 * Minimal safe Fabric8 credential-precedence probe.
 *
 * Synthetic loopback HTTP only. No real credentials, cluster, or plugin. The
 * exec case runs a local synthetic script that prints a fixed ExecCredential
 * JSON and nothing else.
 */
public final class CredentialPrecedenceProbe {
  private static final JsonMapper JSON = JsonMapper.builder().build();

  public static void main(String[] args) throws Exception {
    for (String mode : List.of(
        "inline-token-only",
        "token-file-only",
        "inline-token-plus-auth-provider",
        "inline-token-plus-exec",
        "basic-plus-auth-provider")) {
      run(mode);
    }
  }

  private static void run(String mode) throws Exception {
    Path dir = Files.createTempDirectory("nanofaas-credential-probe-");
    Path config = dir.resolve("config");
    Path tokenFile = dir.resolve("token");
    Path execScript = dir.resolve("exec.sh");
    Files.writeString(tokenFile, "synthetic-token-file");
    Files.writeString(execScript, "#!/bin/sh\nprintf '%s\\n' '{\"apiVersion\":\"client.authentication.k8s.io/v1beta1\",\"kind\":\"ExecCredential\",\"status\":{\"token\":\"synthetic-exec\"}}'\n");
    execScript.toFile().setExecutable(true);

    var requests = new CopyOnWriteArrayList<String>();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var executor = Executors.newSingleThreadExecutor();
    server.setExecutor(executor);
    server.createContext("/", exchange -> {
      String authorization = exchange.getRequestHeaders().getFirst("Authorization");
      requests.add(authorization == null ? "none" : authorization);
      byte[] bytes = "{\"apiVersion\":\"apps/v1\",\"kind\":\"Deployment\",\"metadata\":{\"name\":\"fn-probe\"}}"
          .getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(200, bytes.length);
      exchange.getResponseBody().write(bytes);
      exchange.close();
    });
    server.start();
    String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/";
    Files.writeString(config, kubeconfig(mode, endpoint, tokenFile, execScript));

    var properties = new LinkedHashMap<String, String>();
    properties.put("kubeconfig", config.toString());
    properties.put("kubernetes.master", endpoint);
    properties.put("kubernetes.auth.tryServiceAccount", "false");
    properties.put("kubernetes.request.timeout", "3000");
    properties.put("kubernetes.connection.timeout", "3000");
    var old = new HashMap<String, String>();
    properties.forEach((key, value) -> old.put(key, System.setProperty(key, value)));

    String failureClass = null;
    try {
      try (KubernetesClient client = new KubernetesClientConfig().kubernetesClient()) {
        client.apps().deployments().inNamespace("probe").withName("fn-probe").get();
      }
    } catch (RuntimeException failure) {
      failureClass = failure.getClass().getName();
    } finally {
      old.forEach((key, value) -> {
        if (value == null) System.clearProperty(key);
        else System.setProperty(key, value);
      });
      server.stop(0);
      executor.shutdownNow();
      Files.deleteIfExists(config);
      Files.deleteIfExists(tokenFile);
      Files.deleteIfExists(execScript);
      Files.delete(dir);
    }

    var result = new LinkedHashMap<String, Object>();
    result.put("case", mode);
    result.put("authorization", requests);
    result.put("exception", failureClass);
    System.out.println(JSON.writeValueAsString(result));
  }

  private static String kubeconfig(String mode, String endpoint, Path tokenFile, Path execScript) {
    String user;
    switch (mode) {
      case "inline-token-only" -> user = "    token: synthetic-inline\n";
      case "token-file-only" -> user = "    tokenFile: " + tokenFile + "\n";
      case "inline-token-plus-auth-provider" -> user =
          "    token: synthetic-inline\n"
          + "    auth-provider:\n"
          + "      name: gcp\n"
          + "      config:\n"
          + "        access-token: synthetic-provider\n";
      case "inline-token-plus-exec" -> user =
          "    token: synthetic-inline\n"
          + "    exec:\n"
          + "      apiVersion: client.authentication.k8s.io/v1beta1\n"
          + "      command: /bin/sh\n"
          + "      args:\n"
          + "      - " + execScript + "\n"
          + "      interactiveMode: Never\n"
          + "      provideClusterInfo: false\n";
      case "basic-plus-auth-provider" -> user =
          "    username: synthetic-user\n"
          + "    password: synthetic-pass\n"
          + "    auth-provider:\n"
          + "      name: gcp\n"
          + "      config:\n"
          + "        access-token: synthetic-provider\n";
      default -> throw new IllegalArgumentException(mode);
    }
    return "apiVersion: v1\nkind: Config\n"
        + "clusters:\n"
        + "- name: c\n"
        + "  cluster:\n"
        + "    server: " + endpoint + "\n"
        + "users:\n"
        + "- name: u\n"
        + "  user:\n"
        + user
        + "contexts:\n"
        + "- name: probe\n"
        + "  context:\n"
        + "    cluster: c\n"
        + "    user: u\n"
        + "    namespace: probe\n"
        + "current-context: probe\n";
  }
}
