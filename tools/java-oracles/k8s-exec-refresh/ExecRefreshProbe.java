package it.unimib.datai.nanofaas.modules.k8s.config;

import io.fabric8.kubernetes.client.Config;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import tools.jackson.databind.json.JsonMapper;

/** Original Config parsing/refresh with counted synthetic local exec; no HTTP. */
public final class ExecRefreshProbe {
  private static final JsonMapper JSON = JsonMapper.builder().build();

  public static void main(String[] args) throws Exception {
    for (String mode : List.of("no-expiry", "expired", "malformed-expiry",
        "token-and-certificate", "nonzero-exit")) {
      run(mode);
    }
  }

  private static void run(String mode) throws Exception {
    Path dir = Files.createTempDirectory("nanofaas-exec-refresh-");
    Path count = dir.resolve("count");
    Path script = dir.resolve("exec.sh");
    Path file = dir.resolve("config");
    var status = new LinkedHashMap<String, Object>();
    status.put("token", "synthetic-token");
    if (mode.equals("expired")) status.put("expirationTimestamp", "2000-01-01T00:00:00Z");
    if (mode.equals("malformed-expiry")) status.put("expirationTimestamp", "not-a-date");
    if (mode.equals("token-and-certificate")) {
      status.put("clientCertificateData", "synthetic-invalid-certificate");
      status.put("clientKeyData", "synthetic-invalid-key");
    }
    var credential = new LinkedHashMap<String, Object>();
    credential.put("apiVersion", "client.authentication.k8s.io/v1beta1");
    credential.put("kind", "ExecCredential");
    credential.put("status", status);
    String response = JSON.writeValueAsString(credential);
    // Both arguments are fixed synthetic data passed as arguments, not shell code.
    Files.writeString(script, "printf x >> \"$1\"\nprintf '%s\\n' \"$2\"\nexit "
        + (mode.equals("nonzero-exit") ? "7" : "0") + "\n");
    String user = "    exec:\n      apiVersion: client.authentication.k8s.io/v1beta1\n"
        + "      command: /bin/sh\n      args:\n      - " + JSON.writeValueAsString(script.toString())
        + "\n      - " + JSON.writeValueAsString(count.toString())
        + "\n      - " + JSON.writeValueAsString(response)
        + "\n      interactiveMode: Never\n      provideClusterInfo: false\n";
    Files.writeString(file, "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n"
        + "  cluster:\n    server: http://127.0.0.1:1/\nusers:\n- name: u\n  user:\n"
        + user + "contexts:\n- name: probe\n  context:\n    cluster: c\n    user: u\n"
        + "current-context: probe\n");
    try {
      Config initial = Config.fromKubeconfig(file.toFile());
      int initialExecutions = Files.readString(count).length();
      Config refreshed = initial.refresh();
      int totalExecutions = Files.readString(count).length();
      if (initialExecutions != 1 || totalExecutions != 2) {
        throw new AssertionError(mode + " executions=" + initialExecutions + "/" + totalExecutions);
      }
      if (!"synthetic-token".equals(initial.getAutoOAuthToken())
          || !"synthetic-token".equals(refreshed.getAutoOAuthToken())) {
        throw new AssertionError(mode + " did not preserve synthetic token");
      }
      if (initial.getClientCertData() != null || refreshed.getClientCertData() != null) {
        throw new AssertionError(mode + " unexpectedly selected a certificate");
      }
      var result = new LinkedHashMap<String, Object>();
      result.put("case", mode);
      result.put("initialExecutions", initialExecutions);
      result.put("totalAfterRefresh", totalExecutions);
      result.put("initialToken", initial.getAutoOAuthToken());
      result.put("refreshedToken", refreshed.getAutoOAuthToken());
      result.put("certificateSelected", false);
      System.out.println(JSON.writeValueAsString(result));
    } finally {
      Files.deleteIfExists(count);
      Files.deleteIfExists(script);
      Files.deleteIfExists(file);
      Files.delete(dir);
    }
  }
}
