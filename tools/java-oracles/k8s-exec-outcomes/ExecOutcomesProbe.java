package it.unimib.datai.nanofaas.modules.k8s.config;

import io.fabric8.kubernetes.client.Config;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;

/**
 * Original Fabric8 8.0.0 Config parsing/refresh with synthetic local exec
 * outcomes. No NanoFaaS factory, HTTP send, TLS handshake or real credential.
 */
public final class ExecOutcomesProbe {
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final String INLINE_FALLBACK = "inline-fallback";

  public static void main(String[] args) throws Exception {
    for (String mode : List.of(
        "valid-token",
        "malformed-json",
        "missing-api-version",
        "mismatched-api-version",
        "missing-status",
        "missing-token",
        "empty-token",
        "cert-only",
        "token-and-cert",
        "valid-yaml",
        "stderr-before-stdout",
        "stderr-after-stdout",
        "literal-argv-expansion",
        "nonzero-exit-valid",
        "missing-command",
        "non-executable-command",
        "path-override-control")) {
      run(mode);
    }
  }

  private static String credentialJsonWithToken(String token) throws Exception {
    Map<String, Object> credential = new LinkedHashMap<>();
    credential.put("apiVersion", "client.authentication.k8s.io/v1beta1");
    credential.put("kind", "ExecCredential");
    Map<String, Object> status = new LinkedHashMap<>();
    status.put("token", token);
    credential.put("status", status);
    return JSON.writeValueAsString(credential);
  }

  private static String credentialJson(String mode) throws Exception {
    Map<String, Object> credential = new LinkedHashMap<>();
    if (!mode.equals("missing-api-version")) {
      credential.put("apiVersion", mode.equals("mismatched-api-version")
          ? "client.authentication.k8s.io/v1alpha1"
          : "client.authentication.k8s.io/v1beta1");
    }
    credential.put("kind", "ExecCredential");
    if (mode.equals("missing-status")) {
      return JSON.writeValueAsString(credential);
    }
    Map<String, Object> status = new LinkedHashMap<>();
    switch (mode) {
      case "valid-token" -> status.put("token", "synthetic-token");
      case "malformed-json" -> {
        return "{not valid json";
      }
      case "missing-token" -> {
        // no token, no certificate
      }
      case "empty-token" -> status.put("token", "");
      case "cert-only" -> {
        status.put("clientCertificateData", "synthetic-invalid-certificate");
        status.put("clientKeyData", "synthetic-invalid-key");
      }
      case "token-and-cert" -> {
        status.put("token", "synthetic-token-and-cert");
        status.put("clientCertificateData", "synthetic-invalid-certificate");
        status.put("clientKeyData", "synthetic-invalid-key");
      }
      case "literal-argv-expansion" -> status.put("token", "synthetic-literal-token");
      case "nonzero-exit-valid" -> status.put("token", "synthetic-nonzero-token");
      case "stderr-before-stdout", "stderr-after-stdout" -> status.put("token", "synthetic-stderr-token");
      case "path-override-control" -> status.put("token", "synthetic-token-host");
      default -> status.put("token", "synthetic-token");
    }
    credential.put("status", status);
    return JSON.writeValueAsString(credential);
  }

  private static String credentialYaml() {
    return "apiVersion: client.authentication.k8s.io/v1beta1\n"
        + "kind: ExecCredential\n"
        + "status:\n"
        + "  token: synthetic-yaml-token\n";
  }

  private static String responseFor(String mode) throws Exception {
    if (mode.equals("valid-yaml")) {
      return credentialYaml();
    }
    return credentialJson(mode);
  }

  private static String scriptFor(String mode) {
    StringBuilder script = new StringBuilder();
    script.append("printf x >> \"$1\"\n");
    if (mode.equals("stderr-before-stdout")) {
      script.append("printf 'synthetic stderr diagnostic\\n' >&2\n");
    }
    if (mode.equals("literal-argv-expansion")) {
      script.append("printf '%s' \"$2\" > \"$3\"\n");
    }
    script.append("cat \"$4\"\n");
    if (mode.equals("stderr-after-stdout")) {
      script.append("printf 'synthetic stderr diagnostic\\n' >&2\n");
    }
    script.append("exit ").append(mode.equals("nonzero-exit-valid") ? "7" : "0").append("\n");
    return script.toString();
  }

  private static String yamlString(String value) throws Exception {
    return JSON.writeValueAsString(value);
  }

  private static String pathScript(Path count, String tokenJson) throws Exception {
    return "#!/bin/sh\n"
        + "printf x >> " + yamlString(count.toString()) + "\n"
        + "printf '%s\\n' " + yamlString(tokenJson) + "\n";
  }

  private static void run(String mode) throws Exception {
    Path dir = Files.createTempDirectory("nanofaas-exec-outcomes-");
    Path count = dir.resolve("count");
    Path capture = dir.resolve("captured");
    Path script = dir.resolve("exec.sh");
    Path responseFile = dir.resolve("response");
    Path file = dir.resolve("config");
    String literalArg = mode.equals("literal-argv-expansion")
        ? "$(printf synthetic-expanded)"
        : "literal-argument";
    try {
      String command;
      List<String> execArgs = new ArrayList<>();
      String envYaml = "";
      if (mode.equals("missing-command")) {
        command = "definitely-missing-nanofaas-exec";
        execArgs.add("arg");
      } else if (mode.equals("non-executable-command")) {
        Path nonExecutable = dir.resolve("non-executable");
        Files.writeString(nonExecutable, "#!/bin/sh\nexit 0\n");
        command = nonExecutable.toString();
        execArgs.add("arg");
      } else if (mode.equals("path-override-control")) {
        command = "printf";
        execArgs.add("%s\\n");
        execArgs.add(credentialJsonWithToken("synthetic-token-host"));
        Path pathPrintf = dir.resolve("printf");
        Files.writeString(
            pathPrintf,
            pathScript(count, credentialJsonWithToken("synthetic-token-env")));
        if (!pathPrintf.toFile().setExecutable(true)) {
          throw new IllegalStateException("cannot make synthetic printf executable");
        }
        envYaml = "      env:\n      - name: PATH\n        value: "
            + yamlString(dir.toString()) + "\n";
      } else {
        command = "/bin/sh";
        Files.writeString(script, scriptFor(mode));
        Files.writeString(responseFile, responseFor(mode));
        execArgs.add(script.toString());
        execArgs.add(count.toString());
        execArgs.add(literalArg);
        execArgs.add(capture.toString());
        execArgs.add(responseFile.toString());
      }

      String user = "    token: " + INLINE_FALLBACK + "\n"
          + "    exec:\n"
          + "      apiVersion: client.authentication.k8s.io/v1beta1\n"
          + "      command: " + yamlString(command) + "\n"
          + "      args:\n";
      for (String arg : execArgs) {
        user += "      - " + yamlString(arg) + "\n";
      }
      user += envYaml
          + "      interactiveMode: Never\n"
          + "      provideClusterInfo: false\n";
      Files.writeString(file, "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n"
          + "  cluster:\n    server: http://127.0.0.1:1/\nusers:\n- name: u\n  user:\n"
          + user + "contexts:\n- name: probe\n  context:\n    cluster: c\n    user: u\n"
          + "current-context: probe\n");

      var result = new LinkedHashMap<String, Object>();
      result.put("case", mode);
      String failure = null;
      Config initial = null;
      Config refreshed = null;
      try {
        initial = Config.fromKubeconfig(file.toFile());
      } catch (RuntimeException error) {
        failure = error.getClass().getName();
      }
      int initialExecutions = countExecutions(count);
      String capturedInitial = readCapture(capture);
      if (initial != null) {
        try {
          refreshed = initial.refresh();
        } catch (RuntimeException error) {
          failure = error.getClass().getName();
        }
      }
      int totalExecutions = countExecutions(count);
      String capturedRefreshed = readCapture(capture);

      result.put("failure", failure);
      result.put("initialExecutions", initialExecutions);
      result.put("totalAfterRefresh", totalExecutions);
      result.put("initialToken", initial == null ? null : initial.getAutoOAuthToken());
      result.put("refreshedToken", refreshed == null ? null : refreshed.getAutoOAuthToken());
      result.put("initialCertificateSelected",
          initial != null && initial.getClientCertData() != null);
      result.put("refreshedCertificateSelected",
          refreshed != null && refreshed.getClientCertData() != null);
      result.put("literalArg", literalArg);
      result.put("capturedInitialArg", capturedInitial);
      result.put("capturedRefreshedArg", capturedRefreshed);
      result.put("pathProbeScriptExecuted",
          mode.equals("path-override-control") && totalExecutions > 0);
      System.out.println(JSON.writeValueAsString(result));
    } finally {
      Files.deleteIfExists(count);
      Files.deleteIfExists(capture);
      Files.deleteIfExists(script);
      Files.deleteIfExists(responseFile);
      Files.deleteIfExists(file);
      Files.deleteIfExists(dir.resolve("non-executable"));
      Files.deleteIfExists(dir.resolve("printf"));
      Files.delete(dir);
    }
  }

  private static int countExecutions(Path count) throws Exception {
    return Files.exists(count) ? Files.readString(count).length() : 0;
  }

  private static String readCapture(Path capture) throws Exception {
    return Files.exists(capture) ? Files.readString(capture) : null;
  }
}
