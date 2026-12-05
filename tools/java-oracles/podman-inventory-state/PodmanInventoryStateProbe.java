package it.unimib.datai.nanofaas.modules.containerdeploymentprovider;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

public final class PodmanInventoryStateProbe {
    public static void main(String[] args) {
        var adapter = new CliContainerRuntimeAdapter(args[0], command -> {
            try {
                var child = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
                var stdout = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                int status = child.waitFor();
                System.out.printf("Podman inventory exit=%d returned=%s%n", status, stdout.trim());
                return new ExecutionResult(status, stdout);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }, null, "127.0.0.1", () -> 38080);

        var replicas = adapter.listManagedContainers("echo");
        if (replicas.size() != 1 || replicas.getFirst().running()) {
            throw new AssertionError("Expected Java to misclassify the running replica as stopped");
        }
        System.out.println("Java adapter reported running=false");
    }
}
