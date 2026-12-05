package it.unimib.datai.nanofaas.modules.containerdeploymentprovider;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class LocalDeployTagProbe {
    public static void main(String[] args) {
        var commands = new ArrayList<List<String>>();
        var adapter = new CliContainerRuntimeAdapter(args[0], command -> {
            commands.add(List.copyOf(command));
            try {
                var child = new ProcessBuilder(command).redirectErrorStream(true).start();
                String output = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                return new ExecutionResult(child.waitFor(), output);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }, null, "127.0.0.1", () -> 38080);

        try {
            adapter.pullImage(args[1]);
        } catch (IllegalStateException expected) {
            if (!commands.equals(List.of(List.of(args[0], "pull", args[1])))
                    || !expected.getMessage().startsWith("Failed to pull image")) {
                throw expected;
            }
            System.out.println("javaAdapter=pull-on-local-tag result=rejected");
            return;
        }
        throw new AssertionError("Java accepted the synthetic local tag without a registry");
    }
}
