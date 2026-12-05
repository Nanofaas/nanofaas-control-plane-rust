package it.unimib.datai.nanofaas.modules.containerdeploymentprovider;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

public final class PodmanImageIdProbe {
    public static void main(String[] args) {
        String image = args[1];
        var adapter = new CliContainerRuntimeAdapter(args[0], command -> {
            try {
                var child = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
                var stdout = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                int status = child.waitFor();
                System.out.printf("Podman inspect exit=%d requested=%s returned=%s%n", status, image, stdout.trim());
                if (status != 0 || !image.equals("sha256:" + stdout.trim())) {
                    throw new AssertionError("Podman must report the same complete digest without the prefix");
                }
                return new ExecutionResult(status, stdout);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }, null, "127.0.0.1", () -> 38080);

        try {
            adapter.pullImage(image);
        } catch (IllegalStateException expected) {
            if (!"local immutable image ID unavailable or mismatched".equals(expected.getMessage())) {
                throw expected;
            }
            System.out.println("Java adapter rejected the identical local image");
            return;
        }
        throw new AssertionError("Java accepted the unprefixed local image ID");
    }
}
