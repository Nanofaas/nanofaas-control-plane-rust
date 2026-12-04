package it.unimib.datai.nanofaas.modules.containerdeploymentprovider;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

public final class CliOutputProbe {
    public static void main(String[] args) throws Exception {
        if (args.length == 1) {
            System.out.print("x".repeat(Integer.parseInt(args[0])));
            return;
        }

        var executor = new ProcessCliCommandExecutor(Duration.ofMillis(1200));
        var small = executor.run(childCommand(128));
        var large = executor.run(childCommand(262_144));

        var child = new ProcessBuilder(childCommand(262_144)).start();
        int drainedBytes;
        try (var stdout = child.getInputStream()) {
            drainedBytes = stdout.readAllBytes().length;
        }
        int drainedExit = child.waitFor();
        System.out.printf("small: exit=%d bytes=%d%n", small.exitCode(), small.output().length());
        System.out.printf("large: exit=%d timeout=%b%n", large.exitCode(), large.output().startsWith("Timed out"));
        System.out.printf("drained: exit=%d bytes=%d%n", drainedExit, drainedBytes);
        if (small.exitCode() != 0 || small.output().length() != 128
                || large.exitCode() != 124 || !large.output().startsWith("Timed out")
                || drainedExit != 0 || drainedBytes != 262_144) {
            throw new AssertionError("Unexpected CLI output probe results");
        }
    }

    private static List<String> childCommand(int bytes) {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        return List.of(java, "-cp", System.getProperty("java.class.path"),
                CliOutputProbe.class.getName(), Integer.toString(bytes));
    }
}
