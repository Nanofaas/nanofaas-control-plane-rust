package it.unimib.datai.nanofaas.modules.containerdeploymentprovider;

import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.containerdeployment.ManagedReplicaPoolFactory;
import it.unimib.datai.nanofaas.controlplane.deployment.ProvisionResult;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;

public class CliTransientDiscoveryProbe {
    public static void main(String[] args) throws Exception {
        var prefix = "nanofaas-echo-092c79e8f80e559e";
        var existing = prefix + "-r1";
        var commands = new ArrayList<List<String>>();
        var alive = new boolean[]{true};
        CliCommandExecutor executor = command -> {
            commands.add(List.copyOf(command));
            return switch (command.get(1)) {
                case "ps" -> ExecutionResult.success(alive[0] ? existing + "\trunning\n" : "");
                case "port" -> ExecutionResult.failure(1, "temporary daemon error");
                case "rm" -> {
                    if (!command.equals(List.of("docker", "rm", "-f", existing))) {
                        throw new AssertionError(command);
                    }
                    alive[0] = false;
                    yield ExecutionResult.success(existing);
                }
                case "run" -> ExecutionResult.failure(125, "runtime temporarily unavailable");
                default -> throw new AssertionError(command);
            };
        };
        var spec = JsonMapper.builder().build().readValue(
                "{\"name\":\"echo\",\"image\":\"local/echo\",\"executionMode\":\"DEPLOYMENT\"}", FunctionSpec.class);
        var properties = new ContainerLocalProperties("docker", "127.0.0.1",
                null, null, null, null, null, null);
        var adapter = new CliContainerRuntimeAdapter("docker", executor, null, "127.0.0.1", () -> 30080);
        try (var pools = new ManagedReplicaPoolFactory();
             var provider = new ContainerLocalDeploymentProvider(adapter, properties, null, pools)) {
            try {
                provider.reconcile(spec, 1, Map.of(ProvisionResult.CONTAINER_NAME_PREFIX, prefix));
                throw new AssertionError("replacement unexpectedly succeeded");
            } catch (IllegalStateException expected) {
                if (!expected.getMessage().contains("runtime temporarily unavailable")) throw expected;
            }
        }
        var operations = commands.stream().map(argv -> argv.get(1)).toList();
        System.out.printf("operations=%s originalReplicaAlive=%s%n", operations, alive[0]);
        if (!operations.equals(List.of("ps", "port", "port", "port", "rm", "run", "ps")) || alive[0]) {
            throw new AssertionError("unexpected recovery trace");
        }
    }
}
