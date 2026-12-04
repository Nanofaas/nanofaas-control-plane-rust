package it.unimib.datai.nanofaas.modules.containerdeploymentprovider;

import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.containerdeployment.ContainerInstanceSpec;
import it.unimib.datai.nanofaas.containerdeployment.ContainerRuntimeAdapter;
import it.unimib.datai.nanofaas.containerdeployment.ManagedContainer;
import it.unimib.datai.nanofaas.controlplane.deployment.ProvisionResult;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;

public class ContainerNamespaceProbe {
    public static void main(String[] args) throws Exception {
        var listed = new ArrayList<String>();
        var removed = new ArrayList<String>();
        var adapter = new ContainerRuntimeAdapter() {
            @Override public boolean isAvailable() { return true; }
            @Override public void pullImage(String image) { throw new AssertionError("pull called"); }
            @Override public ManagedContainer runContainer(ContainerInstanceSpec spec) {
                throw new AssertionError("start called");
            }
            @Override public void removeContainer(String name) { removed.add(name); }
            @Override public List<ManagedContainer> listManagedContainers(String label) {
                listed.add(label);
                return label.equals("new/echo")
                    ? List.of(new ManagedContainer("new-nanofaas-echo-092c79e8f80e559e-r1", 1, null, false))
                    : List.of();
            }
        };
        var spec = JsonMapper.builder().build().readValue(
                "{\"name\":\"echo\",\"image\":\"local/echo\",\"executionMode\":\"DEPLOYMENT\"}", FunctionSpec.class);
        var properties = new ContainerLocalProperties("docker-java", "127.0.0.1",
                null, null, null, null, null, "new");
        // Neither the readiness probe nor the pool is used when reconciliation fails before discovery.
        try (var provider = new ContainerLocalDeploymentProvider(adapter, properties, null, null)) {
            var oldObjects = Map.of(ProvisionResult.CONTAINER_NAME_PREFIX, "old-nanofaas-echo-092c79e8f80e559e");
            try {
                provider.reconcile(spec, 1, oldObjects);
                throw new AssertionError("foreign saved identity was accepted");
            } catch (IllegalArgumentException expected) {
                System.out.println("reconcile rejected foreign persisted prefix");
            }
            if (!listed.isEmpty() || !removed.isEmpty()) throw new AssertionError("reconcile touched current namespace");
            provider.deprovision(spec.name());
            System.out.printf("deprovision listed=%s removed=%s%n", listed, removed);
            if (!listed.equals(List.of("new/echo"))
                    || !removed.equals(List.of("new-nanofaas-echo-092c79e8f80e559e-r1"))) {
                throw new AssertionError("unexpected teardown result");
            }
        }
    }
}
