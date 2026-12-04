package it.unimib.datai.nanofaas.modules.containerddeploymentprovider;

import io.nanofaas.containerd.Container;
import io.nanofaas.containerd.ContainerState;
import io.nanofaas.containerd.ContainerStatus;
import io.nanofaas.containerd.NetworkAttachment;
import io.nanofaas.containerd.RemoveOptions;
import io.nanofaas.containerd.spi.ContainerdClient;
import io.nanofaas.containerd.spi.Containers;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.containerdeployment.EndpointProbe;
import it.unimib.datai.nanofaas.containerdeployment.ManagedReplicaPoolFactory;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import tools.jackson.databind.json.JsonMapper;

public final class ContainerdNamespaceProbe {
    private static final String SOCKET = "/run/user/1000/containerd/containerd.sock";
    private static final String PREFIX = "nanofaas-echo-092c79e8f8";
    private static final String ID = PREFIX + "-r1";

    public static void main(String[] args) {
        FunctionSpec spec = JsonMapper.shared().readValue("""
                {"name":"echo","image":"echo:1","executionMode":"DEPLOYMENT","timeoutMs":1000,"concurrency":1}
                """, FunctionSpec.class);
        var original = new Inventory("original", "10.10.0.2");
        var replacement = new Inventory("other", "10.20.0.2");
        Map<String, String> saved;
        try (var pool = new ManagedReplicaPoolFactory(); var provider = original.provider(pool)) {
            saved = provider.reconcile(spec, 1, Map.of("containerNamePrefix", PREFIX)).deploymentObjects();
        }
        check(original.probed.equals(List.of("http://10.10.0.2:8080")), "original deployment not recovered");
        check(saved.keySet().equals(Set.of("containerNamePrefix", "invocationTargetInstance")),
                "unexpected saved metadata " + saved.keySet());

        try (var pool = new ManagedReplicaPoolFactory(); var provider = replacement.provider(pool)) {
            provider.reconcile(spec, 1, saved);
            check(replacement.probed.equals(List.of("http://10.20.0.2:8080")), "other deployment not adopted");
            provider.deprovision(spec.name());
        }
        check(original.present && !replacement.present, "only the other namespace should have lost its container");
        check(replacement.removals.equals(List.of(ID)), "unexpected removals");
        System.out.printf("savedNamespace=%s adoptedNamespace=%s removed=%s originalStillPresent=%s%n",
                original.namespace, replacement.namespace, replacement.removals, original.present);
    }

    private static final class Inventory {
        final String namespace;
        final String ip;
        final List<String> probed = new ArrayList<>();
        final List<String> removals = new ArrayList<>();
        boolean present = true;

        Inventory(String namespace, String ip) {
            this.namespace = namespace;
            this.ip = ip;
        }

        ContainerdDeploymentProvider provider(ManagedReplicaPoolFactory pool) {
            Container container = new Container(ID, "echo:1", "overlayfs", ID, Instant.EPOCH,
                    Map.of("io.nanofaas.backend", "containerd", "io.nanofaas.managed", "true",
                            "io.nanofaas.function", "echo", "io.nanofaas.replica", "1"));
            Containers containers = fake(Containers.class, (proxy, method, args) -> switch (method.getName()) {
                case "pendingRemovals" -> List.of();
                case "list" -> present ? List.of(container) : List.of();
                case "inspect" -> new ContainerStatus(ID, "echo:1", ContainerState.RUNNING, 123, null,
                        ID, Instant.EPOCH);
                case "networkAttachment" ->
                        new NetworkAttachment(List.of(ip + "/24"), List.of(), List.of(), List.of(), null);
                case "remove" -> {
                    check(present && ID.equals(args[0]), "unexpected container removal");
                    RemoveOptions options = (RemoveOptions) args[1];
                    check(options.force() && options.removeSnapshot(), "unexpected cleanup options");
                    removals.add((String) args[0]);
                    present = false;
                    yield null;
                }
                default -> throw new AssertionError("unexpected container operation " + method.getName());
            });
            ContainerdClient client = fake(ContainerdClient.class, (proxy, method, args) -> switch (method.getName()) {
                case "containers" -> containers;
                case "namespace" -> namespace;
                default -> throw new AssertionError("unexpected client operation " + method.getName());
            });
            ContainerdProperties properties = new ContainerdProperties(
                    SOCKET, namespace, null, null, null, Path.of("/tmp/probe-config"),
                    Path.of("/tmp/probe-cni-cache"), Path.of("/tmp/probe-state"),
                    null, null, null, null, null, null, null, null, null, null, null);
            EndpointProbe endpoint = new EndpointProbe() {
                @Override public boolean isReady(String url) { return true; }
                @Override public void awaitReady(String url, Duration timeout, Duration interval) { probed.add(url); }
            };
            return new ContainerdDeploymentProvider(new ContainerdRuntimeAdapter(client, properties),
                    properties, endpoint, pool);
        }
    }

    private static <T> T fake(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
