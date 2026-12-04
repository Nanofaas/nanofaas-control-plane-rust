package it.unimib.datai.nanofaas.containerdeployment;

import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.controlplane.deployment.ManagedInvocationTarget;
import it.unimib.datai.nanofaas.controlplane.deployment.ProvisionResult;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;

public final class OrdinaryLifecycleProbe {
    private static final String PREFIX = "nanofaas-echo";
    private static final Duration READINESS_TIMEOUT = Duration.ofMillis(30);

    public static void main(String[] args) {
        var spec = JsonMapper.shared().readValue("""
                {"name":"echo","image":"echo:latest","executionMode":"DEPLOYMENT",
                 "timeoutMs":20,"concurrency":2}
                """, FunctionSpec.class);
        runAdmission(spec);
        runRemoval(spec);
        runOverflow();
    }

    private static void runAdmission(FunctionSpec spec) {
        var adapter = new FakeRuntime(2);
        try (var factory = new ManagedReplicaPoolFactory(); var provider = provider(adapter, factory)) {
            var initial = provider.reconcile(spec, 2, savedPrefix());
            var targets = new ArrayList<ManagedInvocationTarget>();
            try {
                for (int i = 0; i < 4; i++) {
                    targets.add(requireTarget(provider, initial, "exec-" + i));
                }
                var order = targets.stream().map(ManagedInvocationTarget::replicaId).toList();
                require(order.equals(List.of("http://replica-1:8080", "http://replica-2:8080",
                        "http://replica-1:8080", "http://replica-2:8080")), "unexpected selection order");
                require(provider.acquireInvocationTarget("echo", initial.deploymentObjects(), "extra", "1")
                        .target() == null, "capacity did not refuse the fifth request");

                var replaced = provider.reconcile(spec, 2, savedPrefix());
                require(!targets.getFirst().markDispatched(), "retired lease could dispatch");
                require(provider.acquireInvocationTarget("echo", initial.deploymentObjects(), "stale", "1")
                        .target() == null, "retired generation could acquire");
                try (var current = requireTarget(provider, replaced, "current")) {
                    require(current.markDispatched(), "current generation could not dispatch");
                }
                System.out.printf("order=%s extra=refused oldGeneration=refused newGeneration=admitted%n", order);
            } finally {
                targets.forEach(ManagedInvocationTarget::close);
            }
        }
    }

    private static void runRemoval(FunctionSpec spec) {
        var adapter = new FakeRuntime(1);
        try (var factory = new ManagedReplicaPoolFactory(); var provider = provider(adapter, factory)) {
            var current = provider.reconcile(spec, 1, savedPrefix());
            try (var inFlight = requireTarget(provider, current, "still-running")) {
                require(inFlight.markDispatched(), "fixture could not send");
                try {
                    provider.setReplicas("echo", 0);
                    throw new AssertionError("scale-down succeeded while the replica was busy");
                } catch (IllegalStateException expected) {
                    require(expected.getMessage().contains("still physically occupied"), "unexpected scale failure");
                }
                require(adapter.removed.isEmpty(), "scale-down removed the busy container");
                long started = System.nanoTime();
                provider.deprovision("echo");
                require(System.nanoTime() - started >= Duration.ofMillis(spec.timeoutMs()).toNanos(),
                        "DELETE did not wait for the drain budget");
                require(adapter.removed.equals(List.of(PREFIX + "-r1")), "DELETE did not remove the container");
                System.out.println("busyScaleDown=refusedWithoutRemoval busyDelete=removedAfterDrainBudget");
            }
        }
    }

    private static void runOverflow() {
        var spec = JsonMapper.shared().readValue("""
                {"name":"echo","image":"echo:latest","executionMode":"DEPLOYMENT",
                 "timeoutMs":20,"concurrency":1073741824}
                """, FunctionSpec.class);
        var adapter = new FakeRuntime(2);
        try (var factory = new ManagedReplicaPoolFactory(); var provider = provider(adapter, factory)) {
            var current = provider.reconcile(spec, 2, savedPrefix());
            try (var first = requireTarget(provider, current, "first")) {
                require(first.markDispatched(), "could not send the first reservation");
                var second = provider.acquireInvocationTarget("echo", current.deploymentObjects(), "second", "1");
                require(second.target() == null, "did not reproduce collapsed global capacity");
                System.out.printf("overflow replicas=2 perReplica=%d admitted=1 second=refused%n", spec.concurrency());
            }
        }
    }

    private static Map<String, String> savedPrefix() {
        return Map.of(ProvisionResult.CONTAINER_NAME_PREFIX, PREFIX);
    }

    private static ManagedInvocationTarget requireTarget(
            LocalManagedDeploymentProvider provider, ProvisionResult deployment, String id) {
        var target = provider.acquireInvocationTarget("echo", deployment.deploymentObjects(), id, "1").target();
        require(target != null, "could not reserve " + id);
        return target;
    }

    private static LocalManagedDeploymentProvider provider(FakeRuntime adapter, ManagedReplicaPoolFactory factory) {
        return new LocalManagedDeploymentProvider("container-local",
                new LocalDeploymentSettings(null, READINESS_TIMEOUT, Duration.ofMillis(5)), adapter,
                new EndpointProbe() {
                    @Override public void awaitReady(String url, Duration timeout, Duration interval) { }
                    @Override public boolean isReady(String url) { return true; }
                }, factory);
    }

    private static final class FakeRuntime implements ContainerRuntimeAdapter {
        final List<ManagedContainer> containers = new ArrayList<>();
        final List<String> removed = new ArrayList<>();

        FakeRuntime(int count) {
            for (int i = 1; i <= count; i++) {
                containers.add(new ManagedContainer(PREFIX + "-r" + i, i, "http://replica-" + i + ":8080", true));
            }
        }

        @Override public boolean isAvailable() { return true; }
        @Override public void pullImage(String image) { throw new AssertionError("unexpected pull"); }
        @Override public ManagedContainer runContainer(ContainerInstanceSpec spec) {
            throw new AssertionError("unexpected start");
        }
        @Override public void removeContainer(String name) {
            removed.add(name);
            containers.removeIf(container -> container.name().equals(name));
        }
        @Override public List<ManagedContainer> listManagedContainers(String label) {
            require(label.equals("echo"), "unexpected ownership label");
            return List.copyOf(containers);
        }
    }

    private static void require(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }
}
