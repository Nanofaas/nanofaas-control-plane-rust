package it.unimib.datai.nanofaas.containerdeployment;

import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.controlplane.deployment.ManagedInvocationTarget;
import it.unimib.datai.nanofaas.controlplane.deployment.ProvisionResult;
import it.unimib.datai.nanofaas.controlplane.registry.FunctionUpdateRequest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import tools.jackson.databind.json.JsonMapper;

public final class OrdinaryLifecycleProbe {
    private static final String PREFIX = "nanofaas-echo";
    private static final Duration READINESS_TIMEOUT = Duration.ofMillis(30);

    public static void main(String[] args) throws InterruptedException {
        var spec = JsonMapper.shared().readValue("""
                {"name":"echo","image":"echo:latest","executionMode":"DEPLOYMENT",
                 "timeoutMs":20,"concurrency":2}
                """, FunctionSpec.class);
        runAdmission(spec);
        runRemoval(spec);
        runShortDrain();
        runScaleDown(spec);
        runPartialScaleUp(spec);
        runUpdateGap(spec);
        runOverflow();
    }

    private static void runShortDrain() throws InterruptedException {
        String backend = "http://replica-1:8080";
        var budget = Duration.ofMillis(40);
        try (var factory = new ManagedReplicaPoolFactory();
             var pool = (ManagedReplicaPool) factory.create("short-drain")) {
            pool.updateBackends(List.of(backend));
            var reservation = pool.acquire("short-drain", "1");
            require(reservation != null && reservation.markDispatched(), "fixture could not send");
            pool.beginDrain(backend);

            var started = new AtomicLong();
            var drained = new AtomicBoolean();
            Thread waiter = Thread.ofPlatform().start(() -> {
                started.set(System.nanoTime());
                drained.set(pool.awaitDrained(backend, budget));
            });
            while (waiter.getState() != Thread.State.TIMED_WAITING && waiter.isAlive()) {
                Thread.yield();
            }
            require(waiter.getState() == Thread.State.TIMED_WAITING, "drain did not begin polling");
            reservation.close();
            long releaseNanos = System.nanoTime() - started.get();
            waiter.join();
            require(releaseNanos < budget.toNanos(), "fixture did not release before the deadline");
            require(!drained.get(), "Java observed the release before the deadline");
            require(pool.awaitDrained(backend, Duration.ofMillis(1)), "lease remained held");
            System.out.printf("shortDrain releaseWithinBudget=true first=false immediateRetry=true%n");
        }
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

    private static void runScaleDown(FunctionSpec spec) {
        var adapter = new FakeRuntime(3);
        try (var factory = new ManagedReplicaPoolFactory(); var provider = provider(adapter, factory)) {
            var current = provider.reconcile(spec, 3, savedPrefix());
            try (var retained = requireTarget(provider, current, "retained")) {
                require(retained.replicaId().equals("http://replica-1:8080"), "wrong retained replica");
                require(retained.markDispatched(), "could not occupy the retained replica");
                provider.setReplicas("echo", 1);
                require(adapter.removed.equals(List.of(PREFIX + "-r3", PREFIX + "-r2")), "wrong removal order");
                require(provider.provision(spec).deploymentObjects().equals(current.deploymentObjects()),
                        "scale-down replaced the invocation target");
                try (var after = requireTarget(provider, current, "after-shrink")) {
                    require(after.replicaId().equals(retained.replicaId()), "remaining replica was not admitted");
                }
                System.out.println("scaleDown=removed3Then2 retainedBusyReplica=admitted sameGeneration=true");
            }
        }
    }

    private static void runPartialScaleUp(FunctionSpec spec) {
        var adapter = new FakeRuntime(1, true);
        try (var factory = new ManagedReplicaPoolFactory(); var provider = provider(adapter, factory, 3)) {
            var current = provider.reconcile(spec, 1, savedPrefix());
            try {
                provider.setReplicas("echo", 4);
                throw new AssertionError("scale-up succeeded despite the configured readiness failure");
            } catch (IllegalStateException expected) {
                require(expected.getMessage().equals("fixture readiness failure"), "unexpected scale-up error");
            }
            require(adapter.started.stream().sorted().toList().equals(List.of(2, 3, 4)), "wrong launched indices");
            require(adapter.removed.equals(List.of(PREFIX + "-r3", PREFIX + "-r4")), "wrong suffix cleanup");
            var reported = provider.getReplicaStatus("echo");
            require(reported.readyReplicas() == 2, "ready prefix was not retained");
            require(reported.desiredReplicas() == 2, "status should report the tracked replicas after failure");
            require(provider.provision(spec).deploymentObjects().equals(current.deploymentObjects()),
                    "scale-up replaced the invocation target");
            System.out.printf("partialScaleUp=retained1And2 removed3And4 sameGeneration=true"
                    + " requested=4 reportedDesired=%d reportedReady=%d%n",
                    reported.desiredReplicas(), reported.readyReplicas());
        }
    }

    private static void runUpdateGap(FunctionSpec spec) {
        var adapter = new FakeRuntime(3, true);
        try (var factory = new ManagedReplicaPoolFactory(); var provider = provider(adapter, factory)) {
            provider.reconcile(spec, 3, savedPrefix());
            var patch = JsonMapper.shared().readValue("{\"timeoutMs\":40}", FunctionUpdateRequest.class);
            var updated = patch.applyTo(spec);
            adapter.failStart = 2;
            try {
                provider.updateSpec(updated);
                throw new AssertionError("rolling update succeeded despite replica 2 failure");
            } catch (IllegalStateException expected) {
                require(expected.getMessage().equals("fixture start failure"), "unexpected update failure");
            }
            adapter.failStart = 0;
            provider.updateSpec(updated);
            require(adapter.started.equals(List.of(3, 2)), "identical PATCH retry unexpectedly attempted a launch");
            require(provider.getReplicaStatus("echo").readyReplicas() == 2,
                    "identical PATCH retry unexpectedly repaired the gap");
            require(adapter.removed.equals(List.of(PREFIX + "-r3", PREFIX + "-r2")),
                    "replica 1 should still run with its original timeout");
            System.out.println("identicalTimeoutPatchRetry=returnedSuccess noNewLaunches ready=2 oldReplica1Unchanged=true");
            try {
                provider.setReplicas("echo", 3);
                throw new AssertionError("expected Java to retry at an occupied index");
            } catch (ContainerNameConflictException expected) {
                require(adapter.started.equals(List.of(3, 2, 3)), "wrong retry index");
                var survivors = adapter.containers.stream().map(ManagedContainer::replicaIndex).sorted().toList();
                require(survivors.equals(List.of(1, 3)), "replica gap was not reproduced");
                System.out.printf("failedRollingUpdate=missing2 scaleRetry=conflictAt3 survivors=%s%n", survivors);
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
        return provider(adapter, factory, 0);
    }

    private static LocalManagedDeploymentProvider provider(
            FakeRuntime adapter, ManagedReplicaPoolFactory factory, int unreadyIndex) {
        return new LocalManagedDeploymentProvider("container-local",
                new LocalDeploymentSettings(null, READINESS_TIMEOUT, Duration.ofMillis(5)), adapter,
                new EndpointProbe() {
                    @Override public void awaitReady(String url, Duration timeout, Duration interval) {
                        if (!isReady(url)) throw new IllegalStateException("fixture readiness failure");
                    }
                    @Override public boolean isReady(String url) { return !url.equals(endpoint(unreadyIndex)); }
                }, factory);
    }

    private static String endpoint(int index) {
        return "http://replica-" + index + ":8080";
    }

    private static final class FakeRuntime implements ContainerRuntimeAdapter {
        final List<ManagedContainer> containers = new ArrayList<>();
        final List<String> removed = new ArrayList<>();
        final List<Integer> started = new ArrayList<>();
        final boolean allowStarts;
        int failStart;

        FakeRuntime(int count) {
            this(count, false);
        }

        FakeRuntime(int count, boolean allowStarts) {
            this.allowStarts = allowStarts;
            for (int i = 1; i <= count; i++) {
                containers.add(new ManagedContainer(PREFIX + "-r" + i, i, endpoint(i), true));
            }
        }

        @Override public boolean isAvailable() { return true; }
        @Override public void pullImage(String image) { require(allowStarts, "unexpected pull"); }
        @Override public synchronized ManagedContainer runContainer(ContainerInstanceSpec spec) {
            require(allowStarts, "unexpected start");
            int index = Integer.parseInt(spec.labels().get(LocalManagedDeploymentProvider.REPLICA_LABEL));
            started.add(index);
            if (index == failStart) throw new IllegalStateException("fixture start failure");
            if (containers.stream().anyMatch(replica -> replica.name().equals(spec.containerName()))) {
                throw new ContainerNameConflictException(spec.containerName(), null);
            }
            var replica = new ManagedContainer(spec.containerName(), index, endpoint(index), true);
            containers.add(replica);
            return replica;
        }
        @Override public synchronized void removeContainer(String name) {
            removed.add(name);
            containers.removeIf(container -> container.name().equals(name));
        }
        @Override public synchronized List<ManagedContainer> listManagedContainers(String label) {
            require(label.equals("echo"), "unexpected ownership label");
            return List.copyOf(containers);
        }
    }

    private static void require(boolean condition, String detail) {
        if (!condition) throw new AssertionError(detail);
    }
}
