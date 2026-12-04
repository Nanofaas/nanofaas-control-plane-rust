package it.unimib.datai.nanofaas.containerdeployment;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;

public final class ExecutionAdmissionProbe {
    private static final String FIRST = "http://first:8080";
    private static final String SECOND = "http://second:8080";

    public static void main(String[] args) {
        var pendingProbes = new ArrayDeque<Runnable>();
        var probe = new RuntimeExecutionProbe() {
            @Override
            public String eligibleIncarnation(URI backend) {
                return backend.getHost();
            }

            @Override
            public ExecutionObservation observe(URI backend, String executionId) {
                return new ExecutionObservation("RELEASED", backend.getHost(), executionId, "1", true);
            }
        };

        try (var pool = new ManagedReplicaPool(probe, pendingProbes::add, Duration.ofSeconds(2))) {
            pool.enablePhysicalSlots();
            pool.updateBackends(List.of(FIRST, SECOND));
            try (var first = pool.acquire("exec", "1")) {
                require(first != null && first.replicaId().equals(FIRST), "initial reservation");
                require(pool.acquire("exec", "2") == null, "duplicate while reserved");
                require(first.markDispatched(), "initial dispatch");
                require(pool.acquire("exec", "2") == null, "duplicate after dispatch");
            }

            require(pool.acquire("exec", "2") == null, "duplicate after logical close");
            try (var unrelated = pool.acquire("other", "1")) {
                require(unrelated != null && unrelated.replicaId().equals(SECOND), "other execution uses second replica");
            }
            require(pendingProbes.size() == 1, "exactly one pending receipt observer");
            pendingProbes.remove().run();

            try (var retry = pool.acquire("exec", "2")) {
                require(retry != null && retry.replicaId().equals(FIRST), "retry admitted only after proof");
            }
            System.out.println("sameExecution=refusedWhileReserved,refusedAfterSend,refusedAfterClose,admittedAfterReceipt");
            System.out.println("unrelatedExecution=admittedOnSecondReplica");
        }
    }

    private static void require(boolean condition, String step) {
        if (!condition) {
            throw new AssertionError(step);
        }
    }
}
