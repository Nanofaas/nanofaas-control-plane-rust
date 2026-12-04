package it.unimib.datai.nanofaas.containerdeployment;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

public final class DrainDeadlineProbe {
    private static final String BACKEND = "http://127.0.0.1:8080";
    private static final Duration DRAIN_BUDGET = Duration.ofMillis(20);

    public static void main(String[] args) {
        check(false);
        check(true);
    }

    private static void check(boolean quiesce) {
        var probe = new RuntimeExecutionProbe() {
            @Override
            public String eligibleIncarnation(URI backend) {
                return "runtime-1";
            }

            @Override
            public ExecutionObservation observe(URI backend, String executionId) {
                try {
                    Thread.sleep(Duration.ofMillis(150));
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    return ExecutionObservation.unknown();
                }
                return new ExecutionObservation("RELEASED", "runtime-1", executionId, "1", true);
            }
        };
        try (var pool = new ManagedReplicaPool(probe, Runnable::run, Duration.ZERO)) {
            pool.enablePhysicalSlots();
            pool.updateBackends(List.of(BACKEND));
            try (var target = pool.acquire("exec", "1")) {
                if (target == null || !target.markDispatched()) {
                    throw new AssertionError("could not occupy the only replica");
                }
                if (quiesce) {
                    pool.beginQuiesce();
                } else {
                    pool.beginDrain(BACKEND);
                }
                long started = System.nanoTime();
                boolean success = quiesce
                        ? pool.awaitQuiesced(DRAIN_BUDGET)
                        : pool.awaitDrained(BACKEND, DRAIN_BUDGET);
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                System.out.printf("%s budget=%dms elapsed=%dms success=%s%n",
                        quiesce ? "quiesce" : "drain", DRAIN_BUDGET.toMillis(), elapsed, success);
                if (!success || elapsed < 120) {
                    throw new AssertionError("did not reproduce success after the deadline");
                }
            }
        }
    }
}
