package it.unimib.datai.nanofaas.modules.concurrencycontrol;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import it.unimib.datai.nanofaas.common.model.ConcurrencyControlConfig;
import it.unimib.datai.nanofaas.common.model.ConcurrencyControlMode;
import it.unimib.datai.nanofaas.common.model.ExecutionMode;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.common.model.RuntimeMode;
import it.unimib.datai.nanofaas.common.model.ScalingConfig;
import it.unimib.datai.nanofaas.common.model.ScalingMetric;
import it.unimib.datai.nanofaas.common.model.ScalingStrategy;
import it.unimib.datai.nanofaas.controlplane.capacity.FunctionGeneration;
import it.unimib.datai.nanofaas.controlplane.registry.FunctionCatalogView;
import it.unimib.datai.nanofaas.controlplane.registry.FunctionDefaults;
import it.unimib.datai.nanofaas.controlplane.registry.FunctionSpecResolver;
import it.unimib.datai.nanofaas.controlplane.registry.RegisteredFunction;
import it.unimib.datai.nanofaas.controlplane.service.InvocationObservations;
import it.unimib.datai.nanofaas.workloadmetrics.WorkloadCapacityController;
import it.unimib.datai.nanofaas.workloadmetrics.WorkloadMetricsSource;
import org.slf4j.LoggerFactory;
import org.slf4j.RecordingLogger;

import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs the extracted production ConcurrencyGovernor.governLoop against deterministic fixtures.
 * The driver does not copy the switch or the clamp arithmetic; it only supplies the collaborators
 * the production constructor requires.
 */
public final class DefectProbe {

    private static boolean failed;

    public static void main(String[] args) {
        probeNullModeOrdering();
        probeFloorAboveCeiling();
        if (failed) {
            System.out.println("OVERALL FAIL");
            System.exit(1);
        }
        System.out.println("OVERALL PASS");
    }

    // ---------------------------------------------------------------- candidate 1

    private static void probeNullModeOrdering() {
        scenario("CANDIDATE 1: EXTERNAL/LOCAL concurrencyControl.mode=null");

        FunctionSpec badExternal = resolver().resolve(
                spec("bad-external", ExecutionMode.EXTERNAL, 12, ccNullMode()));
        check(control(badExternal) != null && control(badExternal).mode() == null,
                "resolver accepts EXTERNAL concurrencyControl with null mode",
                "resolved mode=" + modeOf(badExternal));

        FunctionSpec badLocal = resolver().resolve(
                spec("bad-local", ExecutionMode.LOCAL, 12, ccNullMode()));
        check(control(badLocal) != null && control(badLocal).mode() == null,
                "resolver accepts LOCAL concurrencyControl with null mode",
                "resolved mode=" + modeOf(badLocal));

        FunctionSpec healthy = resolver().resolve(
                spec("healthy", ExecutionMode.EXTERNAL, 12, ccStatic(2)));
        check(control(healthy) != null && control(healthy).mode() == ConcurrencyControlMode.STATIC_PER_POD,
                "healthy control resolves to STATIC_PER_POD",
                "resolved mode=" + modeOf(healthy));

        RunResult healthyOnly = run(
                "1A healthy-only control",
                List.of(RegisteredFunction.nonManaged(healthy)),
                Map.of("healthy", 1L));
        check(healthyOnly.updates.get("healthy") != null && healthyOnly.updates.get("healthy") == 2,
                "healthy-only control receives effective concurrency 2",
                "updates=" + healthyOnly.updates);
        check(healthyOnly.errors().isEmpty(),
                "healthy-only control logs no governor error",
                "errors=" + healthyOnly.errors());

        RunResult nullExternalFirst = run(
                "1B null-mode EXTERNAL first, healthy second",
                List.of(RegisteredFunction.nonManaged(badExternal), RegisteredFunction.nonManaged(healthy)),
                Map.of("bad-external", 2L, "healthy", 3L));
        check(nullExternalFirst.updates.isEmpty(),
                "null-mode EXTERNAL first prevents every later capacity update",
                "updates=" + nullExternalFirst.updates);
        check(nullExternalFirst.hasError("Error in concurrency governor loop", NullPointerException.class),
                "actual governLoop caught the null-enum switch failure",
                "errors=" + nullExternalFirst.errors());

        RunResult healthyFirst = run(
                "1C healthy first, null-mode EXTERNAL second",
                List.of(RegisteredFunction.nonManaged(healthy), RegisteredFunction.nonManaged(badExternal)),
                Map.of("healthy", 4L, "bad-external", 5L));
        check(healthyFirst.updates.get("healthy") != null && healthyFirst.updates.get("healthy") == 2,
                "healthy function is governed when it precedes the null-mode function",
                "updates=" + healthyFirst.updates);
        check(!healthyFirst.updates.containsKey("bad-external"),
                "null-mode function receives no update",
                "updates=" + healthyFirst.updates);
        check(healthyFirst.hasError("Error in concurrency governor loop", NullPointerException.class),
                "null-mode failure occurs after the preceding healthy update",
                "errors=" + healthyFirst.errors());

        FunctionSpec fixedExternal = resolver().resolve(
                spec("bad-external", ExecutionMode.EXTERNAL, 12, ccFixed()));
        check(control(fixedExternal) != null && control(fixedExternal).mode() == ConcurrencyControlMode.FIXED,
                "same function with FIXED mode is accepted",
                "resolved mode=" + modeOf(fixedExternal));

        RunResult fixedFirst = run(
                "1D FIXED EXTERNAL first, healthy second",
                List.of(RegisteredFunction.nonManaged(fixedExternal), RegisteredFunction.nonManaged(healthy)),
                Map.of("bad-external", 6L, "healthy", 7L));
        check(fixedFirst.updates.get("bad-external") != null && fixedFirst.updates.get("bad-external") == 12,
                "FIXED control receives its configured concurrency",
                "updates=" + fixedFirst.updates);
        check(fixedFirst.updates.get("healthy") != null && fixedFirst.updates.get("healthy") == 2,
                "healthy function is governed after the same function uses FIXED",
                "updates=" + fixedFirst.updates);
        check(fixedFirst.errors().isEmpty(),
                "FIXED control logs no governor error",
                "errors=" + fixedFirst.errors());

        RunResult nullLocalFirst = run(
                "1E null-mode LOCAL first, healthy second",
                List.of(RegisteredFunction.nonManaged(badLocal), RegisteredFunction.nonManaged(healthy)),
                Map.of("bad-local", 8L, "healthy", 9L));
        check(nullLocalFirst.updates.isEmpty(),
                "null-mode LOCAL first prevents every later capacity update",
                "updates=" + nullLocalFirst.updates);
        check(nullLocalFirst.hasError("Error in concurrency governor loop", NullPointerException.class),
                "actual governLoop caught the null-enum switch failure for LOCAL",
                "errors=" + nullLocalFirst.errors());
    }

    // ---------------------------------------------------------------- candidate 2

    private static void probeFloorAboveCeiling() {
        scenario("CANDIDATE 2: BUDGETED/SOJOURN floor above configured concurrency");

        FunctionSpec invalidBudgetedDeployment = resolver().resolve(
                spec("budgeted-dep", ExecutionMode.DEPLOYMENT, 4, ccBudgeted(10, null, 250L, 1.0)));
        check(control(invalidBudgetedDeployment) != null
                        && control(invalidBudgetedDeployment).mode() == ConcurrencyControlMode.BUDGETED
                        && control(invalidBudgetedDeployment).minTargetInFlightPerPod() != null
                        && control(invalidBudgetedDeployment).minTargetInFlightPerPod() == 10
                        && control(invalidBudgetedDeployment).maxTargetInFlightPerPod() == null
                        && invalidBudgetedDeployment.concurrency() == 4,
                "DEPLOYMENT resolver accepts and normalizes BUDGETED min=10 with concurrency=4",
                "control=" + describe(control(invalidBudgetedDeployment)));

        FunctionSpec healthy = resolver().resolve(
                spec("healthy", ExecutionMode.EXTERNAL, 12, ccStatic(2)));

        RunResult invalidBudgetedDeploymentRun = run(
                "2A invalid BUDGETED DEPLOYMENT first, healthy second",
                List.of(RegisteredFunction.nonManaged(invalidBudgetedDeployment), RegisteredFunction.nonManaged(healthy)),
                Map.of("budgeted-dep", 11L, "healthy", 12L));
        check(!invalidBudgetedDeploymentRun.updates.containsKey("budgeted-dep"),
                "invalid BUDGETED DEPLOYMENT skips its capacity update",
                "updates=" + invalidBudgetedDeploymentRun.updates);
        check(invalidBudgetedDeploymentRun.updates.get("healthy") != null
                        && invalidBudgetedDeploymentRun.updates.get("healthy") == 2,
                "later non-BUDGETED healthy function is governed before the shared allocation",
                "updates=" + invalidBudgetedDeploymentRun.updates);
        check(invalidBudgetedDeploymentRun.hasError(
                        "Error in concurrency governor loop", IllegalArgumentException.class),
                "actual governor logged the estimator clamp exception at the loop boundary",
                "errors=" + invalidBudgetedDeploymentRun.errors());

        FunctionSpec validBudgetedShared = resolver().resolve(
                spec("valid-budgeted-shared", ExecutionMode.DEPLOYMENT, 32, ccBudgeted(1, null, 250L, 1.0)));
        RunResult sharedAllocationRun = run(
                "2A2 invalid BUDGETED + valid BUDGETED share one allocation",
                List.of(RegisteredFunction.nonManaged(invalidBudgetedDeployment),
                        RegisteredFunction.nonManaged(validBudgetedShared)),
                Map.of("budgeted-dep", 21L, "valid-budgeted-shared", 22L));
        check(sharedAllocationRun.updates.isEmpty(),
                "one invalid BUDGETED ask aborts the shared allocation, so no BUDGETED function is published",
                "updates=" + sharedAllocationRun.updates);
        check(sharedAllocationRun.hasError(
                        "Error in concurrency governor loop", IllegalArgumentException.class),
                "the shared allocation failure is logged at the loop boundary",
                "errors=" + sharedAllocationRun.errors());

        FunctionSpec invalidBudgetedExternal = resolver().resolve(
                spec("budgeted-ext", ExecutionMode.EXTERNAL, 4, ccBudgeted(10, null, null, 1.0)));
        check(control(invalidBudgetedExternal) != null
                        && control(invalidBudgetedExternal).mode() == ConcurrencyControlMode.BUDGETED
                        && control(invalidBudgetedExternal).minTargetInFlightPerPod() != null
                        && control(invalidBudgetedExternal).minTargetInFlightPerPod() == 10
                        && control(invalidBudgetedExternal).targetLatencyMs() == null,
                "EXTERNAL resolver preserves BUDGETED min=10 and null target latency",
                "control=" + describe(control(invalidBudgetedExternal)));

        RunResult invalidBudgetedExternalRun = run(
                "2B invalid BUDGETED EXTERNAL",
                List.of(RegisteredFunction.nonManaged(invalidBudgetedExternal)),
                Map.of("budgeted-ext", 13L));
        check(invalidBudgetedExternalRun.updates.isEmpty(),
                "invalid BUDGETED EXTERNAL skips its capacity update",
                "updates=" + invalidBudgetedExternalRun.updates);
        check(invalidBudgetedExternalRun.hasError(
                        "Error in concurrency governor loop", IllegalArgumentException.class),
                "actual governor logged the estimator clamp exception at the loop boundary for EXTERNAL",
                "errors=" + invalidBudgetedExternalRun.errors());

        FunctionSpec validBudgeted = resolver().resolve(
                spec("valid-budgeted", ExecutionMode.DEPLOYMENT, 32, ccBudgeted(1, null, 250L, 1.0)));
        check(control(validBudgeted) != null
                        && control(validBudgeted).mode() == ConcurrencyControlMode.BUDGETED
                        && control(validBudgeted).minTargetInFlightPerPod() != null
                        && control(validBudgeted).minTargetInFlightPerPod() == 1,
                "valid BUDGETED DEPLOYMENT control resolves",
                "control=" + describe(control(validBudgeted)));
        RunResult validBudgetedRun = run(
                "2C valid BUDGETED DEPLOYMENT control",
                List.of(RegisteredFunction.nonManaged(validBudgeted)),
                Map.of("valid-budgeted", 14L));
        check(validBudgetedRun.updates.containsKey("valid-budgeted"),
                "valid BUDGETED control receives a capacity update",
                "updates=" + validBudgetedRun.updates);
        check(validBudgetedRun.errors().isEmpty(),
                "valid BUDGETED control logs no governor error",
                "errors=" + validBudgetedRun.errors());

        FunctionSpec invalidSojournDeployment = resolver().resolve(
                spec("sojourn-dep", ExecutionMode.DEPLOYMENT, 4, ccSojourn(10, 6, 50L)));
        check(control(invalidSojournDeployment) != null
                        && control(invalidSojournDeployment).mode() == ConcurrencyControlMode.SOJOURN
                        && control(invalidSojournDeployment).minTargetInFlightPerPod() != null
                        && control(invalidSojournDeployment).minTargetInFlightPerPod() == 10
                        && control(invalidSojournDeployment).maxTargetInFlightPerPod() != null
                        && control(invalidSojournDeployment).maxTargetInFlightPerPod() == 10
                        && invalidSojournDeployment.concurrency() == 4,
                "DEPLOYMENT resolver accepts and normalizes SOJOURN min=10 max=10 with concurrency=4",
                "control=" + describe(control(invalidSojournDeployment)));

        RunResult invalidSojournDeploymentRun = run(
                "2D invalid SOJOURN DEPLOYMENT",
                List.of(RegisteredFunction.nonManaged(invalidSojournDeployment)),
                Map.of("sojourn-dep", 15L));
        check(invalidSojournDeploymentRun.updates.isEmpty(),
                "invalid SOJOURN DEPLOYMENT skips its capacity update",
                "updates=" + invalidSojournDeploymentRun.updates);
        check(invalidSojournDeploymentRun.hasError(
                        "Error governing sojourn concurrency for function", IllegalArgumentException.class),
                "actual governor logged the Bounds clamp exception",
                "errors=" + invalidSojournDeploymentRun.errors());

        RunResult invalidSojournWithHealthy = run(
                "2D2 invalid SOJOURN DEPLOYMENT first, healthy second",
                List.of(RegisteredFunction.nonManaged(invalidSojournDeployment),
                        RegisteredFunction.nonManaged(healthy)),
                Map.of("sojourn-dep", 18L, "healthy", 19L));
        check(!invalidSojournWithHealthy.updates.containsKey("sojourn-dep"),
                "invalid SOJOURN function skips its own capacity update",
                "updates=" + invalidSojournWithHealthy.updates);
        check(invalidSojournWithHealthy.updates.get("healthy") != null
                        && invalidSojournWithHealthy.updates.get("healthy") == 2,
                "SOJOURN failure is isolated per function; later healthy function is governed",
                "updates=" + invalidSojournWithHealthy.updates);
        check(invalidSojournWithHealthy.hasError(
                        "Error governing sojourn concurrency for function", IllegalArgumentException.class),
                "SOJOURN failure is logged inside its per-function guard",
                "errors=" + invalidSojournWithHealthy.errors());

        FunctionSpec invalidSojournExternal = resolver().resolve(
                spec("sojourn-ext", ExecutionMode.EXTERNAL, 4, ccSojourn(10, 6, 50L)));
        check(control(invalidSojournExternal) != null
                        && control(invalidSojournExternal).mode() == ConcurrencyControlMode.SOJOURN
                        && control(invalidSojournExternal).minTargetInFlightPerPod() != null
                        && control(invalidSojournExternal).minTargetInFlightPerPod() == 10
                        && control(invalidSojournExternal).maxTargetInFlightPerPod() != null
                        && control(invalidSojournExternal).maxTargetInFlightPerPod() == 6,
                "EXTERNAL resolver preserves SOJOURN min=10 max=6",
                "control=" + describe(control(invalidSojournExternal)));

        RunResult invalidSojournExternalRun = run(
                "2E invalid SOJOURN EXTERNAL",
                List.of(RegisteredFunction.nonManaged(invalidSojournExternal)),
                Map.of("sojourn-ext", 16L));
        check(invalidSojournExternalRun.updates.isEmpty(),
                "invalid SOJOURN EXTERNAL skips its capacity update",
                "updates=" + invalidSojournExternalRun.updates);
        check(invalidSojournExternalRun.hasError(
                        "Error governing sojourn concurrency for function", IllegalArgumentException.class),
                "actual governor logged the Bounds clamp exception for EXTERNAL",
                "errors=" + invalidSojournExternalRun.errors());

        FunctionSpec validSojourn = resolver().resolve(
                spec("valid-sojourn", ExecutionMode.DEPLOYMENT, 32, ccSojourn(1, 8, 50L)));
        check(control(validSojourn) != null
                        && control(validSojourn).mode() == ConcurrencyControlMode.SOJOURN
                        && control(validSojourn).minTargetInFlightPerPod() != null
                        && control(validSojourn).minTargetInFlightPerPod() == 1
                        && control(validSojourn).maxTargetInFlightPerPod() != null
                        && control(validSojourn).maxTargetInFlightPerPod() == 8,
                "valid SOJOURN DEPLOYMENT control resolves",
                "control=" + describe(control(validSojourn)));
        RunResult validSojournRun = run(
                "2F valid SOJOURN DEPLOYMENT control",
                List.of(RegisteredFunction.nonManaged(validSojourn)),
                Map.of("valid-sojourn", 17L));
        check(validSojournRun.updates.containsKey("valid-sojourn"),
                "valid SOJOURN control receives a capacity update",
                "updates=" + validSojournRun.updates);
        check(validSojournRun.errors().isEmpty(),
                "valid SOJOURN control logs no governor error",
                "errors=" + validSojournRun.errors());
    }

    // ---------------------------------------------------------------- fixtures

    private static FunctionSpecResolver resolver() {
        return new FunctionSpecResolver(new FunctionDefaults(30000, 4, 100, 3), Duration.ofMinutes(30));
    }

    private static FunctionSpec spec(String name, ExecutionMode mode, int concurrency, ConcurrencyControlConfig control) {
        ScalingConfig scaling = new ScalingConfig(
                ScalingStrategy.INTERNAL,
                1,
                10,
                List.of(new ScalingMetric("queue_depth", "5", null)),
                control);
        return new FunctionSpec(
                name,
                "image:latest",
                List.of(),
                Map.of(),
                null,
                30000,
                concurrency,
                100,
                3,
                mode == ExecutionMode.EXTERNAL ? "http://127.0.0.1:1/" + name : null,
                mode,
                RuntimeMode.HTTP,
                null,
                scaling,
                List.of(),
                null);
    }

    private static ConcurrencyControlConfig ccNullMode() {
        return new ConcurrencyControlConfig(null, null, null, null, null, null, null, null);
    }

    private static ConcurrencyControlConfig ccFixed() {
        return new ConcurrencyControlConfig(ConcurrencyControlMode.FIXED, null, null, null, null, null, null, null);
    }

    private static ConcurrencyControlConfig ccStatic(int target) {
        return new ConcurrencyControlConfig(
                ConcurrencyControlMode.STATIC_PER_POD, target, null, null, null, null, null, null);
    }

    private static ConcurrencyControlConfig ccBudgeted(int min, Integer max, Long targetLatencyMs, Double weight) {
        return new ConcurrencyControlConfig(
                ConcurrencyControlMode.BUDGETED,
                null,
                min,
                max,
                null,
                null,
                null,
                null,
                targetLatencyMs,
                weight);
    }

    private static ConcurrencyControlConfig ccSojourn(int min, Integer max, Long targetLatencyMs) {
        return new ConcurrencyControlConfig(
                ConcurrencyControlMode.SOJOURN,
                null,
                min,
                max,
                null,
                null,
                null,
                null,
                targetLatencyMs,
                null);
    }

    private static ConcurrencyControlConfig control(FunctionSpec spec) {
        return spec.scalingConfig() == null ? null : spec.scalingConfig().concurrencyControl();
    }

    private static String modeOf(FunctionSpec spec) {
        ConcurrencyControlConfig control = control(spec);
        return control == null || control.mode() == null ? "null" : control.mode().name();
    }

    private static String describe(ConcurrencyControlConfig control) {
        if (control == null) {
            return "null";
        }
        return "mode=" + control.mode()
                + ",target=" + control.targetInFlightPerPod()
                + ",min=" + control.minTargetInFlightPerPod()
                + ",max=" + control.maxTargetInFlightPerPod()
                + ",targetLatency=" + control.targetLatencyMs()
                + ",weight=" + control.weight();
    }

    private static RunResult run(String label, List<RegisteredFunction> functions, Map<String, Long> generations) {
        LoggerFactory.recording().reset();
        Capacity capacity = new Capacity();
        Observations observations = new Observations();
        for (Map.Entry<String, Long> entry : generations.entrySet()) {
            observations.put(entry.getKey(), entry.getValue());
        }
        ConcurrencyGovernor governor = governor(new Catalog(functions), observations, capacity);
        governor.governLoop();
        RunResult result = new RunResult(capacity);
        System.out.println("RUN " + label + " updates=" + result.updates + " errors=" + result.errors());
        return result;
    }

    private static ConcurrencyGovernor governor(
            FunctionCatalogView catalog, InvocationObservations observations, WorkloadCapacityController capacity) {
        ConcurrencyControlProperties properties = new ConcurrencyControlProperties(null, null, null);
        ConcurrencyControlMetrics metrics = new ConcurrencyControlMetrics(new SimpleMeterRegistry());
        ConcurrencyControlCoordinator coordinator = new ConcurrencyControlCoordinator(
                capacity,
                metrics,
                properties,
                new StaticPerPodConcurrencyController(),
                new AdaptivePerPodConcurrencyController());
        return new ConcurrencyGovernor(
                catalog,
                observations,
                new ConcurrencyGovernor.ConcurrencyControllers(
                        coordinator,
                        new BudgetedConcurrencyController(),
                        new SojournConcurrencyController()),
                properties,
                null,
                new ZeroWorkload(),
                capacity,
                metrics,
                InstantSource.system());
    }

    private static void scenario(String name) {
        System.out.println("=== " + name);
    }

    private static void check(boolean condition, String label, String detail) {
        System.out.println((condition ? "PASS " : "FAIL ") + label + " :: " + detail);
        if (!condition) {
            failed = true;
        }
    }

    private static final class Catalog implements FunctionCatalogView {
        private final List<RegisteredFunction> functions;

        Catalog(List<RegisteredFunction> functions) {
            this.functions = List.copyOf(functions);
        }

        @Override
        public Collection<RegisteredFunction> listRegistered() {
            return functions;
        }
    }

    private static final class Capacity implements WorkloadCapacityController {
        private final Map<String, Integer> updates = new LinkedHashMap<>();

        @Override
        public void setEffectiveConcurrency(String functionName, int concurrency) {
            updates.put(functionName, concurrency);
        }
    }

    private static final class ZeroWorkload implements WorkloadMetricsSource {
        @Override
        public int queueDepth(String functionName) {
            return 0;
        }

        @Override
        public int inFlight(String functionName) {
            return 0;
        }

        @Override
        public int effectiveConcurrency(String functionName) {
            return 0;
        }

        @Override
        public int dispatchableBacklog(String functionName) {
            return 0;
        }
    }

    private static final class Observations implements InvocationObservations {
        private final Map<String, Snapshot> snapshots = new LinkedHashMap<>();

        void put(String functionName, long generationId) {
            snapshots.put(functionName, new Snapshot(
                    new FunctionGeneration(functionName, generationId),
                    new DurationTotals(0, 0),
                    new DurationTotals(0, 0),
                    0));
        }

        @Override
        public Snapshot snapshot(String functionName) {
            Snapshot snapshot = snapshots.get(functionName);
            return snapshot == null ? Snapshot.absent() : snapshot;
        }
    }

    private static final class RunResult {
        private final Map<String, Integer> updates;
        private final List<RecordingLogger.Event> events;

        RunResult(Capacity capacity) {
            this.updates = new LinkedHashMap<>(capacity.updates);
            this.events = LoggerFactory.recording().events();
        }

        List<RecordingLogger.Event> errors() {
            List<RecordingLogger.Event> errors = new ArrayList<>();
            for (RecordingLogger.Event event : events) {
                if ("ERROR".equals(event.level)) {
                    errors.add(event);
                }
            }
            return errors;
        }

        boolean hasError(String messagePrefix, Class<? extends Throwable> type) {
            for (RecordingLogger.Event event : errors()) {
                if (event.message.startsWith(messagePrefix)
                        && event.throwable != null
                        && type.isInstance(event.throwable)) {
                    return true;
                }
            }
            return false;
        }
    }
}
