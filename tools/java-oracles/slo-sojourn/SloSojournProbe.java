package it.unimib.datai.nanofaas.modules.concurrencycontrol;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import it.unimib.datai.nanofaas.common.model.ConcurrencyControlConfig;
import it.unimib.datai.nanofaas.common.model.ConcurrencyControlMode;
import it.unimib.datai.nanofaas.common.model.ExecutionMode;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.common.model.RuntimeMode;
import it.unimib.datai.nanofaas.common.model.ScalingConfig;
import it.unimib.datai.nanofaas.workloadmetrics.WorkloadCapacityController;
import it.unimib.datai.nanofaas.workloadmetrics.WorkloadMetricsSource;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Finite original-source probe for SloDemandEstimator and SojournConcurrencyController. */
public final class SloSojournProbe {

    private SloSojournProbe() {
    }

    public static void main(String[] args) throws Exception {
        sloCases();
        sojournCases();
    }

    private static FunctionSpec spec(String name, int concurrency, Integer queueSize,
                                     ConcurrencyControlConfig control) {
        return new FunctionSpec(
                name, "img", List.of(), Map.of(), null, 1000, concurrency, queueSize, 0,
                null, ExecutionMode.EXTERNAL, RuntimeMode.HTTP, null,
                new ScalingConfig(null, 1, 1, List.of(), control), List.of());
    }

    private static ConcurrencyControlConfig budgeted(long targetLatencyMs, double weight,
                                                     Integer min, Integer max) {
        return new ConcurrencyControlConfig(ConcurrencyControlMode.BUDGETED, null, min, max,
                null, null, null, null, targetLatencyMs, weight);
    }

    private static ConcurrencyControlConfig sojourn(long targetLatencyMs, Integer min, Integer max) {
        return new ConcurrencyControlConfig(ConcurrencyControlMode.SOJOURN, null, min, max,
                null, null, null, null, targetLatencyMs, null);
    }

    @SuppressWarnings("unchecked")
    private static <T> Map<String, T> state(Object target, String fieldName) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return (Map<String, T>) field.get(target);
    }

    private static String value(Map<String, ?> map, String key) {
        Object found = map.get(key);
        return found == null ? "-" : found.toString();
    }

    private static void sloRow(String caseName, SloDemandEstimator estimator, FunctionSpec spec,
                               double observedLatencyMs, double throughputRps, int inFlight)
            throws Exception {
        ConcurrencyDemand demand = estimator.estimate(
                spec, observedLatencyMs, throughputRps, inFlight);
        System.out.println(String.join("\t",
                "SLO", caseName,
                Double.toString(observedLatencyMs),
                Double.toString(throughputRps),
                Integer.toString(inFlight),
                Integer.toString(demand.desired()),
                Integer.toString(demand.floor()),
                Double.toString(demand.weight()),
                value(state(estimator, "limits"), spec.name()),
                value(state(estimator, "bestLatencyMs"), spec.name()),
                value(state(estimator, "bestThroughputRps"), spec.name())));
    }

    private static void sloGrant(String caseName, SloDemandEstimator estimator, String name,
                                 int granted) {
        estimator.recordGrant(name, granted);
        System.out.println(String.join("\t", "SLO_GRANT", caseName, name, Integer.toString(granted)));
    }

    private static void sloRemove(String caseName, SloDemandEstimator estimator, String name) {
        estimator.removeFunctionState(name);
        System.out.println(String.join("\t", "SLO_REMOVE", caseName, name));
    }

    private static void sloCases() throws Exception {
        FunctionSpec init = spec("init", 16, null, budgeted(100, 1.0, 1, null));
        SloDemandEstimator first = new SloDemandEstimator();
        sloRow("init_first_no_latency", first, init, 0, 0, 4);
        sloRow("init_first_with_latency", first, init, 100, 1000, 0);

        FunctionSpec gradient = spec("grad", 64, null, budgeted(100, 1.0, 1, null));
        SloDemandEstimator graded = new SloDemandEstimator();
        sloGrant("grad_grant20", graded, "grad", 20);
        sloRow("gradient_inside_slo", graded, gradient, 90, 1000, 0);
        sloRow("gradient_at_slo", graded, gradient, 100, 1000, 0);
        sloRow("gradient_low", graded, gradient, 200, 1000, 0);
        sloRow("gradient_mid", graded, gradient, 150, 1000, 0);

        FunctionSpec knee = spec("knee", 100, null, budgeted(10, 1.0, 1, null));
        SloDemandEstimator kneeEstimator = new SloDemandEstimator();
        sloGrant("knee_grant10", kneeEstimator, "knee", 10);
        sloRow("knee_growth_first", kneeEstimator, knee, 10, 100, 0);
        sloGrant("knee_grant2_after_shrink", kneeEstimator, "knee", 2);
        sloRow("knee_shrink_no_extreme_update", kneeEstimator, knee, 200, 1000, 0);
        sloGrant("knee_grant2_before_growth", kneeEstimator, "knee", 2);
        sloRow("knee_growth_decay_first", kneeEstimator, knee, 10, 50, 0);
        sloGrant("knee_grant2_before_second_growth", kneeEstimator, "knee", 2);
        sloRow("knee_growth_decay_second", kneeEstimator, knee, 10, 50, 0);

        FunctionSpec grant = spec("grant", 16, null, budgeted(100, 1.0, 1, null));
        SloDemandEstimator grants = new SloDemandEstimator();
        sloGrant("grant_feedback_7", grants, "grant", 7);
        sloRow("grant_feedback_7_estimate", grants, grant, 0, 0, 0);
        sloGrant("grant_feedback_3", grants, "grant", 3);
        sloRow("grant_feedback_3_estimate", grants, grant, 0, 0, 0);
        sloRow("zero_throughput_keeps_limit", grants, grant, 100, 0, 0);

        FunctionSpec noTarget = spec("notarget", 16, null, budgeted(0, 1.0, 1, null));
        SloDemandEstimator noTargetEstimator = new SloDemandEstimator();
        sloGrant("notarget_grant4", noTargetEstimator, "notarget", 4);
        sloRow("zero_target_keeps_limit", noTargetEstimator, noTarget, 100, 1000, 0);

        FunctionSpec bounds = spec("bounds", 20, null, budgeted(100, 1.0, 3, 6));
        SloDemandEstimator bounded = new SloDemandEstimator();
        sloRow("bounds_initial_floor", bounded, bounds, 0, 0, 0);
        sloGrant("bounds_grant20", bounded, "bounds", 20);
        sloRow("bounds_max_caps", bounded, bounds, 0, 0, 0);

        FunctionSpec ceiling = spec("ceiling", 4, null, budgeted(100, 1.0, 1, 8));
        SloDemandEstimator capped = new SloDemandEstimator();
        sloGrant("ceiling_grant10", capped, "ceiling", 10);
        sloRow("configured_ceiling_wins", capped, ceiling, 0, 0, 0);

        FunctionSpec floor = spec("floor", 20, null, budgeted(100, 1.0, 3, null));
        SloDemandEstimator floored = new SloDemandEstimator();
        sloRow("configured_floor", floored, floor, 0, 0, 0);

        FunctionSpec weighted = spec("weighted", 20, null, budgeted(100, 3.0, 1, null));
        SloDemandEstimator weightedEstimator = new SloDemandEstimator();
        sloRow("weight_preserved", weightedEstimator, weighted, 0, 0, 0);

        FunctionSpec isolationA = spec("iso-a", 20, null, budgeted(100, 1.0, 1, null));
        FunctionSpec isolationB = spec("iso-b", 20, null, budgeted(100, 1.0, 1, null));
        SloDemandEstimator isolated = new SloDemandEstimator();
        sloGrant("isolation_grant_a", isolated, "iso-a", 10);
        sloGrant("isolation_grant_b", isolated, "iso-b", 4);
        sloRow("isolation_a", isolated, isolationA, 0, 0, 0);
        sloRow("isolation_b", isolated, isolationB, 0, 0, 0);
        sloRemove("isolation_remove_a", isolated, "iso-a");
        sloRow("isolation_a_after_remove", isolated, isolationA, 0, 0, 2);
        sloRow("isolation_b_after_remove", isolated, isolationB, 0, 0, 0);
    }

    private static final class RecordingMetrics
            implements WorkloadMetricsSource, WorkloadCapacityController {
        private final Map<String, Integer> queueDepths = new HashMap<>();
        private final Map<String, Integer> effective = new HashMap<>();

        @Override
        public int queueDepth(String functionName) {
            return queueDepths.getOrDefault(functionName, 0);
        }

        @Override
        public int inFlight(String functionName) {
            return 0;
        }

        @Override
        public int effectiveConcurrency(String functionName) {
            return effective.getOrDefault(functionName, 0);
        }

        @Override
        public int dispatchableBacklog(String functionName) {
            return 0;
        }

        @Override
        public void setEffectiveConcurrency(String functionName, int concurrency) {
            effective.put(functionName, concurrency);
        }
    }

    private static void sojournRow(String caseName, SojournConcurrencyController controller,
                                   RecordingMetrics metrics, ConcurrencyControlMetrics gauges,
                                   FunctionSpec spec, int inFlight, long e2eCount, double e2eTotalMs,
                                   long serviceCount, double serviceTotalMs, int queueDepth, long now) {
        metrics.queueDepths.put(spec.name(), queueDepth);
        int limit = controller.apply(
                new SojournConcurrencyController.FunctionObservation(
                        spec, inFlight, e2eCount, e2eTotalMs, serviceCount, serviceTotalMs),
                metrics, metrics, gauges, now);
        System.out.println(String.join("\t",
                "SOJOURN", caseName,
                Integer.toString(spec.concurrency()),
                Integer.toString(limit),
                Integer.toString(metrics.effectiveConcurrency(spec.name())),
                Integer.toString(queueDepth),
                Integer.toString(inFlight),
                Long.toString(now)));
    }

    private static void sojournRemove(String caseName, SojournConcurrencyController controller,
                                      String name) {
        controller.removeFunctionState(name);
        System.out.println(String.join("\t", "SOJOURN_REMOVE", caseName, name));
    }

    private static void sojournCases() {
        FunctionSpec pressure = spec("pressure", 16, 100, sojourn(50, 1, null));
        SojournConcurrencyController pressureController = new SojournConcurrencyController();
        ConcurrencyControlMetrics pressureGauges =
                new ConcurrencyControlMetrics(new SimpleMeterRegistry());
        RecordingMetrics pressureMetrics = new RecordingMetrics();
        sojournRow("first_empty_sample", pressureController, pressureMetrics, pressureGauges,
                pressure, 0, 0, 0, 0, 0, 0, 0);
        sojournRow("queue_below_pressure", pressureController, pressureMetrics, pressureGauges,
                pressure, 6, 100, 1000, 100, 1000, 69, 1000);
        sojournRow("queue_at_pressure", pressureController, pressureMetrics, pressureGauges,
                pressure, 6, 200, 3000, 200, 2000, 70, 2000);
        sojournRow("no_completions_pressure_growth", pressureController, pressureMetrics,
                pressureGauges, pressure, 10, 200, 3000, 200, 2000, 95, 3000);
        sojournRow("idle_no_pressure", pressureController, pressureMetrics, pressureGauges,
                pressure, 2, 200, 3000, 200, 2000, 0, 4000);

        FunctionSpec throughput = spec("throughput", 32, 100, sojourn(1000, 1, null));
        SojournConcurrencyController throughputController = new SojournConcurrencyController();
        ConcurrencyControlMetrics throughputGauges =
                new ConcurrencyControlMetrics(new SimpleMeterRegistry());
        RecordingMetrics throughputMetrics = new RecordingMetrics();
        sojournRow("throughput_first_empty", throughputController, throughputMetrics,
                throughputGauges, throughput, 0, 0, 0, 0, 0, 0, 0);
        sojournRow("predicted_throughput", throughputController, throughputMetrics,
                throughputGauges, throughput, 0, 5000, 20000, 5000, 20000, 0, 5000);

        FunctionSpec horizon = spec("horizon", 64, 200, sojourn(50, 1, null));
        SojournConcurrencyController horizonController = new SojournConcurrencyController();
        ConcurrencyControlMetrics horizonGauges =
                new ConcurrencyControlMetrics(new SimpleMeterRegistry());
        RecordingMetrics horizonMetrics = new RecordingMetrics();
        sojournRow("horizon_first_empty", horizonController, horizonMetrics, horizonGauges,
                horizon, 0, 0, 0, 0, 0, 100, 0);
        sojournRow("target_met_horizon_five", horizonController, horizonMetrics, horizonGauges,
                horizon, 0, 100, 2000, 100, 10000, 100, 1000);
        sojournRow("outside_target_shorter_horizon", horizonController, horizonMetrics,
                horizonGauges, horizon, 0, 200, 12000, 200, 20000, 100, 2000);
        sojournRow("outside_target_horizon_one", horizonController, horizonMetrics,
                horizonGauges, horizon, 0, 300, 62000, 300, 30000, 100, 3000);

        FunctionSpec bounds6 = spec("bounds", 20, 100, sojourn(50, 4, 6));
        FunctionSpec bounds5 = spec("bounds", 5, 100, sojourn(50, 4, 6));
        SojournConcurrencyController boundsController = new SojournConcurrencyController();
        ConcurrencyControlMetrics boundsGauges =
                new ConcurrencyControlMetrics(new SimpleMeterRegistry());
        RecordingMetrics boundsMetrics = new RecordingMetrics();
        sojournRow("bounds_ceiling_6", boundsController, boundsMetrics, boundsGauges,
                bounds6, 10, 0, 0, 0, 0, 0, 0);
        sojournRow("bounds_ceiling_5", boundsController, boundsMetrics, boundsGauges,
                bounds5, 10, 0, 0, 0, 0, 0, 1000);

        FunctionSpec isolationA = spec("iso-a", 32, 100, sojourn(50, 1, null));
        FunctionSpec isolationB = spec("iso-b", 32, 100, sojourn(50, 1, null));
        SojournConcurrencyController isolationController = new SojournConcurrencyController();
        ConcurrencyControlMetrics isolationGauges =
                new ConcurrencyControlMetrics(new SimpleMeterRegistry());
        RecordingMetrics isolationMetrics = new RecordingMetrics();
        sojournRow("isolation_a_first", isolationController, isolationMetrics, isolationGauges,
                isolationA, 0, 0, 0, 0, 0, 0, 0);
        sojournRow("isolation_b_first", isolationController, isolationMetrics, isolationGauges,
                isolationB, 0, 0, 0, 0, 0, 0, 0);
        sojournRow("isolation_a_second", isolationController, isolationMetrics, isolationGauges,
                isolationA, 6, 100, 1000, 100, 1000, 69, 1000);
        sojournRow("isolation_b_unchanged", isolationController, isolationMetrics, isolationGauges,
                isolationB, 0, 0, 0, 0, 0, 0, 2000);
        sojournRemove("isolation_remove_a", isolationController, "iso-a");
        sojournRow("isolation_a_after_remove", isolationController, isolationMetrics,
                isolationGauges, isolationA, 0, 0, 0, 0, 0, 0, 3000);
    }
}
