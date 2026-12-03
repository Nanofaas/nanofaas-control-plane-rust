package it.unimib.datai.nanofaas.modules.concurrencycontrol;

import it.unimib.datai.nanofaas.common.model.ConcurrencyControlConfig;
import it.unimib.datai.nanofaas.common.model.ConcurrencyControlMode;
import it.unimib.datai.nanofaas.common.model.ExecutionMode;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.common.model.RuntimeMode;
import it.unimib.datai.nanofaas.common.model.ScalingConfig;
import it.unimib.datai.nanofaas.common.model.ScalingMetric;
import it.unimib.datai.nanofaas.common.model.ScalingStrategy;

import java.util.List;
import java.util.Map;

/** Sequential oracle for the unchanged static/adaptive per-pod calculations. */
public final class StaticAdaptiveProbe {

    private static final StaticPerPodConcurrencyController STATIC = new StaticPerPodConcurrencyController();

    public static void main(String[] args) {
        staticRows();
        adaptiveRows();
    }

    private static void staticRows() {
        staticRow("no_scaling", spec("fn", 12, null), 4);
        staticRow("null_control", spec("fn", 12, scaling(null)), 4);
        staticRow("mode_mismatch", spec("fn", 12, scaling(adaptive(2, 1, 8, 30_000, 60_000, 0.5, 0.15))), 4);
        staticRow("missing_target", spec("fn", 12, scaling(staticControl(null))), 4);
        staticRow("target_two_ready_four", spec("fn", 12, scaling(staticControl(2))), 4);
        staticRow("ceiling", spec("fn", 10, scaling(staticControl(3))), 5);
        staticRow("zero_ready", spec("fn", 12, scaling(staticControl(2))), 0);
        staticRow("negative_ready", spec("fn", 12, scaling(staticControl(2))), -3);
        staticRow("zero_target", spec("fn", 12, scaling(staticControl(0))), 4);
        staticRow("negative_target", spec("fn", 12, scaling(staticControl(-3))), 4);
        staticRow("zero_configured", spec("fn", 0, scaling(staticControl(2))), 4);
        staticRow("negative_configured", spec("fn", -5, scaling(staticControl(2))), 4);
    }

    private static void adaptiveRows() {
        edgeRows();
        driftRows();
        invalidRows();
        boundsRows();
        ceilingRows();
        miscRows();
        independenceRows();
        emptyRows();
    }

    private static void edgeRows() {
        AdaptivePerPodConcurrencyController controller = new AdaptivePerPodConcurrencyController();
        FunctionSpec spec = spec("edge", 20, scaling(adaptive(2, 1, 8, 30_000, 60_000, 0.5, 0.15)));
        adaptiveRow("edge_first", controller, spec, 1, 10, 100, 0);
        adaptiveRow("edge_up_29999", controller, spec, 1, 20, 200, 29_999);
        adaptiveRow("edge_up_30000", controller, spec, 1, 30, 300, 30_000);
        adaptiveRow("edge_down_59999", controller, spec, 1, 40, 600, 59_999);
        adaptiveRow("edge_down_60000", controller, spec, 1, 50, 900, 60_000);
    }

    private static void driftRows() {
        AdaptivePerPodConcurrencyController controller = new AdaptivePerPodConcurrencyController();
        FunctionSpec spec = spec("drift", 20, scaling(adaptive(2, 1, 8, 1_000_000, 0, 0.5, 0.15)));
        adaptiveRow("drift_first", controller, spec, 1, 10, 100, 0);
        adaptiveRow("drift_no_shrink", controller, spec, 1, 20, 300.2, 1);
        adaptiveRow("drift_shrink", controller, spec, 1, 30, 502.2, 2);
    }

    private static void invalidRows() {
        AdaptivePerPodConcurrencyController controller = new AdaptivePerPodConcurrencyController();
        FunctionSpec spec = spec("invalid", 20, scaling(adaptive(2, 1, 8, 1_000_000, 0, 0.4, 0.15)));
        adaptiveRow("invalid_first", controller, spec, 1, 10, 100, 0);
        adaptiveRow("invalid_same_count", controller, spec, 1, 10, 200, 1);
        adaptiveRow("invalid_after_rebaseline", controller, spec, 1, 20, 300, 2);
    }

    private static void boundsRows() {
        AdaptivePerPodConcurrencyController controller = new AdaptivePerPodConcurrencyController();
        FunctionSpec slow = spec("bounds", 20, scaling(adaptive(2, 3, 5, 1_000_000, 0, 0.5, 0.15)));
        FunctionSpec fast = spec("bounds", 20, scaling(adaptive(2, 3, 5, 0, 0, 0.5, 0.15)));
        adaptiveRow("bounds_min_initial", controller, slow, 2, 10, 100, 0);
        adaptiveRow("bounds_grow_to_four", controller, fast, 2, 20, 200, 1);
        adaptiveRow("bounds_grow_to_five", controller, fast, 2, 30, 300, 2);
        adaptiveRow("bounds_max_cap", controller, fast, 2, 40, 400, 3);
    }

    private static void ceilingRows() {
        AdaptivePerPodConcurrencyController controller = new AdaptivePerPodConcurrencyController();
        FunctionSpec spec = spec("ceiling", 5, scaling(adaptive(3, 1, 8, 0, 0, 0.5, 0.15)));
        adaptiveRow("adaptive_ceiling", controller, spec, 2, 10, 100, 0);
    }

    private static void miscRows() {
        AdaptivePerPodConcurrencyController controller = new AdaptivePerPodConcurrencyController();
        adaptiveRow("adaptive_no_scaling", controller, spec("plain", 12, null), 4, 10, 100, 0);
        adaptiveRow("adaptive_null_control", controller, spec("nullctl", 12, scaling(null)), 4, 10, 100, 0);
        adaptiveRow("adaptive_mode_mismatch",
                controller, spec("staticmode", 12, scaling(staticControl(2))), 4, 10, 100, 0);
        FunctionSpec replicas = spec("replicas", 20, scaling(adaptive(2, 1, 8, 1_000_000, 0, 0.5, 0.15)));
        adaptiveRow("adaptive_zero_ready", controller, replicas, 0, 10, 100, 0);
        adaptiveRow("adaptive_negative_ready", controller, replicas, -3, 20, 200, 1);
        FunctionSpec zeroConfigured = spec("zero_configured", 0, scaling(adaptive(2, 1, 8, 1_000_000, 0, 0.5, 0.15)));
        adaptiveRow("adaptive_zero_configured", controller, zeroConfigured, 4, 10, 100, 0);
    }

    private static void independenceRows() {
        AdaptivePerPodConcurrencyController controller = new AdaptivePerPodConcurrencyController();
        FunctionSpec x = spec("x", 20, scaling(adaptive(2, 1, 8, 0, 0, 0.5, 0.15)));
        FunctionSpec yFirst = spec("y", 20, scaling(adaptive(2, 1, 8, 0, 0, 0.5, 0.15)));
        FunctionSpec yHold = spec("y", 20, scaling(adaptive(2, 1, 8, 1_000_000, 0, 0.5, 0.15)));
        adaptiveRow("independence_x_first", controller, x, 2, 10, 100, 0);
        adaptiveRow("independence_y_first", controller, yFirst, 2, 10, 100, 0);
        adaptiveRow("independence_x_second", controller, x, 2, 20, 200, 1);
        adaptiveRow("independence_y_unchanged", controller, yHold, 2, 10, 100, 2);
        controller.removeFunctionState("y");
        System.out.println("adaptive_state\ty_after_remove\t"
                + controller.currentTargetInFlightPerPod("y", Integer.MIN_VALUE));
        adaptiveRow("independence_y_fresh", controller, yHold, 2, 10, 100, 3);
    }

    private static void emptyRows() {
        AdaptivePerPodConcurrencyController controller = new AdaptivePerPodConcurrencyController();
        FunctionSpec spec = spec("empty", 20, scaling(adaptive(2, 1, 8, 0, 0, 0.5, 0.15)));
        adaptiveRow("empty_first", controller, spec, 1, 0, 0, 0);
        adaptiveRow("empty_then_valid", controller, spec, 1, 10, 100, 1);
    }

    private static void staticRow(String caseName, FunctionSpec spec, int ready) {
        int effective = STATIC.computeEffectiveConcurrency(spec, ready);
        System.out.println("static\t" + caseName + "\t" + spec.concurrency() + "\t"
                + describe(spec.scalingConfig()) + "\t" + ready + "\t" + effective);
    }

    private static void adaptiveRow(String caseName, AdaptivePerPodConcurrencyController controller,
                                    FunctionSpec spec, int ready, long count, double total, long now) {
        int effective = controller.computeEffectiveConcurrency(spec, ready, count, total, now);
        int target = controller.currentTargetInFlightPerPod(spec.name(), Integer.MIN_VALUE);
        System.out.println("adaptive\t" + caseName + "\t" + spec.concurrency() + "\t"
                + describe(spec.scalingConfig()) + "\t" + ready + "\t" + count + "\t" + total
                + "\t" + now + "\t" + effective + "\t" + target);
    }

    private static FunctionSpec spec(String name, int concurrency, ScalingConfig scaling) {
        return new FunctionSpec(
                name,
                "image:latest",
                List.of(),
                Map.of(),
                null,
                30_000,
                concurrency,
                100,
                3,
                "http://127.0.0.1:1/" + name,
                ExecutionMode.EXTERNAL,
                RuntimeMode.HTTP,
                null,
                scaling,
                List.of(),
                null);
    }

    private static ScalingConfig scaling(ConcurrencyControlConfig control) {
        return new ScalingConfig(
                ScalingStrategy.INTERNAL,
                1,
                10,
                List.of(new ScalingMetric("queue_depth", "5", null)),
                control);
    }

    private static ConcurrencyControlConfig staticControl(Integer target) {
        return new ConcurrencyControlConfig(
                ConcurrencyControlMode.STATIC_PER_POD,
                target,
                null,
                null,
                null,
                null,
                null,
                null);
    }

    private static ConcurrencyControlConfig adaptive(int target, int min, int max,
                                                     long upscaleCooldownMs, long downscaleCooldownMs,
                                                     double highLoadThreshold, double lowLoadThreshold) {
        return new ConcurrencyControlConfig(
                ConcurrencyControlMode.ADAPTIVE_PER_POD,
                target,
                min,
                max,
                upscaleCooldownMs,
                downscaleCooldownMs,
                highLoadThreshold,
                lowLoadThreshold);
    }

    private static String describe(ScalingConfig scaling) {
        if (scaling == null) {
            return "no_scaling";
        }
        ConcurrencyControlConfig control = scaling.concurrencyControl();
        if (control == null) {
            return "null_control";
        }
        return "mode=" + control.mode()
                + ",target=" + control.targetInFlightPerPod()
                + ",min=" + control.minTargetInFlightPerPod()
                + ",max=" + control.maxTargetInFlightPerPod()
                + ",up=" + control.upscaleCooldownMs()
                + ",down=" + control.downscaleCooldownMs()
                + ",high=" + control.highLoadThreshold()
                + ",low=" + control.lowLoadThreshold();
    }
}
