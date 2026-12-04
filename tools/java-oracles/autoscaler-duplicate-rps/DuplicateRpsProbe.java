import it.unimib.datai.nanofaas.common.model.*;
import it.unimib.datai.nanofaas.controlplane.capacity.FunctionGeneration;
import it.unimib.datai.nanofaas.controlplane.registry.FunctionDefaults;
import it.unimib.datai.nanofaas.controlplane.registry.FunctionSpecResolver;
import it.unimib.datai.nanofaas.controlplane.service.InvocationObservations;
import it.unimib.datai.nanofaas.modules.autoscaler.ScalingDecisionCalculator;
import it.unimib.datai.nanofaas.modules.autoscaler.ScalingMetricsReader;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

class DuplicateRpsProbe {
    private static int recommend(String first, String second) throws InterruptedException {
        var scaling = new ScalingConfig(ScalingStrategy.INTERNAL, 1, 10,
                List.of(new ScalingMetric("rps", first, null), new ScalingMetric("rps", second, null)));
        var input = new FunctionSpec("f", "example/f:1", null, null, null, null, null,
                null, null, null, ExecutionMode.DEPLOYMENT, null, null, scaling, null);
        var spec = new FunctionSpecResolver(new FunctionDefaults(1_000, 1, 1, 0), Duration.ofMinutes(2))
                .resolve(input);
        var dispatched = new AtomicLong();
        var generation = new FunctionGeneration("f", 1);
        var totals = new InvocationObservations.DurationTotals(0, 0);
        // No queue/in-flight readings are configured. Only dispatch samples reach the calculator.
        var reader = new ScalingMetricsReader(null,
                function -> new InvocationObservations.Snapshot(generation, totals, totals, dispatched.get()));
        var calculator = new ScalingDecisionCalculator(reader);
        calculator.calculate(spec, 1);
        long warmedAt = System.currentTimeMillis();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.currentTimeMillis() <= warmedAt) {
            if (System.nanoTime() >= deadline) throw new IllegalStateException("wall clock did not advance");
            Thread.sleep(1);
        }
        dispatched.set(1_000_000);
        return calculator.calculate(spec, 1).desiredReplicas();
    }

    public static void main(String[] args) throws InterruptedException {
        System.out.printf("loose_then_strict\t%d%n", recommend("1e99", "1"));
        System.out.printf("strict_then_loose\t%d%n", recommend("1", "1e99"));
    }
}
