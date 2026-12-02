import it.unimib.datai.nanofaas.execution.admission.WaitEstimator;
import java.time.Duration;
import java.time.Instant;

public final class WaitEstimatorRootProbe {
    static Instant at(long nanos) { return Instant.EPOCH.plusNanos(nanos); }
    static void estimate(String label, WaitEstimator e, String name, int depth, long nanos) {
        System.out.println(label + "\t" + e.estimateWaitSeconds(name, depth, at(nanos)));
    }
    static void snapshot(String label, WaitEstimator e) {
        var s = e.retentionSnapshot();
        System.out.println(label + "\t" + s.functionStates() + "," + s.globalSamples() + "," + s.perFunctionSamples());
    }
    public static void main(String[] args) {
        var e = new WaitEstimator(Duration.ofSeconds(30), 2, 2);
        estimate("empty-positive-depth", e, "a", 1, 0);
        estimate("empty-zero-depth", e, "a", 0, 0);
        estimate("negative-depth", e, "a", -1, 0);
        e.recordDispatch("a", at(0));
        e.recordDispatch("b", at(0));
        estimate("below-threshold-global", e, "a", 2, 0);
        e.recordDispatch("a", at(0));
        estimate("threshold-function", e, "a", 2, 0);
        estimate("full-table-unknown", e, "c", 1, 0);
        snapshot("three-dispatches", e);
        e.removeFunctionState("b");
        estimate("removed-function-global", e, "b", 3, 0);
        snapshot("remove-keeps-global", e);
        estimate("exact-window-boundary", e, "a", 2, 30_000_000_000L);
        estimate("straddling-window", e, "a", 2, 30_500_000_000L);
        estimate("after-overlap", e, "a", 2, 31_000_000_000L);
        estimate("clock-backwards-stays-expired", e, "a", 2, 0);
        e.maintain(at(31_000_000_000L));
        snapshot("maintain-idle", e);
        var small = new WaitEstimator(Duration.ofMillis(100), 1, 1);
        small.recordDispatch("a", at(0));
        estimate("subsecond-divisor-at-least-one", small, "a", 1, 0);
        estimate("subsecond-straddling", small, "a", 1, 100_000_001L);
        estimate("subsecond-after-overlap", small, "a", 1, 103_333_355L);
        small.recordDispatch("b", at(110_000_000L));
        snapshot("full-table-evicts-idle", small);
        estimate("new-function-after-eviction", small, "b", 1, 110_000_000L);
        var zero = new WaitEstimator(Duration.ZERO, 0, 1);
        zero.recordDispatch("z", at(0));
        estimate("zero-window-current", zero, "z", 1, 0);
        estimate("zero-window-next-nanosecond", zero, "z", 1, 1);
        try { new WaitEstimator(Duration.ofSeconds(1), 1, 0); }
        catch (IllegalArgumentException ex) { System.out.println("nonpositive-state-cap\t" + ex.getClass().getSimpleName()); }
    }
}
