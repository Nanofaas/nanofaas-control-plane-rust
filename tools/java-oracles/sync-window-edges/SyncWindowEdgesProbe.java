import it.unimib.datai.nanofaas.execution.admission.WaitEstimator;
import java.time.Duration;
import java.time.Instant;
public final class SyncWindowEdgesProbe {
  static void probe(String name, Duration window) {
    var estimator = new WaitEstimator(window, 1, 1);
    estimator.recordDispatch("work", Instant.EPOCH);
    for (long offset : new long[]{0, 1, 1_000_000_000L}) {
      double wait = estimator.estimateWaitSeconds("work", 1, Instant.EPOCH.plusNanos(offset));
      System.out.println(name + "\t" + offset + "\t" + wait);
    }
  }
  public static void main(String[] args) {
    probe("negative-one-nanosecond", Duration.ofNanos(-1));
    probe("negative-long-nanos-min", Duration.ofNanos(Long.MIN_VALUE));
    probe("negative-to-nanos-overflow", Duration.ofSeconds(Long.MIN_VALUE));
    probe("positive-to-nanos-overflow", Duration.ofSeconds(Long.MAX_VALUE));
  }
}
