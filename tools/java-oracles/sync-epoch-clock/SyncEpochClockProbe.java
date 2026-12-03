import it.unimib.datai.nanofaas.execution.admission.WaitEstimator;
import java.time.Duration;
import java.time.Instant;
public final class SyncEpochClockProbe {
  static void pair(String label, Duration window, Instant record, Instant estimate) {
    var estimator = new WaitEstimator(window, 1, 1);
    estimator.recordDispatch("work", record);
    System.out.println(label + "\t" + estimator.estimateWaitSeconds("work", 1, estimate));
  }
  public static void main(String[] args) {
    long edge = (Long.MAX_VALUE / 2) / 1_000_000_000L;
    pair("epoch-phase-kept", Duration.ofSeconds(30), Instant.ofEpochSecond(0), Instant.ofEpochSecond(30, 100_000_000));
    pair("epoch-phase-expired", Duration.ofSeconds(30), Instant.ofEpochSecond(0, 900_000_000), Instant.ofEpochSecond(31));
    pair("negative-phase-kept", Duration.ofSeconds(30), Instant.ofEpochSecond(-31), Instant.ofEpochSecond(-1, 100_000_000));
    pair("negative-phase-expired", Duration.ofSeconds(30), Instant.ofEpochSecond(-31, 900_000_000), Instant.EPOCH);
    pair("positive-clamp-fraction", Duration.ZERO, Instant.ofEpochSecond(edge), Instant.ofEpochSecond(edge, 1));
    pair("positive-before-clamp", Duration.ZERO, Instant.ofEpochSecond(edge-1), Instant.ofEpochSecond(edge-1, 1));
    pair("negative-clamp-fraction", Duration.ZERO, Instant.ofEpochSecond(-edge), Instant.ofEpochSecond(-edge, 999_999_999));
    pair("negative-after-clamp", Duration.ZERO, Instant.ofEpochSecond(-edge+1), Instant.ofEpochSecond(-edge+1, 1));
    pair("negative-to-clamp-boundary", Duration.ZERO, Instant.ofEpochSecond(-edge-1), Instant.ofEpochSecond(-edge));
    pair("positive-through-clamp-boundary", Duration.ZERO, Instant.ofEpochSecond(edge), Instant.ofEpochSecond(edge+1));
  }
}
