import it.unimib.datai.nanofaas.execution.admission.WaitEstimator;
import java.time.Duration;
import java.time.Instant;
public final class SyncWindowWrapProbe {
  public static void main(String[] args) {
    long alias = 31L * (1L << 32);
    var estimator = new WaitEstimator(Duration.ofNanos(30), 2, 1);
    estimator.recordDispatch("work", Instant.EPOCH);
    System.out.println("initial\t" + estimator.estimateWaitSeconds("work", 1, Instant.EPOCH));
    estimator.maintain(Instant.EPOCH.plusNanos(31));
    System.out.println("expired\t" + estimator.estimateWaitSeconds("work", 1, Instant.EPOCH.plusNanos(31)));
    System.out.println("after-tag-and-slot-wrap\t" + estimator.estimateWaitSeconds("work", 1, Instant.EPOCH.plusNanos(alias)));
    var skipped = new WaitEstimator(Duration.ofNanos(30), 2, 1);
    skipped.recordDispatch("work", Instant.EPOCH);
    skipped.maintain(Instant.EPOCH.plusNanos(31));
    long later = (((1L << 31) + 30) / 31) * 31;
    skipped.recordDispatch("work", Instant.EPOCH.plusNanos(later));
    System.out.println("new-dispatch-after-half-tag-wrap\t" + skipped.estimateWaitSeconds("work", 1, Instant.EPOCH.plusNanos(later)));
  }
}
