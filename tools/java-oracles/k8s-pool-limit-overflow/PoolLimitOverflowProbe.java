import it.unimib.datai.nanofaas.containerdeployment.*;
import java.net.URI;
import java.time.Duration;
import java.util.List;
public final class PoolLimitOverflowProbe {
  static void check(int perPod, int expectedLimit, boolean expectedSecond) {
    var backends = List.of("http://a", "http://b");
    // Exact provider expression, not execution of the full provider class.
    int limit = Math.max(1, backends.size() * perPod);
    if (limit != expectedLimit) throw new AssertionError("limit");
    var probe = new RuntimeExecutionProbe() {
      public ExecutionObservation observe(URI uri, String execution) { throw new AssertionError("unexpected probe"); }
      public String eligibleIncarnation(URI uri) { throw new AssertionError("unexpected probe"); }
    };
    try (var pool = new ManagedReplicaPool(probe, command -> { throw new AssertionError("unexpected task"); }, Duration.ofSeconds(1))) {
      pool.updateBackends(backends);
      pool.updateLimits(limit, perPod, Duration.ofSeconds(30));
      try (var first = pool.acquire("first", "1"); var second = pool.acquire("second", "1")) {
        if (first == null || (second != null) != expectedSecond) throw new AssertionError("admission");
        System.out.printf("{\"perPod\":%d,\"backends\":2,\"globalLimit\":%d,\"secondAdmitted\":%s}%n", perPod, limit, second != null);
      }
    }
  }
  public static void main(String[] args) {
    check(4, 8, true);
    check(1073741823, 2147483646, true);
    check(1073741824, 1, false);
    check(Integer.MAX_VALUE, 1, false);
  }
}
