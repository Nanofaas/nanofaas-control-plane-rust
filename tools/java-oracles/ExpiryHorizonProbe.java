import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
class ExpiryHorizonProbe {
    public static void main(String[] args) {
        var now = new AtomicLong();
        var ttl = Duration.ofNanos(Long.MAX_VALUE);
        Cache<String, String> variable = Caffeine.newBuilder().ticker(now::get)
            .expireAfter(Expiry.<String,String>creating((key, value) -> ttl)).build();
        Cache<String, String> fixed = Caffeine.newBuilder().ticker(now::get)
            .expireAfterWrite(ttl).build();
        variable.put("x", "y"); fixed.put("x", "y");
        for (long instant : new long[]{(Long.MAX_VALUE >> 1) - 1, Long.MAX_VALUE >> 1, Long.MAX_VALUE - 1, Long.MAX_VALUE}) {
            now.set(instant);
            System.out.println(instant + "\tvariable=" + (variable.getIfPresent("x") != null)
                + "\tfixed=" + (fixed.getIfPresent("x") != null));
        }
        System.out.println("store-boundary\t" + ttl.toNanos());
        try { ttl.plusNanos(1).toNanos(); System.out.println("store-above-boundary\tUNEXPECTED"); }
        catch (ArithmeticException expected) { System.out.println("store-above-boundary\tArithmeticException"); }
    }
}
