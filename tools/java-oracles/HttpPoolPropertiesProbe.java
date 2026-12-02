import java.util.Map;
import java.util.LinkedHashMap;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import it.unimib.datai.nanofaas.controlplane.config.HttpClientProperties;
class HttpPoolPropertiesProbe {
    static void emit(String label, Map<String,String> input) {
        try {
            var p = new Binder(new MapConfigurationPropertySource(input))
                .bind("test", HttpClientProperties.class).get();
            System.out.println(label + "\t" + p);
        } catch (Exception e) {
            System.out.println(label + "\tERROR " + e.getClass().getSimpleName());
        }
    }
    public static void main(String[] args) {
        for (String key : new String[]{"connect-timeout-ms", "max-connections",
                "pending-acquire-max-count", "pending-acquire-timeout-ms",
                "max-life-time-ms", "eviction-interval-ms",
                "inactive-pool-dispose-interval-ms", "pool-inactivity-ms"}) {
            for (String value : new String[]{"", " ", "0", "-1", "1", "0x10", "2147483647", "2147483648"}) {
                var input = new LinkedHashMap<String,String>();
                input.put("test.max-in-memory-size-mb", "16");
                input.put("test." + key, value);
                emit(key + "=" + value, input);
            }
        }
        for (String max : new String[]{"0", "-1", "1", "1073741823", "1073741824", "2147483647"}) {
            for (String pending : new String[]{"", "0", "1"}) {
                emit("fallback max=" + max + ",pending=" + pending,
                    Map.of("test.max-connections", max, "test.pending-acquire-max-count", pending));
            }
        }
    }
}
