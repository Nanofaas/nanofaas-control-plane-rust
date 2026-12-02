import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import it.unimib.datai.nanofaas.controlplane.registry.FunctionDefaults;
class FunctionDefaultsProbe {
    public static void main(String[] args) {
        for (String key : new String[]{"timeout-ms", "concurrency", "queue-size", "max-retries"}) {
            for (String value : new String[]{"", " ", "0", "-1", "1", "0x10", "2147483648"}) {
                var input = new HashMap<String, String>(Map.of("test.timeout-ms", "30000", "test.concurrency", "4", "test.queue-size", "100", "test.max-retries", "3"));
                input.put("test." + key, value);
                try {
                    var bound = new Binder(new MapConfigurationPropertySource(input)).bind("test", FunctionDefaults.class).get();
                    System.out.println(key + "=" + value + "\t" + bound);
                } catch (Exception e) {
                    System.out.println(key + "=" + value + "\tERROR " + e.getClass().getSimpleName());
                }
            }
        }
    }
}
