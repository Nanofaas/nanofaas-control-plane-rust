import java.util.Map;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import it.unimib.datai.nanofaas.controlplane.config.ExecutionStoreProperties;
import it.unimib.datai.nanofaas.controlplane.config.HttpClientProperties;
import it.unimib.datai.nanofaas.controlplane.capacity.InvocationCapacityProperties;
class EmptyBindingProbe {
    static void probe(String key, String input, Class<?> type) {
        var binder = new Binder(new MapConfigurationPropertySource(type == HttpClientProperties.class
                ? Map.of("test.max-connections", "500", "test." + key, input)
                : Map.of("test." + key, input)));
        try {
            var value = binder.bind("test", type);
            if (!value.isBound()) { System.out.println(key + "=" + input + "\tABSENT"); return; }
            var result = value.get();
            if (result instanceof InvocationCapacityProperties p) {
                p.validate();
                System.out.println(key + "=" + input + "\t" + p.getExecutionsGlobal());
            } else System.out.println(key + "=" + input + "\t" + result);
        } catch (Exception ex) { System.out.println(key + "=" + input + "\tERROR " + ex.getClass().getSimpleName()); }
    }
    public static void main(String[] args) {
        for (String input : new String[]{"", " ", "0", "-1", "1"}) {
            probe("max-keys", input, ExecutionStoreProperties.class);
            probe("max-in-memory-size-mb", input, HttpClientProperties.class);
            probe("max-idle-time-ms", input, HttpClientProperties.class);
            probe("executions-global", input, InvocationCapacityProperties.class);
            probe("ttl", input, ExecutionStoreProperties.class);
        }
    }
}
