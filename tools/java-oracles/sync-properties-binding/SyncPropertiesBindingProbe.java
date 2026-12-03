import it.unimib.datai.nanofaas.modules.syncqueue.config.SyncQueueProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import java.util.LinkedHashMap;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
public final class SyncPropertiesBindingProbe {
  static void probe(String key, String input) {
    var values = new LinkedHashMap<String,Object>();
    values.put("sync-queue.enabled", "true");
    values.put("sync-queue.admission-enabled", "true");
    values.put("sync-queue.max-depth", "200");
    values.put("sync-queue.max-estimated-wait", "2s");
    values.put("sync-queue.max-queue-wait", "2s");
    values.put("sync-queue.retry-after-seconds", "2");
    values.put("sync-queue.throughput-window", "30s");
    values.put("sync-queue.per-function-min-samples", "50");
    values.put("sync-queue." + key, input);
    String result;
    try {
      var props = new Binder(new MapConfigurationPropertySource(values)).bind("sync-queue", SyncQueueProperties.class).get();
      result = switch(key) {
        case "enabled" -> Boolean.toString(props.enabled());
        case "admission-enabled" -> Boolean.toString(props.admissionEnabled());
        case "max-depth" -> Integer.toString(props.maxDepth());
        case "max-estimated-wait" -> String.valueOf(props.maxEstimatedWait());
        case "max-queue-wait" -> String.valueOf(props.maxQueueWait());
        default -> String.valueOf(props.throughputWindow());
      };
    } catch (Exception ex) { result = "ERROR:" + ex.getClass().getSimpleName(); }
    System.out.println(key + "\t" + HexFormat.of().formatHex(input.getBytes(StandardCharsets.UTF_8)) + "\t" + result);
  }
  public static void main(String[] args) {
    for (String key : new String[]{"enabled", "admission-enabled"})
      for (String value : new String[]{"", " ", "true", "FALSE", "1", "0", "on", "off", "yes", "no", "foo", "\u2003true\u2003"}) probe(key,value);
    for (String key : new String[]{"max-estimated-wait", "max-queue-wait", "throughput-window"})
      for (String value : new String[]{"", " ", "-1ns", "0"}) probe(key,value);
    for (String value : new String[]{"", " ", "0", "-1", "+0x10"}) probe("max-depth",value);
  }
}
