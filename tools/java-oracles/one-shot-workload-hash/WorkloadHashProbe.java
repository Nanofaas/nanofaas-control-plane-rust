import it.unimib.datai.nanofaas.common.model.RawJson;
import it.unimib.datai.nanofaas.controlplane.json.RawJsonReader;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

public class WorkloadHashProbe {
    public static void main(String[] args) throws Exception {
        var mapper = JsonMapper.builder().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY).build();
        var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = input.readLine()) != null) {
            RawJson raw = RawJsonReader.read(line.getBytes(StandardCharsets.UTF_8));
            // Same byte serialization and input type as PlanRouter.route.
            byte[] canonical = mapper.writeValueAsBytes(mapper.readValue(raw.json(), Object.class));
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(canonical);
            System.out.println("sha256:" + HexFormat.of().formatHex(hash)
                    + "\t" + new String(canonical, StandardCharsets.UTF_8));
        }
    }
}
