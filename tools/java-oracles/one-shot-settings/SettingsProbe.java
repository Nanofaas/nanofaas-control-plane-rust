import it.unimib.datai.nanofaas.modules.offload.oneshot.api.OneShotSettings;
import java.nio.file.Files;
import java.nio.file.Path;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

class SettingsProbe {
    private static final JsonMapper MAPPER = JsonMapper.builder(JsonFactory.builder()
            .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(12).maxStringLength(256).maxNumberLength(64).build()).build())
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                    DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES, DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS).build();

    private static void run(String name, String json) {
        try {
            var tree = MAPPER.readTree(json);
            if (tree.isObject() && tree.path("schemaVersion").asInt() == 1 && !tree.has("sessionId")) {
                ((ObjectNode) tree).putNull("sessionId");
            }
            var settings = MAPPER.treeToValue(tree, OneShotSettings.class);
            System.out.printf("%s\tok\t%d\t%s\t%d\t%s\t%s%n", name, settings.schemaVersion(), settings.sessionId(),
                    settings.period().toNanos(), settings.anchor(), settings.cloudUri());
        } catch (RuntimeException error) {
            System.out.printf("%s\tinvalid%n", name);
        }
    }

    public static void main(String[] args) throws Exception {
        var baseline = Files.readString(Path.of(args[0]));
        run("v1", baseline);
        run("v1_null", baseline.replace("\"schemaVersion\": 1,", "\"schemaVersion\": 1, \"sessionId\": null,"));
        var v2 = baseline.replace("\"schemaVersion\": 1,", "\"schemaVersion\": 2,");
        run("v2", v2.replace("\"schemaVersion\": 2,", "\"schemaVersion\": 2, \"sessionId\": \"s1\","));
        run("v2_missing", v2);
        run("v2_blank", v2.replace("\"schemaVersion\": 2,", "\"schemaVersion\": 2, \"sessionId\": \" \","));
        run("duration_numeric", baseline.replace("\"PT5M\"", "300"));
        run("duration_fractional", baseline.replace("\"PT5M\"", "300.000000001"));
        run("duration_signed_component", baseline.replace("\"PT5M\"", "\"PT1M-0.1S\""));
        run("duration_trailing_t", baseline.replace("\"PT5M\"", "\"P1DT\""));
        run("duration_spaces", baseline.replace("\"PT5M\"", "\" PT5M \""));
        run("anchor_numeric", baseline.replace("\"2026-10-04T10:00:00Z\"", "1791108000.123456789"));
        var numeric = baseline.replace("\"schemaVersion\": 1,", "\"schemaVersion\": 1, \"sessionId\": null,")
                .replace("\"2026-10-04T10:00:00Z\"", "1791108000.123456789");
        var direct = MAPPER.readValue(numeric, OneShotSettings.class);
        System.out.printf("anchor_numeric_direct\tok\t%d\t%s\t%d\t%s\t%s%n", direct.schemaVersion(), direct.sessionId(),
                direct.period().toNanos(), direct.anchor(), direct.cloudUri());
        run("anchor_negative", baseline.replace("\"2026-10-04T10:00:00Z\"", "-0.5"));
        run("cloud_preserve", baseline.replace("http://cloud:8080", "http://CLOUD:80/fn/../cloud"));
        run("cloud_malformed_authority", baseline.replace("http://cloud:8080", "http://cloud_host:8080"));
        run("cloud_query", baseline.replace("http://cloud:8080", "http://cloud:8080?mode=x"));
        run("too_many_peers_for_queue", baseline.replace("\"maxPeers\": 16", "\"maxPeers\": 17"));
    }
}
