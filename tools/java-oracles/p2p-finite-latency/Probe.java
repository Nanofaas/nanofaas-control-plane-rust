package it.unimib.datai.nanofaas.modules.p2pdiscovery;
import java.nio.file.Files;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;
public class Probe {
    private static void require(boolean condition) {
        if (!condition) throw new AssertionError("Unexpected upstream settings result");
    }

    public static void main(String[] args) throws Exception {
        var settings = new P2pSettings(2, 5.0);
        var mapper = JsonMapper.builder().build();
        @SuppressWarnings("unchecked")
        Map<String, Object> input = mapper.readValue("{\"maxLatencyMs\":1e309,\"maxNeighbors\":3}", Map.class);
        require(input.get("maxLatencyMs") instanceof Double ms && ms.isInfinite());
        System.out.println("decoded=" + input);
        settings.patch(input);
        require(settings.effective().maxLatencyMs().isInfinite());
        System.out.println("accepted=" + settings.overrides());
        var directory = Files.createTempDirectory("p2p-settings-probe");
        var path = directory.resolve("test.yaml");
        try {
            var store = new P2pStateFile(path);
            store.saveState(new P2pFile.State(null,null,null,settings.overrides(),null,null));
            var stored = store.load().state().overrides();
            require("Infinity".equals(stored.get("maxLatencyMs")));
            System.out.println("stored=" + stored);
            var reloaded = new P2pSettings(2, 5.0);
            reloaded.loadOverrides(stored);
            require(reloaded.overrides().isEmpty() && reloaded.effective().maxNeighbors() == 2);
            System.out.println("reloaded=" + reloaded.overrides());
        } finally {
            Files.deleteIfExists(path);
            Files.deleteIfExists(directory);
        }
    }
}
final class NeighborSelector {
    record Settings(Integer maxNeighbors, Double maxLatencyMs) {}
}
