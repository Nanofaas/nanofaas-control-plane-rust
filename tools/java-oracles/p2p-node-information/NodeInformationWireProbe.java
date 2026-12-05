package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import it.unimib.datai.nanofaas.controlplane.deployment.ImageInventory;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

import static it.unimib.datai.nanofaas.modules.p2pdiscovery.NodeInformation.*;

public final class NodeInformationWireProbe {
    public static void main(String[] args) {
        var time = Instant.parse("2026-01-02T03:04:05.123456789Z");
        var functions = List.of(new FunctionInfo("echo", "DEPLOYMENT", "registry.invalid/echo:v1", "container-local"));
        var image = new ImageInventory.Entry(null, List.of("registry.invalid/echo:v1"), null, "sha256:example");
        var images = new ImageInventory("container-local", "node", time, ImageInventory.Status.PARTIAL,
                "INCOMPLETE", List.of(image));
        var load = new FunctionLoad("echo", 2, 1, 4, 1);
        var resources = new ResourceInfo(0.25, 16L, 64L, 0.125, null, null, List.of(load));
        var codec = new NodeInformationCodec();

        var observed = new NodeInformation(1, "peer-a", time,
                category(Status.AVAILABLE, time, "catalog", null, functions),
                category(Status.PARTIAL, time, "runtime", "INCOMPLETE", images),
                category(Status.AVAILABLE, time, "process", null, resources));
        var absent = new NodeInformation(1, "peer-a", time,
                category(Status.AVAILABLE, time, "catalog", null, List.of()),
                Category.disabled(), Category.unavailable("NOT_COLLECTED"));
        System.out.println(wire(codec, observed));
        String sparse = wire(codec, absent);
        System.out.println(sparse);

        var limitedFunctions = java.util.stream.IntStream.range(0, 100)
                .mapToObj(index -> new FunctionInfo("fn" + index, "LOCAL", "x".repeat(4_000), null))
                .toList();
        var limited = new NodeInformation(1, "peer-a", time,
                category(Status.AVAILABLE, time, "catalog", null, limitedFunctions),
                Category.disabled(), Category.unavailable("NOT_COLLECTED"));
        String replaced = wire(codec, limited);
        if (!replaced.contains("\"reasonCode\":\"LIMIT_EXCEEDED\"")) {
            throw new AssertionError("oversized category retained");
        }
        System.out.println(replaced);

        codec.decode(("{\"futureField\":true," + sparse.substring(1)).getBytes(StandardCharsets.UTF_8), "peer-a");
        expectRejection(codec, sparse, "peer-b");
        expectRejection(codec, sparse + " {}", "peer-a");
        expectRejection(codec, "{\"future\":" + "[".repeat(18) + "0" + "]".repeat(18)
                + "," + sparse.substring(1), "peer-a");
        String unicodeSource = "è".repeat(9_000);
        var unicode = codec.decode(wire(codec, observed).replace("\"catalog\"", "\"" + unicodeSource + "\"")
                .getBytes(StandardCharsets.UTF_8), "peer-a");
        if (!unicodeSource.equals(unicode.functions().source())) {
            throw new AssertionError("multibyte source changed");
        }
        codec.decode(("{\"" + "x".repeat(17_000) + "\":null," + sparse.substring(1))
                .getBytes(StandardCharsets.UTF_8), "peer-a");
        expectRejection(codec, "{\"" + "x".repeat(51_000) + "\":null," + sparse.substring(1), "peer-a");
    }

    private static <T> Category<T> category(Status status, Instant time, String source, String reason, T data) {
        return new Category<>(status, time, source, "node", reason, data, 500);
    }

    private static String wire(NodeInformationCodec codec, NodeInformation info) {
        byte[] bytes = codec.encode(info);
        codec.decode(bytes, info.nodeId());
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void expectRejection(NodeInformationCodec codec, String text, String expectedNode) {
        try {
            codec.decode(text.getBytes(StandardCharsets.UTF_8), expectedNode);
        } catch (IllegalArgumentException expected) {
            return;
        }
        throw new AssertionError("invalid input accepted");
    }
}
