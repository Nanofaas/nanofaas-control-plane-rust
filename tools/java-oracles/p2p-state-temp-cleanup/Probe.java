package it.unimib.datai.nanofaas.modules.p2pdiscovery;
import java.nio.file.Files;
public class Probe {
    public static void main(String[] args) throws Exception {
        var dir = Files.createTempDirectory("p2p-temp-cleanup");
        var node = new P2pStateFile(dir.resolve("p2p.yaml"));
        var own = dir.resolve("p2p.yaml1234.tmp");
        var other = dir.resolve("p2p.yaml-peer5678.tmp");
        var operator = dir.resolve("p2p.yaml.operator.tmp");
        try {
            for (var path : new java.nio.file.Path[]{own, other, operator}) {
                Files.writeString(path, "fixture");
            }
            node.removeStaleTempFiles();
            System.out.printf("own=%s other=%s operator=%s%n",
                    Files.exists(own), Files.exists(other), Files.exists(operator));
            if (Files.exists(own) || Files.exists(other) || Files.exists(operator)) {
                throw new AssertionError("Expected the pinned implementation to delete all three");
            }
        } finally {
            for (var path : new java.nio.file.Path[]{own, other, operator}) {
                Files.deleteIfExists(path);
            }
            Files.deleteIfExists(dir);
        }
    }
}
