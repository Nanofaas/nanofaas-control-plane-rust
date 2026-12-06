package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.nio.file.Files;
import java.nio.file.Path;

public final class MembershipNamespaceProbe {
    public static void main(String[] args) throws Exception {
        var type = Class.forName("io.scalecube.cluster.membership.MembershipProtocolImpl");
        var related = type.getDeclaredMethod("areNamespacesRelated", String.class, String.class);
        related.setAccessible(true);
        for (String line : Files.readAllLines(Path.of(args[0]))) {
            var fields = line.split("\t", -1);
            System.out.printf("%s\t%s\t%s%n", fields[0], fields[1],
                related.invoke(null, fields[0], fields[1]));
        }
    }
}
