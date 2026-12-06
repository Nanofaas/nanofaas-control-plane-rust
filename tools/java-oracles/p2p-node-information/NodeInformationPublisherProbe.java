package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import reactor.core.publisher.Mono;

public final class NodeInformationPublisherProbe {
    public static void main(String[] args) throws Exception {
        byte[] fixture = Files.readAllLines(Path.of(args[0])).getFirst().getBytes(StandardCharsets.UTF_8);
        var codec = new NodeInformationCodec();
        byte[] snapshot = codec.encode(codec.decode(fixture, "peer-a"));
        try (var peer = new PeerCluster("peer-a", 0, "127.0.0.1", List.of())) {
            peer.handle("nanofaas.node-info.v1", (sender, payload) -> payload.length == 0
                    ? Mono.just(snapshot)
                    : Mono.error(new PeerCluster.Dropped()));
            peer.start().block(Duration.ofSeconds(8));
            System.out.println("READY " + peer.address());
            System.in.read();
        }
    }
}
