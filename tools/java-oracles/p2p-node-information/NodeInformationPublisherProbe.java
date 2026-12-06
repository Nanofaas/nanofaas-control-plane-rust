package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import reactor.core.publisher.Mono;

public final class NodeInformationPublisherProbe {
    public static void main(String[] args) throws Exception {
        byte[] fixture = Files.readAllLines(Path.of(args[0])).getFirst().getBytes(StandardCharsets.UTF_8);
        var codec = new NodeInformationCodec();
        byte[] snapshot = codec.encode(codec.decode(fixture, "peer-a"));
        var measurement = new AtomicBoolean(args.length == 1);
        byte[] coordinate = ByteBuffer.allocate(32).putDouble(8.0).putDouble(3.0).putDouble(2.0).putDouble(0.5).array();
        try (var peer = new PeerCluster("peer-a", 0, "127.0.0.1", List.of())) {
            peer.handle("nanofaas.node-info.v1", (sender, payload) -> payload.length == 0
                    ? Mono.just(snapshot)
                    : Mono.error(new PeerCluster.Dropped()));
            peer.handle("p2p.ping", (sender, payload) -> payload.length == 32 && measurement.get()
                    ? Mono.just(coordinate)
                    : Mono.error(new PeerCluster.Dropped()));
            peer.start().block(Duration.ofSeconds(8));
            System.out.println("READY " + peer.address());
            var commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            for (String line; (line = commands.readLine()) != null && !line.isEmpty();) {
                if (line.equals("MEASURE")) {
                    measurement.set(true);
                } else if (line.startsWith("CHECK_RUST ")) {
                    String id = line.substring("CHECK_RUST ".length());
                    var deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                    String address = null;
                    while (address == null && System.nanoTime() < deadline) {
                        address = peer.members().stream().filter(member -> member.id().equals(id))
                                .map(PeerCluster.MemberEvent::address).findFirst().orElse(null);
                        if (address == null) {
                            Thread.sleep(25);
                        }
                    }
                    if (address == null) {
                        throw new AssertionError("Java did not observe the Rust peer " + id);
                    }
                    byte[] pong = peer.request(address, "p2p.ping", coordinate, Duration.ofSeconds(3))
                            .block(Duration.ofSeconds(4));
                    byte[] expected = ByteBuffer.allocate(32)
                            .putDouble(1.0).putDouble(2.0).putDouble(3.0).putDouble(0.6).array();
                    if (!Arrays.equals(expected, pong)) {
                        throw new AssertionError("Rust did not return its restored coordinate");
                    }
                    System.out.println("PONG32");
                }
            }
        }
    }
}
