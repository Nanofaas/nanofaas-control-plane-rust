package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.Mono;

public final class PeerFailureProbe {
    private static final Duration REQUEST_LIMIT = Duration.ofSeconds(8);
    private static final long FAILURE_LIMIT_SECONDS = 30;
    private static final String TOPIC = "nanofaas.fixture.failure";
    private static final String READY_TOPIC = TOPIC + ".ready";
    private static final String PEER_ID = "crashed-peer";

    public static void main(String[] args) throws Exception {
        if (args.length == 1) {
            runPeer(args[0]);
            return;
        }

        try (var anchor = new PeerCluster("anchor", 0, "127.0.0.1", List.of())) {
            var ready = new CompletableFuture<String>();
            anchor.handle(READY_TOPIC, (sender, payload) -> {
                ready.complete(sender);
                return Mono.empty();
            });
            anchor.start().block(REQUEST_LIMIT);
            var added = anchor.events().filter(event ->
                    event.type() == PeerCluster.Type.ADDED && event.id().equals(PEER_ID)).next().toFuture();
            var removed = anchor.events().filter(event ->
                    event.type() == PeerCluster.Type.REMOVED && event.id().equals(PEER_ID)).next().toFuture();
            var peer = new ProcessBuilder(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-Dreactor.netty.ioWorkerCount=2", "-Dio.netty.transport.noNative=true",
                    "-cp", System.getProperty("java.class.path"),
                    PeerFailureProbe.class.getName(), anchor.address())
                    .redirectError(ProcessBuilder.Redirect.INHERIT)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .start();
            try {
                var joined = added.get(REQUEST_LIMIT.toSeconds(), TimeUnit.SECONDS);
                if (!joined.address().equals(ready.get(REQUEST_LIMIT.toSeconds(), TimeUnit.SECONDS))) {
                    throw new AssertionError("ready peer address differs from the membership event");
                }
                byte[] original = "caffè-😀".getBytes(StandardCharsets.UTF_8);
                byte[] echoed = anchor.request(joined.address(), TOPIC, original, REQUEST_LIMIT)
                        .block(REQUEST_LIMIT);
                if (!Arrays.equals(original, echoed) || !peer.isAlive() || removed.isDone()) {
                    throw new AssertionError("peer did not serve a request while still a cluster member");
                }
                stop(peer);
                var lost = removed.get(FAILURE_LIMIT_SECONDS, TimeUnit.SECONDS);
                if (!joined.address().equals(lost.address())
                        || anchor.members().stream().anyMatch(member -> member.id().equals(PEER_ID))) {
                    throw new AssertionError("the lost peer remains visible or its address changed");
                }
                System.out.println("joined=true echo=true killed=true removed=true");
            } finally {
                if (peer.isAlive()) {
                    stop(peer);
                }
            }
        }
    }

    private static void runPeer(String seed) throws InterruptedException {
        try (var peer = new PeerCluster(PEER_ID, 0, "127.0.0.1", List.of(seed))) {
            peer.handle(TOPIC, (sender, payload) -> Mono.just(payload));
            peer.start().block(REQUEST_LIMIT);
            peer.send(seed, READY_TOPIC, new byte[0]).block(REQUEST_LIMIT);
            new CountDownLatch(1).await();
        }
    }

    private static void stop(Process peer) throws InterruptedException {
        if (!peer.destroyForcibly().waitFor(5, TimeUnit.SECONDS)) {
            throw new AssertionError("child process did not exit after forced termination");
        }
    }
}
