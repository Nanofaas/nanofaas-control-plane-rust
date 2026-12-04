package it.unimib.datai.nanofaas.modules.k8s;

import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.impl.KubernetesClientImpl;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

public final class ImageInventoryLimitProbe {
    public static void main(String[] args) throws Exception {
        var call = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/nodes", exchange -> {
            try (exchange) {
                if (!exchange.getRequestMethod().equals("GET")
                        || !"limit=100".equals(exchange.getRequestURI().getQuery())) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String extra = switch (call.getAndIncrement()) {
                    case 0 -> "";
                    case 1 -> ",{\"names\":[]}";
                    case 2 -> ",{\"names\":[\"repo/other:v1\"]}";
                    default -> throw new AssertionError("unexpected page");
                };
                byte[] body = """
                    {"apiVersion":"v1","kind":"NodeList","metadata":{},"items":[
                        {"metadata":{"name":"worker"},"status":{"images":[{"names":["repo/fn:v1"]}%s]}}
                    ]}
                    """.formatted(extra).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        Config config = Config.empty();
        config.setMasterUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/");
        config.setRequestRetryBackoffLimit(0);
        config.setRequestTimeout(3000);
        try (KubernetesClient client = new KubernetesClientImpl(
                new JdkHttpClientFactory().newBuilder(config).build(), config)) {
            var source = new KubernetesImageInventorySource(client);
            expect(source, "one-named", "PARTIAL", "SOURCE_AGE_UNKNOWN", 1);
            expect(source, "named-then-unnamed", "UNAVAILABLE", "LIMIT_EXCEEDED", 0);
            expect(source, "two-named", "UNAVAILABLE", "LIMIT_EXCEEDED", 0);
        } finally {
            server.stop(0);
        }
        if (call.get() != 3) {
            throw new AssertionError("expected three node pages, got " + call.get());
        }
    }

    private static void expect(KubernetesImageInventorySource source, String scenario,
                               String status, String reason, int count) {
        var inventory = source.snapshot(Duration.ofSeconds(2), 1);
        var result = inventory.status() + " " + inventory.reasonCode() + " " + inventory.entries().size();
        if (!result.equals(status + " " + reason + " " + count)) {
            throw new AssertionError(scenario + ": " + result);
        }
        System.out.println(scenario + " " + result);
    }
}
