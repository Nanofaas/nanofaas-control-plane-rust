package it.unimib.datai.nanofaas.modules.k8s.imagevalidation;

import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.impl.KubernetesClientImpl;
import io.fabric8.kubernetes.client.jdkhttp.JdkHttpClientFactory;
import it.unimib.datai.nanofaas.common.model.ExecutionMode;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.modules.k8s.config.KubernetesProperties;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import tools.jackson.databind.json.JsonMapper;

public final class ImageValidationConflictProbe {
    public static void main(String[] args) throws Exception {
        run(false);
        run(true);
    }

    private static void run(boolean conflict) throws Exception {
        var requests = Collections.synchronizedList(new ArrayList<String>());
        var name = new AtomicReference<String>();
        var fixtureError = new AtomicReference<Throwable>();
        var mapper = JsonMapper.builder().build();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/namespaces/probe/pods", exchange -> {
            try (exchange) {
                var method = exchange.getRequestMethod();
                var path = exchange.getRequestURI().getPath();
                requests.add(method);
                int status = 200;
                String body;
                if (method.equals("POST")) {
                    if (!path.equals("/api/v1/namespaces/probe/pods")) {
                        throw new AssertionError(path);
                    }
                    var pod = mapper.readTree(exchange.getRequestBody());
                    name.set(pod.path("metadata").path("name").asText());
                    if (conflict) {
                        status = 409;
                        body = """
                            {"apiVersion":"v1","kind":"Status","status":"Failure",
                             "reason":"AlreadyExists","code":409}
                            """;
                    } else {
                        status = 201;
                        body = pod.toString();
                    }
                } else {
                    if (!path.equals("/api/v1/namespaces/probe/pods/" + name.get())) {
                        throw new AssertionError(path);
                    }
                    if (method.equals("GET")) {
                        body = """
                            {"apiVersion":"v1","kind":"Pod","metadata":{"name":"%s"},
                             "status":{"phase":"Running"}}
                            """.formatted(name.get());
                    } else if (method.equals("DELETE")) {
                        body = """
                            {"apiVersion":"v1","kind":"Status","status":"Success","code":200}
                            """;
                    } else {
                        throw new AssertionError(method);
                    }
                }
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, bytes.length);
                exchange.getResponseBody().write(bytes);
            } catch (Throwable failure) {
                fixtureError.set(failure);
            }
        });
        server.start();
        Config config = Config.empty();
        config.setMasterUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/");
        config.setNamespace("probe");
        config.setRequestRetryBackoffLimit(0);
        config.setRequestTimeout(3000);
        config.setConnectionTimeout(3000);
        Integer rejection = null;
        try (KubernetesClient client = new KubernetesClientImpl(
                new JdkHttpClientFactory().newBuilder(config).build(), config)) {
            var beans = new StaticListableBeanFactory();
            beans.addBean("kubernetesClient", client);
            var validator = new KubernetesImageValidator(
                    beans.getBeanProvider(KubernetesClient.class),
                    new KubernetesProperties("probe", null),
                    Duration.ofSeconds(2), Duration.ofMillis(5));
            var function = new FunctionSpec(
                    "echo", "example.invalid/echo:1", null, null, null,
                    1000, 1, 1, 0, null, ExecutionMode.DEPLOYMENT, null, null, null);
            try {
                validator.validate(function);
            } catch (KubernetesClientException error) {
                rejection = error.getCode();
            }
        } finally {
            server.stop(0);
        }
        if (fixtureError.get() != null) {
            throw new AssertionError(fixtureError.get());
        }
        var expected = conflict ? List.of("POST", "DELETE") : List.of("POST", "GET", "DELETE");
        if (!expected.equals(requests) || (conflict ? !Integer.valueOf(409).equals(rejection) : rejection != null)) {
            throw new AssertionError("requests=" + requests + ", failure=" + rejection);
        }
        System.out.println("create=" + (conflict ? 409 : 201) + " requests=" + requests + " failure=" + rejection);
    }
}
