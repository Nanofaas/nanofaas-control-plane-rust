package it.unimib.datai.nanofaas.modules.k8s.dispatch;

import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.autoscaling.v2.HorizontalPodAutoscaler;
import io.fabric8.kubernetes.client.utils.KubernetesSerialization;
import it.unimib.datai.nanofaas.common.model.ExecutionMode;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.common.model.ResourceQuantity;
import it.unimib.datai.nanofaas.common.model.ResourceSpec;
import it.unimib.datai.nanofaas.common.model.RuntimeMode;
import it.unimib.datai.nanofaas.common.model.ScalingConfig;
import it.unimib.datai.nanofaas.common.model.ScalingMetric;
import it.unimib.datai.nanofaas.common.model.ScalingStrategy;
import it.unimib.datai.nanofaas.modules.k8s.config.KubernetesProperties;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Original-source resource-builder oracle. The driver only constructs inputs and calls the
 * unchanged production builder; it does not reimplement builder logic. Raw FunctionSpec cases
 * bypass API validation and are labelled as such.
 */
public final class ResourceBuilderOracle {
    private static final KubernetesSerialization SERIALIZATION = new KubernetesSerialization();

    public static void main(String[] args) {
        deploymentAndServiceShape();
        commands();
        imagePullSecrets();
        imagePullPolicy();
        callback();
        runtime();
        environment();
        jacksonBinding();
        resources();
        hpa();
        headless();
    }

    private static void deploymentAndServiceShape() {
        FunctionSpec spec = spec("echo", "img:latest", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        KubernetesProperties properties = properties("default", null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(properties);
        Deployment deployment = builder.buildDeployment(spec);
        Service service = builder.buildService(spec);
        row("default-deployment-service", "deployment+service", spec, properties,
                "{\"deployment\":" + SERIALIZATION.asJson(deployment) + ",\"service\":"
                        + SERIALIZATION.asJson(service) + "}");
        row("default-service-shape", "service", spec, properties,
                SERIALIZATION.asJson(service));
    }

    private static void commands() {
        FunctionSpec empty = spec("echo", "img", List.of(), null, null, 30000, 4, 100, 3,
                null, null, null, null);
        KubernetesProperties properties = properties("default", null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(properties);
        row("command-empty-list", "deployment", empty, properties,
                SERIALIZATION.asJson(builder.buildDeployment(empty)));
        FunctionSpec nonEmpty = spec("echo", "img", List.of("java", "-jar", "app.jar"), null, null,
                30000, 4, 100, 3, null, null, null, null);
        row("command-nonempty", "deployment", nonEmpty, properties,
                SERIALIZATION.asJson(builder.buildDeployment(nonEmpty)));
    }

    private static void imagePullSecrets() {
        FunctionSpec none = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        KubernetesProperties properties = properties("default", null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(properties);
        row("imagepull-null", "deployment", none, properties,
                SERIALIZATION.asJson(builder.buildDeployment(none)));
        List<String> secrets = new ArrayList<>(Arrays.asList(null, "", "  secret  ", "secret",
                "secret2", "   "));
        FunctionSpec withSecrets = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, secrets);
        row("imagepull-blank-trim-duplicates", "deployment", withSecrets, properties,
                SERIALIZATION.asJson(builder.buildDeployment(withSecrets)));
    }

    private static void imagePullPolicy() {
        FunctionSpec spec = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        KubernetesDeploymentBuilder nullPolicy = new KubernetesDeploymentBuilder(
                properties("default", null, null));
        row("imagepullpolicy-null", "deployment", spec, properties("default", null, null),
                SERIALIZATION.asJson(nullPolicy.buildDeployment(spec)));
        KubernetesDeploymentBuilder blankPolicy = new KubernetesDeploymentBuilder(
                properties("default", null, "   "));
        row("imagepullpolicy-blank", "deployment", spec, properties("default", null, "   "),
                SERIALIZATION.asJson(blankPolicy.buildDeployment(spec)));
        KubernetesDeploymentBuilder explicit = new KubernetesDeploymentBuilder(
                properties("default", null, "IfNotPresent"));
        row("imagepullpolicy-explicit", "deployment", spec,
                properties("default", null, "IfNotPresent"),
                SERIALIZATION.asJson(explicit.buildDeployment(spec)));
    }

    private static void callback() {
        FunctionSpec spec = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(
                properties("default", null, null));
        row("callback-null", "deployment", spec, properties("default", null, null),
                SERIALIZATION.asJson(builder.buildDeployment(spec)));
        KubernetesDeploymentBuilder blank = new KubernetesDeploymentBuilder(
                properties("default", "   ", null));
        row("callback-blank", "deployment", spec, properties("default", "   ", null),
                SERIALIZATION.asJson(blank.buildDeployment(spec)));
        String url = "http://control-plane.default.svc.cluster.local:8080/v1/internal/executions";
        KubernetesDeploymentBuilder present = new KubernetesDeploymentBuilder(
                properties("default", url, null));
        row("callback-present", "deployment", spec, properties("default", url, null),
                SERIALIZATION.asJson(present.buildDeployment(spec)));
    }

    private static void runtime() {
        FunctionSpec spec = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(
                properties("default", null, null));
        row("runtime-null", "deployment", spec, properties("default", null, null),
                SERIALIZATION.asJson(builder.buildDeployment(spec)));
        for (RuntimeMode mode : RuntimeMode.values()) {
            FunctionSpec withMode = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                    mode, null, null, null);
            row("runtime-" + mode.name().toLowerCase(), "deployment", withMode,
                    properties("default", null, null),
                    SERIALIZATION.asJson(builder.buildDeployment(withMode)));
        }
        FunctionSpec blankCommand = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, "   ", null, null);
        row("runtime-command-blank", "deployment", blankCommand, properties("default", null, null),
                SERIALIZATION.asJson(builder.buildDeployment(blankCommand)));
        FunctionSpec command = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, "watchdog --flag", null, null);
        row("runtime-command-present", "deployment", command, properties("default", null, null),
                SERIALIZATION.asJson(builder.buildDeployment(command)));
    }

    private static void environment() {
        KubernetesProperties properties = properties("default", null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(properties);

        LinkedHashMap<String, String> reserved = new LinkedHashMap<>();
        reserved.put("FUNCTION_NAME", "shadow");
        reserved.put("WARM", "false");
        reserved.put("TIMEOUT_MS", "1");
        reserved.put("EXECUTION_MODE", "STDIO");
        reserved.put("WATCHDOG_CMD", "shadow");
        reserved.put("CALLBACK_URL", "http://shadow");
        reserved.put("CUSTOM", "kept");
        FunctionSpec reservedSpec = spec("echo", "img", null, reserved, null, 30000, 4, 100, 3,
                null, null, null, null);
        row("reserved-env-filtered", "deployment", reservedSpec, properties,
                SERIALIZATION.asJson(builder.buildDeployment(reservedSpec)));

        FunctionSpec defaultTimeout = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        row("handler-timeout-default", "deployment", defaultTimeout, properties,
                SERIALIZATION.asJson(builder.buildDeployment(defaultTimeout)));

        LinkedHashMap<String, String> explicit = new LinkedHashMap<>();
        explicit.put("NANOFAAS_HANDLER_TIMEOUT", "5000");
        FunctionSpec explicitTimeout = spec("echo", "img", null, explicit, null, 30000, 4, 100, 3,
                null, null, null, null);
        row("handler-timeout-explicit-override", "deployment", explicitTimeout, properties,
                SERIALIZATION.asJson(builder.buildDeployment(explicitTimeout)));

        FunctionSpec nullTimeout = spec("echo", "img", null, null, null, null, 4, 100, 3,
                null, null, null, null);
        row("handler-timeout-null", "raw-bypass-validation", nullTimeout, properties,
                SERIALIZATION.asJson(builder.buildDeployment(nullTimeout)));

        FunctionSpec before = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        FunctionSpec after = spec("echo", "img", null, null, null, 120000, 4, 100, 3,
                null, null, null, null);
        LinkedHashMap<String, Object> timeoutInputs = new LinkedHashMap<>();
        timeoutInputs.put("before", input(before, properties));
        timeoutInputs.put("after", input(after, properties));
        rowCustom("timeout-change-before-after",
                "deployment-before-after (not a PATCH claim)", timeoutInputs,
                "{\"before\":" + SERIALIZATION.asJson(builder.buildDeployment(before))
                        + ",\"after\":" + SERIALIZATION.asJson(builder.buildDeployment(after)) + "}");

        LinkedHashMap<String, String> ordered = new LinkedHashMap<>();
        ordered.put("B", "2");
        ordered.put("A", "1");
        ordered.put("C", "3");
        FunctionSpec orderedSpec = spec("echo", "img", null, ordered, null, 30000, 4, 100, 3,
                null, null, null, null);
        row("env-order", "deployment", orderedSpec, properties,
                SERIALIZATION.asJson(builder.buildDeployment(orderedSpec)));
    }

    private static void jacksonBinding() {
        KubernetesProperties properties = properties("default", null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(properties);
        bindingCase(builder, properties, "binding-env-order", """
                {
                  "name": "binding",
                  "image": "img",
                  "command": null,
                  "env": {"Z_BASE": "value", "A_USE": "$(Z_BASE)"},
                  "resources": null,
                  "timeoutMs": 30000,
                  "concurrency": 4,
                  "queueSize": 100,
                  "maxRetries": 3,
                  "endpointUrl": null,
                  "executionMode": "DEPLOYMENT",
                  "runtimeMode": null,
                  "runtimeCommand": null,
                  "scalingConfig": null,
                  "imagePullSecrets": null,
                  "offload": null
                }
                """, List.of("Z_BASE", "A_USE"));
        bindingCase(builder, properties, "binding-env-order-reversed", """
                {
                  "name": "binding",
                  "image": "img",
                  "command": null,
                  "env": {"A_USE": "$(Z_BASE)", "Z_BASE": "value"},
                  "resources": null,
                  "timeoutMs": 30000,
                  "concurrency": 4,
                  "queueSize": 100,
                  "maxRetries": 3,
                  "endpointUrl": null,
                  "executionMode": "DEPLOYMENT",
                  "runtimeMode": null,
                  "runtimeCommand": null,
                  "scalingConfig": null,
                  "imagePullSecrets": null,
                  "offload": null
                }
                """, List.of("A_USE", "Z_BASE"));
    }

    private static void bindingCase(KubernetesDeploymentBuilder builder,
                                    KubernetesProperties properties, String id,
                                    String rawJson, List<String> rawEnvOrder) {
        LinkedHashMap<String, Object> input = new LinkedHashMap<>();
        input.put("rawJson", rawJson);
        input.put("rawEnvOrder", rawEnvOrder);
        try {
            FunctionSpec bound = SERIALIZATION.unmarshal(rawJson, FunctionSpec.class);
            List<Map<String, Object>> boundEntries = envEntries(bound.env());
            String envClass = bound.env() == null ? null : bound.env().getClass().getName();
            input.put("boundEnvClass", envClass);
            input.put("boundEnvEntries", boundEntries);
            Deployment deployment = builder.buildDeployment(bound);
            rowCustom(id, "jackson-binding (raw model; no API validation)", input,
                    "{\"envClass\":" + quote(envClass) + ",\"envEntries\":"
                            + SERIALIZATION.asJson(boundEntries) + ",\"deployment\":"
                            + SERIALIZATION.asJson(deployment) + "}");
        } catch (Throwable failure) {
            input.put("boundEnvClass", null);
            input.put("boundEnvEntries", null);
            exceptionRowCustom(id, "jackson-binding (raw model; no API validation)", input,
                    failure);
        }
    }

    private static void resources() {
        KubernetesProperties properties = properties("default", null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(properties);
        resourceCase(builder, properties, "deployment", "resources-cpu-integral", "2", 128, null, null);
        resourceCase(builder, properties, "deployment", "resources-cpu-fraction", "0.5", 128, null, null);
        resourceCase(builder, properties, "deployment", "resources-cpu-milli", "0.001", 128, null, null);
        resourceCase(builder, properties, "deployment", "resources-cpu-trailing-zeros", "2.000", 128, null, null);
        resourceCase(builder, properties, "deployment", "resources-cpu-exponent", "1E+3", 128, null, null);
        resourceCase(builder, properties, "raw-bypass-validation", "resources-cpu-zero", "0.000", 128, null, null);
        resourceCase(builder, properties, "raw-bypass-validation", "resources-cpu-negative-raw", "-1", 128, null, null);
        resourceCase(builder, properties, "deployment-exception (raw-bypass-validation)",
                "resources-cpu-precision-exception", "1.2345", 128, null, null);
        resourceCase(builder, properties, "deployment-exception (raw-bypass-validation)",
                "resources-cpu-nonterminating-exception", "0.0005", 128, null, null);
        resourceCase(builder, properties, "deployment", "resources-memory-null", null, 256, null, null);
        resourceCase(builder, properties, "deployment", "resources-requests-limits", "0.5", 128, "2", 512);
        FunctionSpec nullResources = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        row("resources-null", "deployment", nullResources, properties,
                SERIALIZATION.asJson(builder.buildDeployment(nullResources)));
        ResourceSpec empty = new ResourceSpec(new ResourceQuantity(null, null), null);
        FunctionSpec emptyResources = spec("echo", "img", null, null, empty, 30000, 4, 100, 3,
                null, null, null, null);
        row("resources-empty-quantity", "deployment", emptyResources, properties,
                SERIALIZATION.asJson(builder.buildDeployment(emptyResources)));
    }

    private static void resourceCase(KubernetesDeploymentBuilder builder,
                                     KubernetesProperties properties, String scope, String id,
                                     String requestCpu, Integer requestMemory,
                                     String limitCpu, Integer limitMemory) {
        ResourceQuantity requests = new ResourceQuantity(
                requestCpu == null ? null : new BigDecimal(requestCpu), requestMemory);
        ResourceQuantity limits = new ResourceQuantity(
                limitCpu == null ? null : new BigDecimal(limitCpu), limitMemory);
        FunctionSpec spec = spec("echo", "img", null, null, new ResourceSpec(requests, limits),
                30000, 4, 100, 3, null, null, null, null);
        try {
            row(id, scope, spec, properties,
                    SERIALIZATION.asJson(builder.buildDeployment(spec)));
        } catch (Throwable failure) {
            exceptionRow(id, scope, spec, properties, failure);
        }
    }

    private static void hpa() {
        KubernetesProperties properties = properties("default", null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(properties);

        hpaCase(builder, properties, "hpa-null-scaling", null);
        hpaCase(builder, properties, "hpa-internal",
                scaling(ScalingStrategy.INTERNAL, 0, 5, null));
        hpaCase(builder, properties, "hpa-none",
                scaling(ScalingStrategy.NONE, 0, 5, null));
        hpaCase(builder, properties, "hpa-min0",
                scaling(ScalingStrategy.HPA, 0, 5, List.of(metric("cpu", "80"))));
        hpaCase(builder, properties, "hpa-min1",
                scaling(ScalingStrategy.HPA, 1, 5, List.of(metric("memory", "70"))));
        hpaCase(builder, properties, "hpa-min2-mixed",
                scaling(ScalingStrategy.HPA, 2, 10, List.of(
                        metric("queue_depth", "5"),
                        metric("in_flight", "10"),
                        metric("rps", "20"),
                        metric("prometheus", "30"),
                        metric("unknown", "99"))));
        hpaCase(builder, properties, "hpa-target-valid",
                scaling(ScalingStrategy.HPA, 1, 5, List.of(metric("cpu", "80"))));
        hpaCase(builder, properties, "hpa-target-invalid",
                scaling(ScalingStrategy.HPA, 1, 5, List.of(metric("cpu", "abc"))));
        hpaCase(builder, properties, "hpa-target-null",
                scaling(ScalingStrategy.HPA, 1, 5, List.of(metric("cpu", null))));
        hpaCase(builder, properties, "hpa-target-blank",
                scaling(ScalingStrategy.HPA, 1, 5, List.of(metric("cpu", "   "))));
        hpaCase(builder, properties, "hpa-target-overflow",
                scaling(ScalingStrategy.HPA, 1, 5, List.of(metric("cpu", "999999999999"))));
        hpaCase(builder, properties, "hpa-metrics-null",
                scaling(ScalingStrategy.HPA, 1, 5, null));
        hpaCase(builder, properties, "hpa-metrics-empty",
                scaling(ScalingStrategy.HPA, 1, 5, List.of()));
        hpaCase(builder, properties, "hpa-min0-max0-raw",
                scaling(ScalingStrategy.HPA, 0, 0, List.of(metric("cpu", "80"))));
        hpaCase(builder, properties, "hpa-min-negative-raw",
                scaling(ScalingStrategy.HPA, -1, 5, List.of(metric("cpu", "80"))));
    }

    private static void hpaCase(KubernetesDeploymentBuilder builder,
                                KubernetesProperties properties, String id,
                                ScalingConfig scaling) {
        FunctionSpec spec = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, scaling, null);
        Deployment deployment = builder.buildDeployment(spec);
        HorizontalPodAutoscaler hpa = builder.buildHpa(spec);
        String scope = id.contains("raw") ? "deployment+hpa (raw-bypass-validation)"
                : "deployment+hpa";
        row(id, scope, spec, properties,
                "{\"deployment\":" + SERIALIZATION.asJson(deployment) + ",\"hpa\":"
                        + (hpa == null ? "null" : SERIALIZATION.asJson(hpa)) + "}");
    }

    private static void headless() {
        FunctionSpec spec = spec("echo", "img", null, null, null, 30000, 4, 100, 3,
                null, null, null, null);
        KubernetesProperties properties = properties("default", null, null);
        KubernetesDeploymentBuilder builder = new KubernetesDeploymentBuilder(properties);
        Service built = builder.buildService(spec);
        row("headless-built-service", "service+boolean", spec, properties,
                headlessOutput(built));

        Service other = new ServiceBuilder()
                .withNewMetadata().withName("fn-echo").endMetadata()
                .withNewSpec().withClusterIP("10.0.0.1").endSpec()
                .build();
        row("headless-other-ip", "service+boolean", spec, properties,
                headlessOutput(other));

        Service missingSpec = new ServiceBuilder()
                .withNewMetadata().withName("fn-echo").endMetadata()
                .build();
        row("headless-missing-spec", "service+boolean", spec, properties,
                headlessOutput(missingSpec));

        Service nullClusterIp = new ServiceBuilder()
                .withNewMetadata().withName("fn-echo").endMetadata()
                .withNewSpec().endSpec()
                .build();
        row("headless-null-clusterip", "service+boolean", spec, properties,
                headlessOutput(nullClusterIp));

        Service lowercase = new ServiceBuilder()
                .withNewMetadata().withName("fn-echo").endMetadata()
                .withNewSpec().withClusterIP("none").endSpec()
                .build();
        row("headless-lowercase-none", "service+boolean", spec, properties,
                headlessOutput(lowercase));
    }

    private static FunctionSpec spec(String name, String image, List<String> command,
                                     Map<String, String> env, ResourceSpec resources,
                                     Integer timeoutMs, Integer concurrency, Integer queueSize,
                                     Integer maxRetries, RuntimeMode runtimeMode,
                                     String runtimeCommand, ScalingConfig scaling,
                                     List<String> imagePullSecrets) {
        return new FunctionSpec(name, image, command, env, resources, timeoutMs, concurrency,
                queueSize, maxRetries, null, ExecutionMode.DEPLOYMENT, runtimeMode,
                runtimeCommand, scaling, imagePullSecrets);
    }

    private static KubernetesProperties properties(String namespace, String callbackUrl,
                                                   String imagePullPolicy) {
        return new KubernetesProperties(namespace, callbackUrl, imagePullPolicy);
    }

    private static ScalingConfig scaling(ScalingStrategy strategy, Integer min, Integer max,
                                         List<ScalingMetric> metrics) {
        return new ScalingConfig(strategy, min, max, metrics);
    }

    private static ScalingMetric metric(String type, String target) {
        return new ScalingMetric(type, target, null);
    }

    private static Map<String, Object> input(FunctionSpec spec, KubernetesProperties properties) {
        LinkedHashMap<String, Object> input = new LinkedHashMap<>();
        input.put("name", spec.name());
        input.put("image", spec.image());
        input.put("command", spec.command());
        input.put("env", spec.env());
        input.put("envEntries", envEntries(spec.env()));
        input.put("resources", resourcesInput(spec.resources()));
        input.put("timeoutMs", spec.timeoutMs());
        input.put("concurrency", spec.concurrency());
        input.put("queueSize", spec.queueSize());
        input.put("maxRetries", spec.maxRetries());
        input.put("executionMode", spec.executionMode() == null ? null
                : spec.executionMode().name());
        input.put("runtimeMode", spec.runtimeMode() == null ? null
                : spec.runtimeMode().name());
        input.put("runtimeCommand", spec.runtimeCommand());
        input.put("scaling", scalingInput(spec.scalingConfig()));
        input.put("imagePullSecrets", spec.imagePullSecrets());
        input.put("properties", propertiesInput(properties));
        return input;
    }

    private static Map<String, Object> resourcesInput(ResourceSpec resources) {
        if (resources == null) {
            return null;
        }
        LinkedHashMap<String, Object> input = new LinkedHashMap<>();
        input.put("requests", quantityInput(resources.requests()));
        input.put("limits", quantityInput(resources.limits()));
        return input;
    }

    private static Map<String, Object> quantityInput(ResourceQuantity quantity) {
        if (quantity == null) {
            return null;
        }
        LinkedHashMap<String, Object> input = new LinkedHashMap<>();
        input.put("cpu", quantity.cpu() == null ? null : quantity.cpu().toString());
        input.put("memoryMiB", quantity.memoryMiB());
        return input;
    }

    private static List<Map<String, Object>> envEntries(Map<String, String> env) {
        if (env == null) {
            return null;
        }
        List<Map<String, Object>> entries = new ArrayList<>();
        for (Map.Entry<String, String> entry : env.entrySet()) {
            LinkedHashMap<String, Object> item = new LinkedHashMap<>();
            item.put("key", entry.getKey());
            item.put("value", entry.getValue());
            entries.add(item);
        }
        return entries;
    }

    private static Map<String, Object> scalingInput(ScalingConfig scaling) {
        if (scaling == null) {
            return null;
        }
        LinkedHashMap<String, Object> input = new LinkedHashMap<>();
        input.put("strategy", scaling.strategy() == null ? null : scaling.strategy().name());
        input.put("minReplicas", scaling.minReplicas());
        input.put("maxReplicas", scaling.maxReplicas());
        if (scaling.metrics() == null) {
            input.put("metrics", null);
        } else {
            List<Map<String, Object>> metrics = new ArrayList<>();
            for (ScalingMetric metric : scaling.metrics()) {
                LinkedHashMap<String, Object> entry = new LinkedHashMap<>();
                entry.put("type", metric.type());
                entry.put("target", metric.target());
                entry.put("query", metric.query());
                metrics.add(entry);
            }
            input.put("metrics", metrics);
        }
        return input;
    }

    private static Map<String, Object> propertiesInput(KubernetesProperties properties) {
        LinkedHashMap<String, Object> input = new LinkedHashMap<>();
        input.put("namespace", properties.namespace());
        input.put("callbackUrl", properties.callbackUrl());
        input.put("imagePullPolicy", properties.imagePullPolicy());
        return input;
    }

    private static void row(String id, String scope, FunctionSpec spec,
                            KubernetesProperties properties, String outputJson) {
        System.out.println("{\"id\":" + quote(id) + ",\"scope\":" + quote(scope)
                + ",\"input\":" + SERIALIZATION.asJson(input(spec, properties))
                + ",\"output\":" + outputJson + ",\"exception\":null}");
    }

    private static String headlessOutput(Service service) {
        return "{\"service\":" + SERIALIZATION.asJson(service) + ",\"headless\":"
                + KubernetesDeploymentBuilder.isHeadless(service) + "}";
    }

    private static void rowCustom(String id, String scope, Object input, String outputJson) {
        System.out.println("{\"id\":" + quote(id) + ",\"scope\":" + quote(scope)
                + ",\"input\":" + SERIALIZATION.asJson(input)
                + ",\"output\":" + outputJson + ",\"exception\":null}");
    }

    private static void exceptionRow(String id, String scope, FunctionSpec spec,
                                     KubernetesProperties properties, Throwable failure) {
        System.out.println("{\"id\":" + quote(id) + ",\"scope\":" + quote(scope)
                + ",\"input\":" + SERIALIZATION.asJson(input(spec, properties))
                + ",\"output\":null,\"exception\":{\"type\":" + quote(failure.getClass().getName())
                + ",\"message\":" + quote(String.valueOf(failure.getMessage())) + "}}");
    }

    private static void exceptionRowCustom(String id, String scope, Object input,
                                           Throwable failure) {
        System.out.println("{\"id\":" + quote(id) + ",\"scope\":" + quote(scope)
                + ",\"input\":" + SERIALIZATION.asJson(input)
                + ",\"output\":null,\"exception\":{\"type\":" + quote(failure.getClass().getName())
                + ",\"message\":" + quote(String.valueOf(failure.getMessage())) + "}}");
    }

    private static String quote(String value) {
        return SERIALIZATION.asJson(value);
    }
}
