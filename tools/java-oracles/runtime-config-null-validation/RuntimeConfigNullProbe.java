package it.unimib.datai.nanofaas.modules.runtimeconfig;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import it.unimib.datai.nanofaas.controlplane.capacity.AdmissionLimitsControl;
import it.unimib.datai.nanofaas.controlplane.config.RuntimeConfigExtension;
import it.unimib.datai.nanofaas.controlplane.scheduler.SchedulerControl;
import it.unimib.datai.nanofaas.controlplane.scheduler.SchedulerSelection;

import java.util.List;
import java.util.Map;

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

public final class RuntimeConfigNullProbe {
    public static void main(String[] args) {
        var scheduler = new SchedulerRuntimeConfigExtension(new SchedulerControl() {
            private String active = "per-function";

            @Override
            public SchedulerSelection snapshot() {
                return new SchedulerSelection(active, List.of("per-function", "shared-queue"));
            }

            @Override
            public void switchTo(String strategy) {
                active = strategy;
            }
        });
        var admission = new ControlPlaneRuntimeConfigExtension(new AdmissionLimitsControl() {
            private final Pair pair = new Pair(100, 10);
            private Snapshot snapshot = new Snapshot(20, pair, pair, pair);

            @Override
            public Snapshot limits() {
                return snapshot;
            }

            @Override
            public void updateLimits(Snapshot replacement) {
                snapshot = replacement;
            }
        });

        var meters = new SimpleMeterRegistry();
        var service = new RuntimeConfigService(new RuntimeConfigRegistry(List.of(scheduler, admission)), meters);
        verifyNull(service, scheduler, "{\"strategy\":null}", "strategy must be a non-blank string");
        verifyNull(service, admission, "{\"rateMaxPerSecond\":null}", "rateMaxPerSecond must be a positive integer");

        var next = service.update(0, "scheduler", Map.of("strategy", "shared-queue"));
        check(next.revision() == 1, "valid patch did not advance revision");
        check("shared-queue".equals(next.namespaces().get("scheduler").get("strategy")),
                "valid switch not observed");
        System.out.println("validSchedulerPatch=committed revision=1");
    }

    private static void verifyNull(RuntimeConfigService service, RuntimeConfigExtension extension,
                                   String json, String expected) {
        Map<String, Object> input = JsonMapper.shared().readValue(json, new TypeReference<>() {});
        check(extension.validate(input).equals(List.of(expected)), "namespace validator lost expected error");
        String namespace = extension.namespace();
        expectNullFailure(() -> service.validate(namespace, input));
        expectNullFailure(() -> service.update(0, namespace, input));
        check(service.getSnapshot().revision() == 0, "invalid patch changed revision");
        System.out.printf("%s validate=NullPointerException update=NullPointerException revision=0%n", namespace);
    }

    private static void expectNullFailure(Runnable action) {
        try {
            action.run();
            throw new AssertionError("expected map-copy failure");
        } catch (NullPointerException exception) {
            check(List.of(exception.getStackTrace()).stream().anyMatch(frame ->
                    frame.getClassName().equals("java.util.Map") && frame.getMethodName().equals("copyOf")),
                    "exception did not come from Map.copyOf");
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
