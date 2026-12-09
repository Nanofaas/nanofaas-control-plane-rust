package it.unimib.datai.nanofaas.controlplane.service;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import it.unimib.datai.nanofaas.common.model.ExecutionMode;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.common.model.InvocationRequest;
import it.unimib.datai.nanofaas.common.model.InvocationResult;
import it.unimib.datai.nanofaas.controlplane.api.InvocationController;
import it.unimib.datai.nanofaas.controlplane.capacity.FunctionCapacityRegistry;
import it.unimib.datai.nanofaas.controlplane.dispatch.DispatchFixtures;
import it.unimib.datai.nanofaas.controlplane.dispatch.DispatchResult;
import it.unimib.datai.nanofaas.controlplane.dispatch.LocalDispatcher;
import it.unimib.datai.nanofaas.controlplane.execution.ExecutionFixtures;
import it.unimib.datai.nanofaas.controlplane.offload.PlannedInvocationRoute;
import it.unimib.datai.nanofaas.controlplane.registry.FunctionService;
import it.unimib.datai.nanofaas.controlplane.scheduler.InvocationKind;
import it.unimib.datai.nanofaas.controlplane.scheduler.InvocationTask;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RetryWaiterAttributionTest {
    @Test
    void waiterReceivesTheVerifiedNodeFromThePreviousAttempt() throws Exception {
        var keys = ExecutionFixtures.keys();
        var store = ExecutionFixtures.store(keys);
        var metrics = new Metrics(new SimpleMeterRegistry(), new FunctionCapacityRegistry());
        var runtime = TestWaiterCapacity.runtime(store, keys, metrics, "fn");
        var spec = new FunctionSpec("fn", "img", List.of(), Map.of(), null,
                10_000, 1, 100, 1, null, ExecutionMode.LOCAL, null, null, null);
        var attempts = new ArrayList<Integer>();
        var first = new CompletableFuture<DispatchResult>();
        var second = new CompletableFuture<DispatchResult>();
        var retry = new AtomicReference<InvocationTask>();
        var local = new LocalDispatcher() {
            @Override
            public CompletableFuture<DispatchResult> dispatch(InvocationTask task) {
                attempts.add(task.attempt());
                return task.attempt() == 1 ? first : second;
            }
        };
        var handler = ServiceFixtures.completionHandler(store, (task, due, refused) -> {
            retry.set(task);
            return true;
        }, DispatchFixtures.router(local, null), metrics);
        var mapper = new InvocationResponseMapper();
        var coordinator = new ReactiveInvocationCoordinator(null, metrics, null, null,
                handler, mapper, runtime.waiters());
        var functions = mock(FunctionService.class);
        when(functions.get("fn")).thenReturn(Optional.of(spec));
        var service = new InvocationService(functions, null, store, metrics, handler,
                runtime.factory(), mapper, coordinator);
        var client = WebTestClient.bindToController(new InvocationController(service)).build();
        var request = new InvocationRequest("p", Map.of());
        var lookup = runtime.factory().createOrReuseExecution("fn", spec, request, "shared", null, InvocationKind.SYNC);
        var execution = lookup.executionRecord();
        var id = execution.executionId();
        execution.pinPlannedRoute(PlannedInvocationRoute.local("worker-a"));
        var owner = coordinator.invoke(lookup, spec, 10_000).toFuture();
        try {
            assertThat(attempts).containsExactly(1);
            assertThat(execution.executionNode()).isNull();
            first.complete(new DispatchResult(InvocationResult.error("HANDLER_ERROR", "failed"),
                    false, null, null, true));
            assertThat(retry.get()).isNotNull();
            assertThat(retry.get().attempt()).isEqualTo(2);
            assertThat(retry.get().executionId()).isEqualTo(id);
            handler.dispatchDirect(retry.getAndSet(null));
            assertThat(attempts).containsExactly(1, 2);
            assertThat(owner).isNotDone();

            client.post().uri("/v1/functions/fn:invoke").header("Idempotency-Key", "shared")
                    .header("X-Timeout-Ms", "10").contentType(MediaType.APPLICATION_JSON).bodyValue(request).exchange()
                    .expectStatus().isEqualTo(408).expectHeader().valueEquals("X-Execution-Id", id)
                    .expectHeader().valueEquals("X-NanoFaaS-Execution-Node", "worker-a")
                    .expectHeader().doesNotExist("X-NanoFaaS-Function-Status")
                    .expectBody().jsonPath("$.status").isEqualTo("timeout");
            assertThat(owner).isNotDone();
            second.complete(DispatchResult.warm(InvocationResult.success("second")));
            assertThat(owner.get(2, TimeUnit.SECONDS).response().output()).isEqualTo("second");
            client.post().uri("/v1/functions/fn:invoke").header("Idempotency-Key", "shared")
                    .contentType(MediaType.APPLICATION_JSON).bodyValue(request).exchange()
                    .expectStatus().isOk().expectHeader().valueEquals("X-Execution-Id", id)
                    .expectBody().jsonPath("$.output").isEqualTo("second");
            assertThat(attempts).containsExactly(1, 2);
        } finally {
            var pending = retry.getAndSet(null);
            if (pending != null) pending.releaseQueuedInput();
            first.complete(DispatchResult.warm(InvocationResult.success("cleanup")));
            second.complete(DispatchResult.warm(InvocationResult.success("cleanup")));
            owner.cancel(true);
        }
    }
}
