package it.unimib.datai.nanofaas.controlplane.service;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import it.unimib.datai.nanofaas.common.model.ExecutionMode;
import it.unimib.datai.nanofaas.common.model.FunctionSpec;
import it.unimib.datai.nanofaas.common.model.InvocationRequest;
import it.unimib.datai.nanofaas.common.model.InvocationResult;
import it.unimib.datai.nanofaas.controlplane.capacity.FunctionCapacityRegistry;
import it.unimib.datai.nanofaas.controlplane.dispatch.DispatchFixtures;
import it.unimib.datai.nanofaas.controlplane.dispatch.DispatchResult;
import it.unimib.datai.nanofaas.controlplane.dispatch.LocalDispatcher;
import it.unimib.datai.nanofaas.controlplane.execution.ExecutionFixtures;
import it.unimib.datai.nanofaas.controlplane.execution.ExecutionState;
import it.unimib.datai.nanofaas.controlplane.scheduler.InvocationKind;
import it.unimib.datai.nanofaas.controlplane.scheduler.InvocationTask;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class AdministrativeExpiryDrainTest {
    @Test
    void expiryArchivesWhileLocalWorkStillOwnsItsLease() {
        var maximumLifetime = Duration.ofSeconds(2);
        var clock = new AtomicLong();
        var properties = ExecutionFixtures.properties(Duration.ofMinutes(5), maximumLifetime, Duration.ofSeconds(30));
        var store = ExecutionFixtures.store(properties, clock::get);
        var capacity = new FunctionCapacityRegistry();
        var work = new CompletableFuture<DispatchResult>();
        var handler = ServiceFixtures.completionHandler(store, null, DispatchFixtures.router(new LocalDispatcher() {
            @Override
            public CompletableFuture<DispatchResult> dispatch(InvocationTask task) {
                return work;
            }
        }, null), new Metrics(new SimpleMeterRegistry(), capacity), null, capacity);
        var spec = new FunctionSpec("fn", "img", List.of(), Map.of(), null,
                10_000, 1, 100, 0, null, ExecutionMode.LOCAL, null, null, null);
        var task = new InvocationTask("expiry-drain", "fn", spec,
                new InvocationRequest("payload", Map.of()), null, null, Instant.now(), 1, InvocationKind.SYNC);
        var record = ExecutionFixtures.record(task.executionId(), task);
        store.put(record);
        handler.dispatchDirect(task);
        assertThat(capacity.inFlight("fn")).isOne();
        assertThat(store.outcomeOf(task.executionId())).isNull();

        clock.set(maximumLifetime.plusMillis(1).toNanos());
        ExecutionFixtures.fire(store);
        assertThat(record.completion()).isDone();
        var error = record.completion().getNow(null).error();
        assertThat(error.code()).isEqualTo("EXECUTION_EXPIRED");
        assertThat(error.message())
                .isEqualTo("Execution exceeded its maximum lifetime before a dispatch outcome arrived");
        var outcome = store.outcomeOf(task.executionId());
        assertThat(outcome).isNotNull();
        assertThat(outcome.state()).isEqualTo(ExecutionState.ERROR);
        assertThat(new InvocationResponseMapper().toStatus(task.executionId(), outcome).status())
                .isEqualTo("error");
        assertThat(work).isNotDone();
        assertThat(capacity.inFlight("fn")).isOne();

        work.complete(DispatchResult.warm(InvocationResult.success("late")));
        assertThat(capacity.inFlight("fn")).isZero();
        assertThat(store.outcomeOf(task.executionId())).isSameAs(outcome);
    }
}
