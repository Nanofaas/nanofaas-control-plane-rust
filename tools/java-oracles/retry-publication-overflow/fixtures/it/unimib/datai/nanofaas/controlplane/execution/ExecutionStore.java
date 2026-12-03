package it.unimib.datai.nanofaas.controlplane.execution;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Minimal stand-in for the pinned ExecutionStore's completion-facing API only.
 * It preserves the one store behavior the attempt-completion path depends on:
 * settle() runs the record's own terminal settlement (which releases the logical
 * execution and canonical base owner). Cache retention, expiry, idempotency
 * tombstones and outcome archiving are not under study here.
 */
public final class ExecutionStore {
    private final Map<String, ExecutionRecord> live = new HashMap<>();
    private final List<String> settled = new ArrayList<>();

    public void put(ExecutionRecord record) {
        live.put(record.executionId(), record);
    }

    public ExecutionRecord getOrNull(String executionId) {
        return live.get(executionId);
    }

    public void remove(String executionId) {
        live.remove(executionId);
    }

    /** A live record has a long lifetime; expiry is not under study in this probe. */
    public Optional<Duration> remainingLifetime(String executionId) {
        return live.containsKey(executionId) ? Optional.of(Duration.ofDays(1)) : Optional.empty();
    }

    public void settle(ExecutionRecord record) {
        if (record.beginSettlement()) {
            // ExecutionLifecycle.settle publishes the selected answer before archiving.
            record.publishTerminal();
            settled.add(record.executionId());
        }
    }

    public List<String> settledIds() {
        return List.copyOf(settled);
    }
}
