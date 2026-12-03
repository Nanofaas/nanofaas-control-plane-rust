package it.unimib.datai.nanofaas.controlplane.scheduler;
import it.unimib.datai.nanofaas.controlplane.capacity.DispatchOwnership;
/** Payload fixture only: no execution record, input retention or HTTP transport. */
public record InvocationTask(String executionId, String functionName, int attempt,
                             FunctionSpec functionSpec, DispatchOwnership dispatchLease) {
 public record FunctionSpec(Integer queueSize) {}
 public InvocationTask(String id, int cap) { this(id, "work", 1, new FunctionSpec(cap), null); }
 public InvocationTask withDispatchLease(DispatchOwnership lease) {
   return new InvocationTask(executionId, functionName, attempt, functionSpec, lease);
 }
}
