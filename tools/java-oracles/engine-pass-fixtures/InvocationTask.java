package it.unimib.datai.nanofaas.controlplane.scheduler;
import it.unimib.datai.nanofaas.controlplane.capacity.DispatchOwnership;
public record InvocationTask(String executionId, DispatchOwnership dispatchLease) {
 public InvocationTask(String id) { this(id,null); }
 public InvocationTask withDispatchLease(DispatchOwnership lease) { return new InvocationTask(executionId,lease); }
}
