import it.unimib.datai.nanofaas.containerdeployment.*;
import it.unimib.datai.nanofaas.controlplane.deployment.ManagedInvocationTarget;
import java.net.URI;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

public final class OrdinaryPoolProbe {
    static void require(boolean value, String message) {
        if (!value) throw new AssertionError(message);
    }
    static ManagedReplicaPool pool(int global, int perPod) {
        var probe = new RuntimeExecutionProbe() {
            public ExecutionObservation observe(URI uri, String execution) { throw new AssertionError("ordinary path must not probe"); }
            public String eligibleIncarnation(URI uri) { throw new AssertionError("ordinary path must not probe"); }
        };
        var pool = new ManagedReplicaPool(probe, command -> { throw new AssertionError("ordinary path must not submit tasks"); }, Duration.ofSeconds(1));
        pool.updateBackends(List.of("http://a", "http://b"));
        pool.updateLimits(global, perPod, Duration.ofSeconds(30));
        return pool;
    }
    static ManagedInvocationTarget acquire(ManagedReplicaPool pool, String id) {
        var target = pool.acquire(id, "1");
        require(target != null, "expected admission " + id);
        require(target.ready().toCompletableFuture().isDone(), "ordinary target immediately ready");
        return target;
    }
    static void emit(String test) { System.out.println("{\"case\":\"" + test + "\",\"passed\":true}"); }
    public static void main(String[] args) throws Exception {
        try (var pool = pool(3, 2)) {
            var a = acquire(pool, "1"); var b = acquire(pool, "2"); var c = acquire(pool, "3");
            require(List.of(a.replicaId(),b.replicaId(),c.replicaId()).equals(List.of("http://a","http://b","http://a")), "round robin");
            require(pool.acquire("4","1") == null,"global cap");
            a.close(); a.close();
            pool.updateLimits(1,1,Duration.ofSeconds(30));
            require(pool.acquire("5","1") == null,"lowered cap keeps outstanding leases");
            b.close(); c.close();
            try (var next = acquire(pool,"6")) { require(next.endpointUrl().equals("http://b/invoke"),"cursor preserved"); }
            emit("round_robin_global_cap_lowered_limit_idempotent_close");
        }
        try (var pool = pool(4, 1)) {
            pool.updateBackends(List.of("http://a"));
            var a = acquire(pool,"1");
            require(pool.acquire("2","1") == null,"per-pod cap independent of global");
            require(!a.executionEvidence().toCompletableFuture().get(),"ordinary evidence false");
            a.close(); emit("per_pod_limit_and_no_runtime_probe");
        }
        try (var pool = pool(1, 1)) {
            var a = acquire(pool,"1");
            pool.updateBackends(List.of("http://b"));
            require(!a.markDispatched(),"removed target cannot dispatch");
            require(pool.acquire("2","1") == null,"removed lease counts globally");
            a.close();
            try (var b = acquire(pool,"3")) { require(b.replicaId().equals("http://b"),"new backend admitted after release"); }
            emit("removed_backend_retains_global_lease");
        }
        try (var pool = pool(4, 1)) {
            pool.updateBackends(List.of("http://a"));
            var a = acquire(pool,"1");
            pool.updateBackends(List.of());
            pool.updateBackends(List.of("http://a"));
            require(pool.acquire("2","1") == null,"readded backend retains per-pod lease");
            require(a.markDispatched(),"readded backend is routable again");
            require(!a.markDispatched(),"dispatch once");
            a.close();
            try (var next = acquire(pool,"3")) { require(next.markDispatched(),"release restores admission"); }
            emit("remove_readd_preserves_occupied_slot");
        }
        try (var pool = pool(2, 1)) {
            var a = acquire(pool,"1"); var b = acquire(pool,"2");
            pool.updateReadyBackends(List.of("http://b"));
            require(!a.markDispatched(),"readiness rechecked at dispatch");
            pool.beginDrain("http://b");
            require(!b.markDispatched(),"draining rechecked at dispatch");
            a.close(); b.close();
            require(pool.acquire("3","1") == null,"unready and draining skipped");
            pool.updateBackends(List.of("http://a","http://b"));
            var next = acquire(pool,"4"); pool.close();
            require(!next.markDispatched(),"close fences unsent lease"); next.close(); next.close();
            require(pool.acquire("5","1") == null,"closed pool remains closed");
            emit("readiness_drain_and_close_fence_dispatch");
        }
        try (var pool = pool(2,1); var workers = Executors.newFixedThreadPool(8)) {
            var start = new CountDownLatch(1);
            List<Future<ManagedInvocationTarget>> futures = new ArrayList<>();
            for(int i=0;i<32;i++) { final int id=i; futures.add(workers.submit(() -> { start.await(); return pool.acquire("parallel"+id,"1"); })); }
            start.countDown();
            List<ManagedInvocationTarget> admitted = new ArrayList<>();
            for(var future:futures) { var target=future.get(2,TimeUnit.SECONDS); if(target!=null) admitted.add(target); }
            require(admitted.size()==2,"parallel admission bounded");
            require(!admitted.get(0).replicaId().equals(admitted.get(1).replicaId()),"parallel per-pod capacity");
            admitted.forEach(ManagedInvocationTarget::close);
            emit("concurrent_admission_respects_both_limits");
        }
    }
}
