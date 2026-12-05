import it.unimib.datai.nanofaas.modules.offload.oneshot.actuation.ActiveRoutingPlan;
import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.Assignment;
import java.time.Instant;
import java.util.List;
import java.util.Map;

final class Probe {
    static final Instant START = Instant.EPOCH;
    static final Instant END = START.plusNanos(100);
    static final Assignment B = new Assignment("b", "a", "a-run", "b", "b-run", "f", "v1", 7, 3, 1, 2, false);
    static final Assignment C = new Assignment("c", "a", "a-run", "c", "c-run", "f", "v1", 9, 3, 1, 2, false);

    static void run(String name, String node, long generation, int ready, double local, double forecast,
                    List<Assignment> inbound, List<Assignment> outbound) {
        try {
            double cloud = Math.max(0, forecast - local - outbound.stream().mapToLong(Assignment::quantity).sum());
            var function = new ActiveRoutingPlan.FunctionPlan(
                    "v1", generation, ready, local, cloud, forecast, 1, 1, 1, inbound, outbound);
            var plan = new ActiveRoutingPlan(node, node + "-run", 1, 1, START, END, 1, Map.of("f", function));
            System.out.printf("%s\taccept\t%d\t%s\t%s\t%d\t%d\t%b\t%b%n", name, function.readyReplicas(),
                    function.localRate(), function.cloudRate(),
                    inbound.stream().mapToLong(Assignment::quantity).sum(),
                    outbound.stream().mapToLong(Assignment::quantity).sum(), plan.validAt(START), plan.validAt(END));
        } catch (IllegalArgumentException rejected) {
            System.out.printf("%s\treject%n", name);
        }
    }

    public static void main(String[] args) {
        run("before-ack", "a", 3, 2, 2, 7.2, List.of(), List.of());
        run("after-ack", "a", 3, 2, 2, 7.2, List.of(), List.of(B.confirm(1), C.confirm(2)));
        run("seller-ready", "b", 7, 1, 0, 0, List.of(B.confirm(1)), List.of());
        run("zero-ready", "b", 7, 0, 0, 0, List.of(B.confirm(1)), List.of());
        run("over-capacity", "b", 7, 1, 0, 0, List.of(B.confirm(2)), List.of());
        run("wrong-generation", "a", 4, 2, 2, 7.2, List.of(), List.of(B.confirm(1)));
    }
}
