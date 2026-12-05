import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.*;
import it.unimib.datai.nanofaas.modules.offload.oneshot.solver.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class AuctionMemoryProbe {
    private static final Instant FROM = Instant.parse("2026-10-04T12:00:00Z");
    private static final Instant UNTIL = FROM.plusSeconds(5);

    private static void run(String name, long capacity, String[] names, long[] memory, int[] current, int[] requests) {
        var functions = new ArrayList<LocalProblem.Function>();
        var identities = new LinkedHashMap<String, AuctionSnapshot.FunctionIdentity>();
        for (int i = 0; i < names.length; i++) {
            functions.add(new LocalProblem.Function(names[i], 0, 1, 1, memory[i], 1, .9, .1, 0, 0, 0, 0));
            identities.put(names[i], new AuctionSnapshot.FunctionIdentity("v1", 1));
        }
        var problem = new LocalProblem(LocalProblem.Model.LSP, capacity, functions);
        var zeros = new double[names.length];
        var initial = new LocalSolution(LocalSolution.Status.OPTIMAL, zeros, zeros, zeros, current, 0, 0, 0);
        var ledger = new SellerLedger(AuctionSnapshot.open("seller", "s", 1, 0, 1, FROM, UNTIL,
                problem, initial, identities, Map.of("buyer", "b")), OneShotAuctionEngine.Options.base());
        for (int i = 0; i < requests.length; i++) {
            for (int request = 0; request < requests[i]; request++) {
                var envelope = new AuctionMessage.Envelope(1, "buyer", "b", 1, 0, "req-" + i + "-" + request, 1, FROM, UNTIL);
                ledger.apply(AuctionMessage.bid(envelope, "seller", new AuctionMessage.Bid(names[i], "v1", 1, 0, 0, true)));
            }
        }
        var envelope = new AuctionMessage.Envelope(1, "seller", "s", 1, 0, "close", 1, FROM, UNTIL);
        var closed = ledger.apply(AuctionMessage.close(envelope, "seller"));
        if (!"ROUND_CLOSED".equals(closed.state().status()) || !closed.emit().isEmpty() || !closed.state().assignments().isEmpty()) {
            throw new AssertionError("memory requests must not create an assignment");
        }
        List<String> replicas = new ArrayList<>();
        for (var id : names) replicas.add(closed.state().desiredReplicas().get(id).toString());
        System.out.printf("%s\t%s%n", name, String.join(",", replicas));
    }

    public static void main(String[] args) {
        var names = new String[]{"f0", "f1"};
        var memory = new long[]{128, 256};
        run("reference", 384, names, memory, new int[]{0, 0}, new int[]{1, 1});
        run("weighted", 640, names, memory, new int[]{0, 0}, new int[]{3, 1});
        run("already_allocated", 512, names, memory, new int[]{1, 0}, new int[]{1, 1});
        run("no_fit", 64, names, memory, new int[]{0, 0}, new int[]{1, 1});
        run("utf16_tie", 128, new String[]{"f-\ue000", "f-\ud83d\ude00"}, new long[]{128, 128}, new int[]{0, 0}, new int[]{1, 1});
        run("no_requests", 512, names, memory, new int[]{1, 1}, new int[]{0, 0});
        run("wide_arithmetic", Long.MAX_VALUE, names, new long[]{Long.MAX_VALUE / 4, Long.MAX_VALUE / 3}, new int[]{0, 0}, new int[]{3, 2});
    }
}
