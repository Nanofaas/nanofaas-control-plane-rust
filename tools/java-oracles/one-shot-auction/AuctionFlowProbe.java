import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.*;
import it.unimib.datai.nanofaas.modules.offload.oneshot.solver.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class AuctionFlowProbe {
    private static AuctionMessage.Envelope envelope(String node, int round, String id) {
        return new AuctionMessage.Envelope(1, node, node + "-run", 1, round, id, 1, Instant.EPOCH, Instant.EPOCH.plusNanos(100));
    }

    public static void main(String[] args) {
        var options = OneShotAuctionEngine.Options.base();
        var engine = new OneShotAuctionEngine(options);
        var nodes = new LinkedHashMap<String, SellerLedger>();
        var solver = new LocalReplicaSolver(() -> 0);
        var limits = new SolveLimits(1000, 10000, Long.MAX_VALUE);
        for (String node : List.of("a", "b", "c")) {
            var row = new LocalProblem.Function("f", node.equals("a") ? 7 : 0, 1, 1, 1, 1, .9, .1, 0, 0, 0, 0);
            var initial = new LocalProblem(LocalProblem.Model.LSP, 2, List.of(row));
            var peers = new LinkedHashMap<String, String>();
            for (String other : List.of("a", "b", "c")) if (!other.equals(node)) peers.put(other, other + "-run");
            var generation = node.equals("a") ? 3 : node.equals("b") ? 7 : 9;
            var snapshot = AuctionSnapshot.open(node, node + "-run", 1, 0, generation, Instant.EPOCH,
                    Instant.EPOCH.plusNanos(100), initial, solver.solve(initial, limits),
                    Map.of("f", new AuctionSnapshot.FunctionIdentity("v1", generation)), peers);
            nodes.put(node, new SellerLedger(snapshot, options));
        }
        var buyer = nodes.get("a");
        for (int round = 0; round < 2; round++) {
            var offers = new ArrayList<AuctionMessage.Offer>();
            for (String node : List.of("b", "c")) {
                var offer = engine.localOffers(nodes.get(node).snapshot()).getFirst();
                buyer.apply(new AuctionMessage(envelope(node, round, "offer"), AuctionMessage.Kind.OFFER,
                        "a", offer, null, null));
                offers.add(offer);
            }
            int sequence = 0;
            for (var bid : engine.defineBids("f", "v1", 3, 5, .1, offers)) {
                nodes.get(bid.target()).apply(AuctionMessage.bid(envelope("a", round, "bid" + sequence++), bid.target(), bid.bid()));
            }
            for (var entry : nodes.entrySet()) {
                var transition = entry.getValue().apply(AuctionMessage.close(envelope(entry.getKey(), round, "close"), entry.getKey()));
                transition.emit().forEach(buyer::apply);
            }
            if (round == 0) nodes.values().forEach(SellerLedger::nextRound);
        }
        var provisional = buyer.snapshot().assignments().values();
        System.out.printf("provisional\t%d\t%d%n", provisional.stream().mapToLong(Assignment::quantity).sum(),
                provisional.stream().filter(Assignment::readyConfirmed).count());
        for (String node : List.of("b", "c")) {
            var seller = nodes.get(node);
            var assignment = seller.snapshot().assignments().values().iterator().next();
            var ready = assignment.confirm(node.equals("b") ? 1 : 2);
            var transition = seller.apply(new AuctionMessage(envelope(node, 1, "ready:" + ready.id()),
                    AuctionMessage.Kind.READY_CONFIRM, node, null, null, ready));
            transition.emit().forEach(buyer::apply);
            System.out.printf("ready-%s\t%d%n", node, ready.quantity());
        }
        var result = buyer.finalizeAuction().state();
        var local = (long) result.baseProblem().functions().getFirst().fixedLocal();
        var confirmed = result.assignments().values().stream().filter(Assignment::readyConfirmed).mapToLong(Assignment::quantity).sum();
        System.out.printf("settled\t%d\t%d\t%d%n", local, confirmed, 7 - local - confirmed);
    }
}
