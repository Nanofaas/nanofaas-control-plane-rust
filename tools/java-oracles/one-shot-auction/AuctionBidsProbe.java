import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.AuctionMessage.Offer;
import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.OneShotAuctionEngine;
import java.util.ArrayList;
import java.util.List;

class AuctionBidsProbe {
    private static Offer offer(String seller, long quantity, long memory, double price, double beta,
                               double latency, double fairness, String version) {
        return new Offer(seller, "run", "f", version, 1, quantity, memory, 128, 1, 1, price, beta, latency, fairness);
    }

    private static void run(String name, long wanted, double latencyWeight, double fairnessWeight,
                            boolean unit, Offer... offers) {
        var options = new OneShotAuctionEngine.Options(.01, 0, 0, latencyWeight, fairnessWeight, unit);
        var engine = new OneShotAuctionEngine(options);
        var rows = new ArrayList<String>();
        try {
            for (var proposed : engine.defineBids("f", "v1", 3, wanted, .1, List.of(offers))) {
                var bid = proposed.bid();
                rows.add("%s,%d,%016x,%s".formatted(proposed.target(), bid.quantity(),
                        Double.doubleToRawLongBits(bid.price()), bid.memoryOnly()));
            }
            System.out.printf("%s\t%s%n", name, rows.isEmpty() ? "none" : String.join(";", rows));
        } catch (IllegalArgumentException error) {
            System.out.printf("%s\t%s%n", name, error.getMessage());
        }
    }

    public static void main(String[] args) {
        var high = offer("node-1", 2, 0, 0, 1, 0, 0, "v1");
        var tied = offer("node-2", 2, 0, 0, 1, 0, 0, "v1");
        run("reference_aggregate", 3, 0, 0, false, high, tied);
        run("reference_unit", 3, 0, 0, true, high, tied);
        run("weighted", 3, .5, .25, false,
                offer("a", 2, 0, .1, 1, .6, .2, "v1"), offer("b", 2, 0, .2, .95, .1, .1, "v1"));
        run("memory_residual", 7, 0, 0, false,
                offer("a", 2, 128, .1, 1, 0, 0, "v1"), offer("b", 1, 128, .4, .8, 0, 0, "v1"),
                offer("c", 2, 128, 100, 0, 0, 0, "v1"), offer("d", 0, 64, 100, 0, 0, 0, "v1"),
                offer("other-version", 21, 128, 0, 1, 0, 0, "v2"), offer("invalid", -1, 128, 0, 1, 0, 0, "v1"));
        run("utf16_tie", 1, 0, 0, false,
                offer("node-\ud83d\ude00", 1, 0, 0, 1, 0, 0, "v1"), offer("node-\ue000", 1, 0, 0, 1, 0, 0, "v1"));
        var large = offer("seller", 9007199254740991L, 0, 0, 1, 0, 0, "v1");
        run("large_aggregate", 9007199254740991L, 0, 0, false, large);
        run("large_units", 10001, 0, 0, true, large);
        run("zero_wanted", 0, 0, 0, false, high);
    }
}
