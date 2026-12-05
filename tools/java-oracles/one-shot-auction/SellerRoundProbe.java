import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.*;
import it.unimib.datai.nanofaas.modules.offload.oneshot.solver.*;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

class SellerRoundProbe {
    private static AuctionMessage.Envelope envelope(int round, String sender, String id) {
        return new AuctionMessage.Envelope(1, sender, sender.equals("seller") ? "s-run" : sender + "-run",
                1, round, id, 1, Instant.EPOCH, Instant.EPOCH.plusNanos(100));
    }

    private static AuctionMessage bid(int round, String sender, String message, long quantity, double price) {
        return AuctionMessage.bid(envelope(round, sender, message), "seller",
                new AuctionMessage.Bid("f", "v1", 3, quantity, price, quantity == 0));
    }

    private static void run(boolean deadline) {
        var solver = new LocalReplicaSolver(() -> 0);
        var expired = new AtomicBoolean(false);
        var limits = new SolveLimits(1000, 10000, Long.MAX_VALUE);
        var problem = new LocalProblem(LocalProblem.Model.LSP, 256,
                List.of(new LocalProblem.Function("f", 0, 1, 1, 128, 1, .9, .1, 0, 0, 0, 0)));
        var state = AuctionSnapshot.open("seller", "s-run", 1, 0, 1, Instant.EPOCH,
                Instant.EPOCH.plusNanos(100), problem, solver.solve(problem, limits),
                Map.of("f", new AuctionSnapshot.FunctionIdentity("v1", 7)), Map.of("a", "a-run", "b", "b-run"));
        var engine = new OneShotAuctionEngine(OneShotAuctionEngine.Options.base(), solver,
                () -> expired.get() ? new SolveLimits(1000, 10000, 0) : limits);
        var ledger = new SellerLedger(state, engine);
        ledger.apply(bid(0, "a", "memory-a", 0, 0));
        var memory = ledger.apply(AuctionMessage.close(envelope(0, "seller", "close-memory"), "seller"));
        if (!deadline) System.out.printf("memory\t%d\t%d%n", memory.state().desiredReplicas().get("f"), memory.emit().size());
        ledger.nextRound();
        ledger.apply(bid(0, "a", "stale", 2, 1));
        ledger.apply(bid(1, "a", "low", 2, .01));
        ledger.apply(bid(1, "b", "winner", 2, .02));
        ledger.apply(bid(1, "b", "winner", 2, .02));
        expired.set(deadline);
        var close = ledger.apply(AuctionMessage.close(envelope(1, "seller", "close-traffic"), "seller"));
        if (deadline) {
            System.out.printf("deadline\t%s\t%d\t%d\t%016x%n", close.state().status(), close.emit().size(),
                    close.state().desiredReplicas().get("f"), Double.doubleToRawLongBits(close.state().prices().get("f")));
            return;
        }
        var assignment = close.emit().getFirst().assignment();
        System.out.printf("grant\t%s\t%s\t%d\t%s\t%016x%n", assignment.id(), assignment.buyerId(),
                assignment.quantity(), assignment.readyConfirmed(), Double.doubleToRawLongBits(close.state().prices().get("f")));
        var ready = assignment.confirm(1);
        ledger.apply(new AuctionMessage(envelope(1, "seller", "ready"), AuctionMessage.Kind.READY_CONFIRM,
                "seller", null, null, ready));
        var finalState = ledger.finalizeAuction().state();
        System.out.printf("final\t%d\t%d\t%s%n", finalState.desiredReplicas().get("f"),
                finalState.assignments().get(assignment.id()).quantity(), finalState.assignments().get(assignment.id()).readyConfirmed());
    }

    public static void main(String[] args) {
        run(false);
        run(true);
    }
}
