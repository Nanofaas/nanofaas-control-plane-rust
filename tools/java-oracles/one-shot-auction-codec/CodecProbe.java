import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.AuctionMessage;
import it.unimib.datai.nanofaas.modules.offload.oneshot.auction.Assignment;
import it.unimib.datai.nanofaas.modules.offload.oneshot.coordination.AuctionCodec;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

class CodecProbe {
    private static final Instant FROM = Instant.parse("2026-10-04T10:00:00.123456789Z");
    private static final Instant UNTIL = FROM.plusSeconds(5);
    private static final AuctionCodec CODEC = new AuctionCodec();
    private static final AuctionMessage.Envelope ENVELOPE = new AuctionMessage.Envelope(1,
            "edge-a", "a-run", 42, 2, "id-1", 7, FROM, UNTIL);

    private static AuctionCodec.Batch batch(AuctionCodec.Phase phase, AuctionMessage... messages) {
        return new AuctionCodec.Batch(1, "edge-a", "a-run", 42, 2, phase, FROM, UNTIL,
                phase == AuctionCodec.Phase.CHECK, List.of(messages), .001);
    }

    private static String text(byte[] bytes) { return new String(bytes, StandardCharsets.UTF_8); }

    private static void emit(String name, AuctionCodec.Batch batch) {
        byte[] bytes = CODEC.encode(batch);
        if (!CODEC.decode(bytes).equals(batch)) throw new AssertionError(name);
        System.out.printf("%s\t%s%n", name, text(bytes));
    }

    private static void valid(String label, String json) {
        try {
            var batch = CODEC.decode(json.getBytes(StandardCharsets.UTF_8));
            String normalized = text(CODEC.encode(batch));
            System.out.printf("%s\taccept\t%s%n", label, normalized);
        } catch (IllegalArgumentException error) {
            System.out.printf("%s\treject%n", label);
        }
    }

    public static void main(String[] args) {
        var bid = AuctionMessage.bid(ENVELOPE, "edge-b", new AuctionMessage.Bid("f", "image-v1", 3, 9007199254740991L, .01, false));
        var offer = new AuctionMessage(ENVELOPE, AuctionMessage.Kind.OFFER, "edge-b",
                new AuctionMessage.Offer("edge-a", "a-run", "f", "image-v1", 3, 4, 128, 128, .02, .8, .03, 1, .001, 0), null, null);
        var provisional = new Assignment("assignment-1", "edge-b", "b-run", "edge-a", "a-run", "f", "image-v1", 3, 9, 42, 4, false);
        var grant = new AuctionMessage(ENVELOPE, AuctionMessage.Kind.GRANT, "edge-b", null, null, provisional);
        var ready = new AuctionMessage(ENVELOPE, AuctionMessage.Kind.READY_CONFIRM, "edge-b", null, null, provisional.confirm(3));
        var bidding = batch(AuctionCodec.Phase.BIDS, bid);
        emit("hello", batch(AuctionCodec.Phase.HELLO));
        emit("offer", batch(AuctionCodec.Phase.OFFERS, offer));
        emit("bid", bidding);
        emit("grant", batch(AuctionCodec.Phase.GRANTS, grant));
        emit("check", batch(AuctionCodec.Phase.CHECK));
        emit("ready", batch(AuctionCodec.Phase.READY, ready));
        emit("ready_ack", batch(AuctionCodec.Phase.READY_ACK, ready));
        byte[] logical = CODEC.encodeLogical("session-a", 4, bidding);
        if (!CODEC.decodeLogical(logical).batch().equals(bidding)) throw new AssertionError("logical");
        System.out.printf("logical\t%s%n", text(logical));
        if (args.length > 0) {
            var json = text(CODEC.encode(bidding));
            valid("missing_offer", json.replace("\"offer\":null,", ""));
            valid("null_round", json.replaceFirst("\"round\":2", "\"round\":null"));
            valid("extra_field", json.replaceFirst("\"schemaVersion\":1", "\"schemaVersion\":1,\"extra\":true"));
            valid("null_slot", json.replace("\"offer\":null", "\"offer\":[]"));
            valid("wrong_phase", json.replace("\"phase\":\"BIDS\"", "\"phase\":\"CHECK\""));
            valid("numeric_phase", json.replace("\"phase\":\"BIDS\"", "\"phase\":2"));
            valid("negative_price", json.replace("\"price\":0.01", "\"price\":-0.01"));
            valid("negative_zero", json.replace("\"price\":0.01", "\"price\":-0.0"));
            valid("float_integer", json.replace("\"epoch\":42", "\"epoch\":42.0"));
            valid("numeric_time", json.replace("\"2026-10-04T10:00:00.123456789Z\"", "1791108000.123456789"));
        }
    }
}
