package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.Member;
import io.scalecube.cluster.transport.api.Message;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

public final class PeerMembershipGossipWireProbe {
    private static final String REQUEST = "sc/gossip/req";
    private static final String MEMBERSHIP = "sc/membership/gossip";
    private static final String SENDER = "127.0.0.1:7733";
    private static final String FROM = "forwarder";
    private static final String[] ORIGINS = {"anchor", "peer", "mélèze"};
    private static final long[] SEQUENCES = {0, 7, 4_294_967_296L};

    public static void main(String[] args) throws Exception {
        var requestType = Class.forName("io.scalecube.cluster.gossip.GossipRequest");
        var gossipType = Class.forName("io.scalecube.cluster.gossip.Gossip");
        var recordType = Class.forName("io.scalecube.cluster.membership.MembershipRecord");
        var statusType = Class.forName("io.scalecube.cluster.membership.MemberStatus");
        var member = new Member("edge-one", "mélèze", "127.0.0.1:7744", "default");
        var codec = new PeerClusterCodec();
        var hex = HexFormat.of();

        if (args.length == 0) {
            var record = recordType.getDeclaredConstructor(Member.class, statusType, int.class);
            record.setAccessible(true);
            var suspect = record.newInstance(member, enumValue(statusType, "SUSPECT"), 41);
            var leaving = record.newInstance(member, enumValue(statusType, "LEAVING"), 42);
            var gossip = gossipType.getDeclaredConstructor(String.class, Message.class, long.class);
            gossip.setAccessible(true);
            var entries = List.of(
                gossip.newInstance(ORIGINS[0], membershipMessage(suspect), SEQUENCES[0]),
                gossip.newInstance(ORIGINS[1], membershipMessage(suspect), SEQUENCES[1]),
                gossip.newInstance(ORIGINS[2], membershipMessage(leaving), SEQUENCES[2])
            );
            var request = requestType.getDeclaredConstructor(List.class, String.class);
            request.setAccessible(true);
            var wireMessage = Message.withHeaders(Map.of("q", REQUEST, "sender", SENDER))
                .data(request.newInstance(entries, FROM)).build();
            var wire = new ByteArrayOutputStream();
            codec.serialize(wireMessage, wire);
            System.out.println(hex.formatHex(wire.toByteArray()));
            return;
        }

        Message decoded = codec.deserialize(new ByteArrayInputStream(hex.parseHex(args[0])));
        var entries = (List<?>) get(decoded.data(), "gossips");
        check(REQUEST.equals(decoded.qualifier()) && SENDER.equals(decoded.sender())
            && FROM.equals(get(decoded.data(), "from")) && entries.size() == ORIGINS.length);
        Object previous = null;
        Member sharedMember = null;
        for (int i = 0; i < entries.size(); i++) {
            var entry = entries.get(i);
            check(ORIGINS[i].equals(get(entry, "gossiperId")) && SEQUENCES[i] == (long) get(entry, "sequenceId"));
            var payload = (Message) get(entry, "message");
            check(MEMBERSHIP.equals(payload.qualifier()));
            Object record = payload.data();
            var decodedMember = (Member) get(record, "member");
            check(member.equals(decodedMember) && member.alias().equals(decodedMember.alias()));
            check((i == 2 ? "LEAVING" : "SUSPECT").equals(get(record, "status").toString()));
            check((int) get(record, "incarnation") == (i == 2 ? 42 : 41));
            if (i == 0) {
                sharedMember = decodedMember;
            } else {
                check(sharedMember == decodedMember && (previous == record) == (i == 1));
            }
            previous = record;
        }
        System.out.println("OK");
    }

    private static Message membershipMessage(Object record) {
        return Message.withData(record).qualifier(MEMBERSHIP).build();
    }

    private static Object enumValue(Class<?> type, String value) {
        return java.util.Arrays.stream(type.getEnumConstants())
            .filter(item -> value.equals(((Enum<?>) item).name())).findFirst().orElseThrow();
    }

    private static Object get(Object target, String name) throws Exception {
        var method = target.getClass().getDeclaredMethod(name);
        method.setAccessible(true);
        return method.invoke(target);
    }

    private static void check(boolean condition) {
        if (!condition) throw new AssertionError("Unexpected ScalaCube membership gossip");
    }
}
