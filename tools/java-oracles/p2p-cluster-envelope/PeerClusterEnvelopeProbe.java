package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.Member;
import io.scalecube.cluster.transport.api.Message;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;

public final class PeerClusterEnvelopeProbe {
    private static final String ADDRESS = "127.0.0.1:4801";

    public static void main(String[] args) throws Exception {
        emit("application", Message.withQualifier("p2p.req")
                .correlationId("request-1")
                .header("topic", "test-topic")
                .sender(ADDRESS)
                .data(new byte[] {1, 2, 3})
                .build());
        emit("membership-sync", Message.withQualifier("sc/membership/sync")
                .correlationId("sync-1")
                .sender(ADDRESS)
                .data(syncData())
                .build());
    }

    private static Object syncData() throws ReflectiveOperationException {
        Class<?> record = Class.forName("io.scalecube.cluster.membership.MembershipRecord");
        Class<?> status = Class.forName("io.scalecube.cluster.membership.MemberStatus");
        Class<?> sync = Class.forName("io.scalecube.cluster.membership.SyncData");
        var recordConstructor = record.getDeclaredConstructor(Member.class, status, int.class);
        recordConstructor.setAccessible(true);
        var syncConstructor = sync.getDeclaredConstructor(Collection.class);
        syncConstructor.setAccessible(true);
        Object alive = Arrays.stream(status.getEnumConstants())
                .filter(value -> ((Enum<?>) value).name().equals("ALIVE"))
                .findFirst().orElseThrow();
        Member member = new Member("node-a", "edge-node", ADDRESS, "nanofaas");
        return syncConstructor.newInstance(List.of(recordConstructor.newInstance(member, alive, 1)));
    }

    private static void emit(String name, Message message) throws Exception {
        PeerClusterCodec codec = new PeerClusterCodec();
        var output = new ByteArrayOutputStream();
        codec.serialize(message, output);
        byte[] wire = output.toByteArray();
        Message decoded = codec.deserialize(new ByteArrayInputStream(wire));
        Object input = message.data();
        Object data = decoded.data();
        if (!decoded.headers().equals(message.headers()) || !data.getClass().equals(input.getClass())) {
            throw new AssertionError("round trip changed the envelope: " + name);
        }
        if (input instanceof byte[] expected && !Arrays.equals(expected, (byte[]) data)) {
            throw new AssertionError("round trip changed the application payload");
        }
        if (!(input instanceof byte[]) && !data.toString().equals(input.toString())) {
            throw new AssertionError("round trip changed the membership record");
        }
        System.out.printf("%s\t%s\t%d\t%s%n",
                name, data.getClass().getName(), wire.length, HexFormat.of().formatHex(wire));
    }
}
