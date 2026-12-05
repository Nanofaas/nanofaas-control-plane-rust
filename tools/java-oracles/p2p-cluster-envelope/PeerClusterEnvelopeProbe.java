package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.Member;
import io.scalecube.cluster.transport.api.Message;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;

public final class PeerClusterEnvelopeProbe {
    private static final String ADDRESS = "127.0.0.1:4801";

    public static void main(String[] args) throws Exception {
        if (args.length == 2 && args[0].equals("--exchange")) {
            exchange(Integer.parseInt(args[1]), applicationRequest(), applicationResponse());
            return;
        }
        if (args.length == 2 && args[0].equals("--membership-exchange")) {
            exchange(Integer.parseInt(args[1]), membershipRequest(), membershipResponse());
            return;
        }
        if (args.length != 0) {
            throw new IllegalArgumentException("expected --exchange PORT, --membership-exchange PORT or no arguments");
        }
        emit("application", applicationRequest());
        emit("membership-sync", membershipRequest());
        emit("application-response", applicationResponse());
        emit("application-send", Message.withQualifier("p2p.msg")
                .header("topic", "caffè-😀")
                .sender(ADDRESS)
                .data(new byte[0])
                .build());
        emit("membership-sync-ack", membershipResponse());
    }

    private static Message applicationRequest() {
        return Message.withQualifier("p2p.req")
                .correlationId("request-1")
                .header("topic", "test-topic")
                .sender(ADDRESS)
                .data(new byte[] {1, 2, 3})
                .build();
    }

    private static Message applicationResponse() {
        return Message.withQualifier("p2p.res")
                .correlationId("request-1")
                .sender("127.0.0.1:4802")
                .data(new byte[] {4, 5, 6})
                .build();
    }

    private static void exchange(int port, Message outbound, Message expected) throws Exception {
        PeerClusterCodec codec = new PeerClusterCodec();
        var buffer = new ByteArrayOutputStream();
        codec.serialize(outbound, buffer);
        byte[] request = buffer.toByteArray();

        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 5000);
            socket.setSoTimeout(5000);
            var output = new DataOutputStream(socket.getOutputStream());
            output.writeInt(request.length);
            output.write(request);
            output.flush();

            var input = new DataInputStream(socket.getInputStream());
            int length = input.readInt();
            if (length <= 0 || length > 2 * 1024 * 1024 - Integer.BYTES) {
                throw new AssertionError("invalid reply frame length");
            }
            byte[] reply = input.readNBytes(length);
            if (reply.length != length) {
                throw new EOFException("truncated reply");
            }
            requireEquivalent(expected, codec.deserialize(new ByteArrayInputStream(reply)));
        }
    }

    private record MembershipFields(String id, String alias, String address, String namespace,
                                    String status, int incarnation) {}

    private static Message membershipRequest() throws ReflectiveOperationException {
        return Message.withQualifier("sc/membership/sync").correlationId("sync-1").sender(ADDRESS)
                .data(syncData(new MembershipFields("node-a", "edge-node", ADDRESS, "nanofaas", "ALIVE", 1)))
                .build();
    }

    private static Message membershipResponse() throws ReflectiveOperationException {
        String sender = "127.0.0.1:4802";
        return Message.withQualifier("sc/membership/syncAck").correlationId("sync-1").sender(sender)
                .data(syncData(
                        new MembershipFields("node-b", null, sender, "nanofaas", "ALIVE", 2),
                        new MembershipFields("node-a", "caffè-😀", ADDRESS, "nanofaas", "SUSPECT", 1),
                        new MembershipFields("node-c", "", "127.0.0.1:4803", "nanofaas", "ALIVE", 4)))
                .build();
    }

    private static Object syncData(MembershipFields... fields) throws ReflectiveOperationException {
        Class<?> record = Class.forName("io.scalecube.cluster.membership.MembershipRecord");
        Class<?> status = Class.forName("io.scalecube.cluster.membership.MemberStatus");
        Class<?> sync = Class.forName("io.scalecube.cluster.membership.SyncData");
        var recordConstructor = record.getDeclaredConstructor(Member.class, status, int.class);
        recordConstructor.setAccessible(true);
        var syncConstructor = sync.getDeclaredConstructor(Collection.class);
        syncConstructor.setAccessible(true);
        var records = new ArrayList<>();
        for (var field : fields) {
            Object state = Arrays.stream(status.getEnumConstants())
                    .filter(value -> ((Enum<?>) value).name().equals(field.status()))
                    .findFirst().orElseThrow();
            Member member = new Member(field.id(), field.alias(), field.address(), field.namespace());
            records.add(recordConstructor.newInstance(member, state, field.incarnation()));
        }
        return syncConstructor.newInstance(records);
    }

    private static Object accessor(Object value, String name) throws ReflectiveOperationException {
        var method = value.getClass().getDeclaredMethod(name);
        method.setAccessible(true);
        return method.invoke(value);
    }

    private static List<MembershipFields> membershipFields(Object payload) throws ReflectiveOperationException {
        var fields = new ArrayList<MembershipFields>();
        for (Object record : (Collection<?>) accessor(payload, "getMembership")) {
            Member member = (Member) accessor(record, "member");
            String status = ((Enum<?>) accessor(record, "status")).name();
            int incarnation = (Integer) accessor(record, "incarnation");
            fields.add(new MembershipFields(member.id(), member.alias(), member.address(), member.namespace(),
                    status, incarnation));
        }
        return fields;
    }

    private static void requireEquivalent(Message expected, Message actual) throws ReflectiveOperationException {
        Object expectedData = expected.data();
        Object actualData = actual.data();
        if (!actual.headers().equals(expected.headers()) || actualData == null
                || !actualData.getClass().equals(expectedData.getClass())) {
            throw new AssertionError("unexpected envelope headers or payload type for " + expected.qualifier());
        }
        boolean equal = expectedData instanceof byte[] bytes
                ? Arrays.equals(bytes, (byte[]) actualData)
                : membershipFields(expectedData).equals(membershipFields(actualData));
        if (!equal) {
            throw new AssertionError("unexpected payload for " + expected.qualifier());
        }
    }

    private static void emit(String name, Message message) throws Exception {
        PeerClusterCodec codec = new PeerClusterCodec();
        var output = new ByteArrayOutputStream();
        codec.serialize(message, output);
        byte[] wire = output.toByteArray();
        Message decoded = codec.deserialize(new ByteArrayInputStream(wire));
        requireEquivalent(message, decoded);
        System.out.printf("%s\t%s\t%d\t%s%n",
                name, decoded.data().getClass().getName(), wire.length, HexFormat.of().formatHex(wire));
    }
}
