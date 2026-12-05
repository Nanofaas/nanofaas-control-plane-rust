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
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;

public final class PeerClusterEnvelopeProbe {
    private static final String ADDRESS = "127.0.0.1:4801";

    public static void main(String[] args) throws Exception {
        if (args.length == 2 && args[0].equals("--exchange")) {
            exchange(Integer.parseInt(args[1]));
            return;
        }
        if (args.length != 0) {
            throw new IllegalArgumentException("expected --exchange PORT or no arguments");
        }
        emit("application", applicationRequest());
        emit("membership-sync", Message.withQualifier("sc/membership/sync")
                .correlationId("sync-1")
                .sender(ADDRESS)
                .data(syncData())
                .build());
        emit("application-response", applicationResponse());
        emit("application-send", Message.withQualifier("p2p.msg")
                .header("topic", "caffè-😀")
                .sender(ADDRESS)
                .data(new byte[0])
                .build());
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

    private static void exchange(int port) throws Exception {
        PeerClusterCodec codec = new PeerClusterCodec();
        var buffer = new ByteArrayOutputStream();
        codec.serialize(applicationRequest(), buffer);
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
                throw new AssertionError("invalid application reply frame length");
            }
            byte[] reply = input.readNBytes(length);
            if (reply.length != length) {
                throw new EOFException("truncated application reply");
            }
            Message actual = codec.deserialize(new ByteArrayInputStream(reply));
            Message expected = applicationResponse();
            if (!actual.headers().equals(expected.headers())
                    || !(actual.data() instanceof byte[] data)
                    || !Arrays.equals(data, (byte[]) expected.data())) {
                throw new AssertionError("unexpected application reply");
            }
        }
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
