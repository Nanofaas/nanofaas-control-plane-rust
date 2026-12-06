package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.Member;
import io.scalecube.cluster.transport.api.Message;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HexFormat;
import java.util.Map;

public final class PeerDirectPingWireProbe {
    public static void main(String[] args) throws Exception {
        if (args[0].equals("EXCHANGE")) {
            exchange(args[1]);
            return;
        }
        var sender = new Member("edge-one", "mélèze", "127.0.0.1:7733", "default");
        var target = new Member("edge-two", null, "127.0.0.1:7744", "default");
        var type = Class.forName("io.scalecube.cluster.fdetector.PingData");
        var constructor = type.getDeclaredConstructor(Member.class, Member.class);
        constructor.setAccessible(true);

        var destinationGone = args[0].equals("DEST_GONE");
        var qualifier = destinationGone ? "sc/fdetector/pingAck" : "sc/fdetector/ping";
        var address = destinationGone ? target.address() : sender.address();
        var codec = new PeerClusterCodec();
        var hex = HexFormat.of();
        if (args.length == 1) {
            Object data = constructor.newInstance(sender, target);
            if (destinationGone) {
                var ackType = Class.forName(type.getName() + "$AckType");
                var gone = ackType.getDeclaredField("DEST_GONE");
                gone.setAccessible(true);
                Method setAck = type.getDeclaredMethod("withAckType", ackType);
                setAck.setAccessible(true);
                data = setAck.invoke(data, gone.get(null));
            }
            var message = Message.withHeaders(Map.of(
                "q", qualifier, "cid", "ping-probe", "sender", address
            )).data(data).build();
            var frame = new ByteArrayOutputStream();
            codec.serialize(message, frame);
            System.out.println(hex.formatHex(frame.toByteArray()));
            return;
        }
        var decoded = codec.deserialize(new ByteArrayInputStream(hex.parseHex(args[1])));
        Object data = decoded.data();
        var from = (Member) get(type, data, "getFrom");
        var to = (Member) get(type, data, "getTo");
        var ack = get(type, data, "getAckType");
        if (!qualifier.equals(decoded.qualifier())
            || !"ping-probe".equals(decoded.correlationId())
            || !address.equals(decoded.sender())
            || !sender.equals(from) || !sender.alias().equals(from.alias())
            || !target.equals(to) || to.alias() != null
            || get(type, data, "getOriginalIssuer") != null
            || (destinationGone ? !args[0].equals(((Enum<?>) ack).name()) : ack != null)) {
            throw new AssertionError("Unexpected ScalaCube direct detector frame");
        }
        System.out.println("OK");
    }

    private static void exchange(String seedAddress) throws Exception {
        var type = Class.forName("io.scalecube.cluster.fdetector.PingData");
        var constructor = type.getDeclaredConstructor(Member.class, Member.class);
        constructor.setAccessible(true);
        var codec = new PeerClusterCodec();
        var loopback = InetAddress.getByName("127.0.0.1");
        int seedPort = Integer.parseInt(seedAddress.substring(seedAddress.lastIndexOf(':') + 1));
        try (var replyListener = new ServerSocket(0, 4, loopback)) {
            replyListener.setSoTimeout(3000);
            var from = new Member("java-probe", null, "127.0.0.1:" + replyListener.getLocalPort(), "default");
            for (String id : new String[]{"rust-seed", "previous-seed"}) {
                var to = new Member(id, null, seedAddress, "default");
                var correlation = "probe-" + id;
                var message = Message.withHeaders(Map.of(
                    "q", "sc/fdetector/ping", "cid", correlation, "sender", from.address()
                )).data(constructor.newInstance(from, to)).build();
                var frame = new ByteArrayOutputStream();
                codec.serialize(message, frame);
                try (var outbound = new Socket(loopback, seedPort);
                     var wire = new DataOutputStream(outbound.getOutputStream())) {
                    wire.writeInt(frame.size());
                    frame.writeTo(wire);
                }
                try (var inbound = replyListener.accept();
                     var wire = new DataInputStream(inbound.getInputStream())) {
                    inbound.setSoTimeout(3000);
                    int size = wire.readInt();
                    if (size <= 0 || size > (2 * 1024 * 1024 - 4)) {
                        throw new AssertionError("Invalid ScalaCube frame size");
                    }
                    var reply = codec.deserialize(new ByteArrayInputStream(wire.readNBytes(size)));
                    var outcome = id.equals("rust-seed") ? "DEST_OK" : "DEST_GONE";
                    if (!"sc/fdetector/pingAck".equals(reply.qualifier())
                        || !correlation.equals(reply.correlationId())
                        || !seedAddress.equals(reply.sender())
                        || !from.equals(get(type, reply.data(), "getFrom"))
                        || !to.equals(get(type, reply.data(), "getTo"))
                        || !outcome.equals(((Enum<?>) get(type, reply.data(), "getAckType")).name())) {
                        throw new AssertionError("Unexpected ScalaCube detector reply");
                    }
                    System.out.println(outcome);
                }
            }
        }
    }

    private static Object get(Class<?> type, Object data, String name) throws Exception {
        var method = type.getDeclaredMethod(name);
        method.setAccessible(true);
        return method.invoke(data);
    }
}
