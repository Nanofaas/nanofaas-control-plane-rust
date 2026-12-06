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
            relay(args[1]);
            return;
        }
        var sender = new Member("edge-one", "mélèze", "127.0.0.1:7733", "default");
        var target = new Member("edge-two", null, "127.0.0.1:7744", "default");
        var type = Class.forName("io.scalecube.cluster.fdetector.PingData");
        var constructor = type.getDeclaredConstructor(Member.class, Member.class);
        constructor.setAccessible(true);

        var destinationGone = args[0].equals("DEST_GONE");
        var qualifier = switch (args[0]) {
            case "DEST_GONE" -> "sc/fdetector/pingAck";
            case "PING_REQ" -> "sc/fdetector/pingReq";
            case "PING" -> "sc/fdetector/ping";
            default -> throw new IllegalArgumentException("Unknown ScalaCube probe");
        };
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
        try (var replyListener = new ServerSocket(0, 4, loopback)) {
            var from = boundMember("java-probe", replyListener);
            for (String id : new String[]{"rust-seed", "previous-seed"}) {
                var to = new Member(id, null, seedAddress, "default");
                var correlation = "probe-" + id;
                send(codec, seedAddress, Message.withHeaders(Map.of(
                    "q", "sc/fdetector/ping", "cid", correlation, "sender", from.address()
                )).data(constructor.newInstance(from, to)).build());
                var reply = read(codec, replyListener);
                var outcome = id.equals("rust-seed") ? "DEST_OK" : "DEST_GONE";
                verifyReply(type, reply, seedAddress, correlation, from, to, outcome);
                System.out.println(outcome);
            }
        }
    }

    private static void relay(String relayAddress) throws Exception {
        var type = Class.forName("io.scalecube.cluster.fdetector.PingData");
        var constructor = type.getDeclaredConstructor(Member.class, Member.class);
        constructor.setAccessible(true);
        var codec = new PeerClusterCodec();
        var loopback = InetAddress.getByName("127.0.0.1");
        try (var issuerListener = new ServerSocket(0, 4, loopback);
             var targetListener = new ServerSocket(0, 4, loopback)) {
            var issuer = boundMember("java-issuer", issuerListener);
            var target = boundMember("java-target", targetListener);
            var correlation = "relay-probe";
            send(codec, relayAddress, Message.withHeaders(Map.of(
                "q", "sc/fdetector/pingReq", "cid", correlation, "sender", issuer.address()
            )).data(constructor.newInstance(issuer, target)).build());

            var ping = read(codec, targetListener);
            var relay = (Member) get(type, ping.data(), "getFrom");
            if (!"sc/fdetector/ping".equals(ping.qualifier())
                || !correlation.equals(ping.correlationId())
                || !relayAddress.equals(ping.sender())
                || !relayAddress.equals(relay.address())
                || !target.equals(get(type, ping.data(), "getTo"))
                || !issuer.equals(get(type, ping.data(), "getOriginalIssuer"))
                || get(type, ping.data(), "getAckType") != null) {
                throw new AssertionError("Unexpected ScalaCube transit ping");
            }
            var ackType = Class.forName(type.getName() + "$AckType");
            var ok = ackType.getDeclaredField("DEST_OK");
            ok.setAccessible(true);
            var withAck = type.getDeclaredMethod("withAckType", ackType);
            withAck.setAccessible(true);
            send(codec, relayAddress, Message.withHeaders(Map.of(
                "q", "sc/fdetector/pingAck", "cid", correlation, "sender", target.address()
            )).data(withAck.invoke(ping.data(), ok.get(null))).build());

            verifyReply(type, read(codec, issuerListener), relayAddress, correlation, issuer, target, "DEST_OK");
            System.out.println("RELAY_OK");
        }
    }

    private static Member boundMember(String id, ServerSocket listener) throws Exception {
        listener.setSoTimeout(3000);
        return new Member(id, null, "127.0.0.1:" + listener.getLocalPort(), "default");
    }

    private static void send(PeerClusterCodec codec, String address, Message message) throws Exception {
        var frame = new ByteArrayOutputStream();
        codec.serialize(message, frame);
        var loopback = InetAddress.getByName("127.0.0.1");
        int port = Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
        try (var outbound = new Socket(loopback, port);
             var wire = new DataOutputStream(outbound.getOutputStream())) {
            wire.writeInt(frame.size());
            frame.writeTo(wire);
        }
    }

    private static Message read(PeerClusterCodec codec, ServerSocket listener) throws Exception {
        try (var inbound = listener.accept();
             var wire = new DataInputStream(inbound.getInputStream())) {
            inbound.setSoTimeout(3000);
            int size = wire.readInt();
            if (size <= 0 || size > (2 * 1024 * 1024 - 4)) {
                throw new AssertionError("Invalid ScalaCube frame size");
            }
            return codec.deserialize(new ByteArrayInputStream(wire.readNBytes(size)));
        }
    }

    private static void verifyReply(
        Class<?> type, Message reply, String sender, String correlation,
        Member from, Member to, String outcome
    ) throws Exception {
        if (!"sc/fdetector/pingAck".equals(reply.qualifier())
            || !correlation.equals(reply.correlationId())
            || !sender.equals(reply.sender())
            || !from.equals(get(type, reply.data(), "getFrom"))
            || !to.equals(get(type, reply.data(), "getTo"))
            || get(type, reply.data(), "getOriginalIssuer") != null
            || !outcome.equals(((Enum<?>) get(type, reply.data(), "getAckType")).name())) {
            throw new AssertionError("Unexpected ScalaCube detector reply");
        }
    }

    private static Object get(Class<?> type, Object data, String name) throws Exception {
        var method = type.getDeclaredMethod(name);
        method.setAccessible(true);
        return method.invoke(data);
    }
}
