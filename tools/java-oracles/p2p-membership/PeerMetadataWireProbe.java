package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.Member;
import io.scalecube.cluster.transport.api.Message;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.Map;

public final class PeerMetadataWireProbe {
    public static void main(String[] args) throws Exception {
        var member = new Member("edge-one", "mélèze", "127.0.0.1:7733", "default");
        var type = Class.forName("io.scalecube.cluster.metadata.GetMetadataResponse");
        var metadata = new ByteArrayOutputStream();
        try (var nested = new ObjectOutputStream(metadata)) {
            nested.writeObject("edge-é".repeat(300));
        }

        var raw = metadata.toByteArray();
        var codec = new PeerClusterCodec();
        var hex = HexFormat.of();
        if (args.length == 0) {
            var constructor = type.getDeclaredConstructor(Member.class, ByteBuffer.class);
            constructor.setAccessible(true);
            var message = Message.withHeaders(Map.of(
                "q", "sc/metadata/resp", "cid", "metadata-probe", "sender", "127.0.0.1:7733"
            )).data(constructor.newInstance(member, ByteBuffer.wrap(raw))).build();
            var frame = new ByteArrayOutputStream();
            codec.serialize(message, frame);
            System.out.println(hex.formatHex(frame.toByteArray()));
            return;
        }
        if (args.length != 1) throw new IllegalArgumentException("Expected zero or one wire frame");

        var frame = hex.parseHex(args[0]);
        Message decoded = codec.deserialize(new ByteArrayInputStream(frame));
        var getMetadata = type.getDeclaredMethod("getMetadata");
        getMetadata.setAccessible(true);
        var getMember = type.getDeclaredMethod("getMember");
        getMember.setAccessible(true);
        var decodedMember = (Member) getMember.invoke(decoded.data());
        if (!"sc/metadata/resp".equals(decoded.qualifier())
            || !"metadata-probe".equals(decoded.correlationId())
            || !"127.0.0.1:7733".equals(decoded.sender())
            || !member.equals(decodedMember)
            || !member.alias().equals(decodedMember.alias())
            || !ByteBuffer.wrap(raw).equals(getMetadata.invoke(decoded.data()))) {
            throw new AssertionError("Unexpected ScalaCube metadata response");
        }
        System.out.println("OK");
    }
}
