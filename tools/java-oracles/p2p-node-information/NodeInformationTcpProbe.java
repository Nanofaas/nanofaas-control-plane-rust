package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.transport.api.Message;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

public final class NodeInformationTcpProbe {
    public static void main(String[] args) throws Exception {
        var codec = new PeerClusterCodec();
        var request = Message.withQualifier("p2p.req")
                .correlationId("node-info-1")
                .header("topic", "nanofaas.node-info.v1")
                .sender("127.0.0.1:4801")
                .data(new byte[0])
                .build();
        var encoded = new ByteArrayOutputStream();
        codec.serialize(request, encoded);

        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", Integer.parseInt(args[0])), 5_000);
            socket.setSoTimeout(5_000);
            var output = new DataOutputStream(socket.getOutputStream());
            output.writeInt(encoded.size());
            encoded.writeTo(output);
            output.flush();

            var input = new DataInputStream(socket.getInputStream());
            int length = input.readInt();
            if (length <= 0 || length > 2 * 1024 * 1024 - Integer.BYTES) {
                throw new AssertionError("invalid reply length");
            }
            byte[] reply = input.readNBytes(length);
            if (reply.length != length) {
                throw new AssertionError("truncated reply");
            }
            var message = codec.deserialize(new ByteArrayInputStream(reply));
            var expectedHeaders = Map.of("q", "p2p.res", "sender", "127.0.0.1:4802", "cid", "node-info-1");
            if (!message.headers().equals(expectedHeaders) || !(message.data() instanceof byte[] data)) {
                throw new AssertionError("unexpected node information response envelope");
            }
            var information = new NodeInformationCodec();
            String fixture = Files.readAllLines(Path.of(args[1])).getFirst();
            var expected = information.decode(fixture.getBytes(StandardCharsets.UTF_8), "peer-a");
            if (!information.decode(data, "peer-a").equals(expected)) {
                throw new AssertionError("Rust snapshot differs from the Java fixture");
            }
        }
    }
}
