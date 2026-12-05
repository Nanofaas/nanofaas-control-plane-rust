package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.transport.api.Message;
import io.scalecube.cluster.transport.api.MessageCodec;
import java.io.ByteArrayOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.HexFormat;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

final class TracingPeerClusterCodec implements MessageCodec {
    private static final Set<String> OBSERVATIONS = ConcurrentHashMap.newKeySet();
    private static final Set<String> CONTROL_SAMPLES = ConcurrentHashMap.newKeySet();
    private static final boolean CAPTURE_CONTROL = Boolean.getBoolean("nanofaas.oracle.captureControl");
    static volatile CountDownLatch mismatchedMetadata;
    private final PeerClusterCodec delegate = new PeerClusterCodec();

    @Override public Message deserialize(InputStream input) throws Exception {
        var message = delegate.deserialize(input);
        report("receive", message);
        return message;
    }

    @Override public void serialize(Message message, OutputStream output) throws Exception {
        String qualifier = message.qualifier();
        CountDownLatch mismatch = mismatchedMetadata;
        if (mismatch != null && "sc/metadata/resp".equals(qualifier)) {
            var rewritten = Message.withHeaders(message.headers())
                    .correlationId("unexpected-" + message.correlationId()).data(message.data()).build();
            delegate.serialize(rewritten, output);
            mismatch.countDown();
            return;
        }
        if (CAPTURE_CONTROL && qualifier != null && qualifier.startsWith("sc/") && CONTROL_SAMPLES.add(qualifier)) {
            var bytes = new ByteArrayOutputStream();
            var tap = new FilterOutputStream(output) {
                @Override public void write(int value) throws IOException {
                    out.write(value);
                    bytes.write(value);
                }

                @Override public void write(byte[] buffer, int offset, int length) throws IOException {
                    out.write(buffer, offset, length);
                    bytes.write(buffer, offset, length);
                }
            };
            delegate.serialize(message, tap);
            System.out.printf("control\t%s\t%d\t%s%n",
                    qualifier, bytes.size(), HexFormat.of().formatHex(bytes.toByteArray()));
        } else {
            delegate.serialize(message, output);
        }
        report("send", message);
    }

    private static void report(String direction, Message message) {
        var payload = message.data();
        var type = payload == null ? "null" : payload.getClass().getName();
        var line = String.join("\t", direction, message.qualifier(), type,
                String.join(",", new TreeSet<>(message.headers().keySet())));
        if (OBSERVATIONS.add(line)) {
            System.out.println(line);
        }
    }
}
