package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.transport.api.Message;
import io.scalecube.cluster.transport.api.MessageCodec;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

final class TracingPeerClusterCodec implements MessageCodec {
    private static final Set<String> OBSERVATIONS = ConcurrentHashMap.newKeySet();
    private final PeerClusterCodec delegate = new PeerClusterCodec();

    @Override public Message deserialize(InputStream input) throws Exception {
        var message = delegate.deserialize(input);
        report("receive", message);
        return message;
    }

    @Override public void serialize(Message message, OutputStream output) throws Exception {
        delegate.serialize(message, output);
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
