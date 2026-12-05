package io.nanofaas.containerd.internal;

import com.google.protobuf.ByteString;
import containerd.services.content.v1.ContentGrpc;
import containerd.services.content.v1.Info;
import containerd.services.content.v1.InfoRequest;
import containerd.services.content.v1.InfoResponse;
import containerd.services.content.v1.ReadContentRequest;
import containerd.services.content.v1.ReadContentResponse;
import containerd.services.images.v1.GetImageRequest;
import containerd.services.images.v1.GetImageResponse;
import containerd.services.images.v1.Image;
import containerd.services.images.v1.ImagesGrpc;
import containerd.types.Descriptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class OciMediaTypeProbe {
    static final String MANIFEST = "application/vnd.oci.image.manifest.v1+json";
    static final String CONFIG = "application/vnd.oci.image.config.v1+json";
    static final String DIFF_ID = "sha256:" + "1".repeat(64);

    record Blob(Descriptor descriptor, ByteString content) {
        static Blob of(String mediaType, String json) throws Exception {
            byte[] data = json.getBytes(StandardCharsets.UTF_8);
            String digest = "sha256:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
            return new Blob(Descriptor.newBuilder().setMediaType(mediaType)
                    .setDigest(digest).setSize(data.length).build(), ByteString.copyFrom(data));
        }
    }

    public static void main(String[] args) throws Exception {
        Blob config = Blob.of(CONFIG, """
            {"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":["%s"]}}
            """.formatted(DIFF_ID));
        String body = """
            "config":{"mediaType":"%s","digest":"%s","size":%d},
            "layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar","digest":"%s","size":10240}]
            """.formatted(CONFIG, config.descriptor().getDigest(), config.content().size(), DIFF_ID);
        Blob control = Blob.of(MANIFEST, "{\"schemaVersion\":2,\"mediaType\":\"" + MANIFEST + "\"," + body + "}");
        Blob omitted = Blob.of(MANIFEST, "{\"schemaVersion\":2," + body + "}");
        Map<String, Blob> images = Map.of("control", control, "omitted", omitted);
        Map<String, Blob> content = Map.of(
                config.descriptor().getDigest(), config,
                control.descriptor().getDigest(), control,
                omitted.descriptor().getDigest(), omitted);

        var server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new ImagesGrpc.ImagesImplBase() {
                    @Override public void get(GetImageRequest request, StreamObserver<GetImageResponse> observer) {
                        Blob manifest = images.get(request.getName());
                        if (manifest == null) {
                            observer.onError(Status.NOT_FOUND.asRuntimeException());
                            return;
                        }
                        observer.onNext(GetImageResponse.newBuilder().setImage(Image.newBuilder()
                                .setName(request.getName()).setTarget(manifest.descriptor())).build());
                        observer.onCompleted();
                    }
                })
                .addService(new ContentGrpc.ContentImplBase() {
                    @Override public void info(InfoRequest request, StreamObserver<InfoResponse> observer) {
                        Blob blob = content.get(request.getDigest());
                        if (blob == null) {
                            observer.onError(Status.NOT_FOUND.asRuntimeException());
                            return;
                        }
                        observer.onNext(InfoResponse.newBuilder().setInfo(Info.newBuilder()
                                .setDigest(request.getDigest()).setSize(blob.content().size())).build());
                        observer.onCompleted();
                    }

                    @Override public void read(ReadContentRequest request, StreamObserver<ReadContentResponse> observer) {
                        Blob blob = content.get(request.getDigest());
                        if (blob == null) {
                            observer.onError(Status.NOT_FOUND.asRuntimeException());
                            return;
                        }
                        observer.onNext(ReadContentResponse.newBuilder().setData(blob.content()).build());
                        observer.onCompleted();
                    }
                })
                .build().start();
        var channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
        try {
            var resolver = new ImageRootfsResolver(channel);
            String chain = resolver.resolve("control").chainId();
            if (!chain.equals(DIFF_ID)) throw new AssertionError(chain);
            System.out.println("descriptor and body mediaType: chainId=" + chain);
            try {
                resolver.resolve("omitted");
                throw new AssertionError("expected the pinned Java resolver to reject the omitted body mediaType");
            } catch (IllegalStateException error) {
                if (!error.getMessage().contains("media type")) throw error;
                System.out.println("descriptor mediaType only: " + error.getMessage());
            }
        } finally {
            channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }
    }
}
