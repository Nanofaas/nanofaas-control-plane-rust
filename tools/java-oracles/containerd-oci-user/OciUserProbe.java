package io.nanofaas.containerd.internal;

import com.google.protobuf.Struct;
import io.nanofaas.containerd.ContainerSpec;
import java.util.List;

public class OciUserProbe {
    public static void main(String[] args) {
        assertUser("1000:1001", 1000, 1001);
        assertUser("app", 0, 0);
    }

    private static void assertUser(String name, long uid, long gid) {
        var spec = ContainerSpec.builder().id("probe").image("example.invalid/probe:1").build();
        var image = new ImageConfig(List.of("/fixture"), List.of(), List.of(), name, "/");
        var any = OciSpecBuilder.buildContainerSpec(spec, image, List.of());
        Struct user = JsonSupport.parse(any.getValue().toStringUtf8())
                .getFieldsOrThrow("process").getStructValue()
                .getFieldsOrThrow("user").getStructValue();
        long foundUid = (long) user.getFieldsOrThrow("uid").getNumberValue();
        long foundGid = (long) user.getFieldsOrThrow("gid").getNumberValue();
        if (foundUid != uid || foundGid != gid) throw new AssertionError(user);
        System.out.printf("Image config.User=%s -> OCI process.user=%d:%d%n", name, foundUid, foundGid);
    }
}
