import io.nanofaas.containerd.NetworkAttachment;
import io.nanofaas.containerd.cni.CniContainerNetwork;
import java.nio.file.Files;
import java.nio.file.Path;

public class ContainerdCniConfigDriftProbe {
    private static void writeConfig(Path file, Path data) throws Exception {
        Files.writeString(file, """
            {"cniVersion":"1.0.0","name":"nanofaas-test","plugins":[{
            "type":"host-local","ipam":{"type":"host-local","dataDir":"%s",
            "ranges":[[{"subnet":"10.90.10.0/24"}]]}}]}
            """.formatted(data));
    }

    public static void main(String[] args) throws Exception {
        Path plugins = Path.of(args[0]);
        Path fixture = Path.of(args[1]);
        Path configuration = Files.createDirectory(fixture.resolve("net.d"));
        Path original = fixture.resolve("original");
        Path replacement = fixture.resolve("replacement");
        Path conflist = configuration.resolve("10-fixture.conflist");
        Path oldLease = original.resolve("nanofaas-test/10.90.10.2");
        writeConfig(conflist, original);
        CniContainerNetwork cni = CniContainerNetwork.builder()
            .pluginDir(plugins).configDir(configuration).cacheDir(fixture.resolve("cache")).build();
        int pid = Math.toIntExact(ProcessHandle.current().pid());
        NetworkAttachment attachment = cni.attach("replica-r1", "nanofaas-test", pid);
        if (!Files.isRegularFile(oldLease)) {
            throw new AssertionError("ADD did not allocate the original IP: " + attachment);
        }
        writeConfig(conflist, replacement);
        cni.detach("replica-r1", "nanofaas-test", pid);
        boolean leakedAfterDetach = Files.isRegularFile(oldLease);
        System.out.println("detachReturned=true originalIpamLeaseStillPresent=" + leakedAfterDetach);
        writeConfig(conflist, original);
        cni.detach("replica-r1", "nanofaas-test", pid);
        if (!leakedAfterDetach || Files.exists(oldLease)) {
            throw new AssertionError("expected config drift to retain only the original allocation");
        }
    }
}
