import io.nanofaas.containerd.cni.CniContainerNetwork;
import java.nio.file.Files;
import java.nio.file.Path;

public class ContainerdCniIdentityProbe {
    public static void main(String[] args) throws Exception {
        Path plugins = Path.of(args[0]);
        Path fixture = Path.of(args[1]);
        Path conf = Files.createDirectory(fixture.resolve("net.d"));
        Path ipam = fixture.resolve("ipam");
        Files.writeString(conf.resolve("10-fixture.conflist"), """
            {"cniVersion":"1.0.0","name":"nanofaas-test","plugins":[{
            "type":"host-local","ipam":{"type":"host-local","dataDir":"%s",
            "ranges":[[{"subnet":"10.90.10.0/24"}]]}}]}
            """.formatted(ipam));
        CniContainerNetwork first = CniContainerNetwork.builder()
            .pluginDir(plugins).configDir(conf).cacheDir(fixture.resolve("cache-a")).build();
        CniContainerNetwork second = CniContainerNetwork.builder()
            .pluginDir(plugins).configDir(conf).cacheDir(fixture.resolve("cache-b")).build();
        Process other = new ProcessBuilder("unshare", "--net", "--", "sleep", "60").start();
        try {
            int pid1 = Math.toIntExact(ProcessHandle.current().pid());
            int pid2 = Math.toIntExact(other.pid());
            Path firstNamespace = Files.readSymbolicLink(Path.of("/proc/" + pid1 + "/ns/net"));
            Path secondNamespace = Path.of("/proc/" + pid2 + "/ns/net");
            for (int attempt = 0; attempt < 50 && Files.readSymbolicLink(secondNamespace).equals(firstNamespace); attempt++) {
                Thread.sleep(20);
            }
            if (Files.readSymbolicLink(secondNamespace).equals(firstNamespace)) {
                throw new AssertionError("the second task must have its own network namespace");
            }
            first.attach("same-container-r1", "nanofaas-test", pid1);
            Path firstLease = ipam.resolve("nanofaas-test/10.90.10.2");
            if (!Files.isRegularFile(firstLease)) throw new AssertionError("first lease missing");
            boolean duplicateRejected = false;
            try {
                second.attach("same-container-r1", "nanofaas-test", pid2);
            } catch (RuntimeException error) {
                duplicateRejected = true;
                System.out.println("secondAttach=" + error.getMessage());
            }
            second.detach("same-container-r1", "nanofaas-test", pid2);
            boolean firstStillAllocated = Files.isRegularFile(firstLease);
            System.out.printf("distinctNetworkNamespaces=%s secondAttachRejected=%s firstAllocationAfterSecondDetach=%s%n",
                    true, duplicateRejected, firstStillAllocated);
            if (!duplicateRejected || firstStillAllocated) throw new AssertionError("expected CNI identity collision");
        } finally {
            other.destroyForcibly().waitFor();
        }
    }
}
