import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;

public class Probe {
    public static void main(String[] args) {
        int hostPort = 18080;
        var functionPort = ExposedPort.tcp(8080);
        var hostConfig = HostConfig.newHostConfig();
        hostConfig.withPortBindings(new PortBinding(Ports.Binding.bindPort(hostPort), functionPort));
        var binding = hostConfig.getPortBindings().getBindings().get(functionPort)[0];
        System.out.printf("hostIp=%s hostPort=%s%n", binding.getHostIp(), binding.getHostPortSpec());
        if (binding.getHostIp() != null || !"18080".equals(binding.getHostPortSpec())) {
            throw new AssertionError("Expected the pinned binding to leave HostIp unset");
        }
    }
}
