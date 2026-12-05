package it.unimib.datai.nanofaas.modules.containerddeploymentprovider;

import com.google.gson.Gson;
import io.libcni.types.CurrentResult;
import io.libcni.types.Result;
import io.nanofaas.containerd.NetworkAttachment;
import io.nanofaas.containerd.cni.CniContainerNetwork;
import java.nio.file.Files;
import java.nio.file.Path;

public final class ContainerdCniAddressProbe {
    public static void main(String[] args) throws Exception {
        var result = new Gson().fromJson(Files.readString(Path.of(args[0])), CurrentResult.class);
        if (!Integer.valueOf(1).equals(result.ips.get(1).iface)) {
            throw new AssertionError("CNI interface index did not deserialize");
        }

        var toAttachment = CniContainerNetwork.class.getDeclaredMethod("toAttachment", Result.class);
        toAttachment.setAccessible(true);
        var attachment = (NetworkAttachment) toAttachment.invoke(null, result);
        var baseUrl = ContainerdRuntimeAdapter.class.getDeclaredMethod("baseUrl", NetworkAttachment.class);
        baseUrl.setAccessible(true);

        var endpoint = (String) baseUrl.invoke(null, attachment);
        System.out.printf("attachment=%s endpoint=%s expected=http://198.51.100.2:8080%n",
                attachment.addresses(), endpoint);
        if (!"http://192.0.2.1:8080".equals(endpoint)) {
            throw new AssertionError("Java is no longer selecting the host interface: " + endpoint);
        }
    }

}
