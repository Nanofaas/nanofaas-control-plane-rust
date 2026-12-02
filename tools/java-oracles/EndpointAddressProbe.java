import java.net.*;
public class EndpointAddressProbe {
    private static SocketAddress endpointAddress(String endpointUrl) {
        if (endpointUrl == null || endpointUrl.isBlank()) {
            return null;
        }
        URI endpoint = URI.create(endpointUrl);
        if (endpoint.getHost() == null) {
            return null;
        }
        int port = endpoint.getPort();
        if (port < 0) {
            port = "https".equalsIgnoreCase(endpoint.getScheme()) ? 443 : 80;
        }
        return InetSocketAddress.createUnresolved(endpoint.getHost(), port);
    }
    public static void main(String[] args) {
        String[] cases = {null,""," ","http://Example.COM/a","https://Example.COM","https://Example.COM:80","http://[::1]:8080/a","HTTP://LOCALHOST:80","ftp://localhost","ftp://localhost:21","//localhost:8080/a","localhost:8080/a","http://foo_bar:8080/","http://m\u00fcnich.example:80/","http://user%zz:pass@localhost:80/","http://localhost:65536","http://localhost:-1","http://localhost:abc","http://localhost:","http://localhost/a b","http://localhost/%zz","mailto:user@example.com","custom://localhost/a","http://localhost./","http://127.000.000.001/","http://[0:0:0:0:0:0:0:1]:80/"};
        for (int i=0;i<cases.length;i++) {
            try {
                InetSocketAddress address=(InetSocketAddress)endpointAddress(cases[i]);
                System.out.println(i+"\t"+(address==null?"none":address.getHostString()+"\t"+address.getPort()));
            } catch (Exception e) { System.out.println(i+"\terror\t"+e.getClass().getSimpleName()); }
        }
    }
}
