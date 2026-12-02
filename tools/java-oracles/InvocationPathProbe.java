import org.springframework.http.server.PathContainer;
import org.springframework.web.util.pattern.PathPatternParser;
class InvocationPathProbe {
  public static void main(String[] args) {
    var pattern=PathPatternParser.defaultInstance.parse("/v1/functions/{name}:invoke");
    for(String path:args) {
      var parsed=PathContainer.parsePath(path);
      var match=pattern.matchAndExtract(parsed);
      System.out.println(path+"\t"+(match==null?"NO_MATCH":"MATCH name="+match.getUriVariables().get("name")));
    }
  }
}
