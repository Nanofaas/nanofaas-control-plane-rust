import it.unimib.datai.nanofaas.common.runtime.HandlerResponse;
import it.unimib.datai.nanofaas.sdk.lite.FunctionContext;
import it.unimib.datai.nanofaas.sdk.lite.NanofaasRuntime;
import java.util.Map;

public final class JavaLiteSdkFunction {
    public static void main(String[] args) {
        NanofaasRuntime.builder()
                .port(Integer.parseInt(System.getenv("PORT")))
                .functionName("sdk-probe")
                .handler(request -> {
                    var input = (Map<?, ?>) request.input();
                    var status = ((Number) input.get("status")).intValue();
                    if (status == 201) {
                        return new HandlerResponse("AP+A", status,
                                Map.of("Content-Type", "application/octet-stream", "ETag", "SDK-Unchanged"), "base64");
                    }
                    return HandlerResponse.of(Map.of(
                            "input", input,
                            "executionId", FunctionContext.getExecutionId(),
                            "traceId", FunctionContext.getTraceId(),
                            "metadata", request.metadata(),
                            "headers", request.headers()), status, Map.of("ETag", "SDK-Unchanged"));
                })
                .build().start();
    }
}
