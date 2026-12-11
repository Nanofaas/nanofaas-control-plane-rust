package local.nanofaas.fixture;

import it.unimib.datai.nanofaas.common.model.InvocationRequest;
import it.unimib.datai.nanofaas.common.runtime.FunctionHandler;
import it.unimib.datai.nanofaas.common.runtime.HandlerResponse;
import it.unimib.datai.nanofaas.sdk.FunctionContext;
import it.unimib.datai.nanofaas.sdk.NanofaasFunction;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class JavaSpringSdkFunction {
    public static void main(String[] args) {
        SpringApplication.run(JavaSpringSdkFunction.class, args);
    }
}

@NanofaasFunction
class ProbeHandler implements FunctionHandler {
    @Override
    public Object handle(InvocationRequest request) {
        var starts = System.getenv("SDK_PROBE_HANDLER_STARTS");
        if (starts != null) {
            try {
                Files.writeString(Path.of(starts), "+", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (java.io.IOException e) {
                throw new UncheckedIOException(e);
            }
        }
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
    }
}
