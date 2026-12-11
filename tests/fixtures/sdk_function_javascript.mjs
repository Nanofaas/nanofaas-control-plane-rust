import { appendFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const { createRuntime, HandlerResponse } = await import(pathToFileURL(process.argv[2]).href);
const runtime = createRuntime();
runtime.register("probe", (ctx, request) => {
    const starts = process.env.SDK_PROBE_HANDLER_STARTS;
    if (starts) appendFileSync(starts, "+");
    return new HandlerResponse({
        input: request.input,
        executionId: ctx.executionId,
        traceId: ctx.traceId,
        metadata: request.metadata,
        headers: request.headers,
    }, request.input.status, { ETag: "SDK-Unchanged" });
});
await runtime.start();
