import { pathToFileURL } from "node:url";

const { createRuntime, HandlerResponse } = await import(pathToFileURL(process.argv[2]).href);
const runtime = createRuntime();
runtime.register("probe", (ctx, request) => new HandlerResponse({
    input: request.input,
    executionId: ctx.executionId,
    traceId: ctx.traceId,
    metadata: request.metadata,
    headers: request.headers,
}, request.input.status, { ETag: "SDK-Unchanged" }));
await runtime.start();
