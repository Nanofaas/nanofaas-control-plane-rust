"""Probe handler imported by the unchanged Python SDK for local compatibility checks."""
from nanofaas.sdk import HandlerResponse, context, nanofaas_function


@nanofaas_function
async def probe(input_value):
    return HandlerResponse(
        output={
            'input': input_value,
            'executionId': context.get_execution_id(),
            'traceId': context.get_trace_id(),
            'headers': context.get_headers(),
        },
        status_code=input_value['status'],
        headers={'ETag': 'SDK-Unchanged'},
    )
