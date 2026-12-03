package it.unimib.datai.nanofaas.common.model;

import java.util.Map;

/** Minimal stand-in for the pinned InvocationRequest: the payload travels unchanged. */
public record InvocationRequest(Object input, Map<String, String> metadata) {
    public InvocationRequest(Object input) {
        this(input, null);
    }
}
