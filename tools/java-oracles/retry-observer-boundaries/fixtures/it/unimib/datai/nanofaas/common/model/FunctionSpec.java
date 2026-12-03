package it.unimib.datai.nanofaas.common.model;

/**
 * Minimal stand-in for the pinned FunctionSpec: only the accessor the compiled
 * attempt-completion source reads. Function configuration is not under study.
 */
public record FunctionSpec(String name, int maxRetries) {
}
