package it.unimib.datai.nanofaas.controlplane.service;
/** Enum-only compile fixture; the real enqueuer is NOT executed by this probe. */
public final class EngineInvocationEnqueuer {
 public enum AdmissionProfile { FUNCTION_QUEUE, SYNC_QUEUE, DIRECT }
}
