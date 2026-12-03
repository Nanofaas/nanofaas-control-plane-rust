package org.slf4j;

/** Local no-op stand-in for the logging calls used by the pinned sources. */
public final class LoggerFactory {
    private LoggerFactory() {}

    public static Logger getLogger(Class<?> type) {
        return new Logger() {};
    }
}
