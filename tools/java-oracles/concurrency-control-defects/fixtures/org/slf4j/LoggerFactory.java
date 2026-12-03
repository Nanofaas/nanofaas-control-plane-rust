package org.slf4j;

/** Returns one shared recording logger so the driver can inspect production log calls. */
public final class LoggerFactory {

    private static final RecordingLogger LOGGER = new RecordingLogger();

    private LoggerFactory() {
    }

    public static Logger getLogger(Class<?> type) {
        return LOGGER;
    }

    public static Logger getLogger(String name) {
        return LOGGER;
    }

    public static RecordingLogger recording() {
        return LOGGER;
    }
}
