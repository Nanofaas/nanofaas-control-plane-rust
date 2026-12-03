package org.slf4j;

/** Minimal stand-in for the slf4j API used by the extracted production classes. */
public interface Logger {
    void info(String message, Object... arguments);

    void warn(String message, Object... arguments);

    void debug(String message, Object... arguments);

    void error(String message, Throwable throwable);

    void error(String message, Object... arguments);
}
