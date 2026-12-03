package org.slf4j;

/** Local no-op stand-in for the logging calls used by the pinned sources. */
public interface Logger {
    default void warn(String message, Object... arguments) {}
    default void debug(String message, Object... arguments) {}
    default void info(String message, Object... arguments) {}
    default void error(String message, Object... arguments) {}
}
