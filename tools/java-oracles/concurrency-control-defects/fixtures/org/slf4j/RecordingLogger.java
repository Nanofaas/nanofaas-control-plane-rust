package org.slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Records calls so a driver can observe the production classes' error path. */
public final class RecordingLogger implements Logger {

    public static final class Event {
        public final String level;
        public final String message;
        public final Object[] arguments;
        public final Throwable throwable;

        Event(String level, String message, Object[] arguments, Throwable throwable) {
            this.level = level;
            this.message = message;
            this.arguments = arguments == null ? new Object[0] : arguments.clone();
            this.throwable = throwable;
        }

        @Override
        public String toString() {
            return level + " " + message
                    + (throwable == null ? "" : " [" + throwable.getClass().getName() + ": " + throwable.getMessage() + "]");
        }
    }

    private final List<Event> events = Collections.synchronizedList(new ArrayList<>());

    public void reset() {
        events.clear();
    }

    public List<Event> events() {
        synchronized (events) {
            return new ArrayList<>(events);
        }
    }

    @Override
    public void info(String message, Object... arguments) {
        events.add(new Event("INFO", message, arguments, null));
    }

    @Override
    public void warn(String message, Object... arguments) {
        events.add(new Event("WARN", message, arguments, null));
    }

    @Override
    public void debug(String message, Object... arguments) {
        events.add(new Event("DEBUG", message, arguments, null));
    }

    @Override
    public void error(String message, Throwable throwable) {
        events.add(new Event("ERROR", message, new Object[0], throwable));
    }

    @Override
    public void error(String message, Object... arguments) {
        Throwable throwable = null;
        if (arguments != null && arguments.length > 0 && arguments[arguments.length - 1] instanceof Throwable candidate) {
            throwable = candidate;
        }
        events.add(new Event("ERROR", message, arguments, throwable));
    }
}
