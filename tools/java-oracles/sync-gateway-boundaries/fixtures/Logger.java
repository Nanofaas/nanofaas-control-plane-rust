package org.slf4j;
public interface Logger { default void warn(String text,Object... args) {} default void error(String text,Object... args) {} default void info(String text,Object... args) {} }
