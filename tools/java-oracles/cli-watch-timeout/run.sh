#!/bin/sh
set -eu

upstream=${1:?Usage: sh run.sh /path/to/nanofaas}
baseline=8a681ff4a83badd28f8350f68f227737e8cb5ce8
cli=clients/cli/src/main/java/it/unimib/datai/nanofaas/cli/commands
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

git -C "$upstream" show "$baseline:$cli/exec/ExecGetCommand.java" > "$tmp/ExecGetCommand.java"

# Compile the actual watch loop. The annotations, JSON output and transport
# are local stand-ins. They leave the command's clock and sleep unchanged.
cat > "$tmp/CommandLine.java" <<'JAVA'
package picocli;
public class CommandLine {
    public @interface Command {
        String name();
        boolean mixinStandardHelpOptions();
        String description();
    }
    public @interface ParentCommand {}
    public @interface Parameters { String index(); String description(); }
    public @interface Option { String[] names(); String description(); }
}
JAVA
cat > "$tmp/ObjectMapper.java" <<'JAVA'
package com.fasterxml.jackson.databind;
public class ObjectMapper {
    public ObjectMapper findAndRegisterModules() { return this; }
    public String writeValueAsString(Object value) throws java.io.IOException {
        return value.toString();
    }
}
JAVA
cat > "$tmp/ExecutionStatus.java" <<'JAVA'
package it.unimib.datai.nanofaas.common.model;
public record ExecutionStatus(String status) {}
JAVA
cat > "$tmp/RootCommand.java" <<'JAVA'
package it.unimib.datai.nanofaas.cli.commands;
import it.unimib.datai.nanofaas.common.model.ExecutionStatus;
public class RootCommand {
    public int polls;
    public RootCommand controlPlaneClient() { return this; }
    public ExecutionStatus getExecution(String id) {
        return new ExecutionStatus(++polls == 1 ? "queued" : "success");
    }
}
JAVA
cat > "$tmp/WatchProbe.java" <<'JAVA'
package it.unimib.datai.nanofaas.cli.commands.exec;
import it.unimib.datai.nanofaas.cli.commands.RootCommand;
import java.time.Duration;
class ExecCommand {
    final RootCommand root = new RootCommand();
}
public class WatchProbe {
    public static void main(String[] args) {
        var command = new ExecGetCommand();
        command.parent = new ExecCommand();
        command.executionId = "synthetic";
        command.watch = true;
        command.interval = "PT1S";
        command.timeout = "PT0.4S";
        long start = System.nanoTime();
        command.run();
        long elapsedMillis = Duration.ofNanos(System.nanoTime() - start).toMillis();
        if (command.parent.root.polls != 2 || elapsedMillis < 900) {
            throw new AssertionError("Expected success on the post-deadline second poll");
        }
        System.out.printf("timeout_ms=400 elapsed_ms=%d polls=%d returned=success%n",
                elapsedMillis, command.parent.root.polls);
    }
}
JAVA
javac -d "$tmp" "$tmp"/*.java
java -cp "$tmp" it.unimib.datai.nanofaas.cli.commands.exec.WatchProbe
