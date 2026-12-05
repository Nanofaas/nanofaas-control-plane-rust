#!/bin/sh
set -eu

upstream=${1:?Usage: sh run.sh /path/to/nanofaas}
baseline=8a681ff4a83badd28f8350f68f227737e8cb5ce8
cli=clients/cli/src/main/java/it/unimib/datai/nanofaas/cli/commands/fn
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

git -C "$upstream" show "$baseline:$cli/FnTestCommand.java" > "$tmp/FnTestCommand.txt"
python3 - "$tmp" <<'PY'
from pathlib import Path
import sys

root = Path(sys.argv[1])
source = (root / "FnTestCommand.txt").read_text()
start = source.index("    private JsonNode resolveInput(")
end = source.index("    private JsonNode require(", start)
(root / "PayloadProbe.java").write_text("""
import java.io.IOException;
import java.nio.file.*;
import java.util.Base64;
import java.util.Locale;

class PayloadProbe {
    // Test doubles for JSON nodes. The extracted method and path operations
    // are unchanged. The exception occurs before opening the input file.
    record JsonNode(String text) {
        boolean isTextual() { return true; }
        String asText() { return text; }
        String asText(String ignored) { return text; }
        JsonNode path(String ignored) { return this; }
    }

    static class Json {
        Json getNodeFactory() { return this; }
        JsonNode textNode(String text) { return new JsonNode(text); }
        JsonNode readTree(java.io.File file) throws IOException {
            return new JsonNode(Files.readString(file.toPath()));
        }
    }

    final Json json = new Json();
""" + source[start:end] + """
    public static void main(String[] args) throws IOException {
        var probe = new PayloadProbe();
        var input = new JsonNode("@input.txt");
        var options = new JsonNode("");
        Files.writeString(Path.of("input.txt"), "fixture");
        if (!"fixture".equals(probe.resolveInput(Path.of("./case.json"), input, options).text()))
            throw new AssertionError("A path with a parent should resolve the fixture");
        try {
            probe.resolveInput(Path.of("case.json"), input, options);
            throw new AssertionError("Expected the bare relative path to fail");
        } catch (NullPointerException expected) {
            System.out.println("case.json -> NullPointerException; ./case.json -> fixture");
        }
    }
}
""")
PY
cd "$tmp"
java PayloadProbe.java
