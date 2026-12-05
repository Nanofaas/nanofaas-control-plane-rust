#!/bin/sh
set -eu

upstream=${1:?Usage: sh run.sh /path/to/nanofaas}
baseline=8a681ff4a83badd28f8350f68f227737e8cb5ce8
package=it/unimib/datai/nanofaas/controlplane
sources=platform/control-plane/src/main/java/$package
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

mkdir -p "$tmp/$package/deployment"
git -C "$upstream" show "$baseline:$sources/deployment/DeploymentWakeUpProperties.java" > "$tmp/$package/deployment/DeploymentWakeUpProperties.java"
git -C "$upstream" show "$baseline:$sources/deployment/ReplicaStatusSnapshot.java" > "$tmp/ReplicaStatusSnapshot.txt"
git -C "$upstream" show "$baseline:$sources/service/DeploymentWakeUpGate.java" > "$tmp/DeploymentWakeUpGate.txt"
git -C "$upstream" show "$baseline:$sources/service/DeploymentWakeUp.java" > "$tmp/DeploymentWakeUp.txt"

python3 - "$tmp" "$package" <<'PY'
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
package = sys.argv[2]
defaults = re.search(r"public static final Duration DEFAULT_TTL = [^;]+;", (root / "ReplicaStatusSnapshot.txt").read_text())[0]
(root / package / "deployment" / "ReplicaStatusSnapshot.java").write_text(f"""
package {package.replace('/', '.')}.deployment;
import java.time.Duration;
final class ReplicaStatusSnapshot {{ {defaults} }}
""")
(root / "ConfigurationProperties.java").write_text("""
package org.springframework.boot.context.properties;
public @interface ConfigurationProperties { String prefix(); }
""")
deadline = re.search(r"long callerDeadline = nanoTime\.getAsLong\(\) \+ timeout\.toNanos\(\);", (root / "DeploymentWakeUpGate.txt").read_text())[0]
delay = re.search(r"Math\.min\(context\.pollInterval\(\)\.toNanos\(\), remaining\)", (root / "DeploymentWakeUp.txt").read_text())[0]
(root / "DurationProbe.java").write_text(f"""
import java.time.Duration;
import java.util.function.LongSupplier;
import {package.replace('/', '.')}.deployment.DeploymentWakeUpProperties;

class DurationProbe {{
    static long deadline(Duration timeout, LongSupplier nanoTime) {{
        {deadline}
        return callerDeadline;
    }}

    static long pollDelay(DeploymentWakeUpProperties context, long remaining) {{
        return {delay};
    }}

    static void expectOverflow(String label, Runnable operation) {{
        try {{
            operation.run();
            throw new AssertionError("Expected overflow in " + label);
        }} catch (ArithmeticException expected) {{
            System.out.println(label + " accepts PT2562048H, then throws ArithmeticException");
        }}
    }}

    public static void main(String[] args) {{
        var defaults = new DeploymentWakeUpProperties();
        if (deadline(defaults.timeout(), () -> 0) != 30_000_000_000L
                || pollDelay(defaults, 100_000_000L) != 100_000_000L)
            throw new AssertionError("Unexpected default timings");
        var oversized = Duration.parse("PT2562048H");
        var timeout = new DeploymentWakeUpProperties(oversized, defaults.pollInterval());
        var poll = new DeploymentWakeUpProperties(defaults.timeout(), oversized);
        expectOverflow("timeout", () -> deadline(timeout.timeout(), () -> 0));
        expectOverflow("poll interval", () -> pollDelay(poll, 100_000_000L));
    }}
}}
""")
PY

cd "$tmp"
javac -d classes ConfigurationProperties.java "$package"/deployment/*.java DurationProbe.java
java -cp classes DurationProbe
