"""Compile the upstream activation and drain methods in a deterministic fixture."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

BASELINE = "8a681ff4a83badd28f8350f68f227737e8cb5ce8"
PACKAGE = "platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot"


def source(repo, path):
    return subprocess.check_output(
        ["git", "-C", repo, "show", f"{BASELINE}:{PACKAGE}/{path}"], text=True
    )


def between(source_text, start, end):
    return source_text[source_text.index(start):source_text.index(end, source_text.index(start))]


def main(repo, reactor, streams):
    operations = source(repo, "api/OneShotOperations.java")
    actuator = source(repo, "actuation/ReplicaPlanActuator.java")
    fragments = {
        "UPSTREAM_PREPARATION": between(
            operations, "    private final class LogicalPreparation", "    private record Grid"
        ),
        "UPSTREAM_ACTIVATE": between(
            operations, "    public Mono<PlanActivation> activate", "    private void recordLogicalFailure"
        ),
        "UPSTREAM_OPERATIONS_DRAIN": between(
            operations, "    public Mono<Boolean> drainAndRelease", "    public Optional<OneShotSettings> settingsFor"
        ),
        "UPSTREAM_ACTUATOR_DRAIN": actuator[actuator.index("    public Mono<Boolean> drainAndRelease"):actuator.rindex("}")],
    }
    template = Path(__file__).with_name("OneShotOperations.java.in").read_text()
    for placeholder, fragment in fragments.items():
        template = template.replace(placeholder, fragment)
    dependencies = os.pathsep.join(str(Path(jar).resolve(strict=True)) for jar in (reactor, streams))
    with tempfile.TemporaryDirectory() as output:
        java = Path(output, "OneShotOperations.java")
        java.write_text(template)
        subprocess.run(["javac", "-cp", dependencies, "-d", output, java], check=True)
        subprocess.run(["java", "-cp", output + os.pathsep + dependencies, "OneShotOperations"], check=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
