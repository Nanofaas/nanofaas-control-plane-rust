"""Verify the pinned Java binding expression and run it with docker-java 3.7.1."""

from pathlib import Path
import subprocess
import sys

BASELINE = "8a681ff4a83badd28f8350f68f227737e8cb5ce8"
SOURCE_PATH = (
    "platform/modules/container-deployment-provider/src/main/java/it/unimib/datai/"
    "nanofaas/modules/containerdeploymentprovider/DockerJavaContainerRuntimeAdapter.java"
)
EXPRESSION = (
    "hostConfig.withPortBindings(newPortBinding(Ports.Binding.bindPort(hostPort),functionPort));"
)

if __name__ == "__main__":
    repo, classpath = sys.argv[1:]
    source = subprocess.check_output(
        ["git", "-C", repo, "show", f"{BASELINE}:{SOURCE_PATH}"], text=True
    )
    probe = Path(__file__).with_name("Probe.java")
    if any(EXPRESSION not in "".join(text.split()) for text in (source, probe.read_text())):
        raise SystemExit("The pinned Java binding expression changed")
    subprocess.run(["java", "-cp", classpath, probe], check=True)
